package protocol_test

import (
	"math"
	"reflect"
	"testing"
	"time"

	"github.com/lonegunmanb/nerv/internal/protocol"
)

var judgeObservedAt = time.Unix(100, 0).UTC()

func judgeFloatPtr(value float64) *float64 {
	return &value
}

func validProbAnswer() protocol.ProbAnswer {
	return protocol.ProbAnswer{Prob: judgeFloatPtr(0.75)}
}

func validParallelProbAnswer() protocol.ProbAnswer {
	return protocol.ProbAnswer{Probs: map[string]float64{"mentions_delay": 0.9, "mentions_reissue": 0.1}}
}

func validClassAnswer() protocol.ClassAnswer {
	return protocol.ClassAnswer{
		Distribution: map[string]float64{"bug_report": 0.7, "question": 0.3},
		TopLabel:     "bug_report",
	}
}

func validOrdinalScoreAnswer() protocol.ScoreAnswer {
	return protocol.ScoreAnswer{
		Kind:         protocol.ScoreKindOrdinal,
		Value:        4,
		Confidence:   0.8,
		Distribution: map[string]float64{"low": 0.2, "high": 0.8},
	}
}

func validScalarScoreAnswer() protocol.ScoreAnswer {
	return protocol.ScoreAnswer{Kind: protocol.ScoreKindScalar, Value: -4.25, Confidence: 0.6}
}

func validJudgeAnswerProb() protocol.JudgeAnswer {
	answer := validProbAnswer()
	return protocol.JudgeAnswer{Prob: &answer}
}

func validJudgeAnswerClass() protocol.JudgeAnswer {
	answer := validClassAnswer()
	return protocol.JudgeAnswer{Class: &answer}
}

func validJudgeAnswerScore() protocol.JudgeAnswer {
	answer := validOrdinalScoreAnswer()
	return protocol.JudgeAnswer{Score: &answer}
}

func validJudgeAnsweredEnvelope() protocol.JudgeResultEnvelope {
	answer := validJudgeAnswerProb()
	return protocol.JudgeResultEnvelope{
		OperationID:      "op-7",
		Model:            "typesafe-noul-2026-01-01",
		Outcome:          protocol.JudgeOutcomeAnswered,
		Answer:           &answer,
		LatencyMS:        42,
		PromptTokens:     12,
		CompletionTokens: 4,
		CostUSD:          0.0004,
		ObservedAt:       judgeObservedAt,
	}
}

type judgeValidationCase[T interface{ Validate() error }] struct {
	name    string
	value   T
	invalid bool
}

func runJudgeValidation[T interface{ Validate() error }](t *testing.T, cases []judgeValidationCase[T]) {
	t.Helper()
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			err := tc.value.Validate()
			if (err != nil) != tc.invalid {
				t.Fatalf("Validate() error = %v, want error: %t", err, tc.invalid)
			}
		})
	}
}

func TestProbAnswerValidate(t *testing.T) {
	t.Parallel()
	runJudgeValidation(t, []judgeValidationCase[protocol.ProbAnswer]{
		{name: "single zero", value: protocol.ProbAnswer{Prob: judgeFloatPtr(0)}, invalid: false},
		{name: "single half", value: protocol.ProbAnswer{Prob: judgeFloatPtr(0.5)}, invalid: false},
		{name: "single one", value: protocol.ProbAnswer{Prob: judgeFloatPtr(1)}, invalid: false},
		{name: "parallel noul", value: validParallelProbAnswer(), invalid: false},
		{name: "single with empty map", value: protocol.ProbAnswer{Prob: judgeFloatPtr(0.4), Probs: map[string]float64{}}, invalid: false},
		{name: "all empty", value: protocol.ProbAnswer{}, invalid: true},
		{name: "nil map", value: protocol.ProbAnswer{Probs: nil}, invalid: true},
		{name: "empty map", value: protocol.ProbAnswer{Probs: map[string]float64{}}, invalid: true},
		{name: "both set", value: protocol.ProbAnswer{Prob: judgeFloatPtr(0.5), Probs: map[string]float64{"a": 0.5}}, invalid: true},
		{name: "single negative", value: protocol.ProbAnswer{Prob: judgeFloatPtr(-0.01)}, invalid: true},
		{name: "single above one", value: protocol.ProbAnswer{Prob: judgeFloatPtr(1.01)}, invalid: true},
		{name: "single NaN", value: protocol.ProbAnswer{Prob: judgeFloatPtr(math.NaN())}, invalid: true},
		{name: "single positive infinity", value: protocol.ProbAnswer{Prob: judgeFloatPtr(math.Inf(1))}, invalid: true},
		{name: "single negative infinity", value: protocol.ProbAnswer{Prob: judgeFloatPtr(math.Inf(-1))}, invalid: true},
		{name: "parallel negative", value: protocol.ProbAnswer{Probs: map[string]float64{"a": 0.5, "b": -0.1}}, invalid: true},
		{name: "parallel above one", value: protocol.ProbAnswer{Probs: map[string]float64{"a": 1.1}}, invalid: true},
		{name: "parallel NaN", value: protocol.ProbAnswer{Probs: map[string]float64{"a": math.NaN()}}, invalid: true},
		{name: "parallel positive infinity", value: protocol.ProbAnswer{Probs: map[string]float64{"a": math.Inf(1)}}, invalid: true},
		{name: "parallel negative infinity", value: protocol.ProbAnswer{Probs: map[string]float64{"a": math.Inf(-1)}}, invalid: true},
	})
}

func TestClassAnswerValidate(t *testing.T) {
	t.Parallel()
	runJudgeValidation(t, []judgeValidationCase[protocol.ClassAnswer]{
		{name: "normalized", value: validClassAnswer(), invalid: false},
		{name: "tie first", value: protocol.ClassAnswer{Distribution: map[string]float64{"a": 0.5, "b": 0.5}, TopLabel: "a"}, invalid: false},
		{name: "tie second", value: protocol.ClassAnswer{Distribution: map[string]float64{"a": 0.5, "b": 0.5}, TopLabel: "b"}, invalid: false},
		{name: "within upper tolerance", value: protocol.ClassAnswer{Distribution: map[string]float64{"a": 0.50025, "b": 0.50025}, TopLabel: "a"}, invalid: false},
		{name: "within lower tolerance", value: protocol.ClassAnswer{Distribution: map[string]float64{"a": 0.49975, "b": 0.49975}, TopLabel: "a"}, invalid: false},
		{name: "empty distribution", value: protocol.ClassAnswer{TopLabel: "a"}, invalid: true},
		{name: "sum too low", value: protocol.ClassAnswer{Distribution: map[string]float64{"a": 0.5, "b": 0.35}, TopLabel: "a"}, invalid: true},
		{name: "sum too high", value: protocol.ClassAnswer{Distribution: map[string]float64{"a": 0.7, "b": 0.5}, TopLabel: "a"}, invalid: true},
		{name: "negative probability", value: protocol.ClassAnswer{Distribution: map[string]float64{"a": 1.1, "b": -0.1}, TopLabel: "a"}, invalid: true},
		{name: "NaN probability", value: protocol.ClassAnswer{Distribution: map[string]float64{"a": math.NaN()}, TopLabel: "a"}, invalid: true},
		{name: "positive infinity probability", value: protocol.ClassAnswer{Distribution: map[string]float64{"a": math.Inf(1)}, TopLabel: "a"}, invalid: true},
		{name: "negative infinity probability", value: protocol.ClassAnswer{Distribution: map[string]float64{"a": math.Inf(-1)}, TopLabel: "a"}, invalid: true},
		{name: "blank top label", value: protocol.ClassAnswer{Distribution: map[string]float64{"a": 1}, TopLabel: "  "}, invalid: true},
		{name: "missing top label", value: protocol.ClassAnswer{Distribution: map[string]float64{"a": 1}, TopLabel: "b"}, invalid: true},
		{name: "non argmax top label", value: protocol.ClassAnswer{Distribution: map[string]float64{"a": 0.6, "b": 0.4}, TopLabel: "b"}, invalid: true},
	})

	answer := validClassAnswer()
	if got := answer.TopProb(); got != 0.7 {
		t.Fatalf("TopProb() = %v, want 0.7", got)
	}
	missing := protocol.ClassAnswer{Distribution: map[string]float64{"a": 1}, TopLabel: "b"}
	if got := missing.TopProb(); got != 0 {
		t.Fatalf("TopProb() for missing label = %v, want 0", got)
	}
}

func TestScoreAnswerValidate(t *testing.T) {
	t.Parallel()
	runJudgeValidation(t, []judgeValidationCase[protocol.ScoreAnswer]{
		{name: "ordinal", value: validOrdinalScoreAnswer(), invalid: false},
		{name: "scalar nil distribution", value: validScalarScoreAnswer(), invalid: false},
		{name: "scalar empty distribution", value: protocol.ScoreAnswer{Kind: protocol.ScoreKindScalar, Value: 0, Confidence: 1, Distribution: map[string]float64{}}, invalid: false},
		{name: "scalar large negative", value: protocol.ScoreAnswer{Kind: protocol.ScoreKindScalar, Value: -1e12, Confidence: 0}, invalid: false},
		{name: "unknown empty kind", value: protocol.ScoreAnswer{Value: 1, Confidence: 0.5}, invalid: true},
		{name: "unknown kind", value: protocol.ScoreAnswer{Kind: "rank", Value: 1, Confidence: 0.5}, invalid: true},
		{name: "ordinal missing distribution", value: protocol.ScoreAnswer{Kind: protocol.ScoreKindOrdinal, Value: 2, Confidence: 0.5}, invalid: true},
		{name: "ordinal empty distribution", value: protocol.ScoreAnswer{Kind: protocol.ScoreKindOrdinal, Value: 2, Confidence: 0.5, Distribution: map[string]float64{}}, invalid: true},
		{name: "ordinal sum low", value: protocol.ScoreAnswer{Kind: protocol.ScoreKindOrdinal, Value: 2, Confidence: 0.5, Distribution: map[string]float64{"a": 0.5, "b": 0.35}}, invalid: true},
		{name: "ordinal sum high", value: protocol.ScoreAnswer{Kind: protocol.ScoreKindOrdinal, Value: 2, Confidence: 0.5, Distribution: map[string]float64{"a": 0.7, "b": 0.5}}, invalid: true},
		{name: "ordinal NaN probability", value: protocol.ScoreAnswer{Kind: protocol.ScoreKindOrdinal, Value: 2, Confidence: 0.5, Distribution: map[string]float64{"a": math.NaN()}}, invalid: true},
		{name: "ordinal infinite probability", value: protocol.ScoreAnswer{Kind: protocol.ScoreKindOrdinal, Value: 2, Confidence: 0.5, Distribution: map[string]float64{"a": math.Inf(1)}}, invalid: true},
		{name: "ordinal NaN value", value: protocol.ScoreAnswer{Kind: protocol.ScoreKindOrdinal, Value: math.NaN(), Confidence: 0.5, Distribution: map[string]float64{"a": 1}}, invalid: true},
		{name: "ordinal infinite value", value: protocol.ScoreAnswer{Kind: protocol.ScoreKindOrdinal, Value: math.Inf(1), Confidence: 0.5, Distribution: map[string]float64{"a": 1}}, invalid: true},
		{name: "ordinal negative confidence", value: protocol.ScoreAnswer{Kind: protocol.ScoreKindOrdinal, Value: 2, Confidence: -0.1, Distribution: map[string]float64{"a": 1}}, invalid: true},
		{name: "ordinal confidence above one", value: protocol.ScoreAnswer{Kind: protocol.ScoreKindOrdinal, Value: 2, Confidence: 1.1, Distribution: map[string]float64{"a": 1}}, invalid: true},
		{name: "ordinal NaN confidence", value: protocol.ScoreAnswer{Kind: protocol.ScoreKindOrdinal, Value: 2, Confidence: math.NaN(), Distribution: map[string]float64{"a": 1}}, invalid: true},
		{name: "scalar with distribution", value: protocol.ScoreAnswer{Kind: protocol.ScoreKindScalar, Value: 1, Confidence: 0.5, Distribution: map[string]float64{"a": 1}}, invalid: true},
		{name: "scalar NaN value", value: protocol.ScoreAnswer{Kind: protocol.ScoreKindScalar, Value: math.NaN(), Confidence: 0.5}, invalid: true},
		{name: "scalar positive infinity value", value: protocol.ScoreAnswer{Kind: protocol.ScoreKindScalar, Value: math.Inf(1), Confidence: 0.5}, invalid: true},
		{name: "scalar negative infinity value", value: protocol.ScoreAnswer{Kind: protocol.ScoreKindScalar, Value: math.Inf(-1), Confidence: 0.5}, invalid: true},
		{name: "scalar NaN confidence", value: protocol.ScoreAnswer{Kind: protocol.ScoreKindScalar, Value: 1, Confidence: math.NaN()}, invalid: true},
		{name: "scalar infinite confidence", value: protocol.ScoreAnswer{Kind: protocol.ScoreKindScalar, Value: 1, Confidence: math.Inf(1)}, invalid: true},
	})
}

func TestJudgeAnswerValidate(t *testing.T) {
	t.Parallel()
	prob := validProbAnswer()
	class := validClassAnswer()
	score := validOrdinalScoreAnswer()
	badProb := protocol.ProbAnswer{Prob: judgeFloatPtr(math.NaN())}
	runJudgeValidation(t, []judgeValidationCase[protocol.JudgeAnswer]{
		{name: "prob", value: validJudgeAnswerProb(), invalid: false},
		{name: "class", value: validJudgeAnswerClass(), invalid: false},
		{name: "score", value: validJudgeAnswerScore(), invalid: false},
		{name: "empty", value: protocol.JudgeAnswer{}, invalid: true},
		{name: "prob and class", value: protocol.JudgeAnswer{Prob: &prob, Class: &class}, invalid: true},
		{name: "prob and score", value: protocol.JudgeAnswer{Prob: &prob, Score: &score}, invalid: true},
		{name: "class and score", value: protocol.JudgeAnswer{Class: &class, Score: &score}, invalid: true},
		{name: "all three", value: protocol.JudgeAnswer{Prob: &prob, Class: &class, Score: &score}, invalid: true},
		{name: "invalid nested prob", value: protocol.JudgeAnswer{Prob: &badProb}, invalid: true},
		{name: "invalid nested class", value: protocol.JudgeAnswer{Class: &protocol.ClassAnswer{}}, invalid: true},
		{name: "invalid nested score", value: protocol.JudgeAnswer{Score: &protocol.ScoreAnswer{Kind: protocol.ScoreKindScalar, Value: math.NaN()}}, invalid: true},
	})
}

func TestJudgeAnswerEvalValue(t *testing.T) {
	t.Parallel()
	t.Run("single prob", func(t *testing.T) {
		got := validJudgeAnswerProb().EvalValue()
		value, ok := got.(float64)
		if !ok || value != 0.75 {
			t.Fatalf("EvalValue() = %#v, want float64(0.75)", got)
		}
	})
	t.Run("parallel probs deep copy", func(t *testing.T) {
		answer := protocol.JudgeAnswer{Prob: &protocol.ProbAnswer{Probs: map[string]float64{"mentions_delay": 0.9, "mentions_reissue": 0.1}}}
		got := answer.EvalValue()
		probs, ok := got.(map[string]float64)
		if !ok {
			t.Fatalf("EvalValue() type = %T, want map[string]float64", got)
		}
		if !reflect.DeepEqual(probs, map[string]float64{"mentions_delay": 0.9, "mentions_reissue": 0.1}) {
			t.Fatalf("EvalValue() = %#v", probs)
		}
		probs["mentions_delay"] = 0
		if answer.Prob.Probs["mentions_delay"] != 0.9 {
			t.Fatal("mutating EvalValue map mutated ProbAnswer.Probs")
		}
	})
	t.Run("class projection", func(t *testing.T) {
		answer := validJudgeAnswerClass()
		got := answer.EvalValue()
		object, ok := got.(map[string]any)
		if !ok {
			t.Fatalf("EvalValue() type = %T, want map[string]any", got)
		}
		wantKeys := []string{"class", "label", "top_label", "prob", "distribution"}
		if len(object) != len(wantKeys) {
			t.Fatalf("EvalValue() keys = %v, want %v", object, wantKeys)
		}
		for _, key := range wantKeys {
			if _, exists := object[key]; !exists {
				t.Fatalf("EvalValue() missing key %q in %#v", key, object)
			}
		}
		for _, key := range []string{"class", "label", "top_label"} {
			if object[key] != "bug_report" {
				t.Fatalf("EvalValue()[%q] = %#v, want bug_report", key, object[key])
			}
		}
		if object["prob"] != 0.7 {
			t.Fatalf("EvalValue()[prob] = %#v, want 0.7", object["prob"])
		}
		distribution, ok := object["distribution"].(map[string]float64)
		if !ok {
			t.Fatalf("distribution type = %T, want map[string]float64", object["distribution"])
		}
		distribution["bug_report"] = 0
		if answer.Class.Distribution["bug_report"] != 0.7 {
			t.Fatal("mutating EvalValue distribution mutated ClassAnswer.Distribution")
		}
	})
	t.Run("ordinal score scalar projection", func(t *testing.T) {
		got := validJudgeAnswerScore().EvalValue()
		if value, ok := got.(float64); !ok || value != 4 {
			t.Fatalf("EvalValue() = %#v, want float64(4)", got)
		}
	})
	t.Run("scalar score scalar projection", func(t *testing.T) {
		answer := protocol.JudgeAnswer{Score: &protocol.ScoreAnswer{Kind: protocol.ScoreKindScalar, Value: -4.25, Confidence: 0.6}}
		got := answer.EvalValue()
		if value, ok := got.(float64); !ok || value != -4.25 {
			t.Fatalf("EvalValue() = %#v, want float64(-4.25)", got)
		}
	})
	t.Run("empty answer", func(t *testing.T) {
		if got := (protocol.JudgeAnswer{}).EvalValue(); got != nil {
			t.Fatalf("EvalValue() = %#v, want nil", got)
		}
	})
}

func TestJudgeResultEnvelopeValidate(t *testing.T) {
	t.Parallel()
	answered := validJudgeAnsweredEnvelope()
	validAnswer := validJudgeAnswerProb()
	invalidAnswer := protocol.JudgeAnswer{}
	cases := []judgeValidationCase[protocol.JudgeResultEnvelope]{
		{name: "answered prob", value: answered, invalid: false},
		{name: "answered class", value: withEnvelopeAnswer(answered, validJudgeAnswerClass()), invalid: false},
		{name: "answered score", value: withEnvelopeAnswer(answered, validJudgeAnswerScore()), invalid: false},
		{name: "answered zero telemetry", value: withEnvelope(answered, func(e *protocol.JudgeResultEnvelope) {
			e.LatencyMS, e.PromptTokens, e.CompletionTokens, e.CostUSD = 0, 0, 0, 0
		}), invalid: false},
		{name: "abstain", value: withEnvelopeOutcome(answered, protocol.JudgeOutcomeAbstain), invalid: false},
		{name: "timeout", value: withEnvelopeOutcome(answered, protocol.JudgeOutcomeTimeout), invalid: false},
		{name: "error", value: withEnvelopeOutcome(answered, protocol.JudgeOutcomeError), invalid: false},
		{name: "stale", value: withEnvelopeOutcome(answered, protocol.JudgeOutcomeStale), invalid: false},
		{name: "answered without answer", value: withEnvelope(answered, func(e *protocol.JudgeResultEnvelope) { e.Answer = nil }), invalid: true},
		{name: "answered invalid answer", value: withEnvelope(answered, func(e *protocol.JudgeResultEnvelope) { e.Answer = &invalidAnswer }), invalid: true},
		{name: "abstain with answer", value: withEnvelope(answered, func(e *protocol.JudgeResultEnvelope) { e.Outcome = protocol.JudgeOutcomeAbstain }), invalid: true},
		{name: "timeout with answer", value: withEnvelope(answered, func(e *protocol.JudgeResultEnvelope) { e.Outcome = protocol.JudgeOutcomeTimeout }), invalid: true},
		{name: "error with answer", value: withEnvelope(answered, func(e *protocol.JudgeResultEnvelope) { e.Outcome = protocol.JudgeOutcomeError }), invalid: true},
		{name: "stale with answer", value: withEnvelope(answered, func(e *protocol.JudgeResultEnvelope) { e.Outcome = protocol.JudgeOutcomeStale }), invalid: true},
		{name: "empty outcome", value: withEnvelope(answered, func(e *protocol.JudgeResultEnvelope) { e.Outcome = "" }), invalid: true},
		{name: "unknown outcome", value: withEnvelope(answered, func(e *protocol.JudgeResultEnvelope) { e.Outcome = "ok" }), invalid: true},
		{name: "negative latency", value: withEnvelope(answered, func(e *protocol.JudgeResultEnvelope) { e.LatencyMS = -1 }), invalid: true},
		{name: "negative prompt tokens", value: withEnvelope(answered, func(e *protocol.JudgeResultEnvelope) { e.PromptTokens = -1 }), invalid: true},
		{name: "negative completion tokens", value: withEnvelope(answered, func(e *protocol.JudgeResultEnvelope) { e.CompletionTokens = -1 }), invalid: true},
		{name: "negative cost", value: withEnvelope(answered, func(e *protocol.JudgeResultEnvelope) { e.CostUSD = -0.01 }), invalid: true},
		{name: "NaN cost", value: withEnvelope(answered, func(e *protocol.JudgeResultEnvelope) { e.CostUSD = math.NaN() }), invalid: true},
		{name: "positive infinite cost", value: withEnvelope(answered, func(e *protocol.JudgeResultEnvelope) { e.CostUSD = math.Inf(1) }), invalid: true},
		{name: "negative infinite cost", value: withEnvelope(answered, func(e *protocol.JudgeResultEnvelope) { e.CostUSD = math.Inf(-1) }), invalid: true},
		{name: "zero observed time", value: withEnvelope(answered, func(e *protocol.JudgeResultEnvelope) { e.ObservedAt = time.Time{} }), invalid: true},
	}
	runJudgeValidation(t, cases)

	// Ensure non-answered states reject even a valid answer, not only invalid payloads.
	for _, outcome := range []protocol.JudgeOutcome{protocol.JudgeOutcomeAbstain, protocol.JudgeOutcomeTimeout, protocol.JudgeOutcomeError, protocol.JudgeOutcomeStale} {
		envelope := withEnvelopeOutcome(answered, outcome)
		envelope.Answer = &validAnswer
		if err := envelope.Validate(); err == nil {
			t.Fatalf("outcome %q accepted non-nil answer", outcome)
		}
	}
}

func withEnvelope(base protocol.JudgeResultEnvelope, mutate func(*protocol.JudgeResultEnvelope)) protocol.JudgeResultEnvelope {
	mutate(&base)
	return base
}

func withEnvelopeOutcome(base protocol.JudgeResultEnvelope, outcome protocol.JudgeOutcome) protocol.JudgeResultEnvelope {
	return withEnvelope(base, func(e *protocol.JudgeResultEnvelope) {
		e.Outcome = outcome
		e.Answer = nil
	})
}

func withEnvelopeAnswer(base protocol.JudgeResultEnvelope, answer protocol.JudgeAnswer) protocol.JudgeResultEnvelope {
	return withEnvelope(base, func(e *protocol.JudgeResultEnvelope) { e.Answer = &answer })
}

func TestJudgeAnswerClone(t *testing.T) {
	t.Parallel()
	t.Run("prob single", func(t *testing.T) {
		original := validProbAnswer()
		clone := original.Clone()
		if clone.Prob == original.Prob || *clone.Prob != *original.Prob {
			t.Fatalf("Prob clone did not allocate a distinct pointer: %p vs %p", clone.Prob, original.Prob)
		}
		*clone.Prob = 0.1
		if *original.Prob != 0.75 {
			t.Fatal("mutating cloned Prob mutated original")
		}
	})
	t.Run("prob parallel", func(t *testing.T) {
		original := validParallelProbAnswer()
		clone := original.Clone()
		if reflect.ValueOf(clone.Probs).Pointer() == reflect.ValueOf(original.Probs).Pointer() {
			t.Fatal("Probs clone shares map storage")
		}
		clone.Probs["mentions_delay"] = 0
		if original.Probs["mentions_delay"] != 0.9 {
			t.Fatal("mutating cloned Probs mutated original")
		}
	})
	t.Run("nil fields preserved", func(t *testing.T) {
		clone := (protocol.ProbAnswer{}).Clone()
		if clone.Prob != nil || clone.Probs != nil {
			t.Fatalf("nil clone = %#v, want nil fields", clone)
		}
	})
	t.Run("class distribution", func(t *testing.T) {
		original := validClassAnswer()
		clone := original.Clone()
		if reflect.ValueOf(clone.Distribution).Pointer() == reflect.ValueOf(original.Distribution).Pointer() {
			t.Fatal("Distribution clone shares map storage")
		}
		clone.Distribution["bug_report"] = 0
		if original.Distribution["bug_report"] != 0.7 {
			t.Fatal("mutating cloned class distribution mutated original")
		}
	})
	t.Run("score distribution", func(t *testing.T) {
		original := validOrdinalScoreAnswer()
		clone := original.Clone()
		if reflect.ValueOf(clone.Distribution).Pointer() == reflect.ValueOf(original.Distribution).Pointer() {
			t.Fatal("Distribution clone shares map storage")
		}
		clone.Distribution["high"] = 0
		if original.Distribution["high"] != 0.8 {
			t.Fatal("mutating cloned score distribution mutated original")
		}
	})
	t.Run("judge answer", func(t *testing.T) {
		original := validJudgeAnswerClass()
		clone := original.Clone()
		if clone.Class == original.Class {
			t.Fatal("JudgeAnswer.Clone shares class pointer")
		}
		clone.Class.Distribution["bug_report"] = 0
		if original.Class.Distribution["bug_report"] != 0.7 {
			t.Fatal("mutating cloned JudgeAnswer mutated original")
		}
	})
	t.Run("envelope", func(t *testing.T) {
		original := validJudgeAnsweredEnvelope()
		clone := original.Clone()
		if clone.Answer == original.Answer || clone.Answer.Prob == original.Answer.Prob || clone.Answer.Prob.Prob == original.Answer.Prob.Prob {
			t.Fatal("JudgeResultEnvelope.Clone shares nested pointers")
		}
		*clone.Answer.Prob.Prob = 0.01
		if *original.Answer.Prob.Prob != 0.75 {
			t.Fatal("mutating cloned envelope answer mutated original")
		}
		clone.OperationID = "other"
		if original.OperationID != "op-7" {
			t.Fatal("mutating cloned envelope mutated original")
		}
	})
	t.Run("envelope without answer", func(t *testing.T) {
		original := withEnvelopeOutcome(validJudgeAnsweredEnvelope(), protocol.JudgeOutcomeStale)
		clone := original.Clone()
		if clone.Answer != nil || clone.Outcome != protocol.JudgeOutcomeStale {
			t.Fatalf("envelope clone = %#v", clone)
		}
	})
}

func TestJudgeProtocol_Adversarial(t *testing.T) {
	// Probe 1: math_boundaries_and_projection covers NaN/Inf, argmax ties, EvalValue deep copy, and Clone isolation.
	// Probe 2: five_state_exclusivity covers non-answered envelopes rejecting any forged answer.
	// Probe 3: N/A (egress policy is exercised by internal/policy TestConstitutionAndJudgeProtocol_Adversarial).
	// Probe 4: N/A (redaction/truncation is exercised by internal/policy TestConstitutionAndJudgeProtocol_Adversarial).
	// Probe 5: N/A (import boundaries are exercised by internal/policy TestConstitutionAndJudgeProtocol_Adversarial).
	t.Parallel()
	t.Run("math_boundaries_and_projection", func(t *testing.T) {
		t.Parallel()
		prob := protocol.ProbAnswer{Probs: map[string]float64{"a": 0.5, "b": 0.5}}
		if err := prob.Validate(); err != nil {
			t.Fatalf("valid parallel probs rejected: %v", err)
		}
		answer := protocol.JudgeAnswer{Prob: &prob}
		projected, ok := answer.EvalValue().(map[string]float64)
		if !ok {
			t.Fatalf("EvalValue() type = %T", answer.EvalValue())
		}
		projected["a"] = 1
		if answer.Prob.Probs["a"] != 0.5 {
			t.Fatal("projection did not deep-copy parallel probs")
		}
		clone := answer.Clone()
		clone.Prob.Probs["b"] = 1
		if answer.Prob.Probs["b"] != 0.5 {
			t.Fatal("Clone did not deep-copy parallel probs")
		}
	})
	t.Run("five_state_exclusivity", func(t *testing.T) {
		t.Parallel()
		envelope := validJudgeAnsweredEnvelope()
		for _, outcome := range []protocol.JudgeOutcome{protocol.JudgeOutcomeAbstain, protocol.JudgeOutcomeTimeout, protocol.JudgeOutcomeError, protocol.JudgeOutcomeStale} {
			envelope.Outcome = outcome
			if err := envelope.Validate(); err == nil {
				t.Fatalf("outcome %q accepted a forged answer", outcome)
			}
		}
	})
}
