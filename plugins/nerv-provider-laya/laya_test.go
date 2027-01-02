package main

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"go/parser"
	"go/token"
	"io/fs"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unicode/utf8"

	goplugin "github.com/hashicorp/go-plugin"
	"github.com/lonegunmanb/nerv/pkg/plugin"
	"github.com/lonegunmanb/nerv/pkg/plugin/rpc"
	"github.com/lonegunmanb/nerv/pkg/plugin/rpc/proto"
)

const (
	testModel = "laya-mmbert-base-v1"
)

var _ InferenceBackend = (*FakeBackend)(nil)

type recordingBatchBackend struct {
	*FixtureBackend
	batchCalls  int
	singleCalls int
}

func (b *recordingBatchBackend) Infer(ctx context.Context, req InferenceRequest) ([]float64, error) {
	b.singleCalls++
	return b.FixtureBackend.Infer(ctx, req)
}

func (b *recordingBatchBackend) InferBatch(ctx context.Context, reqs []InferenceRequest) ([][]float64, error) {
	b.batchCalls++
	return b.FixtureBackend.InferBatch(ctx, reqs)
}

func pluginModuleDir(t *testing.T) string {
	t.Helper()
	_, file, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("runtime.Caller failed")
	}
	return filepath.Dir(file)
}

func ptrFloat(value float64) *float64 { return &value }

func mustJSON(t *testing.T, value any) []byte {
	t.Helper()
	raw, err := json.Marshal(value)
	if err != nil {
		t.Fatalf("json.Marshal: %v", err)
	}
	return raw
}

func fixtureConfigJSON(t *testing.T, overrides map[string]any) []byte {
	t.Helper()
	cfg := map[string]any{
		"model":   testModel,
		"backend": "fixture",
	}
	for key, value := range overrides {
		cfg[key] = value
	}
	return mustJSON(t, cfg)
}

func newFixtureEvaluator(t *testing.T, overrides map[string]any) *Evaluator {
	t.Helper()
	evaluator, trust, host, err := NewProvider().NewJudgeEvaluator(fixtureConfigJSON(t, overrides), plugin.ProviderDeps{})
	if err != nil {
		t.Fatalf("NewJudgeEvaluator: %v", err)
	}
	if trust != plugin.EndpointLocal {
		t.Fatalf("EndpointTrust = %q, want %q", trust, plugin.EndpointLocal)
	}
	if host != "local:laya" {
		t.Fatalf("endpointHost = %q, want %q", host, "local:laya")
	}
	typed, ok := evaluator.(*Evaluator)
	if !ok {
		t.Fatalf("evaluator type = %T, want *Evaluator", evaluator)
	}
	return typed
}

func baseJudgeRequest(kind plugin.JudgeKind) plugin.JudgeRequest {
	return plugin.JudgeRequest{
		OperationID: "op-laya-test",
		Provider:    "laya",
		JudgeType:   "laya_" + string(kind),
		Kind:        kind,
		Model:       testModel,
		Execution:   plugin.ExecutionPureNetworkIO,
		Timeout:     5 * time.Second,
		Text:        "The shipment is delayed by three days.",
		Criteria:    "Classify the message intent.",
		Causal: plugin.CausalEnvelope{
			ResourceKey:  "issue:42",
			EventID:      "evt-1",
			OperationID:  "op-laya-test",
			PlanRevision: "rev-1",
			AuthzEpoch:   1,
		},
	}
}

func assertValidEnvelope(t *testing.T, env plugin.JudgeResultEnvelope) {
	t.Helper()
	if err := env.Validate(); err != nil {
		t.Fatalf("JudgeResultEnvelope.Validate() = %v (envelope=%+v)", err, env)
	}
	if env.ObservedAt.IsZero() {
		t.Fatal("ObservedAt must not be zero")
	}
	if env.LatencyMS < 0 || env.PromptTokens < 0 || env.CompletionTokens < 0 || env.CostUSD < 0 {
		t.Fatalf("negative telemetry in envelope: %+v", env)
	}
	if env.Answer == nil {
		return
	}
	if env.Answer.Prob != nil {
		if env.Answer.Prob.Prob != nil && (math.IsNaN(*env.Answer.Prob.Prob) || math.IsInf(*env.Answer.Prob.Prob, 0)) {
			t.Fatalf("non-finite binary probability: %v", *env.Answer.Prob.Prob)
		}
		for key, value := range env.Answer.Prob.Probs {
			if math.IsNaN(value) || math.IsInf(value, 0) {
				t.Fatalf("non-finite probability for %q: %v", key, value)
			}
		}
	}
	if env.Answer.Class != nil {
		assertDistributionFinite(t, "class", env.Answer.Class.Distribution)
	}
	if env.Answer.Score != nil {
		assertDistributionFinite(t, "score", env.Answer.Score.Distribution)
		if math.IsNaN(env.Answer.Score.Value) || math.IsInf(env.Answer.Score.Value, 0) {
			t.Fatalf("non-finite score value: %v", env.Answer.Score.Value)
		}
		if math.IsNaN(env.Answer.Score.Confidence) || math.IsInf(env.Answer.Score.Confidence, 0) ||
			env.Answer.Score.Confidence < 0 || env.Answer.Score.Confidence > 1 {
			t.Fatalf("invalid score confidence: %v", env.Answer.Score.Confidence)
		}
	}
}

func assertDistributionFinite(t *testing.T, name string, distribution map[string]float64) {
	t.Helper()
	sum := 0.0
	for label, value := range distribution {
		if math.IsNaN(value) || math.IsInf(value, 0) || value < 0 || value > 1 {
			t.Fatalf("%s probability for %q is invalid: %v", name, label, value)
		}
		sum += value
	}
	if math.Abs(sum-1.0) > 1e-6 {
		t.Fatalf("%s distribution sum = %v, want 1.0", name, sum)
	}
}

func TestLayaProviderSchemasAndConfig(t *testing.T) {
	t.Parallel()
	provider := NewProvider()
	if provider.Name() != "laya" {
		t.Fatalf("Name() = %q, want laya", provider.Name())
	}
	schemas := provider.Schemas()
	if len(schemas) != 3 {
		t.Fatalf("Schemas() returned %d schemas, want 3", len(schemas))
	}
	byType := make(map[string]plugin.BlockSchema, len(schemas))
	for _, schema := range schemas {
		byType[schema.TypeName] = schema
		if schema.Provider != "laya" || schema.Kind != plugin.KindJudge || schema.Execution != plugin.ExecutionPureNetworkIO {
			t.Fatalf("unexpected schema metadata: %+v", schema)
		}
	}
	if byType["laya_noul"].OutputAnswers["answer"] != plugin.AnswerProb ||
		byType["laya_noul"].DynamicAnswerAttr != "questions" ||
		byType["laya_noul"].DynamicAnswerKind != plugin.AnswerProb {
		t.Fatalf("unexpected laya_noul schema: %+v", byType["laya_noul"])
	}
	if byType["laya_choice"].OutputAnswers["answer"] != plugin.AnswerClass {
		t.Fatalf("unexpected laya_choice schema: %+v", byType["laya_choice"])
	}
	if byType["laya_score"].OutputAnswers["answer"] != plugin.AnswerScore {
		t.Fatalf("unexpected laya_score schema: %+v", byType["laya_score"])
	}
	if _, ok := byType["laya_score"].Attributes["options"]; !ok {
		t.Fatal("laya_score schema must expose optional options override")
	}
	if _, err := provider.NewPoller(plugin.CollectorSpec{SignalType: "github_issue"}, plugin.ProviderDeps{}); err == nil {
		t.Fatal("NewPoller must report unsupported")
	}
	if _, err := provider.NewActionHandler("github_comment", nil, plugin.ProviderDeps{}); err == nil {
		t.Fatal("NewActionHandler must report unsupported")
	}
	if err := plugin.NewRegistry().Register(provider); err != nil {
		t.Fatalf("Registry.Register: %v", err)
	}

	for _, model := range []string{"", "latest", "laya-mmbert-base-latest", "laya-*", "laya@latest"} {
		cfg := map[string]any{"model": model, "backend": "fixture"}
		if _, _, _, err := provider.NewJudgeEvaluator(mustJSON(t, cfg), plugin.ProviderDeps{}); err == nil {
			t.Fatalf("model %q should be rejected", model)
		}
	}
	for _, bad := range []map[string]any{
		{"backend": "unsupported"},
		{"max_input_tokens": 1025},
		{"max_option_tokens": 49},
		{"max_options": 17},
		{"max_input_tokens": -1},
		{"on_overflow": "drop"},
		{"temperature": 0},
		{"temperature": -0.5},
		{"default_score_scale": []string{"1", "1"}},
		{"default_score_scale": []string{""}},
	} {
		if _, _, _, err := provider.NewJudgeEvaluator(fixtureConfigJSON(t, bad), plugin.ProviderDeps{}); err == nil {
			t.Fatalf("config %v should be rejected", bad)
		}
	}
	if _, _, _, err := provider.NewJudgeEvaluator([]byte(`{"model":"laya-mmbert-base-v1","backend":"fixture","temperature":0}`), plugin.ProviderDeps{}); err == nil {
		t.Fatal("explicit temperature=0 must be rejected")
	}
	for _, invalidTemperature := range []float64{math.NaN(), math.Inf(1), math.Inf(-1), 0, -1} {
		if _, err := normalizeConfig(Config{Model: testModel, Backend: "fixture", Temperature: ptrFloat(invalidTemperature)}); err == nil {
			t.Fatalf("temperature %v should be rejected", invalidTemperature)
		}
	}

	cfg, err := normalizeConfig(Config{Model: testModel, Backend: "fixture"})
	if err != nil {
		t.Fatalf("normalizeConfig: %v", err)
	}
	if effectiveTemperature(cfg) != 1.0 {
		t.Fatalf("default temperature = %v, want 1.0", effectiveTemperature(cfg))
	}
	if len(cfg.DefaultScoreScale) != 5 || cfg.DefaultScoreScale[0] != "1" || cfg.DefaultScoreScale[4] != "5" {
		t.Fatalf("default score scale = %v", cfg.DefaultScoreScale)
	}

	if ortBackendFactory == nil {
		for _, raw := range [][]byte{
			[]byte(`{"model":"laya-mmbert-base-v1","backend":"onnx"}`),
			[]byte(`{"model":"laya-mmbert-base-v1"}`),
		} {
			_, _, _, err := provider.NewJudgeEvaluator(raw, plugin.ProviderDeps{})
			if !errors.Is(err, ErrONNXBuildTagRequired) {
				t.Fatalf("pure-Go onnx request error = %v, want ErrONNXBuildTagRequired", err)
			}
		}
	}
}

// Adversarial probe map (see .agents/skills/adversarial-testing):
// 1. Sibling/interference: answer math and probability invariants stay isolated.
// 2. Key/quota collisions: token, option, cardinality, and batch guards fail closed.
// 3. Weak oracles: CJK temperature monotonicity and invalid values assert exact bounds.
// 4. Fault/rollback pollution: real cross-process goplugin.NewClient roundtrip surfaces errors.
// 5. In-memory seam bypass: CGO/ONNX build tags and root-module isolation are checked statically.
func TestLayaPlugin_Adversarial(t *testing.T) {
	// Probe 1 (sibling entrypoints/state): probe1_answer_invariants
	// Probe 2 (shared key/quota collisions): probe2_hard_guards
	// Probe 3 (independent oracles/lifecycle): probe3_temperature
	// Probe 4 (fault/rollback and cancellation): probe4_goplugin_roundtrip
	// Probe 5 (zero-bypass production seam): probe5_isolation
	t.Run("probe1_answer_invariants", testProbeAnswerInvariants)
	t.Run("probe2_hard_guards", testProbeHardGuards)
	t.Run("probe3_temperature", testProbeTemperature)
	t.Run("probe4_goplugin_roundtrip", testProbeGoPluginRoundTrip)
	t.Run("probe5_isolation", testProbeIsolation)
}

func testProbeAnswerInvariants(t *testing.T) {
	evaluator := newFixtureEvaluator(t, nil)
	t.Cleanup(func() { _ = evaluator.Close() })

	t.Run("noul_single", func(t *testing.T) {
		req := baseJudgeRequest(plugin.JudgeKindNoul)
		env, err := evaluator.Evaluate(context.Background(), req)
		if err != nil {
			t.Fatalf("Evaluate: %v", err)
		}
		assertValidEnvelope(t, env)
		if env.Outcome != plugin.JudgeOutcomeAnswered {
			t.Fatalf("Outcome = %q, want answered", env.Outcome)
		}
		if env.Answer == nil || env.Answer.Prob == nil {
			t.Fatal("noul answer must carry ProbAnswer")
		}
		if env.Answer.Prob.Prob == nil || len(env.Answer.Prob.Probs) != 0 {
			t.Fatalf("single noul must set only Prob: %+v", env.Answer.Prob)
		}
		if *env.Answer.Prob.Prob < 0 || *env.Answer.Prob.Prob > 1 {
			t.Fatalf("probability out of range: %v", *env.Answer.Prob.Prob)
		}
		if env.PromptTokens <= 0 {
			t.Fatalf("PromptTokens = %d, want > 0", env.PromptTokens)
		}
	})

	t.Run("noul_parallel", func(t *testing.T) {
		req := baseJudgeRequest(plugin.JudgeKindNoul)
		req.Questions = map[string]string{
			"mentions_delay":   "Does the message report a delay?",
			"mentions_reissue": "Does the message report a reshipment?",
			"mentions_apology": "Does the message apologize?",
		}
		env, err := evaluator.Evaluate(context.Background(), req)
		if err != nil {
			t.Fatalf("Evaluate: %v", err)
		}
		assertValidEnvelope(t, env)
		if env.Answer == nil || env.Answer.Prob == nil {
			t.Fatal("parallel noul answer must carry ProbAnswer")
		}
		if env.Answer.Prob.Prob != nil {
			t.Fatalf("parallel noul must not set Prob: %+v", env.Answer.Prob)
		}
		if len(env.Answer.Prob.Probs) != len(req.Questions) {
			t.Fatalf("Probs has %d keys, want %d", len(env.Answer.Prob.Probs), len(req.Questions))
		}
		second, err := evaluator.Evaluate(context.Background(), req)
		if err != nil {
			t.Fatalf("second Evaluate: %v", err)
		}
		for key, value := range env.Answer.Prob.Probs {
			if value < 0 || value > 1 {
				t.Fatalf("probability for %q out of range: %v", key, value)
			}
			if second.Answer.Prob.Probs[key] != value {
				t.Fatalf("fixture backend is not deterministic for %q: %v != %v", key, value, second.Answer.Prob.Probs[key])
			}
		}
	})

	t.Run("choice", func(t *testing.T) {
		req := baseJudgeRequest(plugin.JudgeKindChoice)
		req.Options = []string{"bug_report", "question", "feature_request"}
		env, err := evaluator.Evaluate(context.Background(), req)
		if err != nil {
			t.Fatalf("Evaluate: %v", err)
		}
		assertValidEnvelope(t, env)
		if env.Answer == nil || env.Answer.Class == nil {
			t.Fatal("choice answer must carry ClassAnswer")
		}
		class := env.Answer.Class
		if len(class.Distribution) != len(req.Options) {
			t.Fatalf("distribution has %d labels, want %d", len(class.Distribution), len(req.Options))
		}
		sum := 0.0
		for _, option := range req.Options {
			probability, ok := class.Distribution[option]
			if !ok {
				t.Fatalf("distribution missing option %q", option)
			}
			sum += probability
		}
		if math.Abs(sum-1.0) > 1e-9 {
			t.Fatalf("choice distribution sum = %v, want 1.0", sum)
		}
		if _, ok := class.Distribution[class.TopLabel]; !ok {
			t.Fatalf("TopLabel %q missing from distribution", class.TopLabel)
		}
		if err := class.Validate(); err != nil {
			t.Fatalf("ClassAnswer.Validate: %v", err)
		}
		second, err := evaluator.Evaluate(context.Background(), req)
		if err != nil {
			t.Fatalf("second Evaluate: %v", err)
		}
		if second.Answer.Class.TopLabel != class.TopLabel {
			t.Fatalf("non-deterministic TopLabel: %q != %q", class.TopLabel, second.Answer.Class.TopLabel)
		}
	})

	t.Run("choice_tie_break", func(t *testing.T) {
		tied, err := CalibrateChoice([]string{"zeta", "alpha", "mu"}, []float64{1, 1, 1}, 1.0)
		if err != nil {
			t.Fatalf("CalibrateChoice: %v", err)
		}
		if tied.TopLabel != "alpha" {
			t.Fatalf("TopLabel = %q, want lexicographically smallest alpha", tied.TopLabel)
		}
		if err := tied.Validate(); err != nil {
			t.Fatalf("ClassAnswer.Validate: %v", err)
		}
		reordered, err := CalibrateChoice([]string{"alpha", "zeta", "mu"}, []float64{1, 1, 1}, 1.0)
		if err != nil {
			t.Fatalf("CalibrateChoice reordered: %v", err)
		}
		if reordered.TopLabel != "alpha" {
			t.Fatalf("reordered TopLabel = %q, want alpha", reordered.TopLabel)
		}
	})

	t.Run("score_override_scale", func(t *testing.T) {
		req := baseJudgeRequest(plugin.JudgeKindScore)
		req.Options = []string{"low", "medium", "high"}
		env, err := evaluator.Evaluate(context.Background(), req)
		if err != nil {
			t.Fatalf("Evaluate: %v", err)
		}
		assertValidEnvelope(t, env)
		if env.Answer == nil || env.Answer.Score == nil {
			t.Fatal("score answer must carry ScoreAnswer")
		}
		score := env.Answer.Score
		if score.Kind != plugin.ScoreKindOrdinal {
			t.Fatalf("score kind = %q, want ordinal", score.Kind)
		}
		if len(score.Distribution) != 3 {
			t.Fatalf("score distribution has %d labels, want 3", len(score.Distribution))
		}
		for _, label := range req.Options {
			if _, ok := score.Distribution[label]; !ok {
				t.Fatalf("score distribution missing %q", label)
			}
		}
		if score.Value < 1 || score.Value > 3 {
			t.Fatalf("ordinal fallback score Value = %v, want within [1,3]", score.Value)
		}
		maxProbability := 0.0
		for _, probability := range score.Distribution {
			if probability > maxProbability {
				maxProbability = probability
			}
		}
		if math.Abs(score.Confidence-maxProbability) > 1e-12 {
			t.Fatalf("Confidence = %v, want max(probs) = %v", score.Confidence, maxProbability)
		}
		if err := score.Validate(); err != nil {
			t.Fatalf("ScoreAnswer.Validate: %v", err)
		}
	})

	t.Run("score_default_scale", func(t *testing.T) {
		req := baseJudgeRequest(plugin.JudgeKindScore)
		env, err := evaluator.Evaluate(context.Background(), req)
		if err != nil {
			t.Fatalf("Evaluate: %v", err)
		}
		assertValidEnvelope(t, env)
		score := env.Answer.Score
		if score == nil {
			t.Fatal("score answer missing")
		}
		for _, label := range defaultScoreScale {
			if _, ok := score.Distribution[label]; !ok {
				t.Fatalf("default score distribution missing %q", label)
			}
		}
		if score.Value < 1 || score.Value > 5 {
			t.Fatalf("numeric score Value = %v, want within [1,5]", score.Value)
		}
		if score.Confidence < 0 || score.Confidence > 1 {
			t.Fatalf("Confidence = %v, want within [0,1]", score.Confidence)
		}
		if err := score.Validate(); err != nil {
			t.Fatalf("ScoreAnswer.Validate: %v", err)
		}
	})

	t.Run("score_expected_value_math", func(t *testing.T) {
		score, err := CalibrateScore([]string{"1", "2", "3", "4", "5"}, []float64{0, 0, 0, 0, 100}, 1.0)
		if err != nil {
			t.Fatalf("CalibrateScore numeric: %v", err)
		}
		if math.Abs(score.Value-5.0) > 1e-6 {
			t.Fatalf("numeric score Value = %v, want 5.0", score.Value)
		}
		if math.Abs(score.Confidence-1.0) > 1e-6 {
			t.Fatalf("numeric score Confidence = %v, want 1.0", score.Confidence)
		}
		ordinal, err := CalibrateScore([]string{"low", "medium", "high"}, []float64{0, 0, 100}, 1.0)
		if err != nil {
			t.Fatalf("CalibrateScore ordinal: %v", err)
		}
		if math.Abs(ordinal.Value-3.0) > 1e-6 {
			t.Fatalf("ordinal fallback Value = %v, want 3.0", ordinal.Value)
		}
		if err := score.Validate(); err != nil {
			t.Fatalf("numeric ScoreAnswer.Validate: %v", err)
		}
		if err := ordinal.Validate(); err != nil {
			t.Fatalf("ordinal ScoreAnswer.Validate: %v", err)
		}
	})
}

func testProbeHardGuards(t *testing.T) {
	t.Run("overflow_512_truncate", func(t *testing.T) {
		cfg, err := normalizeConfig(Config{Model: testModel, Backend: "fixture"})
		if err != nil {
			t.Fatalf("normalizeConfig: %v", err)
		}
		text := strings.Repeat("中", 600)
		prepared, err := PrepareSequence(text, nil, cfg, nil)
		if err != nil {
			t.Fatalf("PrepareSequence: %v", err)
		}
		if !prepared.Truncated {
			t.Fatal("Truncated = false, want true")
		}
		if prepared.PromptTokens > 512 {
			t.Fatalf("PromptTokens = %d, want <= 512", prepared.PromptTokens)
		}
		if !utf8.ValidString(prepared.Text) {
			t.Fatal("truncated text is not valid UTF-8")
		}
		if utf8.RuneCountInString(prepared.Text) > 512 {
			t.Fatalf("truncated rune count = %d, want <= 512", utf8.RuneCountInString(prepared.Text))
		}
		if prepared.Text == "" {
			t.Fatal("truncated text must not be empty")
		}
		evaluator := newFixtureEvaluator(t, nil)
		req := baseJudgeRequest(plugin.JudgeKindNoul)
		req.Text = text
		env, err := evaluator.Evaluate(context.Background(), req)
		if err != nil {
			t.Fatalf("Evaluate: %v", err)
		}
		assertValidEnvelope(t, env)
		if env.Outcome != plugin.JudgeOutcomeAnswered {
			t.Fatalf("Outcome = %q, want answered", env.Outcome)
		}
		if env.PromptTokens > 512 {
			t.Fatalf("envelope PromptTokens = %d, want <= 512", env.PromptTokens)
		}
	})

	t.Run("overflow_1024_truncate", func(t *testing.T) {
		cfg, err := normalizeConfig(Config{Model: testModel, Backend: "fixture", MaxInputTokens: 1024})
		if err != nil {
			t.Fatalf("normalizeConfig: %v", err)
		}
		text := strings.Repeat("日", 1500)
		prepared, err := PrepareSequence(text, nil, cfg, nil)
		if err != nil {
			t.Fatalf("PrepareSequence: %v", err)
		}
		if !prepared.Truncated || prepared.PromptTokens > 1024 {
			t.Fatalf("prepared = %+v, want truncated with PromptTokens <= 1024", prepared)
		}
		if !utf8.ValidString(prepared.Text) || utf8.RuneCountInString(prepared.Text) > 1024 {
			t.Fatalf("truncated text is invalid or too long: runes=%d valid=%v", utf8.RuneCountInString(prepared.Text), utf8.ValidString(prepared.Text))
		}
		evaluator := newFixtureEvaluator(t, map[string]any{"max_input_tokens": 1024})
		req := baseJudgeRequest(plugin.JudgeKindChoice)
		req.Text = text
		req.Options = []string{"delay", "reissue"}
		env, err := evaluator.Evaluate(context.Background(), req)
		if err != nil {
			t.Fatalf("Evaluate: %v", err)
		}
		assertValidEnvelope(t, env)
		if env.Outcome != plugin.JudgeOutcomeAnswered || env.PromptTokens > 1024 {
			t.Fatalf("envelope = %+v, want answered with PromptTokens <= 1024", env)
		}
	})

	t.Run("overflow_reject", func(t *testing.T) {
		for _, tc := range []struct {
			name string
			cfg  map[string]any
			text string
			max  int
		}{
			{name: "512", cfg: map[string]any{"on_overflow": "reject"}, text: strings.Repeat("中", 600), max: 512},
			{name: "1024", cfg: map[string]any{"on_overflow": "reject", "max_input_tokens": 1024}, text: strings.Repeat("日", 1500), max: 1024},
		} {
			t.Run(tc.name, func(t *testing.T) {
				cfg, err := normalizeConfig(Config{
					Model:          testModel,
					Backend:        "fixture",
					OnOverflow:     "reject",
					MaxInputTokens: tc.max,
				})
				if err != nil {
					t.Fatalf("normalizeConfig: %v", err)
				}
				if _, err := PrepareSequence(tc.text, nil, cfg, nil); err == nil {
					t.Fatal("PrepareSequence must reject overflow")
				}
				evaluator := newFixtureEvaluator(t, tc.cfg)
				req := baseJudgeRequest(plugin.JudgeKindNoul)
				req.Text = tc.text
				env, err := evaluator.Evaluate(context.Background(), req)
				if err != nil {
					t.Fatalf("Evaluate returned transport error: %v", err)
				}
				assertValidEnvelope(t, env)
				if env.Outcome != plugin.JudgeOutcomeError {
					t.Fatalf("Outcome = %q, want error", env.Outcome)
				}
				if env.Answer != nil {
					t.Fatal("error envelope must not carry an answer")
				}
			})
		}
	})

	t.Run("option_tokens_48", func(t *testing.T) {
		cfg, err := normalizeConfig(Config{Model: testModel, Backend: "fixture"})
		if err != nil {
			t.Fatalf("normalizeConfig: %v", err)
		}
		okOption := strings.Repeat("字", 48)
		if _, err := PrepareSequence("text", []string{"a", okOption}, cfg, nil); err != nil {
			t.Fatalf("48-token option should pass: %v", err)
		}
		tooLong := strings.Repeat("字", 49)
		if _, err := PrepareSequence("text", []string{"a", tooLong}, cfg, nil); err == nil {
			t.Fatal("49-token option must be rejected")
		}
		evaluator := newFixtureEvaluator(t, nil)
		req := baseJudgeRequest(plugin.JudgeKindChoice)
		req.Options = []string{"a", tooLong}
		env, err := evaluator.Evaluate(context.Background(), req)
		if err != nil {
			t.Fatalf("Evaluate returned transport error: %v", err)
		}
		assertValidEnvelope(t, env)
		if env.Outcome != plugin.JudgeOutcomeError || !strings.Contains(env.ErrorMessage, "max_option_tokens") {
			t.Fatalf("envelope = %+v, want max_option_tokens error", env)
		}
	})

	t.Run("option_cardinality", func(t *testing.T) {
		cfg, err := normalizeConfig(Config{Model: testModel, Backend: "fixture"})
		if err != nil {
			t.Fatalf("normalizeConfig: %v", err)
		}
		nine := make([]string, 9)
		for i := range nine {
			nine[i] = fmt.Sprintf("opt-%d", i)
		}
		if _, err := PrepareSequence("text", nine, cfg, nil); err == nil {
			t.Fatal("9 options must exceed default max_options=8")
		}
		evaluator := newFixtureEvaluator(t, nil)
		req := baseJudgeRequest(plugin.JudgeKindChoice)
		req.Options = nine
		env, err := evaluator.Evaluate(context.Background(), req)
		if err != nil {
			t.Fatalf("Evaluate returned transport error: %v", err)
		}
		assertValidEnvelope(t, env)
		if env.Outcome != plugin.JudgeOutcomeError {
			t.Fatalf("Outcome = %q, want error", env.Outcome)
		}
		if !strings.Contains(env.ErrorMessage, "coarse") || !strings.Contains(env.ErrorMessage, "fine") {
			t.Fatalf("cardinality error must suggest coarse-then-fine split: %q", env.ErrorMessage)
		}

		cfg16, err := normalizeConfig(Config{Model: testModel, Backend: "fixture", MaxOptions: 16})
		if err != nil {
			t.Fatalf("normalizeConfig max_options=16: %v", err)
		}
		sixteen := make([]string, 16)
		for i := range sixteen {
			sixteen[i] = fmt.Sprintf("opt-%d", i)
		}
		if _, err := PrepareSequence("text", sixteen, cfg16, nil); err != nil {
			t.Fatalf("16 options should pass with max_options=16: %v", err)
		}
		seventeen := append(sixteen, "opt-16")
		if _, err := PrepareSequence("text", seventeen, cfg16, nil); err == nil {
			t.Fatal("17 options must exceed max_options=16")
		}
	})

	t.Run("batch_questions_32", func(t *testing.T) {
		evaluator := newFixtureEvaluator(t, nil)
		req := baseJudgeRequest(plugin.JudgeKindNoul)
		req.Questions = make(map[string]string, 33)
		for i := 0; i < 33; i++ {
			req.Questions[fmt.Sprintf("q%02d", i)] = fmt.Sprintf("Question number %d?", i)
		}
		env, err := evaluator.Evaluate(context.Background(), req)
		if err != nil {
			t.Fatalf("Evaluate returned transport error: %v", err)
		}
		assertValidEnvelope(t, env)
		if env.Outcome != plugin.JudgeOutcomeError || !strings.Contains(env.ErrorMessage, "32") {
			t.Fatalf("33 questions should be rejected with batch error: %+v", env)
		}
		req.Questions = make(map[string]string, 32)
		for i := 0; i < 32; i++ {
			req.Questions[fmt.Sprintf("q%02d", i)] = fmt.Sprintf("Question number %d?", i)
		}
		env, err = evaluator.Evaluate(context.Background(), req)
		if err != nil {
			t.Fatalf("Evaluate 32 questions: %v", err)
		}
		assertValidEnvelope(t, env)
		if env.Outcome != plugin.JudgeOutcomeAnswered || len(env.Answer.Prob.Probs) != 32 {
			t.Fatalf("32 questions should be answered: %+v", env)
		}

		cfg, err := normalizeConfig(Config{Model: testModel, Backend: "fixture"})
		if err != nil {
			t.Fatalf("normalizeConfig: %v", err)
		}
		spy := &recordingBatchBackend{FixtureBackend: NewFakeBackend()}
		batchedEvaluator := &Evaluator{cfg: cfg, backend: spy, now: time.Now, counter: runeTokenCounter}
		env, err = batchedEvaluator.Evaluate(context.Background(), req)
		if err != nil {
			t.Fatalf("Evaluate batched 32 questions: %v", err)
		}
		assertValidEnvelope(t, env)
		if spy.batchCalls != 1 || spy.singleCalls != 0 {
			t.Fatalf("batch calls = %d, single calls = %d; want one batched forward pass", spy.batchCalls, spy.singleCalls)
		}
	})
}

func testProbeTemperature(t *testing.T) {
	t.Run("choice_and_binary_monotonic", func(t *testing.T) {
		labels := []string{"alpha", "beta"}
		logits := []float64{2.0, 0.0}
		var previous float64 = 2.0
		for _, temperature := range []float64{0.5, 1.0, 2.0} {
			answer, err := CalibrateChoice(labels, logits, temperature)
			if err != nil {
				t.Fatalf("CalibrateChoice(T=%v): %v", temperature, err)
			}
			probability := answer.Distribution[answer.TopLabel]
			if probability >= previous {
				t.Fatalf("P(T=%v) = %v must be strictly less than previous %v", temperature, probability, previous)
			}
			previous = probability
			if err := answer.Validate(); err != nil {
				t.Fatalf("ClassAnswer.Validate(T=%v): %v", temperature, err)
			}
		}
		prevBinary := 2.0
		for _, temperature := range []float64{0.5, 1.0, 2.0} {
			probability, err := CalibrateBinary(2.0, 0.0, temperature)
			if err != nil {
				t.Fatalf("CalibrateBinary(T=%v): %v", temperature, err)
			}
			if probability >= prevBinary {
				t.Fatalf("binary P(T=%v) = %v must be strictly less than previous %v", temperature, probability, prevBinary)
			}
			prevBinary = probability
		}
		prevConfidence := 2.0
		for _, temperature := range []float64{0.5, 1.0, 2.0} {
			score, err := CalibrateScore([]string{"1", "2", "3"}, []float64{2, 0, 0}, temperature)
			if err != nil {
				t.Fatalf("CalibrateScore(T=%v): %v", temperature, err)
			}
			if score.Confidence >= prevConfidence {
				t.Fatalf("score confidence(T=%v) = %v must be strictly less than previous %v", temperature, score.Confidence, prevConfidence)
			}
			prevConfidence = score.Confidence
			if err := score.Validate(); err != nil {
				t.Fatalf("ScoreAnswer.Validate(T=%v): %v", temperature, err)
			}
		}
	})

	t.Run("default_nil_matches_one", func(t *testing.T) {
		defaultEvaluator := newFixtureEvaluator(t, nil)
		explicitEvaluator := newFixtureEvaluator(t, map[string]any{"temperature": 1.0})
		req := baseJudgeRequest(plugin.JudgeKindChoice)
		req.Options = []string{"a", "b", "c"}
		defaultEnv, err := defaultEvaluator.Evaluate(context.Background(), req)
		if err != nil {
			t.Fatalf("default Evaluate: %v", err)
		}
		explicitEnv, err := explicitEvaluator.Evaluate(context.Background(), req)
		if err != nil {
			t.Fatalf("explicit Evaluate: %v", err)
		}
		if defaultEnv.Answer.Class.TopLabel != explicitEnv.Answer.Class.TopLabel {
			t.Fatalf("default and explicit T=1.0 TopLabel differ: %q != %q",
				defaultEnv.Answer.Class.TopLabel, explicitEnv.Answer.Class.TopLabel)
		}
		for label, probability := range defaultEnv.Answer.Class.Distribution {
			if math.Abs(probability-explicitEnv.Answer.Class.Distribution[label]) > 1e-12 {
				t.Fatalf("default and explicit T=1.0 probability for %q differ: %v != %v",
					label, probability, explicitEnv.Answer.Class.Distribution[label])
			}
		}
	})

	t.Run("invalid_temperatures_rejected", func(t *testing.T) {
		for _, raw := range []string{
			`{"model":"laya-mmbert-base-v1","backend":"fixture","temperature":0}`,
			`{"model":"laya-mmbert-base-v1","backend":"fixture","temperature":-0.1}`,
		} {
			if _, _, _, err := NewProvider().NewJudgeEvaluator([]byte(raw), plugin.ProviderDeps{}); err == nil {
				t.Fatalf("config %s must be rejected", raw)
			}
		}
		if _, err := CalibrateBinary(1, 0, 0); err == nil {
			t.Fatal("CalibrateBinary must reject T=0")
		}
		if _, err := CalibrateChoice([]string{"a", "b"}, []float64{1, 0}, -1); err == nil {
			t.Fatal("CalibrateChoice must reject negative T")
		}
		if _, err := CalibrateScore([]string{"1", "2"}, []float64{1, 0}, math.NaN()); err == nil {
			t.Fatal("CalibrateScore must reject NaN T")
		}
		if _, err := CalibrateBinary(1, 0, math.Inf(1)); err == nil {
			t.Fatal("CalibrateBinary must reject Inf T")
		}
	})

	t.Run("non_finite_logits_rejected", func(t *testing.T) {
		if _, err := CalibrateBinary(math.NaN(), 0, 1); err == nil {
			t.Fatal("CalibrateBinary must reject NaN logit")
		}
		if _, err := CalibrateChoice([]string{"a", "b"}, []float64{1, math.Inf(1)}, 1); err == nil {
			t.Fatal("CalibrateChoice must reject Inf logit")
		}
		if _, err := CalibrateScore([]string{"1", "2"}, []float64{math.NaN(), 0}, 1); err == nil {
			t.Fatal("CalibrateScore must reject NaN logit")
		}
	})

	t.Run("cjk_text_temperature", func(t *testing.T) {
		labels := []string{"延迟", "重发", "咨询"}
		logits := []float64{3.0, 1.0, 0.0}
		var previous float64 = 2.0
		for _, temperature := range []float64{0.5, 1.0, 2.0} {
			answer, err := CalibrateChoice(labels, logits, temperature)
			if err != nil {
				t.Fatalf("CalibrateChoice: %v", err)
			}
			if !utf8.ValidString(answer.TopLabel) {
				t.Fatalf("invalid UTF-8 TopLabel %q", answer.TopLabel)
			}
			probability := answer.Distribution[answer.TopLabel]
			if probability >= previous {
				t.Fatalf("CJK probability(T=%v) = %v must be < %v", temperature, probability, previous)
			}
			previous = probability
		}
	})
}

func testProbeGoPluginRoundTrip(t *testing.T) {
	moduleDir := pluginModuleDir(t)
	binaryName := "nerv-provider-laya"
	if runtime.GOOS == "windows" {
		binaryName += ".exe"
	}
	binaryPath := filepath.Join(t.TempDir(), binaryName)
	build := exec.Command("go", "build", "-o", binaryPath, ".")
	build.Dir = moduleDir
	build.Env = os.Environ()
	if output, err := build.CombinedOutput(); err != nil {
		t.Fatalf("go build plugin binary: %v\n%s", err, output)
	}

	client := goplugin.NewClient(&goplugin.ClientConfig{
		HandshakeConfig:  rpc.HandshakeConfig,
		Plugins:          rpc.PluginMap,
		Cmd:              exec.Command(binaryPath),
		AllowedProtocols: []goplugin.Protocol{goplugin.ProtocolGRPC},
	})
	t.Cleanup(client.Kill)
	rpcClient, err := client.Client()
	if err != nil {
		t.Fatalf("go-plugin Client(): %v", err)
	}
	raw, err := rpcClient.Dispense("provider")
	if err != nil {
		t.Fatalf("Dispense(provider): %v", err)
	}
	provider, ok := raw.(plugin.Provider)
	if !ok {
		t.Fatalf("dispensed plugin %T does not implement plugin.Provider", raw)
	}
	judgeProvider, ok := raw.(plugin.JudgeProvider)
	if !ok {
		t.Fatalf("dispensed plugin %T does not implement plugin.JudgeProvider", raw)
	}
	if provider.Name() != "laya" {
		t.Fatalf("remote provider Name() = %q, want laya", provider.Name())
	}
	if len(provider.Schemas()) != 3 {
		t.Fatalf("remote provider returned %d schemas, want 3", len(provider.Schemas()))
	}

	cfgJSON := fixtureConfigJSON(t, nil)
	evaluator, trust, host, err := judgeProvider.NewJudgeEvaluator(cfgJSON, plugin.ProviderDeps{})
	if err != nil {
		t.Fatalf("remote NewJudgeEvaluator: %v", err)
	}
	if trust != plugin.EndpointLocal {
		t.Fatalf("remote EndpointTrust = %q, want %q", trust, plugin.EndpointLocal)
	}
	if host != "local:laya" {
		t.Fatalf("remote endpointHost = %q, want local:laya", host)
	}
	if evaluator.Kind() != "laya" {
		t.Fatalf("remote evaluator Kind() = %q, want laya", evaluator.Kind())
	}

	noulReq := baseJudgeRequest(plugin.JudgeKindNoul)
	noulReq.Questions = map[string]string{
		"delay":   "Does the message report a delay?",
		"reissue": "Does the message report a reshipment?",
	}
	noulEnv, err := evaluator.Evaluate(context.Background(), noulReq)
	if err != nil {
		t.Fatalf("remote Evaluate noul: %v", err)
	}
	assertValidEnvelope(t, noulEnv)
	if noulEnv.Outcome != plugin.JudgeOutcomeAnswered || noulEnv.Answer.Prob == nil || len(noulEnv.Answer.Prob.Probs) != 2 {
		t.Fatalf("remote noul envelope = %+v", noulEnv)
	}

	choiceReq := baseJudgeRequest(plugin.JudgeKindChoice)
	choiceReq.Options = []string{"delay", "reissue", "question"}
	choiceEnv, err := evaluator.Evaluate(context.Background(), choiceReq)
	if err != nil {
		t.Fatalf("remote Evaluate choice: %v", err)
	}
	assertValidEnvelope(t, choiceEnv)
	if choiceEnv.Outcome != plugin.JudgeOutcomeAnswered || choiceEnv.Answer.Class == nil {
		t.Fatalf("remote choice envelope = %+v", choiceEnv)
	}

	scoreReq := baseJudgeRequest(plugin.JudgeKindScore)
	scoreEnv, err := evaluator.Evaluate(context.Background(), scoreReq)
	if err != nil {
		t.Fatalf("remote Evaluate score: %v", err)
	}
	assertValidEnvelope(t, scoreEnv)
	if scoreEnv.Outcome != plugin.JudgeOutcomeAnswered || scoreEnv.Answer.Score == nil {
		t.Fatalf("remote score envelope = %+v", scoreEnv)
	}

	guardReq := baseJudgeRequest(plugin.JudgeKindNoul)
	guardReq.Questions = make(map[string]string, 33)
	for i := 0; i < 33; i++ {
		guardReq.Questions[fmt.Sprintf("q%02d", i)] = fmt.Sprintf("Question %d?", i)
	}
	guardEnv, err := evaluator.Evaluate(context.Background(), guardReq)
	if err != nil {
		t.Fatalf("remote guard Evaluate returned transport error: %v", err)
	}
	assertValidEnvelope(t, guardEnv)
	if guardEnv.Outcome != plugin.JudgeOutcomeError {
		t.Fatalf("remote guard Outcome = %q, want error", guardEnv.Outcome)
	}
}

func testProbeIsolation(t *testing.T) {
	moduleDir := pluginModuleDir(t)
	repoRoot := filepath.Clean(filepath.Join(moduleDir, "..", ".."))

	entries, err := os.ReadDir(moduleDir)
	if err != nil {
		t.Fatalf("ReadDir plugin module: %v", err)
	}
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".go") {
			continue
		}
		filePath := filepath.Join(moduleDir, entry.Name())
		parsed, err := parser.ParseFile(token.NewFileSet(), filePath, nil, parser.ImportsOnly)
		if err != nil {
			t.Fatalf("parse %s: %v", entry.Name(), err)
		}
		for _, spec := range parsed.Imports {
			importPath, err := strconv.Unquote(spec.Path.Value)
			if err != nil {
				t.Fatalf("unquote import in %s: %v", entry.Name(), err)
			}
			if strings.HasPrefix(importPath, "github.com/lonegunmanb/nerv/internal/") {
				t.Fatalf("%s must not import internal package %q", entry.Name(), importPath)
			}
			if importPath == "C" {
				t.Fatalf("%s must not import C directly", entry.Name())
			}
		}
	}

	ortSource, err := os.ReadFile(filepath.Join(moduleDir, "backend_ort.go"))
	if err != nil {
		t.Fatalf("read backend_ort.go: %v", err)
	}
	if !strings.HasPrefix(string(ortSource), "//go:build cgo && onnx") {
		t.Fatal("backend_ort.go must be guarded by //go:build cgo && onnx")
	}

	moduleGoMod, err := os.ReadFile(filepath.Join(moduleDir, "go.mod"))
	if err != nil {
		t.Fatalf("read plugin go.mod: %v", err)
	}
	moduleGoModText := string(moduleGoMod)
	if !strings.Contains(moduleGoModText, "replace github.com/lonegunmanb/nerv => ../..") {
		t.Fatal("plugin go.mod must replace github.com/lonegunmanb/nerv => ../..")
	}
	if !strings.Contains(moduleGoModText, "github.com/yalue/onnxruntime_go") {
		t.Fatal("plugin go.mod must reference onnxruntime_go")
	}

	rootGoMod, err := os.ReadFile(filepath.Join(repoRoot, "go.mod"))
	if err != nil {
		t.Fatalf("read root go.mod: %v", err)
	}
	if strings.Contains(string(rootGoMod), "onnxruntime_go") {
		t.Fatal("root go.mod must not reference onnxruntime_go")
	}

	for _, dir := range []string{"cmd", "internal", "pkg", "providers"} {
		root := filepath.Join(repoRoot, dir)
		err := filepath.WalkDir(root, func(path string, d fs.DirEntry, walkErr error) error {
			if walkErr != nil {
				return walkErr
			}
			if d.IsDir() || !strings.HasSuffix(path, ".go") {
				return nil
			}
			parsed, parseErr := parser.ParseFile(token.NewFileSet(), path, nil, parser.ImportsOnly)
			if parseErr != nil {
				return fmt.Errorf("parse %s: %w", path, parseErr)
			}
			for _, spec := range parsed.Imports {
				importPath, unquoteErr := strconv.Unquote(spec.Path.Value)
				if unquoteErr != nil {
					return fmt.Errorf("unquote import in %s: %w", path, unquoteErr)
				}
				if importPath == "C" {
					return fmt.Errorf("%s imports C, violating CGO_ENABLED=0", path)
				}
				if strings.Contains(importPath, "onnxruntime_go") {
					return fmt.Errorf("%s imports onnxruntime_go outside plugin module", path)
				}
			}
			return nil
		})
		if err != nil {
			t.Fatalf("isolation walk %s: %v", dir, err)
		}
	}
}

func TestLayaContextDeadlineAndInvalidRequests(t *testing.T) {
	t.Parallel()
	evaluator := newFixtureEvaluator(t, nil)
	t.Cleanup(func() { _ = evaluator.Close() })

	req := baseJudgeRequest(plugin.JudgeKindNoul)
	expired, cancel := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
	defer cancel()
	env, err := evaluator.Evaluate(expired, req)
	if err != nil {
		t.Fatalf("expired Evaluate returned transport error: %v", err)
	}
	assertValidEnvelope(t, env)
	if env.Outcome != plugin.JudgeOutcomeTimeout {
		t.Fatalf("expired Outcome = %q, want timeout", env.Outcome)
	}

	floating := req
	floating.Model = "laya-mmbert-base-latest"
	env, err = evaluator.Evaluate(context.Background(), floating)
	if err != nil {
		t.Fatalf("floating model returned transport error: %v", err)
	}
	assertValidEnvelope(t, env)
	if env.Outcome != plugin.JudgeOutcomeError || !strings.Contains(env.ErrorMessage, "[NERV001]") {
		t.Fatalf("floating model envelope = %+v", env)
	}

	invalid := req
	invalid.OperationID = ""
	if _, err := evaluator.Evaluate(context.Background(), invalid); err == nil {
		t.Fatal("invalid request must return a validation error")
	}
}

func TestPrepareSequenceUTF8AndOptions(t *testing.T) {
	t.Parallel()
	cfg, err := normalizeConfig(Config{Model: testModel, Backend: "fixture"})
	if err != nil {
		t.Fatalf("normalizeConfig: %v", err)
	}
	text := "前缀" + strings.Repeat("🚀", 600)
	prepared, err := PrepareSequence(text, []string{"a", "b"}, cfg, nil)
	if err != nil {
		t.Fatalf("PrepareSequence: %v", err)
	}
	if !prepared.Truncated {
		t.Fatal("Truncated = false, want true")
	}
	if !utf8.ValidString(prepared.Text) {
		t.Fatal("truncated text is not valid UTF-8")
	}
	if prepared.PromptTokens > cfg.MaxInputTokens {
		t.Fatalf("PromptTokens = %d, want <= %d", prepared.PromptTokens, cfg.MaxInputTokens)
	}
	if len(prepared.Options) != 2 || prepared.Options[0] != "a" || prepared.Options[1] != "b" {
		t.Fatalf("options = %v, want [a b]", prepared.Options)
	}

	exact := strings.Repeat("a", 512-framingTokenOverhead)
	prepared, err = PrepareSequence(exact, nil, cfg, nil)
	if err != nil {
		t.Fatalf("PrepareSequence exact 512: %v", err)
	}
	if prepared.Truncated || prepared.PromptTokens != 512 {
		t.Fatalf("exact 512 prepared = %+v, want not truncated with 512 tokens", prepared)
	}

	customCounter := func(value string) int { return len(strings.Fields(value)) }
	prepared, err = PrepareSequence("one two three four", []string{"alpha beta"}, Config{MaxInputTokens: 8, MaxOptions: 2, MaxOptionTokens: 2, OnOverflow: "truncate"}, customCounter)
	if err != nil {
		t.Fatalf("PrepareSequence custom counter: %v", err)
	}
	if !prepared.Truncated || prepared.PromptTokens > 8 {
		t.Fatalf("custom counter prepared = %+v", prepared)
	}
}

func TestLayaDeterministicArgmaxOrderIndependence(t *testing.T) {
	t.Parallel()
	labels := []string{"b", "a", "c"}
	answer, err := CalibrateChoice(labels, []float64{1, 1, 1}, 1.0)
	if err != nil {
		t.Fatalf("CalibrateChoice: %v", err)
	}
	if answer.TopLabel != "a" {
		t.Fatalf("TopLabel = %q, want a", answer.TopLabel)
	}
	sortedLabels := append([]string(nil), labels...)
	sort.Strings(sortedLabels)
	if strings.Join(sortedLabels, ",") != "a,b,c" {
		t.Fatalf("unexpected sorted labels: %v", sortedLabels)
	}
}

// testFrameTokenizer emits one ID per rune and one ID for each question word.
// It is intentionally independent of the production tokenizer so prompt-budget
// tests can assert exact framing and row construction.
type testFrameTokenizer struct{}

func (testFrameTokenizer) Encode(text string) ([]int64, error) {
	switch text {
	case "refund":
		return []int64{701}, nil
	case "delay":
		return []int64{702}, nil
	}
	ids := make([]int64, 0, len(text))
	for _, r := range text {
		ids = append(ids, 1000+int64(r))
	}
	return ids, nil
}

func (testFrameTokenizer) SpecialTokenIDs() (int64, int64, int64, error) {
	return 900, 901, 902, nil
}

func (testFrameTokenizer) VerbalizerIDs() (int64, int64, error) {
	return 903, 904, nil
}

func (testFrameTokenizer) VocabSize() int64 { return 1 << 20 }

func containsID(ids []int64, want int64) bool {
	for _, id := range ids {
		if id == want {
			return true
		}
	}
	return false
}

func TestQCPromptTokenBudgetRegression(t *testing.T) {
	tok := testFrameTokenizer{}
	text := strings.Repeat("中", 508)

	rejectCfg := Config{MaxInputTokens: 512, OnOverflow: overflowReject}
	_, err := planTokenPrompts(tok, []InferenceRequest{{
		Kind: plugin.JudgeKindNoul, Text: text, Question: "refund",
	}}, rejectCfg)
	var guardErr *GuardError
	if !errors.As(err, &guardErr) {
		t.Fatalf("reject overflow error = %v, want *GuardError", err)
	}

	truncateCfg := Config{MaxInputTokens: 512, OnOverflow: overflowTruncate}
	first, err := planTokenPrompts(tok, []InferenceRequest{{
		Kind: plugin.JudgeKindNoul, Text: text, Question: "refund",
	}}, truncateCfg)
	if err != nil {
		t.Fatalf("truncate refund plan: %v", err)
	}
	second, err := planTokenPrompts(tok, []InferenceRequest{{
		Kind: plugin.JudgeKindNoul, Text: text, Question: "delay",
	}}, truncateCfg)
	if err != nil {
		t.Fatalf("truncate delay plan: %v", err)
	}
	if len(first.Rows) != 1 || len(second.Rows) != 1 {
		t.Fatalf("prepared rows = %d/%d, want 1/1", len(first.Rows), len(second.Rows))
	}
	if len(first.Rows[0].IDs) != 512 || first.PromptTokens != 512 || !first.Truncated {
		t.Fatalf("first plan = ids=%d tokens=%d truncated=%v, want 512/512/true", len(first.Rows[0].IDs), first.PromptTokens, first.Truncated)
	}
	if len(second.Rows[0].IDs) != 512 || second.PromptTokens != 512 || !second.Truncated {
		t.Fatalf("second plan = ids=%d tokens=%d truncated=%v, want 512/512/true", len(second.Rows[0].IDs), second.PromptTokens, second.Truncated)
	}
	if !containsID(first.Rows[0].IDs, 701) || containsID(first.Rows[0].IDs, 702) {
		t.Fatalf("refund row IDs = %v, want refund target and no delay target", first.Rows[0].IDs)
	}
	if !containsID(second.Rows[0].IDs, 702) || containsID(second.Rows[0].IDs, 701) {
		t.Fatalf("delay row IDs = %v, want delay target and no refund target", second.Rows[0].IDs)
	}
	if equalInt64Slices(first.Rows[0].IDs, second.Rows[0].IDs) {
		t.Fatal("distinct questions produced identical prepared rows")
	}

	optionCfg := Config{MaxInputTokens: 512, MaxOptionTokens: 48, OnOverflow: overflowTruncate}
	if _, err := planTokenPrompts(tok, []InferenceRequest{{
		Kind: plugin.JudgeKindChoice, Text: "text",
		Options: []string{strings.Repeat("a", 48), "b"},
	}}, optionCfg); err != nil {
		t.Fatalf("48-token option rejected: %v", err)
	}
	_, err = planTokenPrompts(tok, []InferenceRequest{{
		Kind: plugin.JudgeKindChoice, Text: "text",
		Options: []string{strings.Repeat("a", 49), "b"},
	}}, optionCfg)
	if !errors.As(err, &guardErr) || !strings.Contains(err.Error(), "max_option_tokens") {
		t.Fatalf("49-token option error = %v, want max_option_tokens GuardError", err)
	}

	lowCfg := Config{MaxInputTokens: 12, OnOverflow: overflowReject}
	lowPlan, err := planTokenPrompts(tok, []InferenceRequest{{
		Kind: plugin.JudgeKindNoul, Text: "aaaaaaaa",
	}}, lowCfg)
	if err != nil {
		t.Fatalf("max_input_tokens=12 plan: %v", err)
	}
	if len(lowPlan.Rows[0].IDs) != 12 || lowPlan.PromptTokens != 12 {
		t.Fatalf("low-limit plan = ids=%d tokens=%d, want 12/12 (no 16-token clamp)", len(lowPlan.Rows[0].IDs), lowPlan.PromptTokens)
	}
}

func TestQCOrtTokenizerRegression(t *testing.T) {
	dir := t.TempDir()
	modelPath := filepath.Join(dir, "model.onnx")
	if err := os.WriteFile(modelPath, []byte("offline fixture"), 0o600); err != nil {
		t.Fatalf("write model fixture: %v", err)
	}
	tokenizerJSON := `{
  "added_tokens": [
    {"id": 0, "content": "<unk>", "special": true},
    {"id": 7, "content": "<s>", "special": true},
    {"id": 8, "content": "</s>", "special": true},
    {"id": 9, "content": "<mask>", "special": true},
    {"id": 10, "content": "yes", "special": false},
    {"id": 11, "content": "no", "special": false}
  ],
  "normalizer": {"type": "Lowercase"},
  "pre_tokenizer": {"type": "WhitespaceSplit"},
  "model": {
    "type": "BPE",
    "unk_token": "<unk>",
    "vocab": {"a": 12, "b": 13, "ab": 14, "中": 15, "文": 16, "x": 17},
    "merges": ["a b"]
  }
}`
	tokenizerPath := filepath.Join(dir, "tokenizer.json")
	if err := os.WriteFile(tokenizerPath, []byte(tokenizerJSON), 0o600); err != nil {
		t.Fatalf("write tokenizer fixture: %v", err)
	}

	tok, err := loadLocalTokenizer("", modelPath)
	if err != nil {
		t.Fatalf("loadLocalTokenizer discovery: %v", err)
	}
	if tok.path != tokenizerPath {
		t.Fatalf("discovered tokenizer path = %q, want %q", tok.path, tokenizerPath)
	}
	ids, err := tok.Encode("AB")
	if err != nil {
		t.Fatalf("Encode merged word: %v", err)
	}
	if len(ids) != 1 || ids[0] != 14 {
		t.Fatalf("Encode(AB) = %v, want [14] via lowercase + a b merge", ids)
	}
	cjkIDs, err := tok.Encode("中文")
	if err != nil {
		t.Fatalf("Encode CJK: %v", err)
	}
	if len(cjkIDs) != 2 || cjkIDs[0] != 15 || cjkIDs[1] != 16 {
		t.Fatalf("Encode(中文) = %v, want [15 16]", cjkIDs)
	}
	unknownIDs, err := tok.Encode("zz")
	if err != nil {
		t.Fatalf("Encode unknown: %v", err)
	}
	if len(unknownIDs) != 2 || unknownIDs[0] != 0 || unknownIDs[1] != 0 {
		t.Fatalf("Encode(zz) = %v, want [0 0] via <unk>", unknownIDs)
	}
	clsID, sepID, maskID, err := tok.SpecialTokenIDs()
	if err != nil {
		t.Fatalf("SpecialTokenIDs: %v", err)
	}
	if clsID != 7 || sepID != 8 || maskID != 9 {
		t.Fatalf("special IDs = (%d,%d,%d), want (7,8,9)", clsID, sepID, maskID)
	}
	yesID, noID, err := tok.VerbalizerIDs()
	if err != nil {
		t.Fatalf("VerbalizerIDs: %v", err)
	}
	if yesID != 10 || noID != 11 {
		t.Fatalf("verbalizer IDs = (%d,%d), want (10,11)", yesID, noID)
	}

	missingDir := t.TempDir()
	missingModel := filepath.Join(missingDir, "model.onnx")
	if err := os.WriteFile(missingModel, []byte("offline fixture"), 0o600); err != nil {
		t.Fatalf("write missing-tokenizer model: %v", err)
	}
	if _, err := loadLocalTokenizer("", missingModel); err == nil {
		t.Fatal("loadLocalTokenizer must fail when no local tokenizer can be discovered")
	}
}

type countingBackend struct {
	FixtureBackend
	calls atomic.Int32
}

func (b *countingBackend) Infer(ctx context.Context, req InferenceRequest) ([]float64, error) {
	b.calls.Add(1)
	return b.FixtureBackend.Infer(ctx, req)
}

func TestQCSnapshotIdentityRegression(t *testing.T) {
	cfg, err := normalizeConfig(Config{Model: testModel, Backend: backendONNX, ModelPath: "v1.onnx"})
	if err != nil {
		t.Fatalf("normalizeConfig: %v", err)
	}
	backend := &countingBackend{}
	pool := newNativeBackendPool(2, func(Config) (InferenceBackend, error) { return backend, nil })
	t.Cleanup(pool.reset)
	key := nativeBackendPoolKey(cfg)
	if err := pool.prepare(key, cfg); err != nil {
		t.Fatalf("prepare pool: %v", err)
	}
	evaluator := &Evaluator{cfg: cfg, pool: pool, poolKey: key, now: time.Now, counter: runeTokenCounter}

	req := baseJudgeRequest(plugin.JudgeKindNoul)
	req.Model = "laya-mmbert-base-v2"
	env, err := evaluator.Evaluate(context.Background(), req)
	if err != nil {
		t.Fatalf("mismatched model Evaluate: %v", err)
	}
	assertValidEnvelope(t, env)
	if env.Outcome != plugin.JudgeOutcomeError {
		t.Fatalf("mismatched model outcome = %q, want error", env.Outcome)
	}
	if backend.calls.Load() != 0 {
		t.Fatalf("mismatched model invoked backend %d times, want 0", backend.calls.Load())
	}

	req.Model = ""
	env, err = evaluator.Evaluate(context.Background(), req)
	if err != nil {
		t.Fatalf("empty model Evaluate: %v", err)
	}
	assertValidEnvelope(t, env)
	if env.Outcome != plugin.JudgeOutcomeAnswered || env.Model != cfg.Model {
		t.Fatalf("empty model envelope = %+v, want answered with configured model %q", env, cfg.Model)
	}

	req.Model = cfg.Model
	env, err = evaluator.Evaluate(context.Background(), req)
	if err != nil {
		t.Fatalf("explicit v1 Evaluate: %v", err)
	}
	assertValidEnvelope(t, env)
	if env.Outcome != plugin.JudgeOutcomeAnswered || env.Model != cfg.Model {
		t.Fatalf("explicit v1 envelope = %+v, want answered with configured model %q", env, cfg.Model)
	}
	if backend.calls.Load() != 2 {
		t.Fatalf("matching/empty model calls = %d, want 2", backend.calls.Load())
	}
}

func TestQCPoolSnapshotArtifactRotation(t *testing.T) {
	dir := t.TempDir()
	modelPath := filepath.Join(dir, "current.onnx")
	if err := os.WriteFile(modelPath, []byte("v1 weights"), 0o600); err != nil {
		t.Fatalf("write v1 model fixture: %v", err)
	}
	tokenizerPath := filepath.Join(dir, "tokenizer.json")
	if err := os.WriteFile(tokenizerPath, []byte("{}"), 0o600); err != nil {
		t.Fatalf("write tokenizer fixture: %v", err)
	}
	cfgV1, err := normalizeConfig(Config{Model: "laya-mmbert-base-v1", Backend: backendONNX, ModelPath: modelPath, TokenizerPath: tokenizerPath})
	if err != nil {
		t.Fatalf("normalize cfgV1: %v", err)
	}
	factory := &instrumentedFactory{}
	pool := newNativeBackendPool(maxPooledNativeBackends, factory.newBackend)
	t.Cleanup(pool.reset)
	keyV1 := nativeBackendPoolKey(cfgV1)
	if err := pool.prepare(keyV1, cfgV1); err != nil {
		t.Fatalf("prepare v1: %v", err)
	}

	replacement := filepath.Join(dir, "current.onnx.next")
	if err := os.WriteFile(replacement, []byte("v2 weights with a different length"), 0o600); err != nil {
		t.Fatalf("write v2 model fixture: %v", err)
	}
	if err := os.Rename(replacement, modelPath); err != nil {
		t.Fatalf("rotate model file: %v", err)
	}
	rotatedCfg, err := normalizeConfig(Config{Model: "laya-mmbert-base-v1", Backend: backendONNX, ModelPath: modelPath, TokenizerPath: tokenizerPath})
	if err != nil {
		t.Fatalf("normalize rotated cfg: %v", err)
	}
	if rotatedKey := nativeBackendPoolKey(rotatedCfg); rotatedKey == keyV1 {
		t.Fatal("pool key did not change after atomic model artifact rotation")
	}
	cfgV2, err := normalizeConfig(Config{Model: "laya-mmbert-base-v2", Backend: backendONNX, ModelPath: modelPath, TokenizerPath: tokenizerPath})
	if err != nil {
		t.Fatalf("normalize cfgV2: %v", err)
	}
	keyV2 := nativeBackendPoolKey(cfgV2)
	if keyV2 == keyV1 {
		t.Fatal("pool key reused v1 entry for v2 snapshot at rotated path")
	}

	evaluator := &Evaluator{cfg: cfgV2, pool: pool, poolKey: keyV2, now: time.Now, counter: runeTokenCounter}
	req := baseJudgeRequest(plugin.JudgeKindNoul)
	req.Model = cfgV2.Model
	env, err := evaluator.Evaluate(context.Background(), req)
	if err != nil {
		t.Fatalf("Evaluate v2: %v", err)
	}
	assertValidEnvelope(t, env)
	if env.Outcome != plugin.JudgeOutcomeAnswered || env.Model != cfgV2.Model {
		t.Fatalf("v2 envelope = %+v, want answered with %q", env, cfgV2.Model)
	}
	opened, handles := factory.snapshot()
	if opened != 2 || len(handles) != 2 {
		t.Fatalf("opened=%d handles=%d after v2 prepare/evaluate, want 2", opened, len(handles))
	}
	if handles[0].inferCalls.Load() != 0 || handles[1].inferCalls.Load() != 1 {
		t.Fatalf("v1 backend calls=%d v2 backend calls=%d, want 0/1", handles[0].inferCalls.Load(), handles[1].inferCalls.Load())
	}
}

func float32ToHalfBits(value float32) uint16 {
	bits := math.Float32bits(value)
	sign := uint16((bits >> 16) & 0x8000)
	exponent := int((bits>>23)&0xff) - 127 + 15
	fraction := (bits >> 13) & 0x3ff
	if exponent <= 0 {
		return sign
	}
	if exponent >= 0x1f {
		return sign | 0x7c00
	}
	return sign | uint16(exponent)<<10 | uint16(fraction)
}

func TestQCFP16AndFP32LogitRegression(t *testing.T) {
	const seqLen = 2
	const vocabSize = 4
	const maskPos = 1
	const yesID = 2
	const noID = 3
	rows := []promptTargetSpec{{MaskPos: maskPos, TargetIDs: []int64{yesID, noID}}}

	layoutFor := func(dtype tensorDType) logitOutputLayout {
		layout, err := planLogitOutputLayout(tensorMetadata{
			Name: "logits", Dims: []int64{1, seqLen, vocabSize}, DType: dtype,
		}, 1, seqLen, 2, vocabSize)
		if err != nil {
			t.Fatalf("planLogitOutputLayout(%s): %v", dtype, err)
		}
		if layout.Compact || layout.Elements != seqLen*vocabSize {
			t.Fatalf("layout(%s) = %+v, want full indexed layout", dtype, layout)
		}
		return layout
	}

	fp16Layout := layoutFor(tensorDTypeFloat16)
	fp16Buffer, err := allocateLogitBuffer(fp16Layout)
	if err != nil {
		t.Fatalf("allocate FP16 buffer: %v", err)
	}
	for _, index := range []int64{0, 1, 2, 3, 4, 6, 7} {
		binary.LittleEndian.PutUint16(fp16Buffer.raw[index*2:index*2+2], float32ToHalfBits(100))
	}
	offset := func(target int64) int64 { return int64(maskPos*vocabSize) + target }
	binary.LittleEndian.PutUint16(fp16Buffer.raw[offset(yesID)*2:offset(yesID)*2+2], float32ToHalfBits(2))
	binary.LittleEndian.PutUint16(fp16Buffer.raw[offset(noID)*2:offset(noID)*2+2], float32ToHalfBits(-1))

	fp32Layout := layoutFor(tensorDTypeFloat32)
	fp32Buffer, err := allocateLogitBuffer(fp32Layout)
	if err != nil {
		t.Fatalf("allocate FP32 buffer: %v", err)
	}
	for index := range fp32Buffer.f32 {
		fp32Buffer.f32[index] = 100
	}
	fp32Buffer.f32[offset(yesID)] = 2
	fp32Buffer.f32[offset(noID)] = -1

	fp16Logits, err := extractTargetLogits(fp16Buffer, fp16Layout, rows)
	if err != nil {
		t.Fatalf("extract FP16 logits: %v", err)
	}
	fp32Logits, err := extractTargetLogits(fp32Buffer, fp32Layout, rows)
	if err != nil {
		t.Fatalf("extract FP32 logits: %v", err)
	}
	if len(fp16Logits) != 1 || len(fp16Logits[0]) != 2 {
		t.Fatalf("FP16 logits shape = %v, want [1 2]", fp16Logits)
	}
	if fp16Logits[0][0] != 2 || fp16Logits[0][1] != -1 {
		t.Fatalf("FP16 indexed logits = %v, want [2 -1]", fp16Logits[0])
	}
	if fp32Logits[0][0] != 2 || fp32Logits[0][1] != -1 {
		t.Fatalf("FP32 indexed logits = %v, want [2 -1]", fp32Logits[0])
	}
	fp16Probability, err := CalibrateBinary(fp16Logits[0][0], fp16Logits[0][1], 1)
	if err != nil {
		t.Fatalf("CalibrateBinary FP16: %v", err)
	}
	fp32Probability, err := CalibrateBinary(fp32Logits[0][0], fp32Logits[0][1], 1)
	if err != nil {
		t.Fatalf("CalibrateBinary FP32: %v", err)
	}
	want := 1.0 / (1.0 + math.Exp(-3.0))
	if math.Abs(fp16Probability-0.952574) > 1e-6 {
		t.Fatalf("FP16 probability = %v, want ~0.952574", fp16Probability)
	}
	if math.Abs(fp16Probability-fp32Probability) > 1e-12 {
		t.Fatalf("FP16 probability %v != FP32 probability %v", fp16Probability, fp32Probability)
	}
	if math.Abs(fp32Probability-want) > 1e-12 {
		t.Fatalf("FP32 probability = %v, want %v", fp32Probability, want)
	}
}

type compactMemoryBackend struct {
	tokenizer   promptTokenizer
	rejectFull  bool
	mu          sync.Mutex
	runs        int
	lastLayout  logitOutputLayout
	lastBatch   int
	allocBytes  int64
	usedFloat64 bool
}

func (b *compactMemoryBackend) PlanPrompts(reqs []InferenceRequest, cfg Config) (PreparedPromptBatch, error) {
	batch, err := planTokenPrompts(b.tokenizer, reqs, cfg)
	if err != nil {
		return PreparedPromptBatch{}, err
	}
	targetCount := 0
	for _, row := range batch.Rows {
		if len(row.TargetIDs) > targetCount {
			targetCount = len(row.TargetIDs)
		}
	}
	meta := tensorMetadata{
		Name: "masked_target_logits", Dims: []int64{int64(len(batch.Rows)), int64(targetCount)}, DType: tensorDTypeFloat32,
	}
	if b.rejectFull {
		meta = tensorMetadata{
			Name: "logits", Dims: []int64{int64(len(batch.Rows)), int64(batch.PromptTokens), 50368}, DType: tensorDTypeFloat32,
		}
	}
	layout, err := planLogitOutputLayout(meta, len(batch.Rows), batch.PromptTokens, targetCount, 50368)
	if err != nil {
		return PreparedPromptBatch{}, err
	}
	b.mu.Lock()
	b.lastLayout = layout
	b.lastBatch = len(batch.Rows)
	b.mu.Unlock()
	return batch, nil
}

func (b *compactMemoryBackend) Infer(context.Context, InferenceRequest) ([]float64, error) {
	return nil, errors.New("unexpected single inference")
}

func (b *compactMemoryBackend) InferPrepared(ctx context.Context, _ []InferenceRequest, batch PreparedPromptBatch) ([][]float64, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	b.mu.Lock()
	layout := b.lastLayout
	b.mu.Unlock()
	buffer, err := allocateLogitBuffer(layout)
	if err != nil {
		return nil, err
	}
	b.mu.Lock()
	b.runs++
	b.allocBytes = layout.Elements * layout.elementBytes()
	b.usedFloat64 = buffer.f64 != nil
	b.mu.Unlock()
	for index := range buffer.f32 {
		if index%2 == 0 {
			buffer.f32[index] = 2
		} else {
			buffer.f32[index] = 0
		}
	}
	specs := make([]promptTargetSpec, len(batch.Rows))
	for index, row := range batch.Rows {
		specs[index] = promptTargetSpec{MaskPos: row.MaskPos, TargetIDs: row.TargetIDs}
	}
	return extractTargetLogits(buffer, layout, specs)
}

func (b *compactMemoryBackend) Close() error { return nil }

func TestQCBatchMemoryRegression(t *testing.T) {
	cfg, err := normalizeConfig(Config{Model: testModel, Backend: "fixture"})
	if err != nil {
		t.Fatalf("normalizeConfig: %v", err)
	}
	req := baseJudgeRequest(plugin.JudgeKindNoul)
	req.Questions = make(map[string]string, 32)
	for index := 0; index < 32; index++ {
		req.Questions[fmt.Sprintf("q%02d", index)] = fmt.Sprintf("question %02d", index)
	}

	backend := &compactMemoryBackend{tokenizer: testFrameTokenizer{}}
	evaluator := &Evaluator{cfg: cfg, backend: backend, now: time.Now, counter: runeTokenCounter}
	env, err := evaluator.Evaluate(context.Background(), req)
	if err != nil {
		t.Fatalf("Evaluate compact batch: %v", err)
	}
	assertValidEnvelope(t, env)
	if env.Outcome != plugin.JudgeOutcomeAnswered || len(env.Answer.Prob.Probs) != 32 {
		t.Fatalf("compact batch envelope = %+v, want 32 answered questions", env)
	}
	backend.mu.Lock()
	runs := backend.runs
	layout := backend.lastLayout
	batchSize := backend.lastBatch
	allocBytes := backend.allocBytes
	usedFloat64 := backend.usedFloat64
	backend.mu.Unlock()
	if runs != 1 {
		t.Fatalf("compact batch runs = %d, want 1", runs)
	}
	if batchSize != 32 || !layout.Compact || len(layout.Shape) != 2 || layout.Shape[1] != 2 || layout.Elements != 64 {
		t.Fatalf("compact layout = %+v batch=%d, want [32 2] selected-target output", layout, batchSize)
	}
	if usedFloat64 {
		t.Fatal("compact batch allocated a float64 copy of the output")
	}
	if allocBytes != 64*4 {
		t.Fatalf("compact allocation = %d bytes, want %d", allocBytes, 64*4)
	}
	fullBytes := int64(32) * 512 * 50368 * 8
	if allocBytes >= fullBytes/1000 {
		t.Fatalf("compact allocation %d is not bounded away from full-tensor float64 size %d", allocBytes, fullBytes)
	}

	rejecting := &compactMemoryBackend{tokenizer: testFrameTokenizer{}, rejectFull: true}
	rejectEvaluator := &Evaluator{cfg: cfg, backend: rejecting, now: time.Now, counter: runeTokenCounter}
	rejectEnv, err := rejectEvaluator.Evaluate(context.Background(), req)
	if err != nil {
		t.Fatalf("Evaluate rejecting full output: %v", err)
	}
	assertValidEnvelope(t, rejectEnv)
	if rejectEnv.Outcome != plugin.JudgeOutcomeError || !strings.Contains(rejectEnv.ErrorMessage, "bounded output limit") {
		t.Fatalf("full-output envelope = %+v, want bounded-output error", rejectEnv)
	}
	if rejecting.runs != 0 {
		t.Fatalf("full-output rejection ran inference %d times, want 0", rejecting.runs)
	}
}

func TestQCORTOutputProfilePreparation(t *testing.T) {
	cfg, err := normalizeConfig(Config{Model: testModel, Backend: backendONNX})
	if err != nil {
		t.Fatalf("normalizeConfig: %v", err)
	}
	compactProfiles := []tensorMetadata{
		{Name: "masked_logits", Dims: []int64{-1, 1, 2}, DType: tensorDTypeFloat16},
		{Name: "selected_logits", Dims: []int64{-1, 2}, DType: tensorDTypeFloat32},
	}
	for _, profile := range compactProfiles {
		if err := validateORTModelProfile(profile, cfg, 50368); err != nil {
			t.Fatalf("compact profile %q rejected at preparation: %v", profile.Name, err)
		}
	}
	fullVocab := tensorMetadata{Name: "logits", Dims: []int64{-1, -1, 50368}, DType: tensorDTypeFloat32}
	err = validateORTModelProfile(fullVocab, cfg, 50368)
	if err == nil || !strings.Contains(err.Error(), "advertised batch capacity") {
		t.Fatalf("full-vocabulary profile error = %v, want early preparation failure", err)
	}
	smallWindow, err := normalizeConfig(Config{Model: testModel, Backend: backendONNX, MaxInputTokens: 16})
	if err != nil {
		t.Fatalf("normalize small-window config: %v", err)
	}
	if err := validateORTModelProfile(fullVocab, smallWindow, 50368); err != nil {
		t.Fatalf("small-window full-vocabulary profile rejected: %v", err)
	}
	staticBatch := tensorMetadata{Name: "logits", Dims: []int64{1, -1, 50368}, DType: tensorDTypeFloat32}
	if err := validateORTModelProfile(staticBatch, cfg, 50368); err == nil {
		t.Fatal("static batch=1 full-vocabulary profile accepted at preparation")
	}
}

type cancellableTestBackend struct {
	tokenizer     promptTokenizer
	runner        *serializedCancellableRunner
	runs          atomic.Int32
	planCalls     atomic.Int32
	secondPlanned chan struct{}
	started       chan struct{}
	terminated    chan struct{}
	release       chan struct{}
	startOnce     sync.Once
	termOnce      sync.Once
}

func (b *cancellableTestBackend) PlanPrompts(reqs []InferenceRequest, cfg Config) (PreparedPromptBatch, error) {
	if b.planCalls.Add(1) == 2 {
		close(b.secondPlanned)
	}
	return planTokenPrompts(b.tokenizer, reqs, cfg)
}

func (b *cancellableTestBackend) Infer(context.Context, InferenceRequest) ([]float64, error) {
	return nil, errors.New("unexpected single inference")
}

func (b *cancellableTestBackend) InferPrepared(ctx context.Context, _ []InferenceRequest, batch PreparedPromptBatch) ([][]float64, error) {
	var results [][]float64
	err := b.runner.Run(ctx, func() (cancellableRunControl, func() error, error) {
		runNumber := b.runs.Add(1)
		if runNumber == 1 {
			b.startOnce.Do(func() { close(b.started) })
			return cancellableRunControl{
				terminate: func() error {
					b.termOnce.Do(func() { close(b.terminated) })
					return nil
				},
			}, func() error {
				<-b.release
				return errors.New("native run terminated")
			}, nil
		}
		return cancellableRunControl{}, func() error {
			results = make([][]float64, len(batch.Rows))
			for index := range results {
				results[index] = []float64{2, 0}
			}
			return nil
		}, nil
	})
	return results, err
}

func (b *cancellableTestBackend) Close() error { return nil }

type evaluateResult struct {
	env plugin.JudgeResultEnvelope
	err error
}

func TestQCCancellationRegression(t *testing.T) {
	cfg, err := normalizeConfig(Config{Model: testModel, Backend: "fixture"})
	if err != nil {
		t.Fatalf("normalizeConfig: %v", err)
	}
	backend := &cancellableTestBackend{
		tokenizer:     testFrameTokenizer{},
		runner:        newSerializedCancellableRunner(),
		secondPlanned: make(chan struct{}),
		started:       make(chan struct{}),
		terminated:    make(chan struct{}),
		release:       make(chan struct{}),
	}
	evaluator := &Evaluator{cfg: cfg, backend: backend, now: time.Now, counter: runeTokenCounter}
	req := baseJudgeRequest(plugin.JudgeKindNoul)

	activeCtx, cancelActive := context.WithCancel(context.Background())
	defer cancelActive()
	activeDone := make(chan evaluateResult, 1)
	go func() {
		env, evalErr := evaluator.Evaluate(activeCtx, req)
		activeDone <- evaluateResult{env: env, err: evalErr}
	}()
	<-backend.started

	queuedCtx, cancelQueued := context.WithCancel(context.Background())
	defer cancelQueued()
	queuedDone := make(chan evaluateResult, 1)
	go func() {
		env, evalErr := evaluator.Evaluate(queuedCtx, req)
		queuedDone <- evaluateResult{env: env, err: evalErr}
	}()
	<-backend.secondPlanned
	cancelQueued()
	select {
	case result := <-queuedDone:
		if result.err != nil {
			t.Fatalf("queued canceled Evaluate transport error: %v", result.err)
		}
		if result.env.Outcome != plugin.JudgeOutcomeError || !strings.Contains(result.env.ErrorMessage, "canceled") {
			t.Fatalf("queued canceled envelope = %+v, want canceled error envelope", result.env)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("queued canceled request did not exit")
	}
	if backend.runs.Load() != 1 {
		t.Fatalf("queued canceled request called Run; runs=%d, want 1", backend.runs.Load())
	}

	cancelActive()
	select {
	case <-backend.terminated:
	case <-time.After(2 * time.Second):
		t.Fatal("active run did not receive termination signal")
	}
	close(backend.release)
	activeResult := <-activeDone
	if activeResult.err != nil {
		t.Fatalf("active canceled Evaluate transport error: %v", activeResult.err)
	}
	if activeResult.env.Outcome != plugin.JudgeOutcomeError || !strings.Contains(activeResult.env.ErrorMessage, "canceled") {
		t.Fatalf("active canceled envelope = %+v, want canceled error envelope", activeResult.env)
	}

	nextEnv, err := evaluator.Evaluate(context.Background(), req)
	if err != nil {
		t.Fatalf("post-cancellation Evaluate: %v", err)
	}
	assertValidEnvelope(t, nextEnv)
	if nextEnv.Outcome != plugin.JudgeOutcomeAnswered || backend.runs.Load() != 2 {
		t.Fatalf("post-cancellation envelope = %+v runs=%d, want answered/2", nextEnv, backend.runs.Load())
	}
}

type labelTokenizer struct{}

var labelTokenIDs = map[string]int64{
	"shipment":  100,
	"delayed":   101,
	"delivered": 102,
	"severity":  103,
	"low":       104,
	"high":      105,
	"candidate": 110,
	"answer":    111,
	"does":      112,
	"this":      113,
	"the":       114,
	"request":   115,
	"yes":       116,
	"or":        117,
	"no":        118,
	"is":        119,
	"a":         120,
	"message":   121,
}

func (labelTokenizer) Encode(text string) ([]int64, error) {
	var ids []int64
	for _, field := range strings.Fields(strings.ToLower(text)) {
		cleaned := strings.Trim(field, ".:?,")
		if id, ok := labelTokenIDs[cleaned]; ok {
			ids = append(ids, id)
			continue
		}
		for _, r := range field {
			ids = append(ids, 1000+int64(r))
		}
	}
	return ids, nil
}

func (labelTokenizer) SpecialTokenIDs() (int64, int64, int64, error) {
	return 1, 2, 3, nil
}

func (labelTokenizer) VerbalizerIDs() (int64, int64, error) { return 4, 5, nil }
func (labelTokenizer) VocabSize() int64                     { return 10000 }

type optionFixtureBackend struct {
	tokenizer promptTokenizer
	mu        sync.Mutex
	runs      int
	rows      []PromptTokenRow
	injected  map[string][2]float64
}

func (b *optionFixtureBackend) PlanPrompts(reqs []InferenceRequest, cfg Config) (PreparedPromptBatch, error) {
	return planTokenPrompts(b.tokenizer, reqs, cfg)
}

func (b *optionFixtureBackend) Infer(context.Context, InferenceRequest) ([]float64, error) {
	return nil, errors.New("unexpected unprepared option inference")
}

func (b *optionFixtureBackend) InferPrepared(_ context.Context, reqs []InferenceRequest, batch PreparedPromptBatch) ([][]float64, error) {
	if len(reqs) != 1 || len(reqs[0].Options) != len(batch.Rows) {
		return nil, fmt.Errorf("option fixture mismatch: requests=%d rows=%d", len(reqs), len(batch.Rows))
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	b.runs++
	b.rows = make([]PromptTokenRow, len(batch.Rows))
	for index, row := range batch.Rows {
		b.rows[index] = PromptTokenRow{
			IDs:       append([]int64(nil), row.IDs...),
			MaskPos:   row.MaskPos,
			TargetIDs: append([]int64(nil), row.TargetIDs...),
		}
	}
	out := make([][]float64, len(batch.Rows))
	for index, option := range reqs[0].Options {
		pair := b.injected[option]
		out[index] = []float64{pair[0], pair[1]}
	}
	return out, nil
}

func (b *optionFixtureBackend) Close() error { return nil }

func TestQCOptionClozeRegression(t *testing.T) {
	cfg, err := normalizeConfig(Config{Model: testModel, Backend: "fixture"})
	if err != nil {
		t.Fatalf("normalizeConfig: %v", err)
	}
	choiceBackend := &optionFixtureBackend{
		tokenizer: labelTokenizer{},
		injected: map[string][2]float64{
			"shipment delayed":   {2, -1},
			"shipment delivered": {-1, 2},
		},
	}
	evaluator := &Evaluator{cfg: cfg, backend: choiceBackend, now: time.Now, counter: runeTokenCounter}
	req := baseJudgeRequest(plugin.JudgeKindChoice)
	req.Text = "The shipment message"
	req.Options = []string{"shipment delayed", "shipment delivered"}
	env, err := evaluator.Evaluate(context.Background(), req)
	if err != nil {
		t.Fatalf("Evaluate choice: %v", err)
	}
	assertValidEnvelope(t, env)
	if env.Answer.Class.TopLabel != "shipment delayed" {
		t.Fatalf("choice TopLabel = %q, want shipment delayed", env.Answer.Class.TopLabel)
	}
	choiceBackend.mu.Lock()
	choiceRuns := choiceBackend.runs
	rows := append([]PromptTokenRow(nil), choiceBackend.rows...)
	choiceBackend.mu.Unlock()
	if choiceRuns != 1 || len(rows) != 2 {
		t.Fatalf("choice runs=%d rows=%d, want 1/2", choiceRuns, len(rows))
	}
	for index, row := range rows {
		if row.MaskPos != len(row.IDs)-2 || row.IDs[row.MaskPos] != 3 || row.IDs[len(row.IDs)-1] != 2 {
			t.Fatalf("choice row %d framing = maskPos %d ids %v, want mask before final separator", index, row.MaskPos, row.IDs)
		}
		if len(row.TargetIDs) != 2 || row.TargetIDs[0] != 4 || row.TargetIDs[1] != 5 {
			t.Fatalf("choice row %d targets = %v, want [4 5]", index, row.TargetIDs)
		}
		if index == 0 && !containsID(row.IDs[:row.MaskPos], 101) {
			t.Fatalf("choice row 0 lacks delayed candidate before mask: %v", row.IDs)
		}
		if index == 1 && !containsID(row.IDs[:row.MaskPos], 102) {
			t.Fatalf("choice row 1 lacks delivered candidate before mask: %v", row.IDs)
		}
	}
	if equalInt64Slices(rows[0].IDs, rows[1].IDs) {
		t.Fatal("distinct full labels produced identical option rows")
	}

	choiceBackend.mu.Lock()
	choiceBackend.injected = map[string][2]float64{
		"shipment delayed":   {-1, 2},
		"shipment delivered": {2, -1},
	}
	choiceBackend.mu.Unlock()
	env, err = evaluator.Evaluate(context.Background(), req)
	if err != nil {
		t.Fatalf("Evaluate reversed choice: %v", err)
	}
	if env.Answer.Class.TopLabel != "shipment delivered" {
		t.Fatalf("reversed choice TopLabel = %q, want shipment delivered", env.Answer.Class.TopLabel)
	}

	scoreBackend := &optionFixtureBackend{
		tokenizer: labelTokenizer{},
		injected: map[string][2]float64{
			"severity low":  {2, -1},
			"severity high": {-1, 2},
		},
	}
	scoreEvaluator := &Evaluator{cfg: cfg, backend: scoreBackend, now: time.Now, counter: runeTokenCounter}
	scoreReq := baseJudgeRequest(plugin.JudgeKindScore)
	scoreReq.Text = "The shipment message"
	scoreReq.Options = []string{"severity low", "severity high"}
	scoreEnv, err := scoreEvaluator.Evaluate(context.Background(), scoreReq)
	if err != nil {
		t.Fatalf("Evaluate score: %v", err)
	}
	assertValidEnvelope(t, scoreEnv)
	if scoreEnv.Answer.Score.Distribution["severity low"] <= scoreEnv.Answer.Score.Distribution["severity high"] || scoreEnv.Answer.Score.Value >= 1.5 {
		t.Fatalf("score envelope = %+v, want low severity favored", scoreEnv.Answer.Score)
	}
	scoreBackend.mu.Lock()
	scoreRuns := scoreBackend.runs
	scoreRows := append([]PromptTokenRow(nil), scoreBackend.rows...)
	scoreBackend.mu.Unlock()
	if scoreRuns != 1 || len(scoreRows) != 2 || !containsID(scoreRows[0].IDs[:scoreRows[0].MaskPos], 104) || !containsID(scoreRows[1].IDs[:scoreRows[1].MaskPos], 105) {
		t.Fatalf("score rows/runs = %d/%d, want one call with distinct low/high candidate evidence", scoreRuns, len(scoreRows))
	}
}

type instrumentedNativeBackend struct {
	FixtureBackend
	blockStarted       chan struct{}
	blockRelease       <-chan struct{}
	closeStarted       chan struct{}
	closeMayFinish     <-chan struct{}
	live               *atomic.Int32
	closed             atomic.Bool
	closeCount         atomic.Int32
	closedWhileBlocked atomic.Bool
	inferCalls         atomic.Int32
}

func (b *instrumentedNativeBackend) Infer(ctx context.Context, req InferenceRequest) ([]float64, error) {
	b.inferCalls.Add(1)
	if b.blockStarted != nil {
		close(b.blockStarted)
		select {
		case <-b.blockRelease:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
		if b.closed.Load() {
			b.closedWhileBlocked.Store(true)
		}
	}
	return b.FixtureBackend.Infer(ctx, req)
}

func (b *instrumentedNativeBackend) Close() error {
	b.closeCount.Add(1)
	if b.closeStarted != nil {
		close(b.closeStarted)
		<-b.closeMayFinish
	}
	if b.live != nil {
		b.live.Add(-1)
	}
	b.closed.Store(true)
	return nil
}

type instrumentedFactory struct {
	mu               sync.Mutex
	opened           int
	handles          []*instrumentedNativeBackend
	blockFirst       bool
	blockStarted     chan struct{}
	blockRelease     <-chan struct{}
	pauseOldestClose bool
	closeStarted     chan struct{}
	closeMayFinish   <-chan struct{}
	live             atomic.Int32
	peakLive         atomic.Int32
	liveBeforeCreate []int32
}

func (f *instrumentedFactory) newBackend(Config) (InferenceBackend, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	liveBefore := f.live.Load()
	f.liveBeforeCreate = append(f.liveBeforeCreate, liveBefore)
	live := f.live.Add(1)
	for {
		peak := f.peakLive.Load()
		if live <= peak || f.peakLive.CompareAndSwap(peak, live) {
			break
		}
	}
	f.opened++
	backend := &instrumentedNativeBackend{live: &f.live}
	if f.blockFirst && f.opened == 1 {
		backend.blockStarted = f.blockStarted
		backend.blockRelease = f.blockRelease
	}
	if f.pauseOldestClose && f.opened == 1 {
		backend.closeStarted = f.closeStarted
		backend.closeMayFinish = f.closeMayFinish
	}
	f.handles = append(f.handles, backend)
	return backend, nil
}

func (f *instrumentedFactory) snapshot() (int, []*instrumentedNativeBackend) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.opened, append([]*instrumentedNativeBackend(nil), f.handles...)
}

func (f *instrumentedFactory) liveTrace() (int32, []int32) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.peakLive.Load(), append([]int32(nil), f.liveBeforeCreate...)
}

type waitObservingContext struct {
	context.Context
	once    sync.Once
	entered chan struct{}
}

func (c *waitObservingContext) Done() <-chan struct{} {
	c.once.Do(func() { close(c.entered) })
	return c.Context.Done()
}

func TestQCNativePoolBorrowProtection(t *testing.T) {
	factory := &instrumentedFactory{}
	pool := newNativeBackendPool(1, factory.newBackend)
	t.Cleanup(pool.reset)
	cfgA, err := normalizeConfig(Config{Model: testModel, Backend: backendONNX, ModelPath: "pool-a.onnx"})
	if err != nil {
		t.Fatalf("normalize cfgA: %v", err)
	}
	cfgB, err := normalizeConfig(Config{Model: testModel, Backend: backendONNX, ModelPath: "pool-b.onnx"})
	if err != nil {
		t.Fatalf("normalize cfgB: %v", err)
	}
	leaseA, err := pool.acquire(context.Background(), "A", cfgA)
	if err != nil {
		t.Fatalf("acquire A: %v", err)
	}
	opened, handles := factory.snapshot()
	if opened != 1 || len(handles) != 1 {
		t.Fatalf("opened=%d handles=%d after A, want 1/1", opened, len(handles))
	}
	handleA := handles[0]
	waitCtx := &waitObservingContext{Context: context.Background(), entered: make(chan struct{})}
	type acquireResult struct {
		lease *nativeBackendLease
		err   error
	}
	doneB := make(chan acquireResult, 1)
	go func() {
		lease, acquireErr := pool.acquire(waitCtx, "B", cfgB)
		doneB <- acquireResult{lease: lease, err: acquireErr}
	}()
	<-waitCtx.entered
	if handleA.closed.Load() || handleA.closeCount.Load() != 0 {
		t.Fatal("borrowed handle was closed while B was waiting")
	}
	leaseA.release()
	var resultB acquireResult
	select {
	case resultB = <-doneB:
	case <-time.After(2 * time.Second):
		t.Fatal("B did not acquire after A released")
	}
	if resultB.err != nil {
		t.Fatalf("acquire B: %v", resultB.err)
	}
	if !handleA.closed.Load() || handleA.closeCount.Load() != 1 {
		t.Fatalf("evicted A close count = %d closed=%v, want exactly once", handleA.closeCount.Load(), handleA.closed.Load())
	}
	resultB.lease.release()
	pool.reset()
	opened, handles = factory.snapshot()
	if opened != 2 || len(handles) != 2 {
		t.Fatalf("opened=%d handles=%d, want 2/2", opened, len(handles))
	}
	for index, handle := range handles {
		if handle.closeCount.Load() != 1 {
			t.Fatalf("handle %d close count = %d, want exactly 1", index, handle.closeCount.Load())
		}
	}
}

func TestQCNativePoolEvictionBound(t *testing.T) {
	closeStarted := make(chan struct{})
	closeMayFinish := make(chan struct{})
	factory := &instrumentedFactory{
		pauseOldestClose: true,
		closeStarted:     closeStarted,
		closeMayFinish:   closeMayFinish,
	}
	pool := newNativeBackendPool(maxPooledNativeBackends, factory.newBackend)
	t.Cleanup(pool.reset)
	cfgFor := func(name string) Config {
		cfg, err := normalizeConfig(Config{Model: testModel, Backend: backendONNX, ModelPath: name})
		if err != nil {
			t.Fatalf("normalize %s: %v", name, err)
		}
		return cfg
	}
	for index := 0; index < maxPooledNativeBackends; index++ {
		key := fmt.Sprintf("idle-%d", index)
		if err := pool.prepare(key, cfgFor(key+".onnx")); err != nil {
			t.Fatalf("fill pool %d: %v", index, err)
		}
	}
	opened, handles := factory.snapshot()
	if opened != maxPooledNativeBackends || len(handles) != maxPooledNativeBackends {
		t.Fatalf("filled pool opened=%d handles=%d, want %d", opened, len(handles), maxPooledNativeBackends)
	}

	doneA := make(chan error, 1)
	doneB := make(chan error, 1)
	go func() { doneA <- pool.prepare("new-a", cfgFor("new-a.onnx")) }()
	select {
	case <-closeStarted:
	case <-time.After(2 * time.Second):
		t.Fatal("oldest evicted handle did not start closing")
	}
	go func() { doneB <- pool.prepare("new-b", cfgFor("new-b.onnx")) }()
	bDone := false
	select {
	case err := <-doneB:
		if err != nil {
			t.Fatalf("prepare new-b: %v", err)
		}
		bDone = true
	case <-time.After(100 * time.Millisecond):
	}
	close(closeMayFinish)
	select {
	case err := <-doneA:
		if err != nil {
			t.Fatalf("prepare new-a: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("prepare new-a did not finish after close release")
	}
	if !bDone {
		select {
		case err := <-doneB:
			if err != nil {
				t.Fatalf("prepare new-b: %v", err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("prepare new-b did not finish after close release")
		}
	}

	peak, starts := factory.liveTrace()
	if peak > int32(maxPooledNativeBackends) {
		t.Fatalf("peak live native handles = %d, want <= %d", peak, maxPooledNativeBackends)
	}
	for index, liveBefore := range starts {
		if liveBefore >= int32(maxPooledNativeBackends) {
			t.Fatalf("native handle %d started with %d live handles while capacity was %d", index, liveBefore, maxPooledNativeBackends)
		}
	}
	opened, handles = factory.snapshot()
	if opened != maxPooledNativeBackends+2 {
		t.Fatalf("opened handles = %d, want %d", opened, maxPooledNativeBackends+2)
	}
	closedVictims := 0
	for index, handle := range handles {
		count := handle.closeCount.Load()
		if count > 1 {
			t.Fatalf("handle %d close count = %d, want at most once", index, count)
		}
		if count == 1 {
			closedVictims++
			if index >= maxPooledNativeBackends {
				t.Fatalf("replacement handle %d closed before cleanup", index)
			}
		}
	}
	if closedVictims != 2 {
		t.Fatalf("closed victims = %d, want 2 (oldest paused plus one evicted by concurrent replacement)", closedVictims)
	}
	if handles[0].closeCount.Load() != 1 || handles[1].closeCount.Load() != 1 {
		t.Fatalf("oldest victim close counts = %d/%d, want 1/1", handles[0].closeCount.Load(), handles[1].closeCount.Load())
	}
	for index := 2; index < maxPooledNativeBackends; index++ {
		if handles[index].closeCount.Load() != 0 {
			t.Fatalf("cached handle %d close count = %d, want 0 before cleanup", index, handles[index].closeCount.Load())
		}
	}
	pool.reset()
	_, handles = factory.snapshot()
	for index, handle := range handles {
		if handle.closeCount.Load() != 1 {
			t.Fatalf("handle %d final close count = %d, want exactly 1", index, handle.closeCount.Load())
		}
	}
	if live := factory.live.Load(); live != 0 {
		t.Fatalf("live handles after reset = %d, want 0", live)
	}
}

type trackingProvider struct {
	*Provider
	onNewJudge func()
}

func (p *trackingProvider) NewJudgeEvaluator(cfgJSON []byte, deps plugin.ProviderDeps) (plugin.JudgeEvaluator, plugin.EndpointTrust, string, error) {
	if p.onNewJudge != nil {
		p.onNewJudge()
	}
	return p.Provider.NewJudgeEvaluator(cfgJSON, deps)
}

func onnxTestConfigJSON(t *testing.T, modelPath string) []byte {
	t.Helper()
	return mustJSON(t, map[string]any{
		"model":            testModel,
		"backend":          "onnx",
		"model_path":       modelPath,
		"max_input_tokens": 64,
	})
}

func rpcJudgeProto(model string) *proto.JudgeRequest {
	return &proto.JudgeRequest{
		OperationId: "op-laya-rpc",
		Provider:    "laya",
		JudgeType:   "laya_noul",
		Kind:        string(plugin.JudgeKindNoul),
		Model:       model,
		Execution:   string(plugin.ExecutionPureNetworkIO),
		TimeoutNs:   int64(5 * time.Second),
		Text:        "The shipment is delayed by three days.",
		Criteria:    "Classify the message intent.",
		Causal: &proto.CausalEnvelope{
			ResourceKey:  "issue:42",
			EventId:      "evt-1",
			OperationId:  "op-laya-rpc",
			PlanRevision: "rev-1",
			AuthzEpoch:   1,
		},
	}
}

func TestQCRPCLifecycleRegression(t *testing.T) {
	oldPool := defaultNativeBackendPool
	oldFactory := ortBackendFactory
	started := make(chan struct{})
	release := make(chan struct{})
	factory := &instrumentedFactory{blockFirst: true, blockStarted: started, blockRelease: release}
	pool := newNativeBackendPool(1, factory.newBackend)
	defaultNativeBackendPool = pool
	ortBackendFactory = factory.newBackend
	t.Cleanup(func() {
		pool.reset()
		defaultNativeBackendPool = oldPool
		ortBackendFactory = oldFactory
	})

	bEntered := make(chan struct{})
	var newJudgeCalls atomic.Int32
	var bEnteredOnce sync.Once
	provider := &trackingProvider{Provider: NewProvider()}
	provider.onNewJudge = func() {
		if newJudgeCalls.Add(1) == 5 {
			bEnteredOnce.Do(func() { close(bEntered) })
		}
	}
	server := rpc.NewServer(provider)
	cfgA := onnxTestConfigJSON(t, "v1.onnx")
	prepareA := &proto.PrepareJudgeRequest{CfgJson: cfgA}
	for index := 0; index < 3; index++ {
		if _, err := server.PrepareJudge(context.Background(), prepareA); err != nil {
			t.Fatalf("PrepareJudge A #%d: %v", index+1, err)
		}
	}
	opened, handles := factory.snapshot()
	if opened != 1 || len(handles) != 1 || handles[0].closeCount.Load() != 0 {
		t.Fatalf("repeated prepare opened=%d closed=%d, want 1/0", opened, handles[0].closeCount.Load())
	}
	handleA := handles[0]

	type rpcEvalResult struct {
		resp *proto.EvaluateJudgeResponse
		err  error
	}
	evalA := make(chan rpcEvalResult, 1)
	go func() {
		resp, err := server.EvaluateJudge(context.Background(), &proto.EvaluateJudgeRequest{
			CfgJson: cfgA, Request: rpcJudgeProto(testModel),
		})
		evalA <- rpcEvalResult{resp: resp, err: err}
	}()
	<-started
	if handleA.closed.Load() || handleA.closeCount.Load() != 0 {
		t.Fatal("in-flight handle was closed before evaluation completed")
	}

	cfgB := onnxTestConfigJSON(t, "v2.onnx")
	prepareB := make(chan error, 1)
	go func() {
		_, err := server.PrepareJudge(context.Background(), &proto.PrepareJudgeRequest{CfgJson: cfgB})
		prepareB <- err
	}()
	<-bEntered
	opened, handles = factory.snapshot()
	if opened != 1 || handles[0].closeCount.Load() != 0 {
		t.Fatalf("while A borrowed opened=%d closed=%d, want 1/0", opened, handles[0].closeCount.Load())
	}

	close(release)
	resultA := <-evalA
	if resultA.err != nil {
		t.Fatalf("EvaluateJudge A: %v", resultA.err)
	}
	if resultA.resp == nil || resultA.resp.Envelope == nil || resultA.resp.Envelope.Outcome != string(plugin.JudgeOutcomeAnswered) {
		t.Fatalf("EvaluateJudge A response = %+v, want answered envelope", resultA.resp)
	}
	if err := <-prepareB; err != nil {
		t.Fatalf("PrepareJudge B: %v", err)
	}
	if handleA.closedWhileBlocked.Load() {
		t.Fatal("A observed Close while its native run was borrowed")
	}
	opened, handles = factory.snapshot()
	if opened != 2 || !handleA.closed.Load() || handleA.closeCount.Load() != 1 {
		t.Fatalf("after B opened=%d A closed=%v count=%d, want 2/true/1", opened, handleA.closed.Load(), handleA.closeCount.Load())
	}

	for index := 0; index < 65; index++ {
		cfg := onnxTestConfigJSON(t, fmt.Sprintf("churn-%03d.onnx", index))
		resp, err := server.EvaluateJudge(context.Background(), &proto.EvaluateJudgeRequest{
			CfgJson: cfg, Request: rpcJudgeProto(testModel),
		})
		if err != nil {
			t.Fatalf("churn EvaluateJudge %d: %v", index, err)
		}
		if resp == nil || resp.Envelope == nil || resp.Envelope.Outcome != string(plugin.JudgeOutcomeAnswered) {
			t.Fatalf("churn EvaluateJudge %d response = %+v, want answered", index, resp)
		}
	}
	opened, handles = factory.snapshot()
	closed := 0
	for _, handle := range handles {
		count := int(handle.closeCount.Load())
		closed += count
		if count > 1 {
			t.Fatalf("handle closed %d times, want at most once", count)
		}
	}
	if opened-closed > 1 {
		t.Fatalf("live native handles = %d (opened=%d closed=%d), want <= 1", opened-closed, opened, closed)
	}
	if closed != opened-1 {
		t.Fatalf("closed handles = %d, want %d (all evicted handles closed exactly once)", closed, opened-1)
	}
	for index, handle := range handles[:len(handles)-1] {
		if handle.closeCount.Load() != 1 {
			t.Fatalf("evicted handle %d close count = %d, want 1", index, handle.closeCount.Load())
		}
	}
	pool.reset()
	opened, handles = factory.snapshot()
	if opened != len(handles) {
		t.Fatalf("opened=%d handles=%d", opened, len(handles))
	}
	for index, handle := range handles {
		if handle.closeCount.Load() != 1 {
			t.Fatalf("handle %d final close count = %d, want exactly 1", index, handle.closeCount.Load())
		}
	}
}

func TestQCTokenizerModernAndMMBertShapes(t *testing.T) {
	dir := t.TempDir()
	modelPath := filepath.Join(dir, "model.onnx")
	if err := os.WriteFile(modelPath, []byte("offline fixture"), 0o600); err != nil {
		t.Fatalf("write model fixture: %v", err)
	}
	tokenizerJSON := `{
  "added_tokens": [
    {"id": 0, "content": "<unk>", "special": true},
    {"id": 1, "content": "<eos>", "special": true},
    {"id": 2, "content": "<bos>", "special": true},
    {"id": 3, "content": "<mask>", "special": false},
    {"id": 5, "content": "yes", "special": false},
    {"id": 6, "content": "no", "special": false},
    {"id": 17, "content": "<pad_custom>", "special": true}
  ],
  "model": {
    "type": "BPE",
    "unk_token": "<unk>",
    "vocab": {
      "<s>": 204, "</s>": 213,
      "a": 10, "b": 11, "ab": 12,
      "\n": 13, "\n\n": 14,
      "中": 15, "文": 16
    },
    "merges": ["a b", "\n \n"]
  }
}`
	tokenizerPath := filepath.Join(dir, "tokenizer.json")
	if err := os.WriteFile(tokenizerPath, []byte(tokenizerJSON), 0o600); err != nil {
		t.Fatalf("write tokenizer fixture: %v", err)
	}
	tokenizerConfig := `{"pad_token": "<pad_custom>"}`
	if err := os.WriteFile(filepath.Join(dir, "tokenizer_config.json"), []byte(tokenizerConfig), 0o600); err != nil {
		t.Fatalf("write tokenizer config fixture: %v", err)
	}

	tok, err := loadLocalTokenizer("", modelPath)
	if err != nil {
		t.Fatalf("loadLocalTokenizer: %v", err)
	}
	clsID, sepID, maskID, err := tok.SpecialTokenIDs()
	if err != nil {
		t.Fatalf("SpecialTokenIDs: %v", err)
	}
	if clsID != 2 || sepID != 1 || maskID != 3 {
		t.Fatalf("special IDs = (%d,%d,%d), want (<bos>=2,<eos>=1,<mask>=3) instead of vocab <s>/</s>", clsID, sepID, maskID)
	}
	if tok.PadTokenID() != 17 {
		t.Fatalf("PadTokenID = %d, want configured id 17", tok.PadTokenID())
	}
	yesID, noID, err := tok.VerbalizerIDs()
	if err != nil || yesID != 5 || noID != 6 {
		t.Fatalf("verbalizers = (%d,%d) err=%v, want (5,6)", yesID, noID, err)
	}
	encoded, err := tok.Encode("ab\n\n\n中文z")
	if err != nil {
		t.Fatalf("Encode: %v", err)
	}
	want := []int64{12, 14, 13, 15, 16, 0}
	if !equalInt64Slices(encoded, want) {
		t.Fatalf("Encode = %v, want %v (merge with newline tokens + CJK + unk)", encoded, want)
	}
}

func TestQCTokenizerAddedTokenWhitespaceRegression(t *testing.T) {
	dir := t.TempDir()
	writeTokenizer := func(name, raw string) string {
		t.Helper()
		path := filepath.Join(dir, name)
		if err := os.WriteFile(path, []byte(raw), 0o600); err != nil {
			t.Fatalf("write %s: %v", name, err)
		}
		return path
	}

	modernPath := writeTokenizer("modern_tokenizer.json", `{
  "added_tokens": [
    {"id": 7, "content": "[CLS]", "special": true},
    {"id": 8, "content": "[SEP]", "special": true},
    {"id": 9, "content": "[MASK]", "special": true},
    {"id": 10, "content": "   ", "normalized": true, "special": false},
    {"id": 11, "content": "yes", "special": false},
    {"id": 12, "content": "no", "special": false}
  ],
  "normalizer": {"type": "NFC"},
  "pre_tokenizer": {"type": "ByteLevel", "add_prefix_space": false, "use_regex": true},
  "model": {"type": "BPE", "vocab": {"Ġ": 1}, "merges": []}
}`)
	modern, err := loadLocalTokenizer(modernPath, "")
	if err != nil {
		t.Fatalf("load modern tokenizer: %v", err)
	}
	indentation, err := modern.Encode("   ")
	if err != nil {
		t.Fatalf("Encode(three spaces): %v", err)
	}
	if !equalInt64Slices(indentation, []int64{10}) {
		t.Fatalf("Encode(three spaces) = %v, want [10] (added indentation token, not [1 1 1])", indentation)
	}
	space, err := modern.Encode(" ")
	if err != nil {
		t.Fatalf("Encode(space): %v", err)
	}
	if !equalInt64Slices(space, []int64{1}) {
		t.Fatalf("Encode(space) = %v, want [1] (base ByteLevel space token)", space)
	}

	mmPath := writeTokenizer("mmbert_tokenizer.json", `{
  "added_tokens": [
    {"id": 0, "content": "<unk>", "special": true},
    {"id": 1, "content": "<s>", "special": true},
    {"id": 2, "content": "</s>", "special": true},
    {"id": 3, "content": "<mask>", "special": true},
    {"id": 10, "content": "\n\n", "special": false, "normalized": true},
    {"id": 11, "content": "yes", "special": false, "normalized": true},
    {"id": 12, "content": "no", "special": false, "normalized": true}
  ],
  "normalizer": {"type": "NFC"},
  "pre_tokenizer": {"type": "Metaspace", "replacement": "▁", "prepend_scheme": "first"},
  "model": {
    "type": "BPE",
    "vocab": {
      "▁": 20, "h": 21, "e": 22, "l": 23, "o": 24,
      "w": 25, "r": 26, "d": 27,
      "▁hello": 30, "world": 31
    },
    "merges": ["▁ h", "▁h e", "▁he l", "▁hel l", "▁hell o", "w o", "wo r", "wor l", "worl d"]
  }
}`)
	mm, err := loadLocalTokenizer(mmPath, "")
	if err != nil {
		t.Fatalf("load mmBERT tokenizer: %v", err)
	}
	betweenWords, err := mm.Encode("hello\n\nworld")
	if err != nil {
		t.Fatalf("Encode(hello\\n\\nworld): %v", err)
	}
	if !equalInt64Slices(betweenWords, []int64{30, 10, 31}) {
		t.Fatalf("Encode(hello\\n\\nworld) = %v, want [30 10 31] (▁hello, newline token, world after added token split)", betweenWords)
	}
	withSpace, err := mm.Encode("hello hello")
	if err != nil {
		t.Fatalf("Encode(hello hello): %v", err)
	}
	if !equalInt64Slices(withSpace, []int64{30, 30}) {
		t.Fatalf("Encode(hello hello) = %v, want [30 30]", withSpace)
	}

	flagsPath := writeTokenizer("flags_tokenizer.json", `{
  "added_tokens": [
    {"id": 0, "content": "<unk>", "special": true},
    {"id": 1, "content": "<s>", "special": true},
    {"id": 2, "content": "</s>", "special": true},
    {"id": 3, "content": "<mask>", "special": true},
    {"id": 10, "content": "yes", "special": false, "single_word": true},
    {"id": 11, "content": "no", "special": false},
    {"id": 30, "content": "TOKEN", "special": false, "lstrip": true, "rstrip": true, "normalized": true},
    {"id": 31, "content": "ABC", "special": false, "normalized": false},
    {"id": 32, "content": "XYZ", "special": false, "normalized": true}
  ],
  "normalizer": {"type": "Lowercase"},
  "model": {
    "type": "BPE",
    "vocab": {
      "a": 20, "b": 21, "c": 22, "x": 23, "y": 24, "z": 25, " ": 26, "e": 27, "s": 28
    },
    "merges": []
  }
}`)
	flagTok, err := loadLocalTokenizer(flagsPath, "")
	if err != nil {
		t.Fatalf("load flags tokenizer: %v", err)
	}
	cases := []struct {
		text string
		want []int64
	}{
		{"ayes", []int64{20, 24, 27, 28}},
		{"yes", []int64{10}},
		{"a  TOKEN  b", []int64{20, 30, 21}},
		{"ABC", []int64{31}},
		{"abc", []int64{20, 21, 22}},
		{"XYZ", []int64{32}},
		{"xyz", []int64{32}},
	}
	for _, tc := range cases {
		got, err := flagTok.Encode(tc.text)
		if err != nil {
			t.Fatalf("Encode(%q): %v", tc.text, err)
		}
		if !equalInt64Slices(got, tc.want) {
			t.Fatalf("Encode(%q) = %v, want %v", tc.text, got, tc.want)
		}
	}
}

func TestQCPreparedPlanConfigNormalization(t *testing.T) {
	row := PromptTokenRow{IDs: make([]int64, 12), MaskPos: 0, TargetIDs: []int64{1, 2}}
	plan := PreparedPromptBatch{Requests: []InferenceRequest{{Kind: plugin.JudgeKindNoul}}, Rows: []PromptTokenRow{row}, PromptTokens: 12}
	if err := validatePreparedPlan(plan, Config{}); err != nil {
		t.Fatalf("validatePreparedPlan with zero defaults: %v", err)
	}
	oversized := PreparedPromptBatch{
		Requests:     []InferenceRequest{{Kind: plugin.JudgeKindNoul}},
		Rows:         []PromptTokenRow{{IDs: make([]int64, 600), MaskPos: 0, TargetIDs: []int64{1, 2}}},
		PromptTokens: 600,
	}
	if err := validatePreparedPlan(oversized, Config{}); err == nil {
		t.Fatal("validatePreparedPlan with zero config accepted 600 tokens, want default 512 rejection")
	}
}

func TestQCOrtInputRoleClassification(t *testing.T) {
	cases := map[string]string{
		"input_ids":       inputRoleInputIDs,
		"attention_mask":  inputRoleAttentionMask,
		"token_type_ids":  inputRoleTokenTypes,
		"position_ids":    inputRolePositionIDs,
		"mask_positions":  inputRoleMaskPositions,
		"mask_index":      inputRoleMaskPositions,
		"target_ids":      inputRoleTargetIDs,
		"label_token_ids": inputRoleTargetIDs,
	}
	for name, want := range cases {
		if got := classifyORTInputRole(name); got != want {
			t.Fatalf("classifyORTInputRole(%q) = %q, want %q", name, got, want)
		}
	}
}
