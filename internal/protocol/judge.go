package protocol

import (
	"fmt"
	"math"
	"sort"
	"strings"
	"time"
)

// JudgeOutcome is the closed five-state outcome of a Speed 1 judge evaluation.
type JudgeOutcome string

const (
	JudgeOutcomeAnswered JudgeOutcome = "answered"
	JudgeOutcomeAbstain  JudgeOutcome = "abstain"
	JudgeOutcomeTimeout  JudgeOutcome = "timeout"
	JudgeOutcomeError    JudgeOutcome = "error"
	JudgeOutcomeStale    JudgeOutcome = "stale"
)

// ProbAnswer carries one binary probability or a parallel map of independent Noul probabilities.
type ProbAnswer struct {
	Prob  *float64           `json:"prob,omitempty"`
	Probs map[string]float64 `json:"probs,omitempty"`
}

// ClassAnswer carries a normalized discrete class distribution and its argmax label.
type ClassAnswer struct {
	Distribution map[string]float64 `json:"distribution"`
	TopLabel     string             `json:"top_label"`
}

// ScoreKind distinguishes ordinal rating distributions from unbounded scalar scores.
type ScoreKind string

const (
	ScoreKindOrdinal ScoreKind = "ordinal"
	ScoreKindScalar  ScoreKind = "scalar"
)

// ScoreAnswer carries a finite scalar value, confidence, and optional ordinal distribution.
type ScoreAnswer struct {
	Kind         ScoreKind          `json:"kind"`
	Value        float64            `json:"value"`
	Confidence   float64            `json:"confidence"`
	Distribution map[string]float64 `json:"distribution,omitempty"`
}

// JudgeAnswer is a closed sum type over the three probability answer families.
type JudgeAnswer struct {
	Prob  *ProbAnswer  `json:"prob,omitempty"`
	Class *ClassAnswer `json:"class,omitempty"`
	Score *ScoreAnswer `json:"score,omitempty"`
}

// JudgeResultEnvelope is the immutable result envelope returned by judge evaluators.
type JudgeResultEnvelope struct {
	OperationID      string       `json:"operation_id"`
	Model            string       `json:"model"`
	Outcome          JudgeOutcome `json:"outcome"`
	Answer           *JudgeAnswer `json:"answer,omitempty"`
	ErrorMessage     string       `json:"error_message,omitempty"`
	LatencyMS        int64        `json:"latency_ms"`
	PromptTokens     int          `json:"prompt_tokens,omitempty"`
	CompletionTokens int          `json:"completion_tokens,omitempty"`
	CostUSD          float64      `json:"cost_usd,omitempty"`
	ObservedAt       time.Time    `json:"observed_at"`
}

const distributionTolerance = 1e-3

func validateProbability(name string, value float64) error {
	if math.IsNaN(value) || math.IsInf(value, 0) || value < 0 || value > 1 {
		return fmt.Errorf("protocol: %s probability %v must be finite and within [0, 1]", name, value)
	}
	return nil
}

func sortedFloatMapKeys(values map[string]float64) []string {
	keys := make([]string, 0, len(values))
	for key := range values {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	return keys
}

func validateDistribution(name string, distribution map[string]float64) error {
	if len(distribution) == 0 {
		return fmt.Errorf("protocol: %s distribution must not be empty", name)
	}
	sum := 0.0
	for _, label := range sortedFloatMapKeys(distribution) {
		probability := distribution[label]
		if err := validateProbability(fmt.Sprintf("%s label %q", name, label), probability); err != nil {
			return err
		}
		sum += probability
	}
	if math.Abs(sum-1.0) > distributionTolerance {
		return fmt.Errorf("protocol: %s distribution sum %v must be within %g of 1.0", name, sum, distributionTolerance)
	}
	return nil
}

// Validate checks that exactly one probability form is present and every value is valid.
func (p ProbAnswer) Validate() error {
	hasProb := p.Prob != nil
	hasProbs := len(p.Probs) > 0
	if hasProb == hasProbs {
		return fmt.Errorf("protocol: prob answer must set exactly one of prob or non-empty probs")
	}
	if hasProb {
		return validateProbability("prob", *p.Prob)
	}
	for _, key := range sortedFloatMapKeys(p.Probs) {
		probability := p.Probs[key]
		if err := validateProbability(fmt.Sprintf("probs[%q]", key), probability); err != nil {
			return err
		}
	}
	return nil
}

// Validate checks a normalized distribution and its argmax top label.
func (c ClassAnswer) Validate() error {
	if err := validateDistribution("class", c.Distribution); err != nil {
		return err
	}
	if strings.TrimSpace(c.TopLabel) == "" {
		return fmt.Errorf("protocol: class top label must not be blank")
	}
	topProbability, ok := c.Distribution[c.TopLabel]
	if !ok {
		return fmt.Errorf("protocol: class top label %q is not in the distribution", c.TopLabel)
	}
	for _, label := range sortedFloatMapKeys(c.Distribution) {
		probability := c.Distribution[label]
		if topProbability+1e-9 < probability {
			return fmt.Errorf("protocol: class top label %q (probability %v) is not the argmax; label %q has %v", c.TopLabel, topProbability, label, probability)
		}
	}
	return nil
}

// TopProb returns the probability of the declared top label.
func (c ClassAnswer) TopProb() float64 {
	return c.Distribution[c.TopLabel]
}

// Validate checks the score kind, finite value, confidence, and kind-specific distribution rules.
func (s ScoreAnswer) Validate() error {
	if math.IsNaN(s.Value) || math.IsInf(s.Value, 0) {
		return fmt.Errorf("protocol: score value %v must be finite", s.Value)
	}
	if err := validateProbability("score confidence", s.Confidence); err != nil {
		return err
	}
	switch s.Kind {
	case ScoreKindOrdinal:
		return validateDistribution("ordinal score", s.Distribution)
	case ScoreKindScalar:
		if len(s.Distribution) != 0 {
			return fmt.Errorf("protocol: scalar score must not carry a distribution")
		}
		return nil
	default:
		return fmt.Errorf("protocol: unknown score kind %q", s.Kind)
	}
}

// Validate checks that exactly one answer family is populated and valid.
func (a JudgeAnswer) Validate() error {
	set := 0
	if a.Prob != nil {
		set++
	}
	if a.Class != nil {
		set++
	}
	if a.Score != nil {
		set++
	}
	if set != 1 {
		return fmt.Errorf("protocol: judge answer must set exactly one of prob, class, or score")
	}
	if a.Prob != nil {
		return a.Prob.Validate()
	}
	if a.Class != nil {
		return a.Class.Validate()
	}
	return a.Score.Validate()
}

// EvalValue projects the answer onto the scalar or object shape consumed by lang unpack functions.
func (a JudgeAnswer) EvalValue() any {
	if a.Prob != nil {
		if a.Prob.Prob != nil {
			return *a.Prob.Prob
		}
		if len(a.Prob.Probs) > 0 {
			return cloneFloatMap(a.Prob.Probs)
		}
		return nil
	}
	if a.Class != nil {
		distribution := cloneFloatMap(a.Class.Distribution)
		return map[string]any{
			"class":        a.Class.TopLabel,
			"label":        a.Class.TopLabel,
			"top_label":    a.Class.TopLabel,
			"prob":         a.Class.TopProb(),
			"distribution": distribution,
		}
	}
	if a.Score != nil {
		return a.Score.Value
	}
	return nil
}

func cloneFloatMap(src map[string]float64) map[string]float64 {
	if src == nil {
		return nil
	}
	dst := make(map[string]float64, len(src))
	for key, value := range src {
		dst[key] = value
	}
	return dst
}

func cloneFloatPtr(src *float64) *float64 {
	if src == nil {
		return nil
	}
	value := *src
	return &value
}

// Clone deep-copies the probability pointer and map.
func (p ProbAnswer) Clone() ProbAnswer {
	return ProbAnswer{Prob: cloneFloatPtr(p.Prob), Probs: cloneFloatMap(p.Probs)}
}

// Clone deep-copies the class distribution.
func (c ClassAnswer) Clone() ClassAnswer {
	return ClassAnswer{Distribution: cloneFloatMap(c.Distribution), TopLabel: c.TopLabel}
}

// Clone deep-copies the score distribution.
func (s ScoreAnswer) Clone() ScoreAnswer {
	return ScoreAnswer{
		Kind:         s.Kind,
		Value:        s.Value,
		Confidence:   s.Confidence,
		Distribution: cloneFloatMap(s.Distribution),
	}
}

// Clone deep-copies all nested answer pointers and maps.
func (a JudgeAnswer) Clone() JudgeAnswer {
	var out JudgeAnswer
	if a.Prob != nil {
		cloned := a.Prob.Clone()
		out.Prob = &cloned
	}
	if a.Class != nil {
		cloned := a.Class.Clone()
		out.Class = &cloned
	}
	if a.Score != nil {
		cloned := a.Score.Clone()
		out.Score = &cloned
	}
	return out
}

// Validate enforces the five-state outcome/answer exclusivity and telemetry invariants.
func (e JudgeResultEnvelope) Validate() error {
	switch e.Outcome {
	case JudgeOutcomeAnswered:
		if e.Answer == nil {
			return fmt.Errorf("protocol: answered outcome requires an answer")
		}
		if err := e.Answer.Validate(); err != nil {
			return err
		}
	case JudgeOutcomeAbstain, JudgeOutcomeTimeout, JudgeOutcomeError, JudgeOutcomeStale:
		if e.Answer != nil {
			return fmt.Errorf("protocol: outcome %q must not carry an answer", e.Outcome)
		}
	default:
		return fmt.Errorf("protocol: unknown judge outcome %q", e.Outcome)
	}
	if e.LatencyMS < 0 {
		return fmt.Errorf("protocol: latency_ms %d must not be negative", e.LatencyMS)
	}
	if e.PromptTokens < 0 {
		return fmt.Errorf("protocol: prompt_tokens %d must not be negative", e.PromptTokens)
	}
	if e.CompletionTokens < 0 {
		return fmt.Errorf("protocol: completion_tokens %d must not be negative", e.CompletionTokens)
	}
	if math.IsNaN(e.CostUSD) || math.IsInf(e.CostUSD, 0) || e.CostUSD < 0 {
		return fmt.Errorf("protocol: cost_usd %v must be finite and non-negative", e.CostUSD)
	}
	if e.ObservedAt.IsZero() {
		return fmt.Errorf("protocol: observed_at must not be zero")
	}
	return nil
}

// Clone deep-copies the nested answer and maps without mutating the receiver.
func (e JudgeResultEnvelope) Clone() JudgeResultEnvelope {
	out := e
	if e.Answer != nil {
		cloned := e.Answer.Clone()
		out.Answer = &cloned
	}
	return out
}
