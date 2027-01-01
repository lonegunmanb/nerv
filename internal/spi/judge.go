package spi

import (
	"context"
	"fmt"
	"sort"
	"time"

	"github.com/lonegunmanb/nerv/internal/protocol"
)

// JudgeKind identifies the answer family requested from a Speed 1 judge.
type JudgeKind string

const (
	JudgeKindNoul   JudgeKind = "noul"
	JudgeKindChoice JudgeKind = "choice"
	JudgeKindScore  JudgeKind = "score"
)

// JudgeRequest is the immutable request passed to a JudgeEvaluator.
type JudgeRequest struct {
	OperationID string
	Provider    string
	JudgeType   string
	Kind        JudgeKind
	Model       string
	Execution   ExecutionClass
	Timeout     time.Duration
	Text        string
	Criteria    string
	Options     []string
	Questions   map[string]string
	Causal      protocol.CausalEnvelope
}

func isValidJudgeKind(kind JudgeKind) bool {
	switch kind {
	case JudgeKindNoul, JudgeKindChoice, JudgeKindScore:
		return true
	default:
		return false
	}
}

func validateJudgeOptions(options []string) error {
	if len(options) < 2 {
		return fmt.Errorf("spi: choice judge requires at least 2 options")
	}
	for index, option := range options {
		if err := requireNonBlank(fmt.Sprintf("option %d", index), option); err != nil {
			return err
		}
	}
	return nil
}

func validateJudgeQuestions(questions map[string]string) error {
	keys := make([]string, 0, len(questions))
	for key := range questions {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	for _, key := range keys {
		value := questions[key]
		if err := requireNonBlank("question key", key); err != nil {
			return err
		}
		if err := requireNonBlank(fmt.Sprintf("question %q", key), value); err != nil {
			return err
		}
	}
	return nil
}

// Validate checks all required fields, enums, and kind-specific constraints.
func (r JudgeRequest) Validate() error {
	if err := r.Causal.Validate(); err != nil {
		return fmt.Errorf("spi: judge request causal envelope: %w", err)
	}
	for _, field := range []struct {
		name  string
		value string
	}{
		{"operation ID", r.OperationID},
		{"provider", r.Provider},
		{"judge type", r.JudgeType},
		{"model", r.Model},
		{"text", r.Text},
	} {
		if err := requireNonBlank(field.name, field.value); err != nil {
			return err
		}
	}
	if !isValidJudgeKind(r.Kind) {
		return fmt.Errorf("spi: unknown judge kind %q", r.Kind)
	}
	if !isValidExecutionClass(r.Execution) {
		return fmt.Errorf("spi: unknown execution class %q", r.Execution)
	}
	if r.Timeout < 0 {
		return fmt.Errorf("spi: timeout %s must not be negative", r.Timeout)
	}
	if r.Kind == JudgeKindChoice {
		if err := validateJudgeOptions(r.Options); err != nil {
			return err
		}
	}
	if len(r.Questions) > 0 {
		if err := validateJudgeQuestions(r.Questions); err != nil {
			return err
		}
	}
	return nil
}

// JudgeEvaluator is the Speed 1 probabilistic evaluation SPI.
type JudgeEvaluator interface {
	Evaluate(ctx context.Context, req JudgeRequest) (protocol.JudgeResultEnvelope, error)
	Kind() string
}
