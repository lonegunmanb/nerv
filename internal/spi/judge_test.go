package spi_test

import (
	"context"
	"errors"
	"reflect"
	"testing"
	"time"

	"github.com/lonegunmanb/nerv/internal/protocol"
	"github.com/lonegunmanb/nerv/internal/spi"
)

var (
	_ func(spi.JudgeEvaluator, context.Context, spi.JudgeRequest) (protocol.JudgeResultEnvelope, error) = spi.JudgeEvaluator.Evaluate
	_ func(spi.JudgeEvaluator) string                                                                   = spi.JudgeEvaluator.Kind
)

type fakeJudgeEvaluator struct {
	kind     string
	received *spi.JudgeRequest
	envelope protocol.JudgeResultEnvelope
	err      error
}

func (f *fakeJudgeEvaluator) Evaluate(_ context.Context, req spi.JudgeRequest) (protocol.JudgeResultEnvelope, error) {
	if f.received != nil {
		*f.received = req
	}
	return f.envelope, f.err
}

func (f *fakeJudgeEvaluator) Kind() string {
	return f.kind
}

func validJudgeRequest() spi.JudgeRequest {
	return spi.JudgeRequest{
		OperationID: "op-judge-7",
		Provider:    "typesafe",
		JudgeType:   "typesafe_noul",
		Kind:        spi.JudgeKindNoul,
		Model:       "typesafe-noul-2026-01-01",
		Execution:   spi.ExecutionPureNetworkIO,
		Timeout:     0,
		Text:        "Does this mention a delay?",
		Criteria:    "delay",
		Questions:   map[string]string{"mentions_delay": "Does it mention a delay?"},
		Causal: protocol.CausalEnvelope{
			ResourceKey: "repo/7", EventID: "evt-7", OperationID: "op-judge-7",
			PlanRevision: "rev-1", SnapshotRevision: 1, AuthzEpoch: 1,
		},
	}
}

type judgeRequestCase struct {
	name    string
	change  func(*spi.JudgeRequest)
	invalid bool
}

func TestJudgeRequestValidate(t *testing.T) {
	t.Parallel()
	if spi.JudgeKindNoul != "noul" || spi.JudgeKindChoice != "choice" || spi.JudgeKindScore != "score" {
		t.Fatalf("unexpected judge kinds: %q %q %q", spi.JudgeKindNoul, spi.JudgeKindChoice, spi.JudgeKindScore)
	}
	cases := []judgeRequestCase{
		{name: "valid noul", invalid: false},
		{name: "positive timeout", change: func(r *spi.JudgeRequest) { r.Timeout = time.Second }, invalid: false},
		{name: "empty questions", change: func(r *spi.JudgeRequest) { r.Questions = map[string]string{} }, invalid: false},
		{name: "nil questions", change: func(r *spi.JudgeRequest) { r.Questions = nil }, invalid: false},
		{name: "complex offload enum is valid request", change: func(r *spi.JudgeRequest) { r.Execution = spi.ExecutionComplexOffload }, invalid: false},
		{name: "valid choice", change: func(r *spi.JudgeRequest) {
			r.Kind, r.Options = spi.JudgeKindChoice, []string{"bug_report", "question"}
		}, invalid: false},
		{name: "valid score", change: func(r *spi.JudgeRequest) { r.Kind = spi.JudgeKindScore }, invalid: false},
		{name: "invalid causal resource", change: func(r *spi.JudgeRequest) { r.Causal.ResourceKey = " \t" }, invalid: true},
		{name: "invalid causal event", change: func(r *spi.JudgeRequest) { r.Causal.EventID = "" }, invalid: true},
		{name: "invalid causal epoch", change: func(r *spi.JudgeRequest) { r.Causal.AuthzEpoch = 0 }, invalid: true},
		{name: "blank operation ID", change: func(r *spi.JudgeRequest) { r.OperationID = " \t" }, invalid: true},
		{name: "blank provider", change: func(r *spi.JudgeRequest) { r.Provider = "\n" }, invalid: true},
		{name: "blank judge type", change: func(r *spi.JudgeRequest) { r.JudgeType = " " }, invalid: true},
		{name: "blank model", change: func(r *spi.JudgeRequest) { r.Model = "\t" }, invalid: true},
		{name: "blank text", change: func(r *spi.JudgeRequest) { r.Text = "  " }, invalid: true},
		{name: "empty kind", change: func(r *spi.JudgeRequest) { r.Kind = "" }, invalid: true},
		{name: "unknown kind", change: func(r *spi.JudgeRequest) { r.Kind = "rank" }, invalid: true},
		{name: "empty execution", change: func(r *spi.JudgeRequest) { r.Execution = "" }, invalid: true},
		{name: "unknown execution", change: func(r *spi.JudgeRequest) { r.Execution = "local_gpu" }, invalid: true},
		{name: "negative timeout", change: func(r *spi.JudgeRequest) { r.Timeout = -time.Nanosecond }, invalid: true},
		{name: "choice without options", change: func(r *spi.JudgeRequest) {
			r.Kind, r.Options = spi.JudgeKindChoice, nil
		}, invalid: true},
		{name: "choice with one option", change: func(r *spi.JudgeRequest) {
			r.Kind, r.Options = spi.JudgeKindChoice, []string{"only"}
		}, invalid: true},
		{name: "choice with blank second option", change: func(r *spi.JudgeRequest) {
			r.Kind, r.Options = spi.JudgeKindChoice, []string{"bug_report", " \t"}
		}, invalid: true},
		{name: "choice with blank first option", change: func(r *spi.JudgeRequest) {
			r.Kind, r.Options = spi.JudgeKindChoice, []string{"", "question"}
		}, invalid: true},
		{name: "choice with three options one blank", change: func(r *spi.JudgeRequest) {
			r.Kind, r.Options = spi.JudgeKindChoice, []string{"a", "b", " "}
		}, invalid: true},
		{name: "question blank key", change: func(r *spi.JudgeRequest) {
			r.Questions = map[string]string{" \t": "valid"}
		}, invalid: true},
		{name: "question blank value", change: func(r *spi.JudgeRequest) {
			r.Questions = map[string]string{"valid": " \t"}
		}, invalid: true},
		{name: "question both blank", change: func(r *spi.JudgeRequest) {
			r.Questions = map[string]string{"": ""}
		}, invalid: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			req := validJudgeRequest()
			if tc.change != nil {
				tc.change(&req)
			}
			err := req.Validate()
			if (err != nil) != tc.invalid {
				t.Fatalf("Validate() error = %v, want error: %t", err, tc.invalid)
			}
		})
	}
}

func TestJudgeLocalSafetyGate(t *testing.T) {
	t.Parallel()
	if err := spi.RequireLocalSafe(spi.ExecutionPureNetworkIO); err != nil {
		t.Fatalf("pure network IO blocked: %v", err)
	}
	if err := spi.RequireLocalSafe(spi.ExecutionComplexOffload); !errors.Is(err, spi.ErrNibRequired) {
		t.Fatalf("complex offload error = %v, want ErrNibRequired", err)
	}
	if err := spi.RequireLocalSafe(spi.ExecutionClass("unknown")); !errors.Is(err, spi.ErrNibRequired) {
		t.Fatalf("unknown execution error = %v, want ErrNibRequired", err)
	}

	req := validJudgeRequest()
	req.Execution = spi.ExecutionComplexOffload
	if err := req.Validate(); err != nil {
		t.Fatalf("complex offload should be a valid enum at request validation: %v", err)
	}
	if err := spi.RequireLocalSafe(req.Execution); !errors.Is(err, spi.ErrNibRequired) {
		t.Fatalf("RequireLocalSafe() = %v, want ErrNibRequired", err)
	}
}

func TestJudgeEvaluatorContract(t *testing.T) {
	t.Parallel()
	req := validJudgeRequest()
	expected := protocol.JudgeResultEnvelope{
		OperationID: req.OperationID,
		Model:       req.Model,
		Outcome:     protocol.JudgeOutcomeAbstain,
		ObservedAt:  time.Unix(200, 0).UTC(),
	}
	var received spi.JudgeRequest
	var evaluator spi.JudgeEvaluator = &fakeJudgeEvaluator{kind: "typesafe", received: &received, envelope: expected}
	if got := evaluator.Kind(); got != "typesafe" {
		t.Fatalf("Kind() = %q, want typesafe", got)
	}
	got, err := evaluator.Evaluate(t.Context(), req)
	if err != nil {
		t.Fatalf("Evaluate() error = %v", err)
	}
	if !reflect.DeepEqual(got, expected) {
		t.Fatalf("Evaluate() = %+v, want %+v", got, expected)
	}
	if !reflect.DeepEqual(received, req) {
		t.Fatalf("Evaluate() received %+v, want %+v", received, req)
	}
}

func TestJudgeSPI_Adversarial(t *testing.T) {
	// Probe 1: N/A (answer-family math is pure protocol and covered by internal/protocol TestJudgeProtocol_Adversarial).
	// Probe 2: locked_model_and_local_safety covers blank Model/Text, invalid Causal, choice options, negative timeout, and RequireLocalSafe.
	// Probe 3: N/A (SPI request is a flat value DTO with no shared container, cache, or quota).
	// Probe 4: N/A (SPI has no I/O or persistence to roll back; real egress redaction is covered in internal/policy).
	// Probe 5: N/A (import boundaries are exercised by internal/policy TestConstitutionAndJudgeProtocol_Adversarial).
	t.Parallel()
	t.Run("locked_model_and_local_safety", func(t *testing.T) {
		t.Parallel()
		req := validJudgeRequest()
		req.Model = ""
		if err := req.Validate(); err == nil {
			t.Fatal("blank model accepted")
		}
		req = validJudgeRequest()
		req.Text = " \t"
		if err := req.Validate(); err == nil {
			t.Fatal("blank text accepted")
		}
		req = validJudgeRequest()
		req.Causal.AuthzEpoch = 0
		if err := req.Validate(); err == nil {
			t.Fatal("invalid causal envelope accepted")
		}
		req = validJudgeRequest()
		req.Kind = spi.JudgeKindChoice
		req.Options = []string{"only"}
		if err := req.Validate(); err == nil {
			t.Fatal("choice with fewer than two options accepted")
		}
		req = validJudgeRequest()
		req.Timeout = -time.Second
		if err := req.Validate(); err == nil {
			t.Fatal("negative timeout accepted")
		}
		if err := spi.RequireLocalSafe(spi.ExecutionComplexOffload); !errors.Is(err, spi.ErrNibRequired) {
			t.Fatalf("complex offload not blocked by RequireLocalSafe: %v", err)
		}
	})
}
