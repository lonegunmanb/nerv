package replay

import (
	"context"
	"github.com/lonegunmanb/nerv/internal/spi"
)

// RecordedAction is the audit entry for an execute or reconcile call.
type RecordedAction struct {
	OperationID  string               `json:"operation_id"`
	Provider     string               `json:"provider"`
	ActionType   string               `json:"action_type"`
	Idempotency  spi.IdempotencyClass `json:"idempotency"`
	Execution    spi.ExecutionClass   `json:"execution"`
	Attempt      int                  `json:"attempt"`
	IsReconcile  bool                 `json:"is_reconcile"`
	PayloadJSON  []byte               `json:"payload_json"`
	Status       spi.ActionStatus     `json:"status"`
	RemoteRef    string               `json:"remote_ref,omitempty"`
	ErrorMessage string               `json:"error_message,omitempty"`
}

// ScriptedStep describes a receipt or transport failure for one call.
type ScriptedStep struct {
	Status       spi.ActionStatus
	RemoteRef    string
	ErrorMessage string
	TransportErr error
}

// FakeActionRunner is the offline runner seam for replay.
type FakeActionRunner struct{ kind string }

var _ spi.ActionRunner = (*FakeActionRunner)(nil)

// FakeRunnerOption configures the fake runner.
type FakeRunnerOption func(*FakeActionRunner)

func NewFakeActionRunner(opts ...FakeRunnerOption) *FakeActionRunner {
	runner := &FakeActionRunner{kind: "fake_local"}
	for _, opt := range opts {
		opt(runner)
	}
	return runner
}

func WithRunnerKind(kind string) FakeRunnerOption {
	return func(runner *FakeActionRunner) { runner.kind = kind }
}

func WithExecuteScript(_ string, _ ...ScriptedStep) FakeRunnerOption {
	return func(*FakeActionRunner) {}
}

func WithReconcileScript(_ string, _ ...ScriptedStep) FakeRunnerOption {
	return func(*FakeActionRunner) {}
}

func (r *FakeActionRunner) Kind() string { return r.kind }

func (*FakeActionRunner) Execute(context.Context, spi.ActionRequest) (spi.ActionReceipt, error) {
	return spi.ActionReceipt{}, errReplayPending
}

func (*FakeActionRunner) Reconcile(context.Context, string, string) (spi.ActionReceipt, error) {
	return spi.ActionReceipt{}, errReplayPending
}

func (*FakeActionRunner) Recorded() []RecordedAction { return nil }
