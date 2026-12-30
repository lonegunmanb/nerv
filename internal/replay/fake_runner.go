package replay

import (
	"bytes"
	"context"
	"slices"
	"sync"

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
type FakeActionRunner struct {
	kind             string
	mu               sync.Mutex
	executeScripts   map[string][]ScriptedStep
	reconcileScripts map[string][]ScriptedStep
	executeIndexes   map[string]int
	reconcileIndexes map[string]int
	attempts         map[string]int
	metadata         map[string]RecordedAction
	recorded         []RecordedAction
}

var _ spi.ActionRunner = (*FakeActionRunner)(nil)

// FakeRunnerOption configures the fake runner.
type FakeRunnerOption func(*FakeActionRunner)

func NewFakeActionRunner(opts ...FakeRunnerOption) *FakeActionRunner {
	runner := &FakeActionRunner{
		kind:             "fake_local",
		executeScripts:   make(map[string][]ScriptedStep),
		reconcileScripts: make(map[string][]ScriptedStep),
		executeIndexes:   make(map[string]int),
		reconcileIndexes: make(map[string]int),
		attempts:         make(map[string]int),
		metadata:         make(map[string]RecordedAction),
		recorded:         make([]RecordedAction, 0),
	}
	for _, opt := range opts {
		if opt != nil {
			opt(runner)
		}
	}
	return runner
}

func WithRunnerKind(kind string) FakeRunnerOption {
	return func(runner *FakeActionRunner) { runner.kind = kind }
}

func WithExecuteScript(key string, steps ...ScriptedStep) FakeRunnerOption {
	return func(runner *FakeActionRunner) {
		if runner.executeScripts == nil {
			runner.executeScripts = make(map[string][]ScriptedStep)
		}
		runner.executeScripts[key] = slices.Clone(steps)
	}
}

func WithReconcileScript(key string, steps ...ScriptedStep) FakeRunnerOption {
	return func(runner *FakeActionRunner) {
		if runner.reconcileScripts == nil {
			runner.reconcileScripts = make(map[string][]ScriptedStep)
		}
		runner.reconcileScripts[key] = slices.Clone(steps)
	}
}

func (r *FakeActionRunner) Kind() string { return r.kind }

func (r *FakeActionRunner) Execute(ctx context.Context, req spi.ActionRequest) (spi.ActionReceipt, error) {
	if err := ctx.Err(); err != nil {
		return spi.ActionReceipt{}, err
	}
	r.mu.Lock()
	defer r.mu.Unlock()

	operationID := req.Causal.OperationID
	r.attempts[operationID]++
	attempt := r.attempts[operationID]
	step, scripted := r.nextStepLocked(r.executeScripts, r.executeIndexes, operationID, req.Provider+"."+req.ActionType)

	audit := RecordedAction{
		OperationID:  operationID,
		Provider:     req.Provider,
		ActionType:   req.ActionType,
		Idempotency:  req.Idempotency,
		Execution:    req.Execution,
		Attempt:      attempt,
		IsReconcile:  false,
		PayloadJSON:  bytes.Clone(req.PayloadJSON),
		Status:       spi.ActionStatusSucceeded,
		RemoteRef:    "fake:" + operationID,
		ErrorMessage: "",
	}
	var receipt spi.ActionReceipt
	var callErr error
	if scripted {
		status := step.Status
		if status == "" {
			status = spi.ActionStatusSucceeded
		}
		audit.Status = status
		audit.RemoteRef = step.RemoteRef
		audit.ErrorMessage = step.ErrorMessage
		if step.TransportErr != nil {
			audit.Status = spi.ActionStatusUnknown
			audit.ErrorMessage = step.TransportErr.Error()
			callErr = step.TransportErr
		} else {
			receipt = spi.ActionReceipt{
				OperationID:  operationID,
				Status:       status,
				RemoteRef:    step.RemoteRef,
				ErrorMessage: step.ErrorMessage,
			}
		}
	} else {
		receipt = spi.ActionReceipt{
			OperationID: operationID,
			Status:      spi.ActionStatusSucceeded,
			RemoteRef:   "fake:" + operationID,
		}
	}
	r.metadata[operationID] = audit
	r.recorded = append(r.recorded, cloneRecordedAction(audit))
	return receipt, callErr
}

func (r *FakeActionRunner) Reconcile(ctx context.Context, operationID string, remoteRef string) (spi.ActionReceipt, error) {
	if err := ctx.Err(); err != nil {
		return spi.ActionReceipt{}, err
	}
	r.mu.Lock()
	defer r.mu.Unlock()

	base := r.metadata[operationID]
	audit := RecordedAction{
		OperationID:  operationID,
		Provider:     base.Provider,
		ActionType:   base.ActionType,
		Idempotency:  base.Idempotency,
		Execution:    base.Execution,
		Attempt:      0,
		IsReconcile:  true,
		PayloadJSON:  bytes.Clone(base.PayloadJSON),
		Status:       spi.ActionStatusSucceeded,
		RemoteRef:    "fake:" + operationID,
		ErrorMessage: "",
	}
	fallbackKey := base.Provider + "." + base.ActionType
	step, scripted := r.nextStepLocked(r.reconcileScripts, r.reconcileIndexes, operationID, fallbackKey)
	var receipt spi.ActionReceipt
	var callErr error
	if scripted {
		status := step.Status
		if status == "" {
			status = spi.ActionStatusSucceeded
		}
		audit.Status = status
		audit.RemoteRef = step.RemoteRef
		audit.ErrorMessage = step.ErrorMessage
		if step.TransportErr != nil {
			audit.Status = spi.ActionStatusUnknown
			audit.ErrorMessage = step.TransportErr.Error()
			callErr = step.TransportErr
		} else {
			receipt = spi.ActionReceipt{
				OperationID:  operationID,
				Status:       status,
				RemoteRef:    step.RemoteRef,
				ErrorMessage: step.ErrorMessage,
			}
		}
	} else {
		receipt = spi.ActionReceipt{
			OperationID: operationID,
			Status:      spi.ActionStatusSucceeded,
			RemoteRef:   "fake:" + operationID,
		}
	}
	if remoteRef != "" && receipt.RemoteRef == "" {
		receipt.RemoteRef = remoteRef
	}
	r.recorded = append(r.recorded, cloneRecordedAction(audit))
	return receipt, callErr
}

func (r *FakeActionRunner) nextStepLocked(scripts map[string][]ScriptedStep, indexes map[string]int, operationID, fallbackKey string) (ScriptedStep, bool) {
	key := operationID
	steps, ok := scripts[key]
	if !ok {
		key = fallbackKey
		steps, ok = scripts[key]
	}
	if !ok || len(steps) == 0 {
		return ScriptedStep{}, false
	}
	index := indexes[key]
	if index >= len(steps) {
		index = len(steps) - 1
	}
	indexes[key] = index + 1
	return steps[index], true
}

func (r *FakeActionRunner) Recorded() []RecordedAction {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]RecordedAction, len(r.recorded))
	for i, action := range r.recorded {
		out[i] = cloneRecordedAction(action)
	}
	return out
}

func cloneRecordedAction(in RecordedAction) RecordedAction {
	out := in
	out.PayloadJSON = bytes.Clone(in.PayloadJSON)
	return out
}
