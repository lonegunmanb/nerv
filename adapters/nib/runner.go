package nibadapter

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"path"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/lonegunmanb/nerv/internal/protocol"
	"github.com/lonegunmanb/nerv/internal/spi"
	"github.com/lonegunmanb/nerv/pkg/plugin"
	nibprovider "github.com/lonegunmanb/nerv/providers/nib"
	nibtask "github.com/lonegunmanb/sofa/nib/actor/task"
	nibclient "github.com/lonegunmanb/sofa/nib/client"
	nibmodel "github.com/lonegunmanb/sofa/nib/model"
)

const (
	maxLocalActionOwnership = 4096
	workerLostReason        = "WORKER_LOST"
)

type NibActionRunner struct {
	adapter     *Adapter
	mu          sync.Mutex
	localOps    map[string]struct{}
	localOrder  []string
	maxLocalOps int
}

var _ spi.ActionRunner = (*NibActionRunner)(nil)

type localOperationBinder interface {
	BindOperation(operationID, provider, actionType string) error
}

func (*NibActionRunner) Kind() string {
	return "nib"
}

func (r *NibActionRunner) Execute(ctx context.Context, req spi.ActionRequest) (spi.ActionReceipt, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := req.Validate(); err != nil {
		return r.receipt(req.Causal.OperationID, spi.ActionStatusUnknown, "", err.Error()), err
	}
	if req.Execution == spi.ExecutionPureNetworkIO && r.adapter.cfg.LocalActions != nil {
		// A durable local route means an earlier attempt already dispatched
		// this operation. Reconcile it instead of issuing a second external
		// mutation after a cold restart, even when no remote ref was persisted.
		if provider, actionType, owned, lookupErr := r.lookupLocalRoute(ctx, req.Causal.OperationID, req.Provider, req.ActionType); lookupErr != nil {
			return r.receipt(req.Causal.OperationID, spi.ActionStatusUnknown, "", lookupErr.Error()), lookupErr
		} else if owned {
			r.rememberLocal(req.Causal.OperationID)
			return r.reconcileLocal(ctx, req.Causal.OperationID, "", provider, actionType)
		}
		r.rememberLocal(req.Causal.OperationID)
		return r.adapter.cfg.LocalActions.Execute(ctx, req)
	}

	operationID := req.Causal.OperationID
	canonicalID := DeterministicTaskID(kindReflex, operationID)
	wireID := NativeTaskID(kindReflex, operationID)
	started := time.Now()
	spec, err := buildActionTaskSpec(req, canonicalID, wireID, started)
	if err != nil {
		return r.receipt(operationID, spi.ActionStatusUnknown, "", err.Error()), err
	}
	execCtx, cancel := actionExecutionContext(ctx, req.Timeout)
	defer cancel()

	_, rejected, submitErr := submitTask(execCtx, r.adapter.transport, wireID, spec)
	if submitErr != nil {
		status := spi.ActionStatusUnknown
		remoteRef := wireID
		if rejected {
			remoteRef = ""
		}
		if !rejected && execCtx.Err() != nil {
			status = spi.ActionStatusPending
			submitErr = execCtx.Err()
		}
		return r.receipt(operationID, status, remoteRef, submitErr.Error()), submitErr
	}

	for {
		snapshot, getErr := r.adapter.transport.GetTask(execCtx, wireID)
		if getErr != nil {
			if execCtx.Err() != nil {
				return r.receipt(operationID, spi.ActionStatusPending, wireID, execCtx.Err().Error()), execCtx.Err()
			}
			err := fmt.Errorf("nibadapter: poll action %q: %w", wireID, getErr)
			return r.receipt(operationID, spi.ActionStatusUnknown, wireID, err.Error()), err
		}
		if snapshot == nil {
			err := fmt.Errorf("nibadapter: poll action %q: nil snapshot", wireID)
			return r.receipt(operationID, spi.ActionStatusUnknown, wireID, err.Error()), err
		}
		if !snapshot.Found {
			err := fmt.Errorf("nibadapter: poll action %q: task not found", wireID)
			return r.receipt(operationID, spi.ActionStatusUnknown, wireID, err.Error()), err
		}
		status, stopPolling, message, classErr := r.classifyActionSnapshot(execCtx, wireID, taskGeneration, snapshot)
		if classErr != nil {
			return r.receipt(operationID, status, wireID, message), classErr
		}
		if stopPolling {
			return r.receipt(operationID, status, wireID, message), nil
		}
		if waitErr := waitPoll(execCtx, r.adapter.cfg.PollInterval); waitErr != nil {
			return r.receipt(operationID, spi.ActionStatusPending, wireID, waitErr.Error()), waitErr
		}
	}
}

func (r *NibActionRunner) Reconcile(ctx context.Context, operationID string, remoteRef string) (spi.ActionReceipt, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if strings.TrimSpace(operationID) == "" {
		return r.receipt(operationID, spi.ActionStatusUnknown, "", "nibadapter: operation ID must not be blank"), errors.New("nibadapter: operation ID must not be blank")
	}
	if r.adapter.cfg.LocalActions != nil {
		localOwned := r.isLocalOwned(operationID) || isProviderRemoteRef(remoteRef)
		provider, actionType := "", ""
		if !localOwned {
			var owned bool
			var err error
			provider, actionType, owned, err = r.lookupLocalRoute(ctx, operationID, "", "")
			if err != nil {
				return r.receipt(operationID, spi.ActionStatusUnknown, remoteRef, err.Error()), err
			}
			if owned {
				localOwned = true
			}
		}
		if localOwned {
			return r.reconcileLocal(ctx, operationID, remoteRef, provider, actionType)
		}
	}

	wireID := NativeTaskID(kindReflex, operationID)
	snapshot, err := r.adapter.transport.GetTask(ctx, wireID)
	if err != nil {
		wrapped := fmt.Errorf("nibadapter: reconcile action %q: %w", operationID, err)
		return r.receipt(operationID, spi.ActionStatusUnknown, wireID, wrapped.Error()), wrapped
	}
	if snapshot == nil || !snapshot.Found {
		wrapped := fmt.Errorf("nibadapter: reconcile action %q: task %q not found", operationID, wireID)
		return r.receipt(operationID, spi.ActionStatusUnknown, wireID, wrapped.Error()), wrapped
	}
	status, _, message, classErr := r.classifyActionSnapshot(ctx, wireID, taskGeneration, snapshot)
	receipt := r.receipt(operationID, status, wireID, message)
	if classErr != nil {
		return receipt, classErr
	}
	return receipt, nil
}

func (r *NibActionRunner) reconcileLocal(ctx context.Context, operationID, remoteRef, provider, actionType string) (spi.ActionReceipt, error) {
	r.rememberLocal(operationID)
	if provider != "" && actionType != "" {
		if binder, ok := r.adapter.cfg.LocalActions.(localOperationBinder); ok {
			if err := binder.BindOperation(operationID, provider, actionType); err != nil {
				return r.receipt(operationID, spi.ActionStatusUnknown, remoteRef, err.Error()), err
			}
		}
	}
	return r.adapter.cfg.LocalActions.Reconcile(ctx, operationID, remoteRef)
}

// BindOperation restores local ownership for a recovered operation only when a
// durable local provider route exists. Offloaded operations have no durable
// local route and remain routed to nib.
func (r *NibActionRunner) BindOperation(operationID, provider, actionType string) error {
	if strings.TrimSpace(operationID) == "" {
		return errors.New("nibadapter: operation ID must not be blank")
	}
	if r == nil || r.adapter == nil || r.adapter.cfg.LocalActions == nil {
		return nil
	}
	routeProvider, routeAction, owned, err := r.lookupLocalRoute(context.Background(), operationID, provider, actionType)
	if err != nil {
		return err
	}
	if !owned {
		return nil
	}
	r.rememberLocal(operationID)
	if binder, ok := r.adapter.cfg.LocalActions.(localOperationBinder); ok {
		return binder.BindOperation(operationID, routeProvider, routeAction)
	}
	return nil
}

func (r *NibActionRunner) lookupLocalRoute(
	ctx context.Context,
	operationID, fallbackProvider, fallbackActionType string,
) (string, string, bool, error) {
	if r == nil || r.adapter == nil || r.adapter.cfg.LocalActions == nil {
		return "", "", false, nil
	}
	if r.adapter.cfg.LocalRouteLookup != nil {
		provider, actionType, ok, err := r.adapter.cfg.LocalRouteLookup(ctx, operationID)
		if err != nil || !ok {
			return "", "", false, err
		}
		return provider, actionType, true, nil
	}
	if r.isLocalOwned(operationID) && strings.TrimSpace(fallbackProvider) != "" && strings.TrimSpace(fallbackActionType) != "" {
		return fallbackProvider, fallbackActionType, true, nil
	}
	return "", "", false, nil
}

func (r *NibActionRunner) classifyActionSnapshot(ctx context.Context, wireID string, generation uint64, snapshot *nibtask.GetTaskResp) (spi.ActionStatus, bool, string, error) {
	if snapshot == nil {
		return spi.ActionStatusUnknown, true, "nib task snapshot is nil", errors.New("nibadapter: nil task snapshot")
	}
	status := strings.ToUpper(strings.TrimSpace(string(snapshot.Status)))
	message := taskErrorMessage(snapshot)
	switch status {
	case "SUCCEEDED":
		return spi.ActionStatusSucceeded, true, "", nil
	case "FAILED":
		if workerLostReceipt(snapshot) {
			if message == "" {
				message = "nib worker lost"
			}
			return spi.ActionStatusUnknown, true, message, nil
		}
		if message == "" {
			message = "nib task failed"
		}
		return spi.ActionStatusFailed, true, message, nil
	case "CANCELED", "CANCELLED":
		if message == "" {
			message = "nib task canceled"
		}
		return spi.ActionStatusFailed, true, message, nil
	case "CONFLICT":
		return spi.ActionStatusConflict, true, message, nil
	case "WAITING_HUMAN":
		if message == "" {
			message = "nib task is waiting for human decision"
		}
		return spi.ActionStatusUnknown, true, message, nil
	case "DECISION_ANSWERED":
		outcome, settled, err := r.resolveCurrentDecision(ctx, wireID, generation, snapshot)
		if err != nil {
			return spi.ActionStatusUnknown, true, err.Error(), err
		}
		if settled {
			return outcome, true, "", nil
		}
		return spi.ActionStatusUnknown, true, "nib human decision answer is not an explicit approved/rejected outcome", nil
	case "QUEUED", "PENDING", "RUNNING", "CLAIMING", "LAUNCHING", "WAITING_DEPS", "PAUSING", "PAUSED":
		return spi.ActionStatusPending, false, message, nil
	case "LOST", "RESULT_UNKNOWN":
		if message == "" {
			message = "nib task outcome is unknown"
		}
		return spi.ActionStatusUnknown, true, message, nil
	default:
		if message == "" {
			message = "nib task ended in status " + status
		}
		return spi.ActionStatusUnknown, true, message, nil
	}
}

func (r *NibActionRunner) resolveCurrentDecision(ctx context.Context, wireID string, generation uint64, snapshot *nibtask.GetTaskResp) (spi.ActionStatus, bool, error) {
	decisionID := strings.TrimSpace(snapshot.PendingDecisionID)
	if decisionID == "" || snapshot.Generation != generation {
		return "", false, nil
	}
	list, err := r.adapter.transport.ListDecisions(ctx, nibclient.DecisionFilter{TaskID: wireID})
	if err != nil {
		return "", false, fmt.Errorf("nibadapter: list decisions for task %q: %w", wireID, err)
	}
	if list == nil {
		return "", false, errors.New("nibadapter: list decisions returned nil response")
	}
	var matched *nibclient.Decision
	for index := range list.Decisions {
		decision := list.Decisions[index]
		if decision.ID != decisionID {
			continue
		}
		if decision.TaskID != "" && decision.TaskID != wireID {
			continue
		}
		if decision.Generation != 0 && decision.Generation != generation {
			continue
		}
		if !strings.EqualFold(strings.TrimSpace(decision.Status), "ANSWERED") {
			continue
		}
		if matched != nil {
			return "", false, nil
		}
		copied := decision
		matched = &copied
	}
	if matched == nil {
		return "", false, nil
	}
	snapshotAnswer := bytes.TrimSpace(snapshot.DecisionAnswer)
	decisionAnswer := bytes.TrimSpace(matched.Answer)
	if len(snapshotAnswer) == 0 {
		snapshotAnswer = decisionAnswer
	}
	if len(decisionAnswer) > 0 && len(snapshotAnswer) > 0 && !jsonAnswersEqual(snapshotAnswer, decisionAnswer) {
		return "", false, nil
	}
	outcome, settled := parseStrictDecisionAnswer(snapshotAnswer)
	if !settled {
		return "", false, nil
	}
	return outcome, true, nil
}

func parseStrictDecisionAnswer(answer []byte) (spi.ActionStatus, bool) {
	trimmed := bytes.TrimSpace(answer)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return "", false
	}
	decoder := json.NewDecoder(bytes.NewReader(trimmed))
	decoder.DisallowUnknownFields()
	var payload struct {
		Approved *bool `json:"approved"`
	}
	if err := decoder.Decode(&payload); err != nil {
		return "", false
	}
	var extra any
	if err := decoder.Decode(&extra); !errors.Is(err, io.EOF) {
		return "", false
	}
	if payload.Approved == nil {
		return "", false
	}
	if *payload.Approved {
		return spi.ActionStatusSucceeded, true
	}
	return spi.ActionStatusFailed, true
}

func jsonAnswersEqual(left, right []byte) bool {
	var compactLeft bytes.Buffer
	var compactRight bytes.Buffer
	if err := json.Compact(&compactLeft, left); err != nil {
		return false
	}
	if err := json.Compact(&compactRight, right); err != nil {
		return false
	}
	return bytes.Equal(compactLeft.Bytes(), compactRight.Bytes())
}

func workerLostReceipt(snapshot *nibtask.GetTaskResp) bool {
	if snapshot == nil {
		return false
	}
	if snapshot.Terminal != nil && strings.EqualFold(strings.TrimSpace(snapshot.Terminal.TerminationReason), workerLostReason) {
		return true
	}
	return strings.EqualFold(strings.TrimSpace(snapshot.LastAttemptReason), workerLostReason) &&
		strings.EqualFold(strings.TrimSpace(string(snapshot.Status)), "FAILED")
}

func (r *NibActionRunner) rememberLocal(operationID string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, exists := r.localOps[operationID]; exists {
		return
	}
	if r.maxLocalOps <= 0 {
		r.maxLocalOps = maxLocalActionOwnership
	}
	if len(r.localOrder) >= r.maxLocalOps {
		oldest := r.localOrder[0]
		delete(r.localOps, oldest)
		r.localOrder = append(r.localOrder[:0], r.localOrder[1:]...)
	}
	r.localOps[operationID] = struct{}{}
	r.localOrder = append(r.localOrder, operationID)
}

func (r *NibActionRunner) isLocalOwned(operationID string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	_, owned := r.localOps[operationID]
	return owned
}

func isProviderRemoteRef(remoteRef string) bool {
	trimmed := strings.TrimSpace(remoteRef)
	return trimmed != "" && !isSHA256Hex(trimmed)
}

func (r *NibActionRunner) receipt(operationID string, status spi.ActionStatus, remoteRef, message string) spi.ActionReceipt {
	return spi.ActionReceipt{
		OperationID:  operationID,
		Status:       status,
		RemoteRef:    remoteRef,
		ErrorMessage: message,
		ObservedAt:   r.adapter.now(),
	}
}

type NibTaskRunner struct {
	adapter *Adapter
}

var _ spi.TaskRunner = (*NibTaskRunner)(nil)

func (*NibTaskRunner) Kind() string {
	return "nib"
}

func (r *NibTaskRunner) RunTask(ctx context.Context, req spi.TaskRequest) (spi.TaskResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	started := time.Now()
	if err := req.Validate(); err != nil {
		return r.result(req.OperationID, spi.TaskStatusFailed, nil, err.Error(), started), err
	}
	timeout := req.EffectiveTimeout()
	if isCodeEvalTaskType(req.TaskType) {
		operationCtx, cancel := context.WithTimeout(ctx, timeout)
		defer cancel()
		return r.runCodeEvalTask(operationCtx, req, started, timeout)
	}
	canonicalID := DeterministicTaskID(kindTask, req.OperationID)
	wireID := NativeTaskID(kindTask, req.OperationID)
	spec, err := buildTaskTaskSpec(req, canonicalID, wireID, started, timeout)
	if err != nil {
		return r.result(req.OperationID, spi.TaskStatusFailed, nil, err.Error(), started), err
	}
	execCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	_, rejected, submitErr := submitTask(execCtx, r.adapter.transport, wireID, spec)
	if submitErr != nil {
		if rejected {
			return r.result(req.OperationID, spi.TaskStatusFailed, nil, submitErr.Error(), started), submitErr
		}
		cleanupErr := r.cancelTaskBounded(ctx, wireID, taskGeneration, "task submission outcome ambiguous or expired")
		combined := errors.Join(submitErr, cleanupErr)
		status := spi.TaskStatusFailed
		if errors.Is(execCtx.Err(), context.DeadlineExceeded) {
			status = spi.TaskStatusTimeout
		}
		return r.result(req.OperationID, status, nil, combined.Error(), started), combined
	}
	r.adapter.activateTaskNotification(taskOwner(req.OperationID), wireID, taskGeneration)

	return r.waitTask(ctx, req.OperationID, wireID, started, execCtx)
}

func taskOwner(operationID string) nibmodel.OwnerRef {
	return nibmodel.OwnerRef{Namespace: nervNamespace, Kind: kindTask, ID: operationID}
}

func (r *NibTaskRunner) waitTask(parent context.Context, operationID, wireID string, started time.Time, execCtx context.Context) (spi.TaskResult, error) {
	for {
		snapshot, getErr := r.adapter.transport.GetTask(execCtx, wireID)
		if getErr != nil {
			if execCtx.Err() != nil {
				return r.expireTask(parent, operationID, wireID, started, execCtx.Err(), getErr)
			}
			wrapped := fmt.Errorf("nibadapter: poll task %q: %w", wireID, getErr)
			return r.result(operationID, spi.TaskStatusFailed, nil, wrapped.Error(), started), wrapped
		}
		if snapshot == nil {
			err := fmt.Errorf("nibadapter: poll task %q: nil snapshot", wireID)
			return r.result(operationID, spi.TaskStatusFailed, nil, err.Error(), started), err
		}
		if !snapshot.Found {
			err := fmt.Errorf("nibadapter: poll task %q: task not found", wireID)
			return r.result(operationID, spi.TaskStatusFailed, nil, err.Error(), started), err
		}
		status := strings.ToUpper(strings.TrimSpace(string(snapshot.Status)))
		switch status {
		case "SUCCEEDED":
			r.adoptTerminalNotification(operationID, snapshot)
			output, outErr := r.extractTaskOutput(execCtx, snapshot)
			if outErr != nil {
				return r.result(operationID, spi.TaskStatusFailed, nil, outErr.Error(), started), outErr
			}
			return r.result(operationID, spi.TaskStatusSucceeded, output, "", started), nil
		case "FAILED", "CANCELED", "CANCELLED", "CONFLICT":
			r.adoptTerminalNotification(operationID, snapshot)
			message := taskErrorMessage(snapshot)
			if message == "" {
				message = "nib task failed"
			}
			return r.result(operationID, spi.TaskStatusFailed, nil, message, started), nil
		case "QUEUED", "PENDING", "RUNNING", "CLAIMING", "LAUNCHING", "WAITING_DEPS", "PAUSING", "PAUSED", "WAITING_HUMAN", "DECISION_ANSWERED":
			if waitErr := waitPoll(execCtx, r.adapter.cfg.PollInterval); waitErr != nil {
				return r.expireTask(parent, operationID, wireID, started, execCtx.Err(), waitErr)
			}
		default:
			message := taskErrorMessage(snapshot)
			if message == "" {
				message = "nib task ended in status " + status
			}
			return r.result(operationID, spi.TaskStatusFailed, nil, message, started), nil
		}
	}
}

func (r *NibTaskRunner) adoptTerminalNotification(operationID string, snapshot *nibtask.GetTaskResp) {
	if snapshot == nil || snapshot.Terminal == nil {
		return
	}
	r.adapter.adoptTerminalNotification(taskOwner(operationID), *snapshot.Terminal)
}

func (r *NibTaskRunner) expireTask(parent context.Context, operationID, wireID string, started time.Time, ctxErr, cause error) (spi.TaskResult, error) {
	cleanupErr := r.cancelTaskBounded(parent, wireID, taskGeneration, "task execution deadline exceeded")
	combined := errors.Join(ctxErr, cause, cleanupErr)
	if combined == nil {
		combined = context.DeadlineExceeded
	}
	status := spi.TaskStatusFailed
	if errors.Is(ctxErr, context.DeadlineExceeded) || errors.Is(combined, context.DeadlineExceeded) {
		status = spi.TaskStatusTimeout
	}
	return r.result(operationID, status, nil, combined.Error(), started), combined
}

func (r *NibTaskRunner) cancelTaskBounded(parent context.Context, wireID string, generation uint64, reason string) error {
	if parent == nil {
		parent = context.Background()
	}
	cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(parent), r.adapter.cfg.CleanupTimeout)
	defer cancel()
	response, err := r.adapter.transport.CancelTask(cleanupCtx, nibtask.CancelTaskReq{
		TaskID:     wireID,
		Generation: generation,
		Reason:     reason,
	})
	if err != nil {
		return fmt.Errorf("nibadapter: cleanup cancel task %q: %w", wireID, err)
	}
	if response == nil {
		return fmt.Errorf("nibadapter: cleanup cancel task %q: nil response", wireID)
	}
	if response.Accepted || isTerminalTaskStatus(response.Status) {
		return nil
	}
	message := strings.TrimSpace(response.Reason)
	if message == "" {
		message = "cancel rejected"
	}
	return fmt.Errorf("nibadapter: cleanup cancel task %q: %s", wireID, message)
}

func isTerminalTaskStatus(status nibmodel.TaskStatus) bool {
	switch strings.ToUpper(strings.TrimSpace(string(status))) {
	case "SUCCEEDED", "FAILED", "CANCELED", "CANCELLED":
		return true
	default:
		return false
	}
}

func (r *NibTaskRunner) extractTaskOutput(ctx context.Context, snapshot *nibtask.GetTaskResp) ([]byte, error) {
	if snapshot == nil || snapshot.Terminal == nil {
		return nil, errors.New("nibadapter: succeeded task has no terminal receipt")
	}
	ref, err := selectResultArtifact(snapshot.Terminal.ArtifactRefs)
	if err != nil {
		return nil, err
	}
	digestHex, err := artifactDigestHex(ref.Digest)
	if err != nil {
		return nil, err
	}
	data, err := r.adapter.blobStore.getRawByKey(ctx, ref.BlobKey, digestHex)
	if err != nil {
		return nil, err
	}
	if len(bytes.TrimSpace(data)) == 0 || !json.Valid(data) {
		return nil, fmt.Errorf("nibadapter: result artifact %q is not valid JSON", ref.BlobKey)
	}
	return data, nil
}

func selectResultArtifact(refs []nibmodel.ArtifactRef) (nibmodel.ArtifactRef, error) {
	if len(refs) == 0 {
		return nibmodel.ArtifactRef{}, errors.New("nibadapter: task terminal has no result artifact")
	}
	designated := make([]nibmodel.ArtifactRef, 0, 1)
	for _, ref := range refs {
		if isResultArtifact(ref) {
			designated = append(designated, ref)
		}
	}
	switch {
	case len(designated) == 1:
		return designated[0], nil
	case len(designated) > 1:
		return nibmodel.ArtifactRef{}, fmt.Errorf("nibadapter: task terminal has multiple %s artifacts", resultArtifactFileName)
	case len(refs) == 1:
		return refs[0], nil
	default:
		return nibmodel.ArtifactRef{}, fmt.Errorf("nibadapter: task terminal has %d artifacts and no %s", len(refs), resultArtifactFileName)
	}
}

func isResultArtifact(ref nibmodel.ArtifactRef) bool {
	if strings.EqualFold(strings.TrimSpace(ref.Name), resultArtifactFileName) {
		return true
	}
	relPath := strings.TrimSpace(ref.RelPath)
	if strings.EqualFold(relPath, resultArtifactFileName) {
		return true
	}
	return path.Base(relPath) == resultArtifactFileName
}

func artifactDigestHex(digest string) (string, error) {
	trimmed := strings.TrimPrefix(strings.TrimSpace(digest), "sha256:")
	if !isSHA256Hex(trimmed) {
		return "", fmt.Errorf("nibadapter: artifact digest %q is not a valid sha256 digest", digest)
	}
	return trimmed, nil
}

func (r *NibTaskRunner) result(operationID string, status spi.TaskStatus, output []byte, message string, started time.Time) spi.TaskResult {
	return spi.TaskResult{
		OperationID:  operationID,
		Status:       status,
		OutputJSON:   output,
		ErrorMessage: message,
		LatencyMS:    time.Since(started).Milliseconds(),
		ObservedAt:   r.adapter.now(),
	}
}

type actionTaskPayload struct {
	CanonicalTaskID    string                  `json:"canonical_task_id"`
	WireTaskID         string                  `json:"wire_task_id"`
	OperationID        string                  `json:"operation_id"`
	Provider           string                  `json:"provider"`
	ActionType         string                  `json:"action_type"`
	SubType            string                  `json:"subtype"`
	Idempotency        string                  `json:"idempotency"`
	Execution          string                  `json:"execution"`
	TimeoutMS          int64                   `json:"timeout_ms,omitempty"`
	DeadlineUnixMillis int64                   `json:"deadline_unix_ms,omitempty"`
	Causal             protocol.CausalEnvelope `json:"causal"`
	Payload            json.RawMessage         `json:"payload,omitempty"`
	PayloadBase64      string                  `json:"payload_base64,omitempty"`
}

type taskTaskPayload struct {
	CanonicalTaskID    string                  `json:"canonical_task_id"`
	WireTaskID         string                  `json:"wire_task_id"`
	OperationID        string                  `json:"operation_id"`
	Provider           string                  `json:"provider"`
	TaskType           string                  `json:"task_type"`
	SubType            string                  `json:"subtype"`
	Execution          string                  `json:"execution"`
	TimeoutMS          int64                   `json:"timeout_ms"`
	DeadlineUnixMillis int64                   `json:"deadline_unix_ms"`
	Causal             protocol.CausalEnvelope `json:"causal"`
	Payload            json.RawMessage         `json:"payload,omitempty"`
	PayloadBase64      string                  `json:"payload_base64,omitempty"`
}

func buildActionTaskSpec(req spi.ActionRequest, canonicalID, wireID string, started time.Time) (nibmodel.TaskSpec, error) {
	if req.Provider == nibprovider.ProviderName && req.ActionType == nibprovider.ReflexRunTask {
		return buildRunTaskActionSpec(req, wireID)
	}
	rawPayload, base64Payload := splitPayload(req.PayloadJSON)
	payload := actionTaskPayload{
		CanonicalTaskID: canonicalID,
		WireTaskID:      wireID,
		OperationID:     req.Causal.OperationID,
		Provider:        req.Provider,
		ActionType:      req.ActionType,
		SubType:         req.Provider + "." + req.ActionType,
		Idempotency:     string(req.Idempotency),
		Execution:       string(req.Execution),
		TimeoutMS:       req.Timeout.Milliseconds(),
		Causal:          req.Causal,
		Payload:         rawPayload,
		PayloadBase64:   base64Payload,
	}
	if req.Timeout > 0 {
		payload.DeadlineUnixMillis = started.Add(req.Timeout).UnixMilli()
	}
	encoded, err := json.Marshal(payload)
	if err != nil {
		return nibmodel.TaskSpec{}, fmt.Errorf("nibadapter: encode action payload: %w", err)
	}
	return nibmodel.TaskSpec{
		TaskID:              wireID,
		Owner:               nibmodel.OwnerRef{Namespace: nervNamespace, Kind: kindReflex, ID: req.Causal.OperationID},
		Executor:            nervExecutor,
		Generation:          taskGeneration,
		Resources:           nibmodel.ResourceRequest{Tolerations: []string{TolerationDedicatedNerv}},
		Payload:             json.RawMessage(encoded),
		RequeueOnWorkerLoss: ptrBool(req.Idempotency != spi.IdempotencyNonReplayable),
		TaskKind:            kindReflex,
	}, nil
}

const (
	mathMinInt32 = -1 << 31
	mathMaxInt32 = 1<<31 - 1
)

func buildRunTaskActionSpec(req spi.ActionRequest, wireID string) (nibmodel.TaskSpec, error) {
	cfg, err := nibprovider.ParseRunTaskConfig(req.PayloadJSON)
	if err != nil {
		return nibmodel.TaskSpec{}, fmt.Errorf("nibadapter: decode nib_run_task config: %w", err)
	}
	if _, err := nibprovider.ValidateDiagDepth(cfg.ParentDiagDepth, cfg.MaxDiagDepth); err != nil {
		return nibmodel.TaskSpec{}, fmt.Errorf("nibadapter: nib_run_task diagnostic depth: %w", err)
	}
	if cfg.Priority < mathMinInt32 || cfg.Priority > mathMaxInt32 {
		return nibmodel.TaskSpec{}, fmt.Errorf("nibadapter: nib_run_task priority %d is out of range", cfg.Priority)
	}
	resources, err := buildRunTaskResources(cfg.Resources)
	if err != nil {
		return nibmodel.TaskSpec{}, err
	}
	inputs, err := buildRunTaskInputs(cfg.Inputs)
	if err != nil {
		return nibmodel.TaskSpec{}, err
	}
	secretRefs, err := buildRunTaskSecretRefs(cfg.SecretRefs)
	if err != nil {
		return nibmodel.TaskSpec{}, err
	}
	payload, err := buildRunTaskPayload(cfg.Payload, req.PayloadJSON)
	if err != nil {
		return nibmodel.TaskSpec{}, err
	}
	spec := nibmodel.TaskSpec{
		TaskID:              wireID,
		Owner:               nibmodel.OwnerRef{Namespace: nervNamespace, Kind: kindReflex, ID: req.Causal.OperationID},
		Executor:            cfg.Executor,
		Generation:          taskGeneration,
		Priority:            int32(cfg.Priority),
		Resources:           resources,
		Payload:             payload,
		Inputs:              inputs,
		SecretRefs:          secretRefs,
		RequeueOnWorkerLoss: ptrBool(cfg.RecoveryPolicy == "automatic"),
		TaskKind:            kindReflex,
	}
	if err := spec.Validate(); err != nil {
		return nibmodel.TaskSpec{}, fmt.Errorf("nibadapter: invalid nib_run_task spec: %w", err)
	}
	return spec, nil
}

func buildRunTaskResources(raw map[string]string) (nibmodel.ResourceRequest, error) {
	resources := nibmodel.ResourceRequest{}
	keys := make([]string, 0, len(raw))
	for key := range raw {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	for _, key := range keys {
		value := strings.TrimSpace(raw[key])
		switch strings.ToLower(strings.TrimSpace(key)) {
		case "milli_cpu", "cpu_milli":
			parsed, err := strconv.ParseInt(value, 10, 64)
			if err != nil || parsed < 0 {
				return nibmodel.ResourceRequest{}, fmt.Errorf("nibadapter: nib_run_task resource %q must be a non-negative integer, got %q", key, raw[key])
			}
			resources.MilliCPU = parsed
		case "memory_bytes":
			parsed, err := strconv.ParseInt(value, 10, 64)
			if err != nil || parsed < 0 {
				return nibmodel.ResourceRequest{}, fmt.Errorf("nibadapter: nib_run_task resource %q must be a non-negative integer, got %q", key, raw[key])
			}
			resources.MemoryBytes = parsed
		case "gpu_count":
			parsed, err := strconv.Atoi(value)
			if err != nil || parsed < 0 {
				return nibmodel.ResourceRequest{}, fmt.Errorf("nibadapter: nib_run_task resource %q must be a non-negative integer, got %q", key, raw[key])
			}
			resources.GPUCount = parsed
		case "architecture":
			resources.Architecture = value
		case "host_only":
			parsed, err := strconv.ParseBool(value)
			if err != nil {
				return nibmodel.ResourceRequest{}, fmt.Errorf("nibadapter: nib_run_task resource %q must be a boolean, got %q", key, raw[key])
			}
			resources.HostOnly = parsed
		case "tolerations":
			for _, part := range strings.FieldsFunc(value, func(r rune) bool { return r == ',' || r == ';' }) {
				if trimmed := strings.TrimSpace(part); trimmed != "" {
					resources.Tolerations = append(resources.Tolerations, trimmed)
				}
			}
		default:
			return nibmodel.ResourceRequest{}, fmt.Errorf("nibadapter: nib_run_task unsupported resource key %q", key)
		}
	}
	if !containsString(resources.Tolerations, TolerationDedicatedNerv) {
		resources.Tolerations = append(resources.Tolerations, TolerationDedicatedNerv)
	}
	if err := resources.Validate(); err != nil {
		return nibmodel.ResourceRequest{}, fmt.Errorf("nibadapter: nib_run_task resources: %w", err)
	}
	return resources, nil
}

func buildRunTaskInputs(raw map[string]string) ([]nibmodel.ArtifactRef, error) {
	if len(raw) == 0 {
		return nil, nil
	}
	keys := make([]string, 0, len(raw))
	for key := range raw {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	inputs := make([]nibmodel.ArtifactRef, 0, len(keys))
	for _, key := range keys {
		value := strings.TrimSpace(raw[key])
		if value == "" {
			continue
		}
		ref := nibmodel.ArtifactRef{Name: key}
		if strings.HasPrefix(value, "{") {
			if err := json.Unmarshal([]byte(value), &ref); err != nil {
				return nil, fmt.Errorf("nibadapter: nib_run_task input %q: %w", key, err)
			}
			if strings.TrimSpace(ref.Name) == "" {
				ref.Name = key
			}
		} else {
			ref.BlobKey = value
		}
		if err := ref.Validate(); err != nil {
			return nil, fmt.Errorf("nibadapter: nib_run_task input %q: %w", key, err)
		}
		inputs = append(inputs, ref)
	}
	return inputs, nil
}

func buildRunTaskSecretRefs(refs []string) ([]nibmodel.SecretRef, error) {
	if len(refs) == 0 {
		return nil, nil
	}
	out := make([]nibmodel.SecretRef, 0, len(refs))
	for _, ref := range refs {
		name, err := plugin.ParseSecretRef(ref)
		if err != nil {
			return nil, fmt.Errorf("nibadapter: nib_run_task secret_ref %q: %w", ref, err)
		}
		source := strings.ToUpper(strings.ReplaceAll(name, "-", "_"))
		if len(source) < 3 {
			source = "NERV_SECRET_" + source
		}
		secret := nibmodel.SecretRef{
			Name:   name,
			Source: source,
			Scope:  nibmodel.SecretScopeHarnessEnv,
		}
		if err := secret.Validate(); err != nil {
			return nil, fmt.Errorf("nibadapter: nib_run_task secret_ref %q: %w", ref, err)
		}
		out = append(out, secret)
	}
	return out, nil
}

func buildRunTaskPayload(raw string, fallback []byte) (json.RawMessage, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed != "" {
		if !json.Valid([]byte(trimmed)) {
			return nil, errors.New("nibadapter: nib_run_task payload must be valid JSON")
		}
		return json.RawMessage(trimmed), nil
	}
	fallbackTrimmed := bytes.TrimSpace(fallback)
	if len(fallbackTrimmed) == 0 {
		return json.RawMessage("{}"), nil
	}
	if !json.Valid(fallbackTrimmed) {
		return nil, errors.New("nibadapter: nib_run_task fallback payload must be valid JSON")
	}
	return append(json.RawMessage(nil), fallbackTrimmed...), nil
}

func containsString(values []string, target string) bool {
	for _, value := range values {
		if value == target {
			return true
		}
	}
	return false
}

func buildTaskTaskSpec(req spi.TaskRequest, canonicalID, wireID string, started time.Time, timeout time.Duration) (nibmodel.TaskSpec, error) {
	rawPayload, base64Payload := splitPayload(req.PayloadJSON)
	payload := taskTaskPayload{
		CanonicalTaskID:    canonicalID,
		WireTaskID:         wireID,
		OperationID:        req.OperationID,
		Provider:           req.Provider,
		TaskType:           req.TaskType,
		SubType:            req.Provider + "." + req.TaskType,
		Execution:          string(req.Execution),
		TimeoutMS:          timeout.Milliseconds(),
		DeadlineUnixMillis: started.Add(timeout).UnixMilli(),
		Causal:             req.Causal,
		Payload:            rawPayload,
		PayloadBase64:      base64Payload,
	}
	encoded, err := json.Marshal(payload)
	if err != nil {
		return nibmodel.TaskSpec{}, fmt.Errorf("nibadapter: encode task payload: %w", err)
	}
	return nibmodel.TaskSpec{
		TaskID:              wireID,
		Owner:               nibmodel.OwnerRef{Namespace: nervNamespace, Kind: kindTask, ID: req.OperationID},
		Executor:            nervExecutor,
		Generation:          taskGeneration,
		Resources:           nibmodel.ResourceRequest{Tolerations: []string{TolerationDedicatedNerv}},
		Payload:             json.RawMessage(encoded),
		RequeueOnWorkerLoss: ptrBool(true),
		TaskKind:            kindTask,
	}, nil
}

func splitPayload(payload []byte) (json.RawMessage, string) {
	if len(payload) == 0 {
		return nil, ""
	}
	if json.Valid(payload) {
		return append(json.RawMessage(nil), payload...), ""
	}
	return nil, base64.StdEncoding.EncodeToString(payload)
}

func submitTask(ctx context.Context, transport nibTransport, wireID string, spec nibmodel.TaskSpec) (*nibtask.SubmitTaskResp, bool, error) {
	response, err := transport.SubmitTask(ctx, spec)
	if err != nil {
		rejected := isDefinitiveSubmitRejection(err)
		return nil, rejected, fmt.Errorf("nibadapter: submit task %q: %w", wireID, err)
	}
	if response == nil {
		return nil, false, fmt.Errorf("nibadapter: submit task %q: nil response", wireID)
	}
	if !response.Accepted {
		reason := strings.TrimSpace(response.Reason)
		if reason == "" {
			reason = "submission rejected"
		}
		return response, true, fmt.Errorf("nibadapter: submit task %q: %s", wireID, reason)
	}
	return response, false, nil
}

func isDefinitiveSubmitRejection(err error) bool {
	var apiErr *nibclient.APIError
	if !errors.As(err, &apiErr) || apiErr == nil {
		return false
	}
	return apiErr.StatusCode >= 400 && apiErr.StatusCode < 500
}

func actionExecutionContext(parent context.Context, timeout time.Duration) (context.Context, context.CancelFunc) {
	if parent == nil {
		parent = context.Background()
	}
	if timeout > 0 {
		return context.WithTimeout(parent, timeout)
	}
	return parent, func() {}
}

func waitPoll(ctx context.Context, interval time.Duration) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	timer := time.NewTimer(interval)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

func taskErrorMessage(snapshot *nibtask.GetTaskResp) string {
	if snapshot == nil {
		return ""
	}
	if snapshot.Terminal != nil {
		if message := strings.TrimSpace(snapshot.Terminal.ErrorMessage); message != "" {
			return message
		}
		if reason := strings.TrimSpace(snapshot.Terminal.TerminationReason); reason != "" {
			return reason
		}
	}
	if reason := strings.TrimSpace(snapshot.Reason); reason != "" {
		return reason
	}
	return strings.TrimSpace(snapshot.LastAttemptReason)
}

func ptrBool(value bool) *bool {
	return &value
}
