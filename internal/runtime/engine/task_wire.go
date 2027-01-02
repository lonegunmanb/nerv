package engine

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
	"time"

	"github.com/lonegunmanb/nerv/internal/lang"
	"github.com/lonegunmanb/nerv/internal/protocol"
	"github.com/lonegunmanb/nerv/internal/replay"
	"github.com/lonegunmanb/nerv/internal/spi"
	"github.com/lonegunmanb/nerv/internal/store"
)

const (
	// KeyTaskResult is the state key under which the latest task telemetry is persisted.
	KeyTaskResult = "nerv:task:result"
	// KeyTaskAuditPrefix prefixes per-operation task telemetry audit records.
	KeyTaskAuditPrefix = "nerv:task:audit:"
)

// TaskAuditStateKey returns the per-operation audit key for a task run.
func TaskAuditStateKey(operationID string) string {
	return KeyTaskAuditPrefix + operationID
}

// TaskTelemetryRecord is the compact durable telemetry record for one task run.
type TaskTelemetryRecord struct {
	OperationID  string         `json:"operation_id"`
	TaskType     string         `json:"task_type"`
	Provider     string         `json:"provider"`
	ResourceKey  string         `json:"resource_key"`
	Status       spi.TaskStatus `json:"status"`
	ErrorMessage string         `json:"error_message,omitempty"`
	LatencyMS    int64          `json:"latency_ms"`
	ObservedAt   time.Time      `json:"observed_at"`
}

type taskDispatchContext struct {
	unitID        string
	planRevision  string
	taskAddr      string
	taskType      string
	provider      string
	resourceKey   string
	epoch         uint64
	generation    uint64
	operationID   string
	eventMap      map[string]any
	sourceID      string
	rootEvents    []string
	gateSnapshots map[string]map[string]replay.GateSnapshot
}

type taskWriteCoordinator struct {
	sem  chan struct{}
	refs int
}

type taskIdentityBinding struct {
	UnitID        string `json:"unit_id"`
	PlanRevision  string `json:"plan_revision"`
	TaskAddr      string `json:"task_addr"`
	ResourceKey   string `json:"resource_key"`
	SourceEventID string `json:"source_event_id"`
	AuthzEpoch    uint64 `json:"authz_epoch"`
}

func taskOperationID(planRevision, unitID, taskAddr, resourceKey, sourceEventID string, authzEpoch uint64) string {
	binding := taskIdentityBinding{
		UnitID:        unitID,
		PlanRevision:  planRevision,
		TaskAddr:      taskAddr,
		ResourceKey:   resourceKey,
		SourceEventID: sourceEventID,
		AuthzEpoch:    authzEpoch,
	}
	encoded, err := json.Marshal(binding)
	if err != nil {
		encoded = []byte(fmt.Sprintf("%#v", binding))
	}
	sum := sha256.Sum256(encoded)
	return "task:" + hex.EncodeToString(sum[:])
}

func taskCompletionEventID(operationID string) string {
	return "task.completed:" + operationID
}

// WaitTaskIdle waits until every in-flight task execution and its onDone
// persistence/downstream drain has completed.
func (e *Engine) WaitTaskIdle(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	return e.taskGate.wait(ctx)
}

func (e *Engine) taskRunner() spi.TaskRunner {
	if e.cfg.Tasks != nil {
		return e.cfg.Tasks
	}
	return spi.FailClosedTaskRunner{}
}

func (e *Engine) taskContext() context.Context {
	e.taskMu.Lock()
	defer e.taskMu.Unlock()
	return e.taskCtx
}

func (e *Engine) taskUnitActive(unitID string, epoch, generation uint64) bool {
	if epoch == 0 {
		epoch = 1
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	unit := e.units[unitID]
	if unit == nil || unit.fenced.Load() || unit.lifecycleStatus() != store.UnitStatusActive {
		return false
	}
	activeEpoch := unit.record.AuthzEpoch
	if activeEpoch == 0 {
		activeEpoch = 1
	}
	return activeEpoch == epoch && unit.taskGeneration.Load() == generation
}

func (e *Engine) dispatchTasks(ctx context.Context, unitID string, ev protocol.EventEnvelope) {
	e.dispatchTasksWithOverrides(ctx, unitID, ev, eventEvalOverrides{})
}

func (e *Engine) dispatchJudgesAfterTask(ctx context.Context, unitID string, internal engineInternalEvent, processErr error) {
	if processErr == nil && internal.isTask {
		e.dispatchJudgesWithOverrides(ctx, unitID, internal.ev, internal.evalOverrides())
	}
}

func (e *Engine) dispatchTasksWithOverrides(ctx context.Context, unitID string, ev protocol.EventEnvelope, ov eventEvalOverrides) {
	unit := e.getUnit(unitID)
	if unit == nil || unit.plan == nil || len(unit.plan.Tasks) == 0 {
		return
	}
	e.dispatchMatchingTasks(ctx, unit, ev, ov)
}

func (e *Engine) dispatchMatchingTasks(ctx context.Context, unit *loadedUnit, ev protocol.EventEnvelope, ov eventEvalOverrides) {
	if unit == nil || unit.plan == nil || len(unit.plan.Tasks) == 0 {
		return
	}
	matched := make([]lang.PlanExternalNode, 0, len(unit.plan.Tasks))
	for _, node := range unit.plan.Tasks {
		if eventMatchesOn(node.OnExpr, ev) {
			matched = append(matched, node)
		}
	}
	e.dispatchTaskNodes(ctx, unit, matched, ev, ov)
}

func (e *Engine) dispatchTaskNodes(ctx context.Context, unit *loadedUnit, nodes []lang.PlanExternalNode, ev protocol.EventEnvelope, ov eventEvalOverrides) {
	if unit == nil || unit.plan == nil || len(nodes) == 0 {
		return
	}
	if ev.SignalType == "task" || unit.fenced.Load() || !unit.admitted.Load() ||
		unit.lifecycleStatus() != store.UnitStatusActive || e.taskGate.isClosed() {
		return
	}
	evMap := ov.selfEvent
	var hydrateErr error
	if evMap == nil {
		evMap, hydrateErr = e.hydrateJudgeEventMap(ctx, ev)
	}
	for _, node := range nodes {
		dc := e.beginTaskDispatch(unit, node, ev, evMap)
		if hydrateErr != nil {
			e.recordTaskFailure(ctx, dc, hydrateErr)
			continue
		}
		gateSnapshots := unit.copyGateSnapshots()
		dc.gateSnapshots = gateSnapshots
		evalCtx := ov.apply(replay.EvalContext{
			SelfKey:   ev.ResourceKey,
			SelfEvent: evMap,
			Gates:     gateSnapshots,
		})
		when, err := unit.eval.EvalTaskWhen(node.Address, evalCtx)
		if err != nil {
			e.recordTaskFailure(ctx, dc, err)
			continue
		}
		if !when {
			continue
		}
		attrs, attrErr := unit.eval.EvalTaskAttrs(node.Address, evalCtx)
		if attrErr != nil {
			e.recordTaskFailure(ctx, dc, attrErr)
			continue
		}
		e.dispatchTask(ctx, node, ev, dc, attrs)
	}
}

func (e *Engine) beginTaskDispatch(unit *loadedUnit, node lang.PlanExternalNode, ev protocol.EventEnvelope, evMap map[string]any) taskDispatchContext {
	epoch := unit.record.AuthzEpoch
	if epoch == 0 {
		epoch = 1
	}
	roots := slices.Clone(ev.RootEventIDs)
	if len(roots) == 0 {
		roots = []string{ev.EventID}
	}
	planRevision := ""
	if unit.plan != nil {
		planRevision = unit.plan.PlanRevision
	}
	return taskDispatchContext{
		unitID:       unit.unitID,
		planRevision: planRevision,
		taskAddr:     node.Address,
		taskType:     node.TypeName,
		provider:     unit.providerName(node.Provider),
		resourceKey:  ev.ResourceKey,
		epoch:        epoch,
		generation:   unit.taskGeneration.Load(),
		operationID:  taskOperationID(planRevision, unit.unitID, node.Address, ev.ResourceKey, ev.EventID, epoch),
		eventMap:     evMap,
		sourceID:     ev.EventID,
		rootEvents:   roots,
	}
}

func (e *Engine) dispatchTask(ctx context.Context, node lang.PlanExternalNode, ev protocol.EventEnvelope, dc taskDispatchContext, attrs map[string]any) {
	req, err := buildTaskRequest(dc, node, ev, attrs)
	if err != nil {
		e.recordTaskFailure(ctx, dc, err)
		return
	}
	if !e.taskGate.admit() {
		return
	}
	taskCtx := e.taskContext()
	if taskCtx == nil {
		e.taskGate.done()
		return
	}
	go func() {
		defer e.taskGate.done()
		if !e.taskUnitActive(dc.unitID, dc.epoch, dc.generation) {
			e.finishTask(ctx, dc, spi.TaskResult{OperationID: dc.operationID, Status: spi.TaskStatusStale, ObservedAt: e.now().UTC()}, nil)
			return
		}
		runCtx, cancel := context.WithTimeout(taskCtx, req.EffectiveTimeout())
		defer cancel()
		res, runErr := e.taskRunner().RunTask(runCtx, req)
		if ctxErr := runCtx.Err(); ctxErr != nil {
			runErr = ctxErr
		}
		e.finishTask(ctx, dc, res, runErr)
	}()
}

func (e *Engine) recordTaskFailure(ctx context.Context, dc taskDispatchContext, cause error) {
	if !e.taskGate.admit() {
		return
	}
	failure := cause
	if failure == nil {
		failure = errors.New("engine: task dispatch failed")
	}
	res := spi.TaskResult{
		OperationID:  dc.operationID,
		Status:       spi.TaskStatusFailed,
		ErrorMessage: failure.Error(),
		ObservedAt:   e.now().UTC(),
	}
	go func() {
		defer e.taskGate.done()
		e.finishTask(ctx, dc, res, failure)
	}()
}

func buildTaskRequest(dc taskDispatchContext, node lang.PlanExternalNode, ev protocol.EventEnvelope, attrs map[string]any) (spi.TaskRequest, error) {
	payload := []byte("{}")
	if len(attrs) > 0 {
		encoded, err := json.Marshal(attrs)
		if err != nil {
			return spi.TaskRequest{}, fmt.Errorf("engine: encode task payload: %w", err)
		}
		payload = encoded
	}
	req := spi.TaskRequest{
		OperationID: dc.operationID,
		Provider:    dc.provider,
		TaskType:    dc.taskType,
		Execution:   node.Execution,
		Timeout:     time.Duration(node.TimeoutNS),
		PayloadJSON: payload,
		Causal: protocol.CausalEnvelope{
			ResourceKey:      ev.ResourceKey,
			EventID:          ev.EventID,
			OperationID:      dc.operationID,
			PlanRevision:     dc.planRevision,
			SnapshotRevision: 1,
			AuthzEpoch:       dc.epoch,
		},
	}
	if err := req.Validate(); err != nil {
		return spi.TaskRequest{}, fmt.Errorf("engine: invalid task request: %w", err)
	}
	return req, nil
}

func (e *Engine) finishTask(ctx context.Context, dc taskDispatchContext, res spi.TaskResult, runErr error) {
	if ctx == nil {
		ctx = context.Background()
	}
	active := e.taskUnitActive(dc.unitID, dc.epoch, dc.generation)
	status := deriveTaskStatus(active, res, runErr)
	var output map[string]any
	if status == spi.TaskStatusSucceeded {
		decoded, decodeErr := decodeTaskOutput(res.OutputJSON)
		if decodeErr != nil {
			status = spi.TaskStatusFailed
			if strings.TrimSpace(res.ErrorMessage) == "" {
				res.ErrorMessage = decodeErr.Error()
			}
		} else {
			output = decoded
		}
	}
	observed := res.ObservedAt
	if observed.IsZero() {
		observed = e.now().UTC()
	}
	errMsg := res.ErrorMessage
	if errMsg == "" && runErr != nil {
		errMsg = runErr.Error()
	}
	record := TaskTelemetryRecord{
		OperationID:  dc.operationID,
		TaskType:     dc.taskType,
		Provider:     dc.provider,
		ResourceKey:  dc.resourceKey,
		Status:       status,
		ErrorMessage: errMsg,
		LatencyMS:    res.LatencyMS,
		ObservedAt:   observed,
	}
	persistCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), detachOperationTimeout)
	defer cancel()
	if err := e.persistTaskTelemetry(persistCtx, dc, record); err != nil {
		e.taskGate.fail(fmt.Errorf("engine: persist task telemetry: %w", err))
	}
	if status == spi.TaskStatusSucceeded && !e.taskUnitActive(dc.unitID, dc.epoch, dc.generation) {
		status = spi.TaskStatusStale
		record.Status = status
		if err := e.persistTaskTelemetry(persistCtx, dc, record); err != nil {
			e.taskGate.fail(fmt.Errorf("engine: persist stale task telemetry: %w", err))
		}
	}
	if status != spi.TaskStatusSucceeded {
		return
	}
	if !e.taskUnitActive(dc.unitID, dc.epoch, dc.generation) {
		return
	}
	if !e.enqueueTaskCompleted(dc, output) {
		return
	}
	if err := e.drain(persistCtx); err != nil {
		e.taskGate.fail(fmt.Errorf("engine: drain task completion: %w", err))
	}
}

func deriveTaskStatus(active bool, res spi.TaskResult, runErr error) spi.TaskStatus {
	if !active {
		return spi.TaskStatusStale
	}
	if errors.Is(runErr, spi.ErrNibRequired) {
		return spi.TaskStatusDenied
	}
	if errors.Is(runErr, context.DeadlineExceeded) {
		return spi.TaskStatusTimeout
	}
	if runErr != nil {
		if res.Status == spi.TaskStatusTimeout {
			return spi.TaskStatusTimeout
		}
		return spi.TaskStatusFailed
	}
	switch res.Status {
	case spi.TaskStatusSucceeded, spi.TaskStatusFailed, spi.TaskStatusTimeout, spi.TaskStatusStale, spi.TaskStatusDenied:
		return res.Status
	default:
		return spi.TaskStatusFailed
	}
}

func decodeTaskOutput(payload []byte) (map[string]any, error) {
	trimmed := strings.TrimSpace(string(payload))
	if trimmed == "" || trimmed == "null" {
		return map[string]any{}, nil
	}
	decoder := json.NewDecoder(bytes.NewReader(payload))
	decoder.UseNumber()
	var decoded any
	if err := decoder.Decode(&decoded); err != nil {
		return nil, fmt.Errorf("engine: task output must be a JSON object: %w", err)
	}
	var trailing any
	if err := decoder.Decode(&trailing); !errors.Is(err, io.EOF) {
		if err == nil {
			return nil, errors.New("engine: task output contains trailing JSON values")
		}
		return nil, fmt.Errorf("engine: task output contains invalid trailing data: %w", err)
	}
	if decoded == nil {
		return map[string]any{}, nil
	}
	output, ok := decoded.(map[string]any)
	if !ok {
		return nil, errors.New("engine: task output must be a JSON object")
	}
	return output, nil
}

func (e *Engine) persistTaskTelemetry(ctx context.Context, dc taskDispatchContext, record TaskTelemetryRecord) error {
	key := encodeActorID(dc.unitID, dc.taskAddr, dc.resourceKey)
	release, err := e.acquireTaskWrite(ctx, key)
	if err != nil {
		return err
	}
	defer release()
	sm, err := e.cfg.Store.StateManager("task_result", key)
	if err != nil {
		return err
	}
	if err := sm.Set(ctx, TaskAuditStateKey(record.OperationID), record); err != nil {
		return err
	}
	if err := sm.Set(ctx, KeyTaskResult, record); err != nil {
		return err
	}
	return sm.Save(ctx)
}

func (e *Engine) acquireTaskWrite(ctx context.Context, key string) (func(), error) {
	if ctx == nil {
		ctx = context.Background()
	}
	e.taskMu.Lock()
	if e.taskWriteLocks == nil {
		e.taskWriteLocks = make(map[string]*taskWriteCoordinator)
	}
	coordinator := e.taskWriteLocks[key]
	if coordinator == nil {
		coordinator = &taskWriteCoordinator{sem: make(chan struct{}, 1)}
		e.taskWriteLocks[key] = coordinator
	}
	coordinator.refs++
	hook := e.taskWriteWaitHook
	e.taskMu.Unlock()
	select {
	case coordinator.sem <- struct{}{}:
		return func() {
			<-coordinator.sem
			e.releaseTaskWrite(key, coordinator)
		}, nil
	default:
	}
	if hook != nil {
		hook(key)
	}
	select {
	case coordinator.sem <- struct{}{}:
		return func() {
			<-coordinator.sem
			e.releaseTaskWrite(key, coordinator)
		}, nil
	case <-ctx.Done():
		e.releaseTaskWrite(key, coordinator)
		return nil, ctx.Err()
	}
}

func (e *Engine) releaseTaskWrite(key string, coordinator *taskWriteCoordinator) {
	e.taskMu.Lock()
	coordinator.refs--
	if coordinator.refs <= 0 {
		if e.taskWriteLocks[key] == coordinator {
			delete(e.taskWriteLocks, key)
		}
	}
	e.taskMu.Unlock()
}

func (e *Engine) enqueueTaskCompleted(dc taskDispatchContext, output map[string]any) bool {
	eventID := taskCompletionEventID(dc.operationID)
	roots := slices.Clone(dc.rootEvents)
	if len(roots) == 0 {
		roots = []string{dc.sourceID}
	}
	synthetic := protocol.EventEnvelope{
		EventID:      eventID,
		RootEventIDs: roots,
		ObservedAt:   e.now().UTC(),
		SignalType:   "task",
		SignalName:   dc.taskAddr + ".succeeded",
		ResourceKey:  dc.resourceKey,
		Payload:      []byte(`{"event_kind":"task.succeeded"}`),
	}
	if err := synthetic.Validate(); err != nil {
		return false
	}
	taskResults := map[string]map[string]any{dc.taskAddr: output}
	e.internalMu.Lock()
	internal := engineInternalEvent{
		unitID:            dc.unitID,
		ev:                synthetic,
		selfEvent:         dc.eventMap,
		selfResult:        output,
		taskResults:       taskResults,
		taskEpoch:         dc.epoch,
		taskGeneration:    dc.generation,
		expectedSnapshots: dc.gateSnapshots,
		isTask:            true,
	}
	e.internalEvents = append(e.internalEvents, internal)
	hook := e.internalHook
	e.internalMu.Unlock()
	if hook != nil {
		hook(internal)
	}
	return true
}
