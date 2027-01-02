package engine

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/lonegunmanb/nerv/internal/lang"
	"github.com/lonegunmanb/nerv/internal/policy"
	"github.com/lonegunmanb/nerv/internal/protocol"
	"github.com/lonegunmanb/nerv/internal/replay"
	"github.com/lonegunmanb/nerv/internal/runtime/judgepool"
	"github.com/lonegunmanb/nerv/internal/spi"
	"github.com/lonegunmanb/nerv/internal/store"
)

const (
	// KeyJudgeResult is the state key under which the latest judge telemetry is persisted.
	KeyJudgeResult = "nerv:judge:result"
	// KeyJudgeAuditPrefix prefixes per-operation telemetry audit records.
	KeyJudgeAuditPrefix = "nerv:judge:audit:"
)

// JudgeAuditStateKey returns the per-operation audit key for a judge run.
func JudgeAuditStateKey(operationID string) string {
	return KeyJudgeAuditPrefix + operationID
}

// JudgeBinding resolves a compiled judge node to a concrete evaluator and endpoint.
type JudgeBinding struct {
	Evaluator     spi.JudgeEvaluator
	Kind          spi.JudgeKind
	EndpointTrust policy.EndpointTrust
	EndpointHost  string
}

// JudgeTelemetryRecord is the compact durable telemetry record for one judge run.
type JudgeTelemetryRecord struct {
	OperationID      string                `json:"operation_id"`
	Model            string                `json:"model"`
	Outcome          protocol.JudgeOutcome `json:"outcome"`
	LatencyMS        int64                 `json:"latency_ms"`
	PromptTokens     int                   `json:"prompt_tokens"`
	CompletionTokens int                   `json:"completion_tokens"`
	CostUSD          float64               `json:"cost_usd"`
	ErrorMessage     string                `json:"error_message,omitempty"`
	ObservedAt       time.Time             `json:"observed_at"`
}

type judgeDispatchContext struct {
	unitID      string
	judgeAddr   string
	judgeType   string
	provider    string
	model       string
	resourceKey string
	kind        spi.JudgeKind
	seq         uint64
	epoch       uint64
	operationID string
	eventMap    map[string]any
	sourceID    string
	rootEvents  []string
}

type judgeStateKey string

// WaitJudgeIdle waits until every in-flight judge evaluation and its onDone
// persistence/downstream drain has completed.
func (e *Engine) WaitJudgeIdle(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	return e.judgeGate.wait(ctx)
}

func (e *Engine) dispatchJudges(ctx context.Context, unitID string, ev protocol.EventEnvelope) {
	e.dispatchJudgesWithOverrides(ctx, unitID, ev, eventEvalOverrides{})
}

func (e *Engine) dispatchJudgesWithOverrides(ctx context.Context, unitID string, ev protocol.EventEnvelope, ov eventEvalOverrides) {
	if e.cfg.JudgePool == nil {
		return
	}
	unit := e.getUnit(unitID)
	if unit == nil || len(unit.plan.Judges) == 0 {
		return
	}
	if e.judgeGate.isClosed() {
		return
	}
	var evMap map[string]any
	var hydrateErr error
	if ov.selfEvent != nil {
		evMap = ov.selfEvent
	} else {
		evMap, hydrateErr = e.hydrateJudgeEventMap(ctx, ev)
	}
	for _, node := range unit.plan.Judges {
		if !eventMatchesOn(node.OnExpr, ev) {
			continue
		}
		if hydrateErr != nil {
			e.dispatchJudgeError(ctx, unit, node, ev, evMap, hydrateErr)
			continue
		}
		evalCtx := ov.apply(replay.EvalContext{
			SelfKey:   ev.ResourceKey,
			SelfEvent: evMap,
			Gates:     unit.copyGateSnapshots(),
		})
		when, err := unit.eval.EvalJudgeWhen(node.Address, evalCtx)
		if err != nil {
			e.dispatchJudgeError(ctx, unit, node, ev, evMap, err)
			continue
		}
		if !when {
			continue
		}
		attrs, attrErr := unit.eval.EvalJudgeAttrs(node.Address, evalCtx)
		if attrErr != nil {
			e.dispatchJudgeError(ctx, unit, node, ev, evMap, attrErr)
			continue
		}
		e.dispatchJudge(ctx, unit, node, ev, evMap, attrs)
	}
}

func (e *Engine) hydrateJudgeEventMap(ctx context.Context, ev protocol.EventEnvelope) (map[string]any, error) {
	fallback := buildEventMap(ev)
	ref := strings.TrimSpace(ev.PayloadRef)
	if len(ev.Payload) > 0 {
		if ref != "" {
			return fallback, errors.New("engine: event envelope must not carry both inline payload and payload_ref")
		}
		return buildEventMap(ev), nil
	}
	if ref == "" {
		return fallback, errors.New("engine: event envelope has neither inline payload nor payload_ref")
	}
	if err := spi.ValidateDigest(ref); err != nil {
		return fallback, fmt.Errorf("engine: invalid judge payload_ref: %w", err)
	}
	if e.cfg.Blobs == nil {
		return fallback, errors.New("engine: blob store is required to resolve judge payload_ref")
	}
	data, err := e.cfg.Blobs.Get(ctx, ref)
	if err != nil {
		return fallback, fmt.Errorf("engine: resolve judge payload_ref: %w", err)
	}
	sum := sha256.Sum256(data)
	if "sha256:"+hex.EncodeToString(sum[:]) != ref {
		return fallback, fmt.Errorf("engine: judge payload_ref %s corrupted", ref)
	}
	hydrated := ev
	hydrated.Payload = data
	return buildEventMap(hydrated), nil
}

func (e *Engine) dispatchJudgeError(ctx context.Context, unit *loadedUnit, node lang.PlanExternalNode, ev protocol.EventEnvelope, evMap map[string]any, cause error) {
	if !e.judgeGate.admit() {
		return
	}
	key := judgeStateKey(encodeActorID(unit.unitID, node.Address, ev.ResourceKey))
	release, err := e.acquireJudgeOrder(ctx, key)
	if err != nil {
		e.judgeGate.done()
		return
	}
	dc := e.beginJudgeDispatch(ctx, unit, node, ev, evMap)
	release()
	binding, resolved := e.resolveJudgeBinding(dc.unitID, dc.judgeAddr, dc.provider, dc.judgeType)
	if resolved && binding.Kind != "" {
		dc.kind = binding.Kind
	}
	if dc.kind == "" {
		if derived, ok := deriveJudgeKind(dc.judgeType); ok {
			dc.kind = derived
		}
	}
	env := e.syntheticJudgeError(dc.operationID, dc.model, cause.Error())
	e.completeJudgeAsync(ctx, dc, env)
}

func (e *Engine) dispatchJudge(ctx context.Context, unit *loadedUnit, node lang.PlanExternalNode, ev protocol.EventEnvelope, evMap map[string]any, attrs map[string]any) {
	if !e.judgeGate.admit() {
		return
	}
	key := judgeStateKey(encodeActorID(unit.unitID, node.Address, ev.ResourceKey))
	release, err := e.acquireJudgeOrder(ctx, key)
	if err != nil {
		e.judgeGate.done()
		return
	}
	dc := e.beginJudgeDispatch(ctx, unit, node, ev, evMap)
	release()
	key = judgeStateKey(encodeActorID(dc.unitID, dc.judgeAddr, dc.resourceKey))

	binding, resolved := e.resolveJudgeBinding(dc.unitID, dc.judgeAddr, dc.provider, dc.judgeType)
	if resolved && binding.Kind != "" {
		dc.kind = binding.Kind
	}
	if dc.kind == "" {
		if derived, ok := deriveJudgeKind(dc.judgeType); ok {
			dc.kind = derived
		}
	}
	if !resolved || binding.Evaluator == nil {
		env := e.syntheticJudgeError(dc.operationID, dc.model, "judge resolver unavailable")
		e.completeJudgeAsync(ctx, dc, env)
		return
	}
	if dc.kind == "" {
		env := e.syntheticJudgeError(dc.operationID, dc.model, fmt.Sprintf("cannot derive judge kind for %q", dc.judgeType))
		e.completeJudgeAsync(ctx, dc, env)
		return
	}

	req, err := buildJudgeRequest(dc, unit, node, ev, attrs)
	if err != nil {
		env := e.syntheticJudgeError(dc.operationID, dc.model, err.Error())
		e.completeJudgeAsync(ctx, dc, env)
		return
	}
	dc.model = req.Model

	egReq, egressErr := e.resolveJudgeEgress(ctx, dc.unitID, binding, req.Text)
	if egressErr != nil {
		env := e.syntheticJudgeOutcome(dc.operationID, dc.model, protocol.JudgeOutcomeAbstain, egressErr.Error())
		e.completeJudgeAsync(ctx, dc, env)
		return
	}
	stale := func() bool {
		return !e.isUnitActiveWithEpoch(dc.unitID, dc.epoch) || e.currentJudgeSeq(key) != dc.seq
	}
	job := judgepool.JudgeJob{
		UnitID:        dc.unitID,
		JudgeAddr:     dc.judgeAddr,
		ResourceKey:   dc.resourceKey,
		Request:       req,
		Evaluator:     binding.Evaluator,
		EgressPolicy:  e.cfg.EgressPolicy,
		EgressRequest: egReq,
		EgressResolver: func(resolveCtx context.Context, payload string) (policy.EgressRequest, error) {
			return e.resolveJudgeEgress(resolveCtx, dc.unitID, binding, payload)
		},
		StaleCheck: stale,
	}

	taskCtx := e.judgeTaskContext()
	if taskCtx == nil {
		e.judgeGate.done()
		return
	}
	if submitErr := e.cfg.JudgePool.Submit(taskCtx, job, func(env protocol.JudgeResultEnvelope) {
		defer e.judgeGate.done()
		e.finishJudge(ctx, dc, env)
	}); submitErr != nil {
		env := e.syntheticJudgeError(dc.operationID, req.Model, submitErr.Error())
		e.completeJudgeAsync(ctx, dc, env)
	}
}

func (e *Engine) completeJudgeAsync(ctx context.Context, dc judgeDispatchContext, env protocol.JudgeResultEnvelope) {
	go func() {
		defer e.judgeGate.done()
		e.finishJudge(ctx, dc, env)
	}()
}

func (e *Engine) beginJudgeDispatch(ctx context.Context, unit *loadedUnit, node lang.PlanExternalNode, ev protocol.EventEnvelope, evMap map[string]any) judgeDispatchContext {
	key := judgeStateKey(encodeActorID(unit.unitID, node.Address, ev.ResourceKey))
	seq := e.nextJudgeSeq(key)
	epoch := unit.record.AuthzEpoch
	if epoch == 0 {
		epoch = 1
	}
	roots := slices.Clone(ev.RootEventIDs)
	if len(roots) == 0 {
		roots = []string{ev.EventID}
	}
	return judgeDispatchContext{
		unitID:      unit.unitID,
		judgeAddr:   node.Address,
		judgeType:   node.TypeName,
		provider:    unit.providerName(node.Provider),
		model:       effectiveJudgeModel(unit.plan, node),
		resourceKey: ev.ResourceKey,
		seq:         seq,
		epoch:       epoch,
		operationID: judgeOperationID(unit.plan.PlanRevision, unit.unitID, node.Address, ev.ResourceKey, ev.EventID),
		eventMap:    evMap,
		sourceID:    ev.EventID,
		rootEvents:  roots,
	}
}

func effectiveJudgeModel(plan *lang.CompiledPlan, node lang.PlanExternalNode) string {
	if strings.TrimSpace(node.Model) != "" {
		return node.Model
	}
	if plan == nil {
		return ""
	}
	for _, provider := range plan.Providers {
		if provider.Address == node.Provider && strings.TrimSpace(provider.Model) != "" {
			return provider.Model
		}
	}
	return ""
}

type judgeIdentityBinding struct {
	PlanRevision string `json:"plan_revision"`
	UnitID       string `json:"unit_id"`
	JudgeAddr    string `json:"judge_addr"`
	ResourceKey  string `json:"resource_key"`
	EventID      string `json:"event_id"`
}

func judgeOperationID(planRevision, unitID, judgeAddr, resourceKey, eventID string) string {
	binding := judgeIdentityBinding{
		PlanRevision: planRevision,
		UnitID:       unitID,
		JudgeAddr:    judgeAddr,
		ResourceKey:  resourceKey,
		EventID:      eventID,
	}
	encoded, err := json.Marshal(binding)
	if err != nil {
		encoded = []byte(fmt.Sprintf("%#v", binding))
	}
	sum := sha256.Sum256(encoded)
	return "judge:" + hex.EncodeToString(sum[:])
}

func judgeCompletionEventID(operationID string) string {
	return "judge.completed:" + operationID
}

func (e *Engine) finishJudge(ctx context.Context, dc judgeDispatchContext, env protocol.JudgeResultEnvelope) {
	if ctx == nil {
		ctx = context.Background()
	}
	key := judgeStateKey(encodeActorID(dc.unitID, dc.judgeAddr, dc.resourceKey))
	if env.Outcome != protocol.JudgeOutcomeStale &&
		(!e.isUnitActiveWithEpoch(dc.unitID, dc.epoch) || e.currentJudgeSeq(key) != dc.seq) {
		env = staleJudgeEnvelope(env)
	}

	observed := env.ObservedAt
	if observed.IsZero() {
		observed = e.now().UTC()
	}
	model := env.Model
	if model == "" {
		model = dc.model
	}
	record := JudgeTelemetryRecord{
		OperationID:      env.OperationID,
		Model:            model,
		Outcome:          env.Outcome,
		LatencyMS:        env.LatencyMS,
		PromptTokens:     env.PromptTokens,
		CompletionTokens: env.CompletionTokens,
		CostUSD:          env.CostUSD,
		ErrorMessage:     env.ErrorMessage,
		ObservedAt:       observed,
	}

	persistCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), detachOperationTimeout)
	defer cancel()
	if err := e.persistJudgeTelemetry(persistCtx, dc, record); err != nil {
		e.judgeGate.fail(fmt.Errorf("engine: persist judge telemetry: %w", err))
	}

	if env.Outcome == protocol.JudgeOutcomeStale {
		return
	}
	if !e.isUnitActiveWithEpoch(dc.unitID, dc.epoch) || e.currentJudgeSeq(key) != dc.seq {
		return
	}

	enqueued := false
	switch env.Outcome {
	case protocol.JudgeOutcomeAnswered:
		if env.Answer == nil {
			return
		}
		answerValue := env.Answer.EvalValue()
		selfResult := answerResultMap(answerValue)
		judgeAnswers := map[string]any{dc.judgeAddr: answerValue}
		enqueued = e.enqueueJudgeCompleted(dc, selfResult, judgeAnswers)
	case protocol.JudgeOutcomeAbstain, protocol.JudgeOutcomeTimeout, protocol.JudgeOutcomeError:
		if dc.kind != spi.JudgeKindChoice {
			return
		}
		outcomeObject := map[string]any{"outcome": string(env.Outcome)}
		selfResult := map[string]any{"outcome": string(env.Outcome), "answer": outcomeObject}
		judgeAnswers := map[string]any{dc.judgeAddr: outcomeObject}
		enqueued = e.enqueueJudgeCompleted(dc, selfResult, judgeAnswers)
	}
	if enqueued {
		if err := e.drain(persistCtx); err != nil {
			e.judgeGate.fail(fmt.Errorf("engine: drain judge completion: %w", err))
		}
	}
}

func (e *Engine) enqueueJudgeCompleted(dc judgeDispatchContext, selfResult, judgeAnswers map[string]any) bool {
	eventID := judgeCompletionEventID(dc.operationID)
	roots := slices.Clone(dc.rootEvents)
	if len(roots) == 0 {
		roots = []string{dc.sourceID}
	}
	synthetic := protocol.EventEnvelope{
		EventID:      eventID,
		RootEventIDs: roots,
		ObservedAt:   e.now().UTC(),
		SignalType:   "judge",
		SignalName:   dc.judgeAddr + ".completed",
		ResourceKey:  dc.resourceKey,
		Payload:      []byte(`{"event_kind":"judge.completed"}`),
	}
	if err := synthetic.Validate(); err != nil {
		return false
	}
	e.internalMu.Lock()
	internal := engineInternalEvent{
		unitID:       dc.unitID,
		ev:           synthetic,
		selfEvent:    dc.eventMap,
		selfResult:   selfResult,
		judgeAnswers: judgeAnswers,
		judgeKey:     judgeStateKey(encodeActorID(dc.unitID, dc.judgeAddr, dc.resourceKey)),
		judgeSeq:     dc.seq,
		judgeEpoch:   dc.epoch,
		isJudge:      true,
	}
	e.internalEvents = append(e.internalEvents, internal)
	hook := e.internalHook
	e.internalMu.Unlock()
	if hook != nil {
		hook(internal)
	}
	return true
}

func (e *Engine) persistJudgeTelemetry(ctx context.Context, dc judgeDispatchContext, record JudgeTelemetryRecord) error {
	key := judgeStateKey(encodeActorID(dc.unitID, dc.judgeAddr, dc.resourceKey))
	release, err := e.acquireJudgeWrite(ctx, key)
	if err != nil {
		return err
	}
	defer release()

	writeLatest := e.shouldWriteJudgeLatest(key, dc.seq)
	sm, err := e.cfg.Store.StateManager("judge_result", encodeActorID(dc.unitID, dc.judgeAddr, dc.resourceKey))
	if err != nil {
		return err
	}
	if err := sm.Set(ctx, JudgeAuditStateKey(record.OperationID), record); err != nil {
		return err
	}
	if writeLatest {
		if err := sm.Set(ctx, KeyJudgeResult, record); err != nil {
			return err
		}
	}
	if err := sm.Save(ctx); err != nil {
		return err
	}
	if writeLatest {
		e.markJudgeCommitted(key, dc.seq)
	}
	return nil
}

func (e *Engine) acquireJudgeWrite(ctx context.Context, key judgeStateKey) (func(), error) {
	e.judgeMu.Lock()
	if e.judgeWriteLocks == nil {
		e.judgeWriteLocks = make(map[judgeStateKey]chan struct{})
	}
	lock := e.judgeWriteLocks[key]
	if lock == nil {
		lock = make(chan struct{}, 1)
		e.judgeWriteLocks[key] = lock
	}
	e.judgeMu.Unlock()
	select {
	case lock <- struct{}{}:
		return func() { <-lock }, nil
	default:
	}
	if hook := e.judgeWriteBlocked; hook != nil {
		hook(key)
	}
	select {
	case lock <- struct{}{}:
		return func() { <-lock }, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (e *Engine) acquireJudgeOrder(ctx context.Context, key judgeStateKey) (func(), error) {
	if ctx == nil {
		ctx = context.Background()
	}
	e.judgeMu.Lock()
	if e.judgeOrderLocks == nil {
		e.judgeOrderLocks = make(map[judgeStateKey]chan struct{})
	}
	lock := e.judgeOrderLocks[key]
	if lock == nil {
		lock = make(chan struct{}, 1)
		e.judgeOrderLocks[key] = lock
	}
	e.judgeMu.Unlock()
	select {
	case lock <- struct{}{}:
		return func() { <-lock }, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (e *Engine) shouldWriteJudgeLatest(key judgeStateKey, seq uint64) bool {
	e.judgeMu.Lock()
	defer e.judgeMu.Unlock()
	return seq >= e.judgeCommittedSeqs[key]
}

func (e *Engine) markJudgeCommitted(key judgeStateKey, seq uint64) {
	e.judgeMu.Lock()
	defer e.judgeMu.Unlock()
	if e.judgeCommittedSeqs == nil {
		e.judgeCommittedSeqs = make(map[judgeStateKey]uint64)
	}
	if seq > e.judgeCommittedSeqs[key] {
		e.judgeCommittedSeqs[key] = seq
	}
}

func (e *Engine) judgeCompletionFresh(internal engineInternalEvent) bool {
	return e.isUnitActiveWithEpoch(internal.unitID, internal.judgeEpoch) &&
		e.currentJudgeSeq(internal.judgeKey) == internal.judgeSeq
}

func (e *Engine) resolveJudgeBinding(unitID, judgeAddr, provider, judgeType string) (JudgeBinding, bool) {
	if e.cfg.JudgeResolver == nil {
		return JudgeBinding{}, false
	}
	binding, ok := e.cfg.JudgeResolver(unitID, judgeAddr, provider, judgeType)
	if !ok || binding.Evaluator == nil {
		return binding, false
	}
	return binding, true
}

func (e *Engine) judgeTaskContext() context.Context {
	e.judgeMu.Lock()
	defer e.judgeMu.Unlock()
	return e.judgeCtx
}

func (e *Engine) nextJudgeSeq(key judgeStateKey) uint64 {
	e.judgeMu.Lock()
	defer e.judgeMu.Unlock()
	if e.judgeSeqs == nil {
		e.judgeSeqs = make(map[string]uint64)
	}
	e.judgeSeqs[string(key)]++
	return e.judgeSeqs[string(key)]
}

func (e *Engine) currentJudgeSeq(key judgeStateKey) uint64 {
	e.judgeMu.Lock()
	defer e.judgeMu.Unlock()
	if e.judgeSeqs == nil {
		return 0
	}
	return e.judgeSeqs[string(key)]
}

func (e *Engine) isUnitActiveWithEpoch(unitID string, epoch uint64) bool {
	if epoch == 0 {
		epoch = 1
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	unit := e.units[unitID]
	if unit == nil || unit.record.Status == store.UnitStatusArchived {
		return false
	}
	activeEpoch := unit.record.AuthzEpoch
	if activeEpoch == 0 {
		activeEpoch = 1
	}
	return activeEpoch == epoch
}

func (e *Engine) syntheticJudgeError(operationID, model, message string) protocol.JudgeResultEnvelope {
	return e.syntheticJudgeOutcome(operationID, model, protocol.JudgeOutcomeError, message)
}

func (e *Engine) syntheticJudgeOutcome(operationID, model string, outcome protocol.JudgeOutcome, message string) protocol.JudgeResultEnvelope {
	return protocol.JudgeResultEnvelope{
		OperationID:  operationID,
		Model:        model,
		Outcome:      outcome,
		ErrorMessage: message,
		ObservedAt:   e.now().UTC(),
	}
}

func staleJudgeEnvelope(env protocol.JudgeResultEnvelope) protocol.JudgeResultEnvelope {
	return protocol.JudgeResultEnvelope{
		OperationID:  env.OperationID,
		Model:        env.Model,
		Outcome:      protocol.JudgeOutcomeStale,
		ErrorMessage: env.ErrorMessage,
		LatencyMS:    env.LatencyMS,
		ObservedAt:   env.ObservedAt,
	}
}

func deriveJudgeKind(judgeType string) (spi.JudgeKind, bool) {
	switch {
	case judgeType == "noul" || strings.HasSuffix(judgeType, "_noul"):
		return spi.JudgeKindNoul, true
	case judgeType == "choice" || strings.HasSuffix(judgeType, "_choice"):
		return spi.JudgeKindChoice, true
	case judgeType == "score" || strings.HasSuffix(judgeType, "_score"):
		return spi.JudgeKindScore, true
	default:
		return "", false
	}
}

func buildJudgeRequest(dc judgeDispatchContext, unit *loadedUnit, node lang.PlanExternalNode, ev protocol.EventEnvelope, attrs map[string]any) (spi.JudgeRequest, error) {
	exec := node.Execution
	if exec == "" {
		exec = spi.ExecutionPureNetworkIO
	}
	req := spi.JudgeRequest{
		OperationID: dc.operationID,
		Provider:    dc.provider,
		JudgeType:   dc.judgeType,
		Kind:        dc.kind,
		Model:       dc.model,
		Execution:   exec,
		Timeout:     time.Duration(node.TimeoutNS),
		Text:        stringAttr(attrs, "text"),
		Criteria:    stringAttr(attrs, "criteria"),
		Options:     stringSliceAttr(attrs["options"]),
		Questions:   stringMapAttr(attrs["questions"]),
		Causal: protocol.CausalEnvelope{
			ResourceKey:      ev.ResourceKey,
			EventID:          ev.EventID,
			OperationID:      dc.operationID,
			PlanRevision:     unit.plan.PlanRevision,
			SnapshotRevision: 1,
			AuthzEpoch:       dc.epoch,
		},
	}
	if err := req.Validate(); err != nil {
		return spi.JudgeRequest{}, fmt.Errorf("invalid judge request: %w", err)
	}
	return req, nil
}

func stringAttr(attrs map[string]any, name string) string {
	if attrs == nil {
		return ""
	}
	if value, ok := attrs[name].(string); ok {
		return value
	}
	return ""
}

func stringSliceAttr(raw any) []string {
	switch typed := raw.(type) {
	case []string:
		return append([]string(nil), typed...)
	case []any:
		out := make([]string, 0, len(typed))
		for _, item := range typed {
			value, ok := item.(string)
			if !ok {
				return nil
			}
			out = append(out, value)
		}
		return out
	default:
		return nil
	}
}

func stringMapAttr(raw any) map[string]string {
	switch typed := raw.(type) {
	case map[string]string:
		out := make(map[string]string, len(typed))
		for key, value := range typed {
			out[key] = value
		}
		return out
	case map[string]any:
		out := make(map[string]string, len(typed))
		for key, item := range typed {
			value, ok := item.(string)
			if !ok {
				return nil
			}
			out[key] = value
		}
		return out
	default:
		return nil
	}
}

func answerResultMap(value any) map[string]any {
	switch typed := value.(type) {
	case map[string]any:
		out := make(map[string]any, len(typed)+1)
		answer := make(map[string]any, len(typed))
		for key, item := range typed {
			out[key] = item
			answer[key] = item
		}
		out["answer"] = answer
		return out
	case map[string]float64:
		out := make(map[string]any, len(typed)+1)
		answer := make(map[string]any, len(typed))
		for key, item := range typed {
			out[key] = item
			answer[key] = item
		}
		out["answer"] = answer
		return out
	case float64:
		return map[string]any{"answer": typed, "value": typed}
	default:
		return map[string]any{"answer": typed}
	}
}

func (e *Engine) resolveJudgeEgress(ctx context.Context, unitID string, binding JudgeBinding, payload string) (policy.EgressRequest, error) {
	unitRecord, found, err := e.cfg.Store.GetUnit(ctx, unitID)
	if err != nil {
		return failClosedJudgeEgress("/", binding, payload), fmt.Errorf("engine: read unit %q for judge egress: %w", unitID, err)
	}
	if !found {
		return failClosedJudgeEgress("/", binding, payload), fmt.Errorf("engine: unit %q not found for judge egress", unitID)
	}
	if unitRecord.Status == store.UnitStatusArchived {
		return failClosedJudgeEgress("/", binding, payload), fmt.Errorf("engine: unit %q is archived", unitID)
	}
	rawDir := unitRecord.DirPath
	if strings.TrimSpace(rawDir) == "" {
		rawDir = "/"
	}
	normalized, err := store.NormalizeDirPath(rawDir)
	if err != nil {
		return failClosedJudgeEgress(normalized, binding, payload), fmt.Errorf("engine: invalid judge unit directory %q: %w", rawDir, err)
	}
	chain := dirAncestors(normalized)
	dirVisibility := store.VisibilityPublic
	hasFence := false
	anyFound := false
	for _, ancestor := range chain {
		record, found, getErr := e.cfg.Store.GetDirectory(ctx, ancestor)
		if getErr != nil {
			return failClosedJudgeEgress(normalized, binding, payload), fmt.Errorf("engine: read directory %q for judge egress: %w", ancestor, getErr)
		}
		if !found {
			if ancestor == "/" {
				continue
			}
			return failClosedJudgeEgress(normalized, binding, payload), fmt.Errorf("engine: ancestor directory %q missing for judge egress", ancestor)
		}
		anyFound = true
		if !validDirectoryVisibility(record.Visibility) {
			return failClosedJudgeEgress(normalized, binding, payload), fmt.Errorf("engine: invalid visibility %q on directory %q", record.Visibility, ancestor)
		}
		dirVisibility = narrowerVisibility(dirVisibility, record.Visibility)
		if record.VaultFence {
			hasFence = true
		}
	}
	if !anyFound {
		effective := unitRecord.Visibility
		if effective == "" {
			effective = store.VisibilityPublic
		}
		if !validDirectoryVisibility(effective) {
			return failClosedJudgeEgress(normalized, binding, payload), fmt.Errorf("engine: invalid unit visibility %q", effective)
		}
		return policy.EgressRequest{
			DirPath:             normalized,
			EffectiveVisibility: effective,
			HasVaultFence:       false,
			EndpointTrust:       binding.EndpointTrust,
			EndpointHost:        binding.EndpointHost,
			Payload:             payload,
		}, nil
	}
	effective := narrowerVisibility(dirVisibility, unitRecord.Visibility)
	if !validDirectoryVisibility(effective) {
		return failClosedJudgeEgress(normalized, binding, payload), fmt.Errorf("engine: invalid effective visibility %q", effective)
	}
	return policy.EgressRequest{
		DirPath:             normalized,
		EffectiveVisibility: effective,
		HasVaultFence:       hasFence,
		EndpointTrust:       binding.EndpointTrust,
		EndpointHost:        binding.EndpointHost,
		Payload:             payload,
	}, nil
}

func failClosedJudgeEgress(dirPath string, binding JudgeBinding, payload string) policy.EgressRequest {
	if dirPath == "" {
		dirPath = "/"
	}
	return policy.EgressRequest{
		DirPath:             dirPath,
		EffectiveVisibility: store.VisibilityPrivate,
		HasVaultFence:       true,
		EndpointTrust:       binding.EndpointTrust,
		EndpointHost:        binding.EndpointHost,
		Payload:             payload,
	}
}

func dirAncestors(normalized string) []string {
	ancestors := []string{"/"}
	if normalized == "/" {
		return ancestors
	}
	parts := strings.Split(strings.TrimPrefix(normalized, "/"), "/")
	current := ""
	for _, part := range parts {
		current += "/" + part
		ancestors = append(ancestors, current)
	}
	return ancestors
}

func validDirectoryVisibility(visibility store.Visibility) bool {
	switch visibility {
	case store.VisibilityPublic, store.VisibilityInternal, store.VisibilityPrivate:
		return true
	default:
		return false
	}
}

func narrowerVisibility(a, b store.Visibility) store.Visibility {
	if a == "" {
		return b
	}
	if b == "" {
		return a
	}
	rank := func(v store.Visibility) int {
		switch v {
		case store.VisibilityPublic:
			return 1
		case store.VisibilityInternal:
			return 2
		case store.VisibilityPrivate:
			return 3
		default:
			return 4
		}
	}
	if rank(a) >= rank(b) {
		if rank(a) >= 4 {
			return store.VisibilityPrivate
		}
		return a
	}
	if rank(b) >= 4 {
		return store.VisibilityPrivate
	}
	return b
}
