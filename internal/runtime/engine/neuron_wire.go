package engine

// neuron_wire.go wires NeuronActor, the thalamus hybrid router, and the
// blindspot reservoir into the engine orchestration lifecycle.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/lonegunmanb/nerv/contracts/actors"
	neurongen "github.com/lonegunmanb/nerv/internal/actor/gen/neuron"
	neurondomain "github.com/lonegunmanb/nerv/internal/actor/neuron/domain"
	"github.com/lonegunmanb/nerv/internal/actorrt"
	"github.com/lonegunmanb/nerv/internal/lang"
	"github.com/lonegunmanb/nerv/internal/protocol"
	"github.com/lonegunmanb/nerv/internal/replay"
	"github.com/lonegunmanb/nerv/internal/runtime/thalamus"
	"github.com/lonegunmanb/nerv/internal/store"
)

// NeuronSnapshot is a read-only view of one neuron actor's live potential.
type NeuronSnapshot struct {
	UnitID          string                         `json:"unit_id"`
	NeuronAddr      string                         `json:"neuron_addr"`
	ResourceKey     string                         `json:"resource_key"`
	Potential       float64                        `json:"potential"`
	Threshold       float64                        `json:"threshold"`
	InCooldown      bool                           `json:"in_cooldown"`
	SuppressedCount uint64                         `json:"suppressed_count"`
	Revoked         bool                           `json:"revoked"`
	TopEvidence     []neurondomain.EvidenceLineage `json:"top_evidence"`
	UpdatedAt       time.Time                      `json:"updated_at"`
}

// neuronTrigger carries the event context of a neuron firing so downstream
// reflex emit expressions and event fields can be evaluated at outbox delivery.
type neuronTrigger struct {
	EventMap     map[string]any `json:"event_map,omitempty"`
	EventID      string         `json:"event_id,omitempty"`
	SelfResult   map[string]any `json:"self_result,omitempty"`
	JudgeAnswers map[string]any `json:"judge_answers,omitempty"`
}

const (
	neuronTriggerActorType = "neuron_trigger"
	keyNeuronTrigger       = "nerv:neuron:trigger"
)

func neuronConfigForNode(node lang.PlanNeuronNode) neurondomain.NeuronConfig {
	return neurondomain.NeuronConfig{
		Threshold:       node.Threshold,
		DecayHalfLife:   time.Duration(node.DecayNS),
		CooldownMuteFor: time.Duration(node.CooldownMuteForNS),
	}
}

func neuronEvidencePayload(lines []neurondomain.EvidenceLineage) []map[string]any {
	out := make([]map[string]any, len(lines))
	for i, line := range lines {
		out[i] = map[string]any{
			"evidence_key": line.EvidenceKey,
			"max_pos":      line.MaxPos,
			"max_neg":      line.MaxNeg,
			"anchor_at":    line.AnchorAt.UTC().Format(time.RFC3339Nano),
			"contribution": line.Contribution,
			"source":       line.Source,
		}
	}
	return out
}

func neuronTriggerKey(actorID, operationID string) string {
	return actorID + "\x00" + operationID
}

func (e *Engine) neuronDomainState(ctx context.Context, actorID string) (neurondomain.NeuronState, error) {
	sm, err := e.cfg.Store.StateManager("neuron", actorID)
	if err != nil {
		return neurondomain.NeuronState{}, err
	}
	var state neurondomain.NeuronState
	if err := sm.Get(ctx, neurongen.KeyNeuronDomainState, &state); err != nil && !errors.Is(err, actorrt.ErrStateNotFound) {
		return neurondomain.NeuronState{}, err
	}
	return state, nil
}

func (e *Engine) readNeuronControl(ctx context.Context, actorID string) (actors.NeuronControl, error) {
	sm, err := e.cfg.Store.StateManager("neuron", actorID)
	if err != nil {
		return actors.NeuronControl{}, err
	}
	var env actorrt.PersistedEnvelope[actors.NeuronControl, struct{}]
	if err := sm.Get(ctx, actorrt.KeyActorEnvelope, &env); err != nil {
		if errors.Is(err, actorrt.ErrStateNotFound) {
			return actors.NeuronControl{}, nil
		}
		return actors.NeuronControl{}, err
	}
	return env.Control, nil
}

func (e *Engine) snapshotFromNeuron(ctx context.Context, unit *loadedUnit, neuronAddr, key string, node lang.PlanNeuronNode, actorID string) (NeuronSnapshot, error) {
	state, err := e.neuronDomainState(ctx, actorID)
	if err != nil {
		return NeuronSnapshot{}, err
	}
	cfg := neuronConfigForNode(node)
	if cfg.Threshold <= 0 {
		cfg.Threshold = 1
	}
	now := e.now().UTC()
	potential, err := neurondomain.ComputePotential(state, cfg, now)
	if err != nil {
		return NeuronSnapshot{}, err
	}
	topEvidence, err := neurondomain.TopKEvidence(state, cfg, now)
	if err != nil {
		return NeuronSnapshot{}, err
	}
	if topEvidence == nil {
		topEvidence = []neurondomain.EvidenceLineage{}
	}
	control, err := e.readNeuronControl(ctx, actorID)
	if err != nil {
		return NeuronSnapshot{}, err
	}
	updatedAt := now
	if state.UpdatedAt != nil && !state.UpdatedAt.IsZero() {
		updatedAt = state.UpdatedAt.UTC()
	}
	revoked := state.Revoked || control.Revoked
	inCooldown := false
	if state.LastFiredAt != nil && cfg.CooldownMuteFor > 0 {
		inCooldown = now.Sub(state.LastFiredAt.UTC()) < cfg.CooldownMuteFor
	}
	snapshot := NeuronSnapshot{
		UnitID:          unit.unitID,
		NeuronAddr:      neuronAddr,
		ResourceKey:     key,
		Potential:       potential,
		Threshold:       cfg.Threshold,
		InCooldown:      inCooldown,
		SuppressedCount: state.SuppressedCount,
		Revoked:         revoked,
		TopEvidence:     topEvidence,
		UpdatedAt:       updatedAt,
	}
	return snapshot, nil
}

// ListNeuronSnapshots returns deterministic neuron potential snapshots for unitID.
func (e *Engine) ListNeuronSnapshots(ctx context.Context, unitID string) ([]NeuronSnapshot, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	actorIDs, err := e.cfg.Store.ListActors(ctx, "neuron")
	if err != nil {
		return nil, err
	}
	slices.Sort(actorIDs)
	unit := e.getUnit(unitID)
	out := make([]NeuronSnapshot, 0, len(actorIDs))
	for _, actorID := range actorIDs {
		uid, neuronAddr, key, incarnation, ok := decodeActorIDWithInc(actorID)
		if !ok || uid != unitID {
			continue
		}
		if unit != nil && incarnation != 0 && incarnation != unit.incarnation {
			continue
		}
		node, configured := e.readNeuronConfig(unit, unitID, neuronAddr)
		if !configured {
			node = lang.PlanNeuronNode{Address: neuronAddr}
		}
		snapshot, snapErr := e.snapshotFromNeuron(ctx, &loadedUnit{unitID: unitID}, neuronAddr, key, node, actorID)
		if snapErr != nil {
			return nil, snapErr
		}
		out = append(out, snapshot)
	}
	return out, nil
}

func (e *Engine) getNeuronActor(unit *loadedUnit, neuronAddr, key string) (*neurongen.NeuronActor, error) {
	actorID := unit.actorID(neuronAddr, key)
	e.actorsMu.Lock()
	existing := e.neuronActors[actorID]
	e.actorsMu.Unlock()
	if existing != nil {
		return existing, nil
	}
	state, err := e.cfg.Store.StateManager("neuron", actorID)
	if err != nil {
		return nil, err
	}
	node := unit.neuronByAddr[neuronAddr]
	epoch := unit.record.AuthzEpoch
	if epoch == 0 {
		epoch = 1
	}
	actor := neurongen.NewNeuronActor(actorID, neurongen.NeuronActorConfig{
		State:      state,
		Publisher:  e.pub,
		Reminders:  e.scheduler,
		Domain:     neurongen.NeuronDomainAdapter{State: state, Config: neuronConfigForNode(node)},
		AuthzEpoch: func(neurongen.NeuronControl) uint64 { return e.currentUnitAuthzEpoch(unit.unitID, epoch) },
	})
	e.actorsMu.Lock()
	if current := e.neuronActors[actorID]; current != nil {
		e.actorsMu.Unlock()
		return current, nil
	}
	e.neuronActors[actorID] = actor
	e.actorsMu.Unlock()
	return actor, nil
}

func (e *Engine) persistNeuronTrigger(ctx context.Context, actorID, operationID string, trigger neuronTrigger) {
	e.neuronMu.Lock()
	if e.pendingNeuronTriggers == nil {
		e.pendingNeuronTriggers = make(map[string]neuronTrigger)
	}
	e.pendingNeuronTriggers[neuronTriggerKey(actorID, operationID)] = trigger
	e.neuronMu.Unlock()
	if e.cfg.Store == nil {
		return
	}
	sm, err := e.cfg.Store.StateManager(neuronTriggerActorType, actorID)
	if err != nil {
		return
	}
	if err := sm.Set(ctx, keyNeuronTrigger+":"+operationID, trigger); err != nil {
		return
	}
	_ = sm.Save(ctx)
}

func (e *Engine) getNeuronTrigger(ctx context.Context, actorID, operationID string) neuronTrigger {
	key := neuronTriggerKey(actorID, operationID)
	e.neuronMu.Lock()
	trigger, ok := e.pendingNeuronTriggers[key]
	e.neuronMu.Unlock()
	if ok {
		return trigger
	}
	if e.cfg.Store == nil || strings.TrimSpace(operationID) == "" {
		return neuronTrigger{}
	}
	sm, err := e.cfg.Store.StateManager(neuronTriggerActorType, actorID)
	if err != nil {
		return neuronTrigger{}
	}
	var stored neuronTrigger
	if err := sm.Get(ctx, keyNeuronTrigger+":"+operationID, &stored); err != nil {
		return neuronTrigger{}
	}
	return stored
}

func (e *Engine) deleteNeuronTrigger(ctx context.Context, actorID, operationID string) {
	key := neuronTriggerKey(actorID, operationID)
	e.neuronMu.Lock()
	delete(e.pendingNeuronTriggers, key)
	e.neuronMu.Unlock()
	e.deletePersistedNeuronTrigger(ctx, actorID, operationID)
}

func (e *Engine) deletePersistedNeuronTrigger(ctx context.Context, actorID, operationID string) {
	if e.cfg.Store == nil || strings.TrimSpace(operationID) == "" {
		return
	}
	sm, err := e.cfg.Store.StateManager(neuronTriggerActorType, actorID)
	if err != nil {
		return
	}
	if err := sm.Remove(ctx, keyNeuronTrigger+":"+operationID); err != nil && !errors.Is(err, actorrt.ErrStateNotFound) {
		return
	}
	_ = sm.Save(ctx)
}

func (e *Engine) routerRuleForSignal(unit *loadedUnit, signalType string, status store.UnitStatus) thalamus.RouteRule {
	return thalamus.RouteRule{
		UnitID:     unit.unitID,
		DirPath:    unit.record.DirPath,
		SignalType: signalType,
		Status:     status,
	}
}

func (e *Engine) registerRouterUnit(unit *loadedUnit) error {
	if e.cfg.Router == nil || unit == nil {
		return nil
	}
	status := unit.lifecycleStatus()
	if status != store.UnitStatusDormant {
		status = store.UnitStatusActive
	}
	seen := make(map[string]struct{}, len(unit.plan.Signals))
	rules := make([]thalamus.RouteRule, 0, len(unit.plan.Signals))
	for _, sig := range unit.plan.Signals {
		if strings.TrimSpace(sig.TypeName) == "" {
			continue
		}
		if _, exists := seen[sig.TypeName]; exists {
			continue
		}
		seen[sig.TypeName] = struct{}{}
		rules = append(rules, e.routerRuleForSignal(unit, sig.TypeName, status))
	}
	return e.cfg.Router.RegisterUnit(unit.unitID, status, rules)
}

func (e *Engine) syncRouterUnitStatus(unitID string, status store.UnitStatus) {
	if e.cfg.Router == nil || strings.TrimSpace(unitID) == "" {
		return
	}
	e.cfg.Router.SetUnitStatus(unitID, status)
}

// revokedNeuronActorID is used for resolved units whose loadedUnit snapshot is
// no longer available in memory.
func (e *Engine) revokeUnitNeurons(ctx context.Context, unit *loadedUnit) []error {
	if e.cfg.Store == nil || unit == nil {
		return nil
	}
	actorIDs, err := e.cfg.Store.ListActors(ctx, "neuron")
	if err != nil {
		return []error{err}
	}
	slices.Sort(actorIDs)
	revokeEpoch := unit.record.AuthzEpoch + 1
	if revokeEpoch <= 1 {
		revokeEpoch = 2
	}
	revokeAll := unit.plan == nil && unit.incarnation == 0
	var errs []error
	for _, actorID := range actorIDs {
		uid, addr, key, incarnation, ok := decodeActorIDWithInc(actorID)
		if !ok || uid != unit.unitID {
			continue
		}
		if !revokeAll && incarnation != unit.incarnation {
			continue
		}
		if unit.plan != nil {
			if _, exists := unit.neuronByAddr[addr]; !exists && unit.neuronByAddr != nil {
				continue
			}
		}
		revokeUnit := unit
		if revokeUnit.record.AuthzEpoch == 0 && unit.plan == nil {
			revokeUnit = &loadedUnit{unitID: uid, record: unit.record, incarnation: incarnation}
		}
		actor, actorErr := e.getNeuronActorForID(revokeUnit, actorID, addr, key, incarnation)
		if actorErr != nil {
			errs = append(errs, actorErr)
			continue
		}
		if _, revokeErr := actor.Revoke(ctx, neurongen.NeuronRevokeReq{
			NewAuthzEpoch: revokeEpoch,
			LogicalNow:    e.now(),
		}); revokeErr != nil && !errors.Is(revokeErr, actorrt.ErrPreconditionFailed) {
			errs = append(errs, revokeErr)
		}
		if cancelErr := e.scheduler.Cancel(ctx, "neuron", actorID, actorrt.DefaultAckReminderName); cancelErr != nil {
			errs = append(errs, cancelErr)
		}
		e.evictNeuronCaches(actorID)
	}
	return errs
}

func (e *Engine) getNeuronActorForID(unit *loadedUnit, actorID, addr, key string, incarnation uint64) (*neurongen.NeuronActor, error) {
	if unit == nil {
		return nil, errors.New("engine: nil unit for neuron actor")
	}
	clone := &loadedUnit{
		unitID:       unit.unitID,
		plan:         unit.plan,
		record:       unit.record,
		incarnation:  incarnation,
		neuronByAddr: maps.Clone(unit.neuronByAddr),
	}
	if clone.neuronByAddr == nil {
		clone.neuronByAddr = map[string]lang.PlanNeuronNode{}
	}
	if _, exists := clone.neuronByAddr[addr]; !exists && unit.plan != nil {
		for _, node := range unit.plan.Neurons {
			if node.Address == addr {
				clone.neuronByAddr[addr] = node
				break
			}
		}
	}
	if _, exists := clone.neuronByAddr[addr]; !exists {
		clone.neuronByAddr[addr] = lang.PlanNeuronNode{Address: addr}
	}
	return e.getNeuronActor(clone, addr, key)
}

func (e *Engine) evictNeuronCaches(actorID string) {
	e.actorsMu.Lock()
	delete(e.neuronActors, actorID)
	e.actorsMu.Unlock()
	e.neuronMu.Lock()
	prefix := actorID + "\x00"
	for key := range e.pendingNeuronTriggers {
		if strings.HasPrefix(key, prefix) {
			delete(e.pendingNeuronTriggers, key)
		}
	}
	e.neuronMu.Unlock()
}

func (e *Engine) evictUnitNeuronState(unitID string) {
	e.actorsMu.Lock()
	for actorID := range e.neuronActors {
		if uid, _, _, ok := decodeActorID(actorID); ok && uid == unitID {
			delete(e.neuronActors, actorID)
		}
	}
	e.actorsMu.Unlock()
	e.neuronMu.Lock()
	delete(e.neuronConfigs, unitID)
	for key := range e.pendingNeuronTriggers {
		actorID, _, _ := strings.Cut(key, "\x00")
		if uid, _, _, ok := decodeActorID(actorID); ok && uid == unitID {
			delete(e.pendingNeuronTriggers, key)
		}
	}
	e.neuronMu.Unlock()
}

func (e *Engine) dispatchNeuronReminder(ctx context.Context, unit *loadedUnit, addr, key string, rec store.ReminderRecord) error {
	if rec.Name != actorrt.DefaultAckReminderName {
		return nil
	}
	actor, err := e.getNeuronActor(unit, addr, key)
	if err != nil {
		return err
	}
	dispatchErr := actor.DispatchReminder(ctx, rec.Name)
	flushErr := e.pub.flushDeferred(ctx)
	if dispatchErr != nil && !errors.Is(dispatchErr, actorrt.ErrPreconditionFailed) {
		return errors.Join(dispatchErr, flushErr)
	}
	return flushErr
}

func (e *Engine) readNeuronConfig(unit *loadedUnit, unitID, neuronAddr string) (lang.PlanNeuronNode, bool) {
	if unit != nil {
		if node, ok := unit.neuronByAddr[neuronAddr]; ok {
			return node, true
		}
		if unit.plan != nil {
			for _, node := range unit.plan.Neurons {
				if node.Address == neuronAddr {
					return node, true
				}
			}
		}
		if unitID == "" {
			unitID = unit.unitID
		}
	}
	if strings.TrimSpace(unitID) == "" {
		return lang.PlanNeuronNode{}, false
	}
	e.neuronMu.Lock()
	node, ok := e.neuronConfigs[unitID][neuronAddr]
	e.neuronMu.Unlock()
	return node, ok
}

func normalizeNeuronSignalName(neuronAddr, emit string) string {
	return neuronAddr + `.fired["` + emit + `"]`
}

func (e *Engine) handleNeuronTrigger(ctx context.Context, targetID, sourceID, operationID string) error {
	unitID, neuronAddr, key, ok := decodeActorID(targetID)
	if !ok {
		return nil
	}
	unit := e.getUnit(unitID)
	if unit == nil || unit.fenced.Load() {
		return nil
	}
	status := unit.lifecycleStatus()
	if status == store.UnitStatusResolved || status == store.UnitStatusArchived {
		return nil
	}
	if sourceID != "" {
		if _, _, _, srcInc, srcOK := decodeActorIDWithInc(sourceID); !srcOK || srcInc != unit.incarnation {
			return nil
		}
	}
	node, exists := e.readNeuronConfig(unit, unitID, neuronAddr)
	if !exists {
		return nil
	}
	actorID := unit.actorID(neuronAddr, key)
	state, err := e.neuronDomainState(ctx, actorID)
	if err != nil {
		return err
	}
	cfg := neuronConfigForNode(node)
	now := e.now().UTC()
	potential, err := neurondomain.ComputePotential(state, cfg, now)
	if err != nil {
		return err
	}
	topEvidence, err := neurondomain.TopKEvidence(state, cfg, now)
	if err != nil {
		return err
	}
	if topEvidence == nil {
		topEvidence = []neurondomain.EvidenceLineage{}
	}
	trigger := e.getNeuronTrigger(ctx, actorID, operationID)
	emits := node.Emits
	if len(emits) == 0 {
		emits = []lang.PlanNeuronEmit{{Name: ""}}
	}
	for _, emit := range emits {
		if err := e.dispatchNeuronEmit(ctx, unit, neuronAddr, key, actorID, operationID, now, potential, neuronEvidencePayload(topEvidence), trigger, emit); err != nil {
			return err
		}
	}
	e.deleteNeuronTrigger(ctx, actorID, operationID)
	return nil
}

func (e *Engine) dispatchNeuronEmit(
	ctx context.Context,
	unit *loadedUnit,
	neuronAddr, key, actorID, operationID string,
	now time.Time,
	potential float64,
	topEvidencePayload []map[string]any,
	trigger neuronTrigger,
	emit lang.PlanNeuronEmit,
) error {
	attrs, err := unit.eval.EvalNeuronEmitAttrs(neuronAddr, emit.Name, replay.EvalContext{
		SelfKey:      key,
		BoundGate:    neuronAddr,
		SelfEvent:    trigger.EventMap,
		SelfResult:   trigger.SelfResult,
		JudgeAnswers: trigger.JudgeAnswers,
		Gates:        unit.copyGateSnapshots(),
	})
	if err != nil {
		if trigger.EventMap != nil || len(trigger.SelfResult) > 0 {
			return err
		}
		attrs = map[string]any{}
	}
	eventMap := make(map[string]any, len(attrs)+9)
	for name, value := range attrs {
		eventMap[name] = value
	}
	signalName := normalizeNeuronSignalName(neuronAddr, emit.Name)
	triggerBase := strings.TrimSpace(operationID)
	if triggerBase == "" {
		triggerBase = actorID
	}
	eventID := "neuron.fire:" + actorID + ":" + emit.Name + ":" + triggerBase
	eventMap["neuron"] = neuronAddr
	eventMap["emit"] = emit.Name
	eventMap["potential"] = potential
	eventMap["top_evidence"] = topEvidencePayload
	eventMap["event_id"] = eventID
	eventMap["signal_type"] = "neuron"
	eventMap["signal_name"] = signalName
	eventMap["resource_key"] = key
	payload, err := json.Marshal(eventMap)
	if err != nil {
		return err
	}
	synthetic := protocol.EventEnvelope{
		EventID:      eventID,
		RootEventIDs: []string{eventID},
		ObservedAt:   now,
		SignalType:   "neuron",
		SignalName:   signalName,
		ResourceKey:  key,
		Payload:      payload,
	}
	triggerKey := "neuron:" + emit.Name + ":" + triggerBase
	extras := map[string]any{
		"potential":    potential,
		"top_evidence": topEvidencePayload,
	}
	ov := eventEvalOverrides{selfResult: trigger.SelfResult, judgeAnswers: trigger.JudgeAnswers}
	for _, reflexNode := range unit.plan.Reflexes {
		if !eventMatchesOn(reflexNode.OnExpr, synthetic) {
			continue
		}
		if err := e.dispatchReflexWithExtras(ctx, unit, reflexNode, key, neuronAddr, eventID, eventMap, triggerKey, nil, ov, extras); err != nil {
			return err
		}
	}
	e.dispatchMatchingTasks(ctx, unit, synthetic, eventEvalOverrides{
		selfEvent:    eventMap,
		selfResult:   trigger.SelfResult,
		judgeAnswers: trigger.JudgeAnswers,
	})
	return nil
}

func (e *Engine) processNeuronsForEvent(ctx context.Context, unit *loadedUnit, ev protocol.EventEnvelope, evMap map[string]any, ov eventEvalOverrides) error {
	for _, node := range unit.plan.Neurons {
		for _, input := range node.Inputs {
			if !eventMatchesOn(input.FromExpr, ev) {
				continue
			}
			if err := e.ingestNeuronInput(ctx, unit, ev, evMap, ov, node, input); err != nil {
				return err
			}
		}
	}
	return nil
}

func (e *Engine) ingestNeuronInput(ctx context.Context, unit *loadedUnit, ev protocol.EventEnvelope, evMap map[string]any, ov eventEvalOverrides, node lang.PlanNeuronNode, input lang.PlanNeuronInput) error {
	evalCtx := ov.apply(replay.EvalContext{
		SelfKey:   ev.ResourceKey,
		SelfEvent: evMap,
		Gates:     unit.copyGateSnapshots(),
	})
	key, weight, evidenceKey, matched, err := unit.eval.EvalNeuronInput(node.Address, input.Name, evalCtx)
	if err != nil || !matched {
		return err
	}
	if strings.TrimSpace(key) == "" {
		key = ev.ResourceKey
	}
	if strings.TrimSpace(evidenceKey) == "" {
		evidenceKey = ev.EventID
	}
	if strings.TrimSpace(evidenceKey) == "" {
		evidenceKey = node.Address + ":" + input.Name
	}
	actor, err := e.getNeuronActor(unit, node.Address, key)
	if err != nil {
		return err
	}
	actorID := unit.actorID(node.Address, key)
	operationID := fmt.Sprintf("neuron:%s:%s:%s:%s", node.Address, key, input.Name, ev.EventID)
	decision, ingestErr := actor.IngestEvidence(ctx, neurongen.NeuronIngestReq{
		Input: neurondomain.EvidenceInput{
			EvidenceKey: evidenceKey,
			Weight:      weight,
			AnchorAt:    neuronEvidenceAnchor(e.now(), ev),
			Source:      node.Address + ":" + input.Name,
		},
		LogicalNow:   e.now(),
		DownstreamID: encodeActorID(unit.unitID, node.Address, key),
		OperationID:  operationID,
	})
	if errors.Is(ingestErr, actorrt.ErrPreconditionFailed) {
		return nil
	}
	if ingestErr != nil {
		return ingestErr
	}
	if decision.Kind == neurondomain.NeuronDecisionFire {
		e.persistNeuronTrigger(ctx, actorID, operationID, neuronTrigger{
			EventMap:     evMap,
			EventID:      ev.EventID,
			SelfResult:   ov.selfResult,
			JudgeAnswers: ov.judgeAnswers,
		})
	}
	return nil
}

func neuronEvidenceAnchor(now time.Time, ev protocol.EventEnvelope) time.Time {
	if ev.OccurredAt != nil && !ev.OccurredAt.IsZero() {
		return ev.OccurredAt.UTC()
	}
	if !ev.ObservedAt.IsZero() {
		return ev.ObservedAt.UTC()
	}
	return now.UTC()
}

func (e *Engine) schedulePassiveWake(ctx context.Context, unitID string, ev protocol.EventEnvelope) {
	if !e.bg.admit() {
		return
	}
	go func() {
		defer e.bg.done()
		wakeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), detachOperationTimeout)
		defer cancel()
		if err := e.WakeUnit(wakeCtx, unitID, "passive_wake"); err != nil {
			e.recordPassiveWakeError(unitID, err)
			return
		}
		if err := e.ingestDirect(wakeCtx, unitID, ev); err != nil {
			e.recordPassiveWakeError(unitID, err)
		}
	}()
}

func (e *Engine) recordPassiveWakeError(unitID string, err error) {
	if err == nil {
		return
	}
	e.passiveWakeMu.Lock()
	if e.passiveWakeErrors == nil {
		e.passiveWakeErrors = make(map[string]error)
	}
	e.passiveWakeErrors[unitID] = err
	e.passiveWakeMu.Unlock()
}

func (e *Engine) ingestDirect(ctx context.Context, unitID string, ev protocol.EventEnvelope) error {
	unit := e.getUnit(unitID)
	if unit == nil {
		return nil
	}
	return e.ingestEventForUnit(ctx, unit, ev)
}

func (e *Engine) routeIngestEvent(ctx context.Context, ev protocol.EventEnvelope) error {
	if e.cfg.Router == nil {
		return nil
	}
	result, _, err := e.cfg.Router.RouteAndSample(ctx, ev, e.cfg.Blindspot)
	if err != nil {
		return err
	}
	for _, unitID := range result.WakeDormantUnitIDs {
		e.schedulePassiveWake(ctx, unitID, ev)
	}
	return nil
}
