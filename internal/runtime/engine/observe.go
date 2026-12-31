package engine

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/lonegunmanb/nerv/contracts/actors"
	gatedomain "github.com/lonegunmanb/nerv/internal/actor/gate/domain"
	reflexgen "github.com/lonegunmanb/nerv/internal/actor/gen/reflex"
	reflexdomain "github.com/lonegunmanb/nerv/internal/actor/reflex/domain"
	timeoutdomain "github.com/lonegunmanb/nerv/internal/actor/timeout/domain"
	"github.com/lonegunmanb/nerv/internal/actorrt"
	"github.com/lonegunmanb/nerv/internal/lang"
	"github.com/lonegunmanb/nerv/internal/spi"
	"github.com/lonegunmanb/nerv/internal/store"
)

// Errors returned by the observation and triage surface.
var (
	ErrInvalidTriageState  = errors.New("engine: invalid triage state")
	ErrActionRevoked       = errors.New("engine: action revoked")
	ErrActionNotFound      = errors.New("engine: action not found")
	ErrUnitNotFound        = errors.New("engine: unit not found")
	ErrUnitAlreadyArchived = errors.New("engine: unit already archived")
)

// SourceFileSnapshot is a bounded, read-only source view for a loaded unit.
type SourceFileSnapshot struct {
	Name      string `json:"name"`
	Path      string `json:"path"`
	SizeBytes int64  `json:"size_bytes"`
	LineCount int    `json:"line_count"`
	Content   string `json:"content"`
}

// TopologyNode and TopologyEdge are the stable wire representation of a unit graph.
type TopologyNode struct {
	Address                 string `json:"address"`
	Kind                    string `json:"kind"`
	Name                    string `json:"name,omitempty"`
	ModulePath              string `json:"module_path,omitempty"`
	Col                     int    `json:"col"`
	InFlightCount           int    `json:"in_flight_count"`
	ActiveCooldownCount     int    `json:"active_cooldown_count"`
	TotalSuppressedCooldown uint64 `json:"total_suppressed_cooldown"`
}

type TopologyEdge struct {
	From string `json:"from"`
	To   string `json:"to"`
	Kind string `json:"edge_kind"`
}

type GateSlots struct {
	Filled       int      `json:"filled"`
	Total        int      `json:"total"`
	MissingSlots []string `json:"missing_slots,omitempty"`
	TriState     string   `json:"tri_state,omitempty"`
}

type TimeoutSnapshot struct {
	Phase       string    `json:"phase,omitempty"`
	RemainingMS int64     `json:"remaining_ms,omitempty"`
	NextFireAt  time.Time `json:"next_fire_at,omitzero"`
}

type ReflexSnapshot struct {
	Phase                   string    `json:"phase,omitempty"`
	Mode                    string    `json:"mode,omitempty"`
	OperationID             string    `json:"operation_id,omitempty"`
	RemoteRef               string    `json:"remote_ref,omitempty"`
	Attempt                 uint64    `json:"attempt,omitempty"`
	CooldownRemainingMS     int64     `json:"cooldown_remaining_ms,omitempty"`
	SuppressedCooldownCount uint64    `json:"suppressed_cooldown_count,omitempty"`
	LastSucceededAt         time.Time `json:"last_succeeded_at,omitzero"`
	Revoked                 bool      `json:"revoked"`
	UpdatedAt               time.Time `json:"updated_at,omitzero"`
}

type InstanceSnapshot struct {
	ResourceKey  string          `json:"resource_key"`
	UrgencyRank  int             `json:"urgency_rank"`
	GateSlots    GateSlots       `json:"gate_slots"`
	TimeoutState TimeoutSnapshot `json:"timeout_state"`
	ReflexState  ReflexSnapshot  `json:"reflex_state"`
}

type UnitSnapshot struct {
	UnitID      string               `json:"unit_id"`
	DirPath     string               `json:"dir_path,omitempty"`
	Status      store.UnitStatus     `json:"status,omitempty"`
	Nodes       []TopologyNode       `json:"nodes"`
	Edges       []TopologyEdge       `json:"edges"`
	Instances   []InstanceSnapshot   `json:"instances"`
	SourceFiles []SourceFileSnapshot `json:"source_files,omitzero"`
}

type TriageGuidance struct {
	TriggerSummary string   `json:"trigger_summary,omitempty"`
	BlockReason    string   `json:"block_reason,omitempty"`
	Checklist      []string `json:"checklist,omitempty"`
}

type ActionSnapshot struct {
	UnitID                  string         `json:"unit_id"`
	ReflexAddr              string         `json:"reflex_addr"`
	ResourceKey             string         `json:"resource_key"`
	OperationID             string         `json:"operation_id"`
	Phase                   string         `json:"phase,omitempty"`
	EffectiveStatus         string         `json:"effective_status"`
	Attempt                 uint64         `json:"attempt,omitempty"`
	RemoteRef               string         `json:"remote_ref,omitempty"`
	CooldownRemainingMS     int64          `json:"cooldown_remaining_ms,omitempty"`
	SuppressedCooldownCount uint64         `json:"suppressed_cooldown_count,omitempty"`
	Revoked                 bool           `json:"revoked"`
	UpdatedAt               time.Time      `json:"updated_at,omitzero"`
	TriageGuidance          TriageGuidance `json:"triage_guidance"`
}

type TriageRequest struct {
	UnitID       string `json:"unit_id"`
	ReflexAddr   string `json:"reflex_addr"`
	ResourceKey  string `json:"resource_key"`
	OperationID  string `json:"operation_id"`
	Decision     string `json:"decision"`
	Reason       string `json:"reason"`
	OperatorType string `json:"operator_type"`
	OperatorID   string `json:"operator_id"`
}

type TriageAuditRecord struct {
	OperationID  string    `json:"operation_id"`
	Decision     string    `json:"decision"`
	Reason       string    `json:"reason"`
	OperatorType string    `json:"operator_type"`
	OperatorID   string    `json:"operator_id"`
	DecidedAt    time.Time `json:"decided_at"`
}

type CooldownRecord struct {
	LastSucceededAt time.Time `json:"last_succeeded_at"`
	SuppressedCount uint64    `json:"suppressed_count"`
	UpdatedAt       time.Time `json:"updated_at"`
}

const (
	keyReflexTriage     = "nerv:reflex:triage"
	maxSourceFileBytes  = 256 << 10
	maxSourceTotalBytes = 1 << 20
	maxSourceFiles      = 64
)

type gateObservation struct {
	addr  string
	state gatedomain.GateState
}

type timeoutObservation struct {
	addr  string
	state timeoutdomain.TimeoutState
}

type reflexObservation struct {
	addr        string
	persisted   reflexgen.PersistedReflexDomain
	cooldown    reflexCooldownRecord
	cooldownDur time.Duration
}

type instanceAccumulator struct {
	resourceKey string
	gate        *gateObservation
	timeout     *timeoutObservation
	reflex      *reflexObservation
}

type cooldownActorKey struct {
	addr        string
	resourceKey string
}

// SnapshotUnit builds the read-only aggregated or x-ray topology view for one unit.
func (e *Engine) SnapshotUnit(ctx context.Context, unitID string) (UnitSnapshot, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return UnitSnapshot{}, err
	}
	rec, found, err := e.cfg.Store.GetUnit(ctx, unitID)
	if err != nil {
		return UnitSnapshot{}, err
	}
	if !found {
		return UnitSnapshot{}, ErrUnitNotFound
	}
	unit := e.getUnit(unitID)
	sourceFiles := readSourceFiles(rec.SourcePath)
	if unit != nil && unit.plan != nil && len(unit.plan.ExpandedSourceFiles) > 0 {
		sourceFiles = snapshotSourceFilesFromPlan(unit.plan.ExpandedSourceFiles)
	}
	snap := UnitSnapshot{
		UnitID:      rec.UnitID,
		DirPath:     rec.DirPath,
		Status:      rec.Status,
		Nodes:       make([]TopologyNode, 0),
		Edges:       make([]TopologyEdge, 0),
		Instances:   make([]InstanceSnapshot, 0),
		SourceFiles: sourceFiles,
	}
	gatePlan := map[string]lang.PlanGateNode{}
	if unit != nil && unit.plan != nil {
		buildTopologySkeleton(&snap, unit.plan)
		for _, node := range unit.plan.Gates {
			gatePlan[node.Address] = node
		}
	}
	now := e.now().UTC()
	accumulators := make(map[string]*instanceAccumulator)
	cooldowns, err := e.loadCooldownRecordsForUnit(ctx, unitID)
	if err != nil {
		return UnitSnapshot{}, err
	}
	if err := e.collectGateObservations(ctx, unitID, accumulators); err != nil {
		return UnitSnapshot{}, err
	}
	if err := e.collectTimeoutObservations(ctx, unitID, accumulators); err != nil {
		return UnitSnapshot{}, err
	}
	if err := e.collectReflexObservations(ctx, unitID, cooldowns, accumulators, now); err != nil {
		return UnitSnapshot{}, err
	}
	populateUnitInstances(&snap, accumulators, gatePlan, now)
	slices.SortFunc(snap.Instances, func(a, b InstanceSnapshot) int {
		return strings.Compare(a.ResourceKey, b.ResourceKey)
	})
	return snap, nil
}

func getInstanceAccumulator(accumulators map[string]*instanceAccumulator, key string) *instanceAccumulator {
	acc := accumulators[key]
	if acc == nil {
		acc = &instanceAccumulator{resourceKey: key}
		accumulators[key] = acc
	}
	return acc
}

func (e *Engine) collectGateObservations(ctx context.Context, unitID string, accumulators map[string]*instanceAccumulator) error {
	gateIDs, err := e.cfg.Store.ListActors(ctx, "gate")
	if err != nil {
		return err
	}
	for _, actorID := range gateIDs {
		uid, addr, key, ok := decodeActorID(actorID)
		if !ok || uid != unitID {
			continue
		}
		state, stateErr := e.readGateState(ctx, actorID)
		if stateErr != nil {
			if errors.Is(stateErr, actorrt.ErrStateNotFound) {
				continue
			}
			return stateErr
		}
		if len(state.Slots) == 0 && len(state.Pins) == 0 && !state.Conflict {
			continue
		}
		acc := getInstanceAccumulator(accumulators, key)
		if acc.gate == nil || len(state.Slots) > len(acc.gate.state.Slots) {
			acc.gate = &gateObservation{addr: addr, state: state}
		}
	}
	return nil
}

func (e *Engine) collectTimeoutObservations(ctx context.Context, unitID string, accumulators map[string]*instanceAccumulator) error {
	timeoutIDs, err := e.cfg.Store.ListActors(ctx, "timeout")
	if err != nil {
		return err
	}
	for _, actorID := range timeoutIDs {
		uid, addr, key, ok := decodeActorID(actorID)
		if !ok || uid != unitID {
			continue
		}
		state, stateErr := e.readTimeoutState(ctx, actorID)
		if stateErr != nil {
			if errors.Is(stateErr, actorrt.ErrStateNotFound) {
				continue
			}
			return stateErr
		}
		if state.Phase == "" || state.Phase == timeoutdomain.PhaseIdle {
			continue
		}
		acc := getInstanceAccumulator(accumulators, key)
		if acc.timeout == nil || timeoutPhasePriority(state.Phase) > timeoutPhasePriority(acc.timeout.state.Phase) {
			acc.timeout = &timeoutObservation{addr: addr, state: state}
		}
	}
	return nil
}

func (e *Engine) collectReflexObservations(ctx context.Context, unitID string, cooldowns map[cooldownActorKey]reflexCooldownRecord, accumulators map[string]*instanceAccumulator, now time.Time) error {
	reflexIDs, err := e.cfg.Store.ListActors(ctx, "reflex")
	if err != nil {
		return err
	}
	for _, actorID := range reflexIDs {
		uid, addr, actorKey, ok := decodeActorID(actorID)
		if !ok || uid != unitID {
			continue
		}
		persisted, stateErr := e.readPersistedReflex(ctx, actorID)
		if stateErr != nil {
			if errors.Is(stateErr, actorrt.ErrStateNotFound) {
				continue
			}
			return stateErr
		}
		if persisted.State.OperationID == "" && persisted.State.Phase == "" {
			continue
		}
		resourceKey := reflexResourceKey(persisted, actorKey)
		if resourceKey == "" {
			continue
		}
		cooldown, ok := cooldowns[cooldownActorKey{addr: addr, resourceKey: resourceKey}]
		if !ok {
			cooldown, err = e.readReflexCooldown(ctx, unitID, addr, resourceKey)
			if err != nil {
				return err
			}
		}
		obs := &reflexObservation{
			addr:        addr,
			persisted:   persisted,
			cooldown:    cooldown,
			cooldownDur: e.reflexCooldownDuration(unitID, addr),
		}
		acc := getInstanceAccumulator(accumulators, resourceKey)
		if acc.reflex == nil || reflexObservationPriority(obs, now) > reflexObservationPriority(acc.reflex, now) {
			acc.reflex = obs
		}
	}
	return nil
}

func populateUnitInstances(snap *UnitSnapshot, accumulators map[string]*instanceAccumulator, gatePlan map[string]lang.PlanGateNode, now time.Time) {
	nodeIndex := make(map[string]int, len(snap.Nodes))
	for i, node := range snap.Nodes {
		nodeIndex[node.Address] = i
	}
	for _, acc := range accumulators {
		row := buildInstanceRow(acc, gatePlan, now)
		snap.Instances = append(snap.Instances, row)
		applyNodeCounts(snap.Nodes, nodeIndex, acc, row)
	}
}

func buildInstanceRow(acc *instanceAccumulator, gatePlan map[string]lang.PlanGateNode, now time.Time) InstanceSnapshot {
	row := InstanceSnapshot{ResourceKey: acc.resourceKey}
	if acc.gate != nil {
		row.GateSlots = gateSlotsFor(acc.gate, gatePlan[acc.gate.addr])
	}
	if acc.timeout != nil {
		row.TimeoutState = timeoutSnapshotFor(acc.timeout.state, now)
	}
	if acc.reflex != nil {
		row.ReflexState = reflexSnapshotFor(acc.reflex, now)
	}
	row.UrgencyRank = urgencyRank(row.GateSlots, row.TimeoutState, row.ReflexState)
	return row
}

func applyNodeCounts(nodes []TopologyNode, nodeIndex map[string]int, acc *instanceAccumulator, row InstanceSnapshot) {
	if acc.gate != nil {
		if idx, ok := nodeIndex[acc.gate.addr]; ok && (row.GateSlots.Filled > 0 && row.GateSlots.Filled < row.GateSlots.Total || acc.gate.state.Conflict) {
			nodes[idx].InFlightCount++
		}
	}
	if acc.timeout != nil {
		if idx, ok := nodeIndex[acc.timeout.addr]; ok && (row.TimeoutState.Phase == string(timeoutdomain.PhaseArmed) || row.TimeoutState.Phase == string(timeoutdomain.PhaseExpired)) {
			nodes[idx].InFlightCount++
		}
	}
	if acc.reflex == nil {
		return
	}
	idx, ok := nodeIndex[acc.reflex.addr]
	if !ok {
		return
	}
	switch row.ReflexState.Phase {
	case string(reflexdomain.PhaseUnknown), string(reflexdomain.PhaseManualReview), string(reflexdomain.PhaseReconciling), string(reflexdomain.PhaseDispatched):
		nodes[idx].InFlightCount++
	}
	if row.ReflexState.CooldownRemainingMS > 0 {
		nodes[idx].ActiveCooldownCount++
	}
	nodes[idx].TotalSuppressedCooldown += row.ReflexState.SuppressedCooldownCount
}

// ListActionSnapshots projects reflex and cooldown history for the authenticated unit set.
func (e *Engine) ListActionSnapshots(ctx context.Context, unitIDs []string) ([]ActionSnapshot, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	allowed := make(map[string]struct{}, len(unitIDs))
	for _, unitID := range unitIDs {
		if strings.TrimSpace(unitID) != "" {
			allowed[unitID] = struct{}{}
		}
	}
	actions := make([]ActionSnapshot, 0)
	if len(allowed) == 0 {
		return actions, nil
	}
	reflexIDs, err := e.cfg.Store.ListActors(ctx, "reflex")
	if err != nil {
		return nil, err
	}
	now := e.now().UTC()
	for _, actorID := range reflexIDs {
		snap, include, snapErr := e.actionSnapshotForActor(ctx, actorID, allowed, now)
		if snapErr != nil {
			return nil, snapErr
		}
		if include {
			actions = append(actions, snap)
		}
	}
	slices.SortFunc(actions, compareActionSnapshots)
	return actions, nil
}

func (e *Engine) actionSnapshotForActor(ctx context.Context, actorID string, allowed map[string]struct{}, now time.Time) (ActionSnapshot, bool, error) {
	uid, reflexAddr, actorKey, ok := decodeActorID(actorID)
	if !ok {
		return ActionSnapshot{}, false, nil
	}
	if _, allowedUnit := allowed[uid]; !allowedUnit {
		return ActionSnapshot{}, false, nil
	}
	persisted, err := e.readPersistedReflex(ctx, actorID)
	if err != nil {
		if errors.Is(err, actorrt.ErrStateNotFound) {
			return ActionSnapshot{}, false, nil
		}
		return ActionSnapshot{}, false, err
	}
	resourceKey := reflexResourceKey(persisted, actorKey)
	cooldownRec, err := e.readReflexCooldown(ctx, uid, reflexAddr, resourceKey)
	if err != nil {
		return ActionSnapshot{}, false, err
	}
	audit, err := e.readTriageAudit(ctx, actorID)
	if err != nil {
		return ActionSnapshot{}, false, err
	}
	return e.buildActionSnapshot(uid, reflexAddr, resourceKey, persisted, cooldownRec, audit, now), true, nil
}

func (e *Engine) readTriageAudit(ctx context.Context, actorID string) (TriageAuditRecord, error) {
	var audit TriageAuditRecord
	auditSM, err := e.cfg.Store.StateManager("reflex_triage", actorID)
	if err != nil {
		return audit, err
	}
	if getErr := auditSM.Get(ctx, keyReflexTriage, &audit); getErr != nil && !errors.Is(getErr, actorrt.ErrStateNotFound) {
		return audit, getErr
	}
	return audit, nil
}

func compareActionSnapshots(a, b ActionSnapshot) int {
	if c := b.UpdatedAt.Compare(a.UpdatedAt); c != 0 {
		return c
	}
	if c := strings.Compare(a.UnitID, b.UnitID); c != 0 {
		return c
	}
	if c := strings.Compare(a.ReflexAddr, b.ReflexAddr); c != 0 {
		return c
	}
	if c := strings.Compare(a.ResourceKey, b.ResourceKey); c != 0 {
		return c
	}
	return strings.Compare(a.OperationID, b.OperationID)
}

// TriageAction performs a single audit-first manual decision for an uncertain action.
func (e *Engine) TriageAction(ctx context.Context, req TriageRequest) (ActionSnapshot, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return ActionSnapshot{}, err
	}
	if err := validateTriageDecision(req.Decision); err != nil {
		return ActionSnapshot{}, err
	}
	actorID, err := e.findReflexActorForTriage(ctx, req)
	if err != nil {
		return ActionSnapshot{}, err
	}
	release, err := triageGates.acquire(ctx, e, actorID)
	if err != nil {
		return ActionSnapshot{}, err
	}
	defer release()

	state, err := e.loadTriageState(ctx, actorID, req)
	if err != nil {
		return ActionSnapshot{}, err
	}
	if req.Decision == "force_retry" {
		if err := e.checkForceRetryGates(ctx, req, state); err != nil {
			return ActionSnapshot{}, err
		}
	}
	now := e.now().UTC()
	audit := TriageAuditRecord{
		OperationID:  req.OperationID,
		Decision:     req.Decision,
		Reason:       req.Reason,
		OperatorType: req.OperatorType,
		OperatorID:   req.OperatorID,
		DecidedAt:    now,
	}
	if err := e.recordTriageAudit(ctx, actorID, audit); err != nil {
		return ActionSnapshot{}, err
	}
	if err := e.scheduler.Cancel(ctx, "reflex", actorID, actors.ReflexRetryReminder); err != nil {
		return ActionSnapshot{}, err
	}
	succeeded, err := e.applyTriageDecision(ctx, req.Decision, &state, now)
	if err != nil {
		return ActionSnapshot{}, err
	}
	if succeeded && e.shouldUpdateCooldown(ctx, req.UnitID, req.ReflexAddr, req.ResourceKey) {
		if err := e.recordReflexCooldownSuccess(ctx, req.UnitID, req.ReflexAddr, req.ResourceKey, now); err != nil {
			return ActionSnapshot{}, err
		}
	}
	cooldownRec, err := e.readReflexCooldown(ctx, req.UnitID, req.ReflexAddr, req.ResourceKey)
	if err != nil {
		return ActionSnapshot{}, err
	}
	return e.buildActionSnapshot(req.UnitID, req.ReflexAddr, req.ResourceKey, state.persisted, cooldownRec, audit, e.now().UTC()), nil
}

type triageState struct {
	persisted reflexgen.PersistedReflexDomain
	env       actorrt.PersistedEnvelope[reflexgen.ReflexControl, struct{}]
	reflexSM  actorrt.StateManager
}

func validateTriageDecision(decision string) error {
	switch decision {
	case "confirm_succeeded", "abort", "force_retry":
		return nil
	default:
		return ErrInvalidTriageState
	}
}

func (e *Engine) loadTriageState(ctx context.Context, actorID string, req TriageRequest) (triageState, error) {
	persisted, err := e.readPersistedReflex(ctx, actorID)
	if err != nil {
		if errors.Is(err, actorrt.ErrStateNotFound) {
			return triageState{}, ErrActionNotFound
		}
		return triageState{}, err
	}
	if persisted.State.OperationID != req.OperationID {
		return triageState{}, ErrActionNotFound
	}
	if resourceKey := reflexResourceKey(persisted, ""); resourceKey != "" && resourceKey != req.ResourceKey {
		return triageState{}, ErrActionNotFound
	}
	if persisted.State.Phase != reflexdomain.PhaseUnknown && persisted.State.Phase != reflexdomain.PhaseManualReview {
		return triageState{}, ErrInvalidTriageState
	}
	reflexSM, err := e.cfg.Store.StateManager("reflex", actorID)
	if err != nil {
		return triageState{}, err
	}
	var env actorrt.PersistedEnvelope[reflexgen.ReflexControl, struct{}]
	if err := reflexSM.Get(ctx, actorrt.KeyActorEnvelope, &env); err != nil && !errors.Is(err, actorrt.ErrStateNotFound) {
		return triageState{}, err
	}
	return triageState{persisted: persisted, env: env, reflexSM: reflexSM}, nil
}

func (e *Engine) checkForceRetryGates(ctx context.Context, req TriageRequest, state triageState) error {
	if state.persisted.State.Revoked || state.env.Control.Revoked {
		return ErrActionRevoked
	}
	unitRec, found, err := e.cfg.Store.GetUnit(ctx, req.UnitID)
	if err != nil {
		return err
	}
	if !found {
		return ErrUnitNotFound
	}
	if unitRec.Status != store.UnitStatusActive {
		return ErrActionRevoked
	}
	if e.cfg.Runner.Kind() != "nib" {
		retryReq := cloneActionRequest(state.persisted.ActionSpec)
		if err := spi.RequireLocalSafe(retryReq.Execution); err != nil {
			return ErrInvalidTriageState
		}
	}
	return nil
}

func (e *Engine) recordTriageAudit(ctx context.Context, actorID string, audit TriageAuditRecord) error {
	auditSM, err := e.cfg.Store.StateManager("reflex_triage", actorID)
	if err != nil {
		return err
	}
	if err := auditSM.Set(ctx, keyReflexTriage, audit); err != nil {
		return err
	}
	return auditSM.Save(ctx)
}

func (e *Engine) applyTriageDecision(ctx context.Context, decision string, state *triageState, now time.Time) (bool, error) {
	switch decision {
	case "confirm_succeeded":
		state.persisted.State.Phase = reflexdomain.PhaseSucceeded
		state.persisted.State.LastSucceededAt = &now
		state.persisted.State.UpdatedAt = &now
		state.persisted.State.LastError = ""
		state.env.Control.Phase = actors.ReflexSucceeded
		if err := saveReflexStateAndEnvelope(ctx, state.reflexSM, state.persisted, state.env); err != nil {
			return false, err
		}
		return true, nil
	case "abort":
		state.persisted.State.Phase = reflexdomain.PhaseAborted
		state.persisted.State.UpdatedAt = &now
		state.env.Control.Phase = actors.ReflexAborted
		if err := saveReflexStateAndEnvelope(ctx, state.reflexSM, state.persisted, state.env); err != nil {
			return false, err
		}
		return false, nil
	case "force_retry":
		return e.applyForceRetry(ctx, state, now)
	default:
		return false, ErrInvalidTriageState
	}
}

func (e *Engine) applyForceRetry(ctx context.Context, state *triageState, now time.Time) (bool, error) {
	state.persisted.State.Attempt++
	retryReq := cloneActionRequest(state.persisted.ActionSpec)
	retryReq.Causal.OperationID = fmt.Sprintf("%s:triage:%d", state.persisted.State.OperationID, state.persisted.State.Attempt)
	receipt, execErr := e.cfg.Runner.Execute(ctx, retryReq)
	state.persisted.State.UpdatedAt = &now
	succeeded := applyRetryOutcome(&state.persisted, &state.env, receipt, execErr, now)
	if err := saveReflexStateAndEnvelope(ctx, state.reflexSM, state.persisted, state.env); err != nil {
		return false, err
	}
	return succeeded, nil
}

func applyRetryOutcome(persisted *reflexgen.PersistedReflexDomain, env *actorrt.PersistedEnvelope[reflexgen.ReflexControl, struct{}], receipt spi.ActionReceipt, execErr error, now time.Time) bool {
	if execErr != nil {
		persisted.State.Phase = reflexdomain.PhaseManualReview
		persisted.State.LastError = execErr.Error()
		env.Control.Phase = actors.ReflexManualReview
		return false
	}
	switch receipt.Status {
	case spi.ActionStatusSucceeded:
		persisted.State.Phase = reflexdomain.PhaseSucceeded
		persisted.State.LastSucceededAt = &now
		persisted.State.LastError = ""
		applyReceiptRemoteRef(&persisted.State, receipt)
		env.Control.Phase = actors.ReflexSucceeded
		return true
	case spi.ActionStatusConflict:
		persisted.State.Phase = reflexdomain.PhaseAborted
		persisted.State.LastError = conflictMarker(receipt.ErrorMessage)
		applyReceiptRemoteRef(&persisted.State, receipt)
		env.Control.Phase = actors.ReflexAborted
		return false
	default:
		persisted.State.Phase = reflexdomain.PhaseManualReview
		if strings.TrimSpace(receipt.ErrorMessage) != "" {
			persisted.State.LastError = receipt.ErrorMessage
		} else {
			persisted.State.LastError = "action status " + string(receipt.Status)
		}
		applyReceiptRemoteRef(&persisted.State, receipt)
		env.Control.Phase = actors.ReflexManualReview
		return false
	}
}

func applyReceiptRemoteRef(state *reflexdomain.ReflexState, receipt spi.ActionReceipt) {
	if receipt.RemoteRef != "" {
		state.RemoteRef = receipt.RemoteRef
	}
}

// RevokeUnit archives an active unit and revokes all of its actors.
func (e *Engine) RevokeUnit(ctx context.Context, unitID, reason string) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	rec, found, err := e.cfg.Store.GetUnit(ctx, unitID)
	if err != nil {
		return err
	}
	if !found {
		return ErrUnitNotFound
	}
	if rec.Status == store.UnitStatusArchived {
		return ErrUnitAlreadyArchived
	}
	return e.UnloadUnit(ctx, unitID, reason)
}

// triageGates serializes manual triage per (engine, actor) so two concurrent
// decisions for the same action cannot both observe the pre-triage state.
// Keeping the gate in observe.go avoids expanding the Engine struct.
type triageGateKey struct {
	engine  *Engine
	actorID string
}

type triageGateEntry struct {
	sem  chan struct{}
	refs int
}

type triageGate struct {
	mu      sync.Mutex
	entries map[triageGateKey]*triageGateEntry
}

var triageGates = &triageGate{entries: make(map[triageGateKey]*triageGateEntry)}

func (g *triageGate) acquire(ctx context.Context, e *Engine, actorID string) (func(), error) {
	if ctx == nil {
		ctx = context.Background()
	}
	key := triageGateKey{engine: e, actorID: actorID}
	entry := g.retain(key)
	select {
	case entry.sem <- struct{}{}:
		return func() { g.release(key, entry) }, nil
	case <-ctx.Done():
		g.forget(key, entry)
		return nil, ctx.Err()
	}
}

func (g *triageGate) retain(key triageGateKey) *triageGateEntry {
	g.mu.Lock()
	defer g.mu.Unlock()
	entry := g.entries[key]
	if entry == nil {
		entry = &triageGateEntry{sem: make(chan struct{}, 1)}
		g.entries[key] = entry
	}
	entry.refs++
	return entry
}

func (g *triageGate) release(key triageGateKey, entry *triageGateEntry) {
	g.forget(key, entry)
	<-entry.sem
}

func (g *triageGate) forget(key triageGateKey, entry *triageGateEntry) {
	g.mu.Lock()
	entry.refs--
	if entry.refs == 0 {
		delete(g.entries, key)
	}
	g.mu.Unlock()
}

func (e *Engine) findReflexActorForTriage(ctx context.Context, req TriageRequest) (string, error) {
	ids, err := e.cfg.Store.ListActors(ctx, "reflex")
	if err != nil {
		return "", err
	}
	for _, actorID := range ids {
		uid, addr, key, ok := decodeActorID(actorID)
		if !ok || uid != req.UnitID || addr != req.ReflexAddr {
			continue
		}
		persisted, stateErr := e.readPersistedReflex(ctx, actorID)
		if stateErr != nil {
			if errors.Is(stateErr, actorrt.ErrStateNotFound) {
				continue
			}
			return "", stateErr
		}
		if persisted.State.OperationID != req.OperationID {
			continue
		}
		if reflexResourceKey(persisted, key) != req.ResourceKey {
			continue
		}
		return actorID, nil
	}
	return "", ErrActionNotFound
}

func (e *Engine) loadCooldownRecordsForUnit(ctx context.Context, unitID string) (map[cooldownActorKey]reflexCooldownRecord, error) {
	out := make(map[cooldownActorKey]reflexCooldownRecord)
	ids, err := e.cfg.Store.ListActors(ctx, "reflex_cooldown")
	if err != nil {
		return nil, err
	}
	for _, actorID := range ids {
		uid, addr, resourceKey, ok := decodeActorID(actorID)
		if !ok || uid != unitID {
			continue
		}
		sm, smErr := e.cfg.Store.StateManager("reflex_cooldown", actorID)
		if smErr != nil {
			return nil, smErr
		}
		var rec reflexCooldownRecord
		if getErr := sm.Get(ctx, keyReflexCooldown, &rec); getErr != nil {
			if errors.Is(getErr, actorrt.ErrStateNotFound) {
				continue
			}
			return nil, getErr
		}
		out[cooldownActorKey{addr: addr, resourceKey: resourceKey}] = rec
	}
	return out, nil
}

func (e *Engine) reflexCooldownDuration(unitID, reflexAddr string) time.Duration {
	unit := e.getUnit(unitID)
	if unit == nil || unit.plan == nil {
		return 0
	}
	if node, ok := unit.reflexByAddr[reflexAddr]; ok {
		return time.Duration(node.CooldownNS)
	}
	return 0
}

func (e *Engine) shouldUpdateCooldown(ctx context.Context, unitID, reflexAddr, resourceKey string) bool {
	if e.reflexCooldownDuration(unitID, reflexAddr) > 0 {
		return true
	}
	rec, err := e.readReflexCooldown(ctx, unitID, reflexAddr, resourceKey)
	if err != nil {
		return false
	}
	return !rec.LastSucceededAt.IsZero() || rec.SuppressedCount > 0 || !rec.UpdatedAt.IsZero()
}

func (e *Engine) buildActionSnapshot(unitID, reflexAddr, resourceKey string, persisted reflexgen.PersistedReflexDomain, cooldown reflexCooldownRecord, audit TriageAuditRecord, now time.Time) ActionSnapshot {
	state := persisted.State
	lastSucceeded := state.LastSucceededAt
	if (lastSucceeded == nil || lastSucceeded.IsZero()) && !cooldown.LastSucceededAt.IsZero() {
		stamp := cooldown.LastSucceededAt
		lastSucceeded = &stamp
	}
	cooldownActive, remaining := reflexdomain.CheckCooldown(lastSucceeded, e.reflexCooldownDuration(unitID, reflexAddr), now)
	effective := effectiveActionStatus(state, cooldownActive)
	operationID := state.OperationID
	if strings.TrimSpace(operationID) == "" {
		operationID = persisted.ActionSpec.Causal.OperationID
	}
	snap := ActionSnapshot{
		UnitID:                  unitID,
		ReflexAddr:              reflexAddr,
		ResourceKey:             resourceKey,
		OperationID:             operationID,
		Phase:                   string(state.Phase),
		EffectiveStatus:         effective,
		Attempt:                 state.Attempt,
		RemoteRef:               state.RemoteRef,
		SuppressedCooldownCount: cooldown.SuppressedCount,
		Revoked:                 state.Revoked,
		TriageGuidance:          buildTriageGuidance(reflexAddr, resourceKey, state, effective, audit),
	}
	if cooldownActive && remaining > 0 {
		snap.CooldownRemainingMS = remaining.Milliseconds()
	}
	if state.UpdatedAt != nil {
		snap.UpdatedAt = state.UpdatedAt.UTC()
	} else if !cooldown.UpdatedAt.IsZero() {
		snap.UpdatedAt = cooldown.UpdatedAt.UTC()
	}
	return snap
}

func saveReflexStateAndEnvelope(ctx context.Context, sm actorrt.StateManager, persisted reflexgen.PersistedReflexDomain, env actorrt.PersistedEnvelope[reflexgen.ReflexControl, struct{}]) error {
	if err := sm.Set(ctx, reflexgen.KeyReflexDomainState, persisted); err != nil {
		return err
	}
	if err := sm.Set(ctx, actorrt.KeyActorEnvelope, env); err != nil {
		return err
	}
	return sm.Save(ctx)
}

func cloneActionRequest(in spi.ActionRequest) spi.ActionRequest {
	out := in
	out.PayloadJSON = bytes.Clone(in.PayloadJSON)
	return out
}

func reflexResourceKey(persisted reflexgen.PersistedReflexDomain, actorKey string) string {
	if key := strings.TrimSpace(persisted.State.Causal.ResourceKey); key != "" {
		return key
	}
	if key := strings.TrimSpace(persisted.ActionSpec.Causal.ResourceKey); key != "" {
		return key
	}
	if idx := strings.IndexByte(actorKey, '|'); idx >= 0 {
		return actorKey[:idx]
	}
	return actorKey
}

func buildTopologySkeleton(snap *UnitSnapshot, plan *lang.CompiledPlan) {
	nodes := make([]TopologyNode, 0, len(plan.Signals)+len(plan.Gates)+len(plan.Timeouts)+len(plan.Reflexes)+len(plan.RetireRules))
	for _, node := range plan.Signals {
		nodes = append(nodes, TopologyNode{Address: node.Address, Kind: "signal", Name: node.Name, ModulePath: node.ModulePath, Col: 0})
	}
	for _, node := range plan.Gates {
		nodes = append(nodes, TopologyNode{Address: node.Address, Kind: "gate", Name: node.Name, ModulePath: node.ModulePath, Col: 1})
	}
	for _, node := range plan.Timeouts {
		nodes = append(nodes, TopologyNode{Address: node.Address, Kind: "timeout", Name: node.Name, ModulePath: node.ModulePath, Col: 2})
	}
	for _, node := range plan.Reflexes {
		nodes = append(nodes, TopologyNode{Address: node.Address, Kind: "reflex", Name: node.Name, ModulePath: node.ModulePath, Col: 3})
	}
	for _, rule := range plan.RetireRules {
		nodes = append(nodes, TopologyNode{Address: "retire." + rule.Reason, Kind: "retire", Name: rule.Reason, Col: 4})
	}
	edges := make([]TopologyEdge, 0, len(plan.Edges))
	for _, edge := range plan.Edges {
		edges = append(edges, TopologyEdge{From: edge.From, To: edge.To, Kind: edge.Kind})
	}
	snap.Nodes = nodes
	snap.Edges = edges
}

func gateSlotsFor(obs *gateObservation, node lang.PlanGateNode) GateSlots {
	filled := len(obs.state.Slots)
	total := len(node.OnSlots)
	var missing []string
	if total > 0 {
		for _, slot := range node.OnSlots {
			if _, ok := obs.state.Slots[slot.Name]; !ok {
				missing = append(missing, slot.Name)
			}
		}
		slices.Sort(missing)
	}
	if total < filled {
		total = filled
	}
	if len(missing) == 0 {
		missing = nil
	}
	return GateSlots{Filled: filled, Total: total, MissingSlots: missing, TriState: gateTriState(obs.state)}
}

func gateTriState(state gatedomain.GateState) string {
	if state.Conflict {
		return "unknown"
	}
	if len(state.Pins) == 0 {
		return ""
	}
	hasTrue, hasFalse, hasUnknown := false, false, false
	for _, pin := range state.Pins {
		switch pin {
		case gatedomain.TriTrue:
			hasTrue = true
		case gatedomain.TriFalse:
			hasFalse = true
		default:
			hasUnknown = true
		}
	}
	if hasUnknown || (hasTrue && hasFalse) {
		return "unknown"
	}
	if hasFalse {
		return "false"
	}
	return "true"
}

func timeoutPhasePriority(phase timeoutdomain.TimeoutPhase) int {
	switch phase {
	case timeoutdomain.PhaseExpired:
		return 3
	case timeoutdomain.PhaseArmed:
		return 2
	case timeoutdomain.PhaseRevoked:
		return 1
	default:
		return 0
	}
}

func timeoutSnapshotFor(state timeoutdomain.TimeoutState, now time.Time) TimeoutSnapshot {
	out := TimeoutSnapshot{Phase: string(state.Phase)}
	if state.NextFireAt != nil && !state.NextFireAt.IsZero() {
		out.NextFireAt = state.NextFireAt.UTC()
		if state.Phase == timeoutdomain.PhaseArmed || (state.Phase == timeoutdomain.PhaseExpired && state.RepeatEvery > 0) {
			remaining := state.NextFireAt.UTC().Sub(now)
			if remaining > 0 {
				out.RemainingMS = remaining.Milliseconds()
			}
		}
	}
	return out
}

func reflexSnapshotFor(obs *reflexObservation, now time.Time) ReflexSnapshot {
	state := obs.persisted.State
	out := ReflexSnapshot{
		Phase:                   string(state.Phase),
		Mode:                    string(state.Mode),
		OperationID:             state.OperationID,
		RemoteRef:               state.RemoteRef,
		Attempt:                 state.Attempt,
		SuppressedCooldownCount: obs.cooldown.SuppressedCount,
		Revoked:                 state.Revoked,
	}
	if state.UpdatedAt != nil {
		out.UpdatedAt = state.UpdatedAt.UTC()
	}
	lastSucceeded := state.LastSucceededAt
	if (lastSucceeded == nil || lastSucceeded.IsZero()) && !obs.cooldown.LastSucceededAt.IsZero() {
		stamp := obs.cooldown.LastSucceededAt
		lastSucceeded = &stamp
	}
	if lastSucceeded != nil && !lastSucceeded.IsZero() {
		out.LastSucceededAt = lastSucceeded.UTC()
	}
	if active, remaining := reflexdomain.CheckCooldown(lastSucceeded, obs.cooldownDur, now); active && remaining > 0 {
		out.CooldownRemainingMS = remaining.Milliseconds()
	}
	return out
}

func reflexObservationPriority(obs *reflexObservation, now time.Time) int {
	state := obs.persisted.State
	lastSucceeded := state.LastSucceededAt
	if (lastSucceeded == nil || lastSucceeded.IsZero()) && !obs.cooldown.LastSucceededAt.IsZero() {
		stamp := obs.cooldown.LastSucceededAt
		lastSucceeded = &stamp
	}
	cooldownActive, _ := reflexdomain.CheckCooldown(lastSucceeded, obs.cooldownDur, now)
	switch state.Phase {
	case reflexdomain.PhaseUnknown, reflexdomain.PhaseManualReview:
		return 6
	case reflexdomain.PhaseReconciling:
		return 4
	case reflexdomain.PhaseSucceeded:
		if cooldownActive {
			return 3
		}
		return 1
	case reflexdomain.PhaseDispatched:
		return 2
	case reflexdomain.PhaseAborted:
		return 1
	default:
		return 0
	}
}

func urgencyRank(gate GateSlots, timeoutSnapshot TimeoutSnapshot, reflex ReflexSnapshot) int {
	switch reflex.Phase {
	case string(reflexdomain.PhaseUnknown), string(reflexdomain.PhaseManualReview):
		return 6
	}
	if timeoutSnapshot.Phase == string(timeoutdomain.PhaseExpired) {
		return 5
	}
	if reflex.Phase == string(reflexdomain.PhaseReconciling) {
		return 4
	}
	if reflex.CooldownRemainingMS > 0 {
		return 3
	}
	if timeoutSnapshot.Phase == string(timeoutdomain.PhaseArmed) || reflex.Phase == string(reflexdomain.PhaseDispatched) {
		return 2
	}
	if gate.Total > 0 && gate.Filled > 0 && gate.Filled < gate.Total {
		return 1
	}
	return 0
}

func effectiveActionStatus(state reflexdomain.ReflexState, cooldownActive bool) string {
	switch state.Phase {
	case reflexdomain.PhaseUnknown:
		return "unknown"
	case reflexdomain.PhaseManualReview:
		return "manual_review"
	case reflexdomain.PhaseReconciling:
		return "reconciling"
	case reflexdomain.PhaseDispatched:
		return "dispatched"
	case reflexdomain.PhaseSucceeded:
		if cooldownActive {
			return "cooldown"
		}
		return "succeeded"
	case reflexdomain.PhaseAborted:
		if hasConflictMarker(state.LastError) {
			return "conflict_aborted"
		}
		return "aborted"
	case reflexdomain.PhaseIdle:
		return "idle"
	default:
		return strings.ToLower(string(state.Phase))
	}
}

func hasConflictMarker(message string) bool {
	lower := strings.ToLower(message)
	return strings.Contains(lower, "conflict") || strings.Contains(lower, "409") || strings.Contains(lower, "412")
}

func conflictMarker(message string) string {
	trimmed := strings.TrimSpace(message)
	if trimmed == "" {
		return "conflict"
	}
	if hasConflictMarker(trimmed) {
		return trimmed
	}
	return "conflict: " + trimmed
}

func buildTriageGuidance(reflexAddr, resourceKey string, state reflexdomain.ReflexState, effective string, audit TriageAuditRecord) TriageGuidance {
	guidance := TriageGuidance{}
	opID := state.OperationID
	if strings.TrimSpace(opID) == "" {
		opID = "(pending)"
	}
	summary := fmt.Sprintf("reflex %s targeted %s", reflexAddr, resourceKey)
	if state.Causal.EventID != "" {
		summary += " from event " + state.Causal.EventID
	}
	if state.Causal.OperationID != "" {
		summary += " (" + state.Causal.OperationID + ")"
	}
	guidance.TriggerSummary = summary
	switch effective {
	case "unknown":
		guidance.BlockReason = "remote outcome is unknown; verify the remote state before deciding"
	case "manual_review":
		if strings.TrimSpace(state.LastError) != "" {
			guidance.BlockReason = "manual review required: " + state.LastError
		} else {
			guidance.BlockReason = "manual review required because the action cannot be safely replayed automatically"
		}
	case "reconciling":
		guidance.BlockReason = "waiting for reconciliation with the remote provider"
	case "conflict_aborted":
		guidance.BlockReason = "remote provider rejected the action with a conflict"
	case "cooldown":
		guidance.BlockReason = "recent success is inside the cooldown window"
	}
	switch effective {
	case "unknown", "manual_review":
		guidance.Checklist = []string{
			fmt.Sprintf("Inspect the remote resource for %s", resourceKey),
			fmt.Sprintf("Confirm whether operation %s already took effect", opID),
			"Choose confirm_succeeded, abort, or force_retry with a written audit reason",
		}
	case "cooldown":
		guidance.Checklist = []string{"Wait for the cooldown window to expire before the next trigger"}
	}
	if strings.TrimSpace(audit.Decision) != "" {
		guidance.Checklist = append(guidance.Checklist, fmt.Sprintf("Last manual decision: %s (%s)", audit.Decision, audit.Reason))
	}
	return guidance
}

func readSourceFiles(sourcePath string) []SourceFileSnapshot {
	sourcePath = strings.TrimSpace(sourcePath)
	if sourcePath == "" {
		return nil
	}
	info, err := os.Lstat(sourcePath)
	if err != nil || info.Mode()&os.ModeSymlink != 0 {
		return nil
	}
	if info.IsDir() {
		entries, readErr := os.ReadDir(sourcePath)
		if readErr != nil {
			return nil
		}
		names := make([]string, 0, len(entries))
		for _, entry := range entries {
			if entry.IsDir() || entry.Type()&os.ModeSymlink != 0 || !strings.HasSuffix(entry.Name(), ".nerv.hcl") {
				continue
			}
			names = append(names, entry.Name())
		}
		slices.Sort(names)
		if len(names) > maxSourceFiles {
			names = names[:maxSourceFiles]
		}
		out := make([]SourceFileSnapshot, 0, len(names))
		total := int64(0)
		for _, name := range names {
			item, ok := readOneSourceFile(filepath.Join(sourcePath, name), name, &total)
			if ok {
				out = append(out, item)
			}
		}
		return out
	}
	if !info.Mode().IsRegular() {
		return nil
	}
	total := int64(0)
	item, ok := readOneSourceFile(sourcePath, filepath.Base(sourcePath), &total)
	if !ok {
		return nil
	}
	return []SourceFileSnapshot{item}
}

func snapshotSourceFilesFromPlan(files []lang.PlanSourceFile) []SourceFileSnapshot {
	out := make([]SourceFileSnapshot, 0, len(files))
	for _, file := range files {
		lineCount := strings.Count(file.Content, "\n")
		if file.Content != "" && !strings.HasSuffix(file.Content, "\n") {
			lineCount++
		}
		out = append(out, SourceFileSnapshot{
			Name:      filepath.Base(file.Path),
			Path:      file.Path,
			SizeBytes: int64(len(file.Content)),
			LineCount: lineCount,
			Content:   file.Content,
		})
	}
	return out
}

func readOneSourceFile(path, name string, total *int64) (SourceFileSnapshot, bool) {
	info, err := os.Lstat(path)
	if err != nil || info.Mode()&os.ModeSymlink != 0 || !info.Mode().IsRegular() {
		return SourceFileSnapshot{}, false
	}
	if info.Size() > maxSourceFileBytes || *total+info.Size() > maxSourceTotalBytes {
		return SourceFileSnapshot{}, false
	}
	file, err := os.Open(path) //nolint:gosec // G304: path was validated by Lstat as a regular non-symlink file under the caller-supplied source tree.
	if err != nil {
		return SourceFileSnapshot{}, false
	}
	data, readErr := io.ReadAll(io.LimitReader(file, maxSourceFileBytes+1))
	closeErr := file.Close()
	if readErr != nil || closeErr != nil || len(data) > maxSourceFileBytes || *total+int64(len(data)) > maxSourceTotalBytes {
		return SourceFileSnapshot{}, false
	}
	*total += int64(len(data))
	lineCount := 0
	if len(data) > 0 {
		lineCount = bytes.Count(data, []byte{'\n'})
		if data[len(data)-1] != '\n' {
			lineCount++
		}
	}
	return SourceFileSnapshot{
		Name:      name,
		Path:      path,
		SizeBytes: int64(len(data)),
		LineCount: lineCount,
		Content:   string(data),
	}, true
}
