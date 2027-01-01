package engine

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	gategen "github.com/lonegunmanb/nerv/internal/actor/gen/gate"
	reflexgen "github.com/lonegunmanb/nerv/internal/actor/gen/reflex"
	timeoutgen "github.com/lonegunmanb/nerv/internal/actor/gen/timeout"
	reflexdomain "github.com/lonegunmanb/nerv/internal/actor/reflex/domain"
	"github.com/lonegunmanb/nerv/internal/actorrt"
	"github.com/lonegunmanb/nerv/internal/lang"
	"github.com/lonegunmanb/nerv/internal/replay"
	"github.com/lonegunmanb/nerv/internal/store"
)

type CutoverResult struct {
	UnitID                  string `json:"unit_id"`
	OldPlanRevision         string `json:"old_plan_revision"`
	NewPlanRevision         string `json:"new_plan_revision"`
	OldAuthzEpoch           uint64 `json:"old_authz_epoch"`
	NewAuthzEpoch           uint64 `json:"new_authz_epoch"`
	CanceledGates           int    `json:"canceled_gates"`
	CanceledTimeouts        int    `json:"canceled_timeouts"`
	RevokedInFlightReflexes int    `json:"revoked_in_flight_reflexes"`
	PreservedCooldowns      int    `json:"preserved_cooldowns"`
}

// CutoverCommittedError reports that the cutover metadata and runtime swap
// committed but post-commit cleanup did not finish. Callers must keep the new
// revision and retry cleanup rather than rolling back to the old source.
type CutoverCommittedError struct {
	Err error
}

func (e *CutoverCommittedError) Error() string {
	if e == nil || e.Err == nil {
		return "engine: cutover committed with pending cleanup"
	}
	return "engine: cutover committed with pending cleanup: " + e.Err.Error()
}

func (e *CutoverCommittedError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Err
}

func (e *CutoverCommittedError) CutoverCommitted() bool { return true }

//nolint:funlen,gocognit // CutoverUnit keeps admission, commit, cleanup, and rollback ordering explicit.
func (e *Engine) CutoverUnit(ctx context.Context, unitID, sourcePath string, newPlan *lang.CompiledPlan) (CutoverResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return CutoverResult{}, err
	}
	if newPlan == nil {
		return CutoverResult{}, errors.New("engine: compiled plan must not be nil")
	}
	release, err := e.acquireCutoverUnit(ctx, unitID)
	if err != nil {
		return CutoverResult{}, err
	}
	defer release()

	rec, found, err := e.cfg.Store.GetUnit(ctx, unitID)
	if err != nil {
		return CutoverResult{}, err
	}
	if !found {
		return CutoverResult{}, fmt.Errorf("%w: %q", ErrUnitNotFound, unitID)
	}
	if rec.Status == store.UnitStatusArchived {
		return CutoverResult{}, ErrUnitArchived
	}
	if rec.Status != store.UnitStatusActive {
		return CutoverResult{}, fmt.Errorf("engine: unit %q has non-active status %q", unitID, rec.Status)
	}
	marker, err := e.readUnitMarker(ctx, unitID)
	if err != nil {
		return CutoverResult{}, err
	}
	if marker.PendingCleanup && marker.AppliedRevision == newPlan.PlanRevision && rec.PlanRevision == newPlan.PlanRevision {
		return e.resumeCutoverCleanup(ctx, unitID, rec, marker)
	}

	newEval, err := replay.NewExprEvaluator(newPlan)
	if err != nil {
		return CutoverResult{}, err
	}
	oldEpoch := rec.AuthzEpoch
	if oldEpoch == 0 {
		oldEpoch = 1
	}
	newEpoch := oldEpoch + 1
	updated := rec
	updated.AuthzEpoch = newEpoch
	updated.PlanRevision = newPlan.PlanRevision
	updated.SourcePath = sourcePath
	updated.UpdatedAt = e.now().UTC().Truncate(time.Microsecond)
	if err := updated.Validate(); err != nil {
		return CutoverResult{}, err
	}

	oldUnit, oldCollectorIDs := e.cutoverUnitSnapshot(unitID)
	oldIncarnation := marker.Incarnation
	if oldUnit != nil {
		oldIncarnation = oldUnit.incarnation
	}
	newIncarnation := oldIncarnation + 1
	next := newLoadedUnit(unitID, sourcePath, newPlan, newEval, updated)
	next.incarnation = newIncarnation

	oldStoppedIDs, err := e.stopCollectorsStrict(ctx, oldCollectorIDs)
	if err != nil {
		rollbackErr := e.restartCutoverCollectors(ctx, oldUnit, oldStoppedIDs)
		return CutoverResult{}, errors.Join(err, rollbackErr)
	}

	if err := e.copyCutoverEventCursors(ctx, unitID, oldIncarnation, rec.PlanRevision, newPlan); err != nil {
		rollbackErr := e.restartCutoverCollectors(ctx, oldUnit, oldStoppedIDs)
		return CutoverResult{}, errors.Join(err, rollbackErr)
	}

	admission := newCollectorAdmission(e, next)
	e.setPendingAdmission(unitID, admission)
	newCollectorIDs, err := e.startUnitCollectors(ctx, next, admission)
	if err != nil {
		e.clearPendingAdmission(unitID, admission)
		admission.abort()
		rollbackErr := e.restartCutoverCollectors(ctx, oldUnit, oldStoppedIDs)
		return CutoverResult{}, errors.Join(err, rollbackErr)
	}
	next.collectorIDs = newCollectorIDs

	releaseEvent, err := e.acquireUnitEvent(ctx, unitID, true)
	if err != nil {
		e.clearPendingAdmission(unitID, admission)
		admission.abort()
		stopErr := e.stopCollectorsQuiet(ctx, newCollectorIDs)
		rollbackErr := e.restartCutoverCollectors(ctx, oldUnit, oldStoppedIDs)
		return CutoverResult{}, errors.Join(err, stopErr, rollbackErr)
	}
	releaseLife, err := e.acquireUnitLifecycle(ctx, unitID)
	if err != nil {
		releaseEvent()
		e.clearPendingAdmission(unitID, admission)
		admission.abort()
		stopErr := e.stopCollectorsQuiet(ctx, newCollectorIDs)
		rollbackErr := e.restartCutoverCollectors(ctx, oldUnit, oldStoppedIDs)
		return CutoverResult{}, errors.Join(err, stopErr, rollbackErr)
	}

	oldFencedByCutover := false
	abortLocked := func(cause error, restartOld bool) (CutoverResult, error) {
		releaseLife()
		releaseEvent()
		e.clearPendingAdmission(unitID, admission)
		admission.abort()
		if oldFencedByCutover && restartOld && oldUnit != nil {
			oldUnit.fenced.Store(false)
			oldUnit.admitted.Store(true)
		}
		stopErr := e.stopCollectorsQuiet(ctx, newCollectorIDs)
		var rollbackErr error
		if restartOld {
			rollbackErr = e.restartCutoverCollectors(ctx, oldUnit, oldStoppedIDs)
		}
		return CutoverResult{}, errors.Join(cause, stopErr, rollbackErr)
	}

	current := e.getUnit(unitID)
	if oldUnit != nil && current != oldUnit {
		return abortLocked(ErrUnitArchived, false)
	}
	latestRec, latestFound, err := e.cfg.Store.GetUnit(ctx, unitID)
	if err != nil {
		return abortLocked(err, true)
	}
	if !latestFound || latestRec.Status != store.UnitStatusActive {
		return abortLocked(ErrUnitArchived, false)
	}
	updated = latestRec
	updated.PlanRevision = newPlan.PlanRevision
	updated.SourcePath = sourcePath
	updated.UpdatedAt = e.now().UTC().Truncate(time.Microsecond)
	if latestRec.AuthzEpoch >= newEpoch {
		updated.AuthzEpoch = latestRec.AuthzEpoch + 1
	} else {
		updated.AuthzEpoch = newEpoch
	}
	newEpoch = updated.AuthzEpoch
	if err := updated.Validate(); err != nil {
		return abortLocked(err, true)
	}

	prevMarker := marker
	commitMarker := unitRuntimeMarker{
		Incarnation:        oldIncarnation,
		AppliedRevision:    marker.AppliedRevision,
		PendingTarget:      newPlan.PlanRevision,
		PendingIncarnation: newIncarnation,
		PendingCleanup:     true,
	}
	if commitMarker.AppliedRevision == "" {
		commitMarker.AppliedRevision = rec.PlanRevision
	}
	// Fence the old generation before the metadata upsert so a queued v1
	// reminder cannot admit a new Execute while the commit is paused.
	if oldUnit != nil && !oldUnit.fenced.Load() {
		oldUnit.fenced.Store(true)
		oldFencedByCutover = true
	}
	if err := e.writeUnitMarker(ctx, unitID, commitMarker); err != nil {
		return abortLocked(err, true)
	}
	if err := e.cfg.Store.UpsertUnit(ctx, updated); err != nil {
		restoreErr := e.writeUnitMarker(ctx, unitID, prevMarker)
		return abortLocked(errors.Join(err, restoreErr), true)
	}

	// Committed: from here on, never roll back the revision.
	if oldUnit != nil {
		oldUnit.fenced.Store(true)
		oldUnit.admitted.Store(false)
	}
	next.record = updated
	e.mu.Lock()
	e.units[unitID] = next
	e.mu.Unlock()
	next.admitted.Store(true)
	e.clearPendingAdmission(unitID, admission)
	releaseLife()
	releaseEvent()
	admission.publish()
	e.neuronMu.Lock()
	e.neuronConfigs[unitID] = maps.Clone(next.neuronByAddr)
	e.neuronMu.Unlock()
	routerErr := e.registerRouterUnit(next)

	result := CutoverResult{
		UnitID:          unitID,
		OldPlanRevision: rec.PlanRevision,
		NewPlanRevision: newPlan.PlanRevision,
		OldAuthzEpoch:   oldEpoch,
		NewAuthzEpoch:   newEpoch,
	}

	cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), detachOperationTimeout)
	defer cancel()
	legacyUnit := oldUnit
	if legacyUnit == nil {
		legacyUnit = &loadedUnit{unitID: unitID, record: rec, incarnation: oldIncarnation}
	}
	cleanup, cleanupErr := e.cleanupCutoverState(cleanupCtx, unitID, legacyUnit, rec, newEpoch)
	cleanupErr = errors.Join(cleanupErr, routerErr)
	result.CanceledGates = cleanup.CanceledGates
	result.CanceledTimeouts = cleanup.CanceledTimeouts
	result.RevokedInFlightReflexes = cleanup.RevokedInFlightReflexes
	result.PreservedCooldowns = cleanup.PreservedCooldowns
	e.evictCutoverCaches(unitID, newIncarnation)

	finalMarker := unitRuntimeMarker{Incarnation: newIncarnation, AppliedRevision: newPlan.PlanRevision}
	if cleanupErr != nil {
		finalMarker.PendingCleanup = true
		_ = e.writeUnitMarker(cleanupCtx, unitID, finalMarker)
		return result, &CutoverCommittedError{Err: cleanupErr}
	}
	if err := e.writeUnitMarker(cleanupCtx, unitID, finalMarker); err != nil {
		pending := finalMarker
		pending.PendingCleanup = true
		_ = e.writeUnitMarker(cleanupCtx, unitID, pending)
		return result, &CutoverCommittedError{Err: err}
	}
	return result, nil
}

func (e *Engine) resumeCutoverCleanup(ctx context.Context, unitID string, rec store.UnitRecord, marker unitRuntimeMarker) (CutoverResult, error) {
	result := CutoverResult{
		UnitID:          unitID,
		OldPlanRevision: rec.PlanRevision,
		NewPlanRevision: rec.PlanRevision,
		OldAuthzEpoch:   rec.AuthzEpoch,
		NewAuthzEpoch:   rec.AuthzEpoch,
	}
	legacyIncarnation := uint64(0)
	if marker.Incarnation > 0 {
		legacyIncarnation = marker.Incarnation - 1
	}
	legacy := &loadedUnit{unitID: unitID, record: rec, incarnation: legacyIncarnation}
	cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), detachOperationTimeout)
	defer cancel()
	cleanup, cleanupErr := e.cleanupCutoverState(cleanupCtx, unitID, legacy, rec, rec.AuthzEpoch)
	if unit := e.getUnit(unitID); unit != nil {
		cleanupErr = errors.Join(cleanupErr, e.registerRouterUnit(unit))
	}
	result.CanceledGates = cleanup.CanceledGates
	result.CanceledTimeouts = cleanup.CanceledTimeouts
	result.RevokedInFlightReflexes = cleanup.RevokedInFlightReflexes
	result.PreservedCooldowns = cleanup.PreservedCooldowns
	e.evictCutoverCaches(unitID, marker.Incarnation)
	if cleanupErr != nil {
		return result, &CutoverCommittedError{Err: cleanupErr}
	}
	clean := unitRuntimeMarker{Incarnation: marker.Incarnation, AppliedRevision: rec.PlanRevision}
	if err := e.writeUnitMarker(cleanupCtx, unitID, clean); err != nil {
		return result, &CutoverCommittedError{Err: err}
	}
	return result, nil
}

// ResumeCutoverCleanup retries cleanup for a committed cutover whose cleanup
// failed. It never bumps AuthzEpoch again.
func (e *Engine) ResumeCutoverCleanup(ctx context.Context, unitID string) error {
	if ctx == nil {
		ctx = context.Background()
	}
	marker, err := e.readUnitMarker(ctx, unitID)
	if err != nil {
		return err
	}
	if !marker.PendingCleanup {
		return nil
	}
	rec, found, err := e.cfg.Store.GetUnit(ctx, unitID)
	if err != nil {
		return err
	}
	if !found {
		return nil
	}
	release, err := e.acquireCutoverUnit(ctx, unitID)
	if err != nil {
		return err
	}
	defer release()
	_, err = e.resumeCutoverCleanup(ctx, unitID, rec, marker)
	return err
}

func (e *Engine) copyCutoverEventCursors(ctx context.Context, unitID string, oldIncarnation uint64, oldRevision string, newPlan *lang.CompiledPlan) error {
	for _, signalNode := range newPlan.Signals {
		if isSnapshotSignal(signalNode.TypeName) {
			continue
		}
		oldID := UnitCollectorID(unitID, signalNode.Address)
		if oldIncarnation > 0 {
			oldID = CutoverCollectorID(unitID, signalNode.Address, oldRevision)
		}
		cursor, _, err := e.cfg.Store.LoadCursor(ctx, oldID)
		if err != nil {
			return err
		}
		if cursor == "" {
			continue
		}
		newID := CutoverCollectorID(unitID, signalNode.Address, newPlan.PlanRevision)
		if err := e.cfg.Store.SaveCursor(ctx, newID, cursor); err != nil {
			return err
		}
	}
	return nil
}

func (e *Engine) acquireCutoverUnit(ctx context.Context, unitID string) (func(), error) {
	e.cutoverMu.Lock()
	sem := e.cutoverSems[unitID]
	if sem == nil {
		sem = make(chan struct{}, 1)
		e.cutoverSems[unitID] = sem
	}
	e.cutoverMu.Unlock()
	select {
	case sem <- struct{}{}:
		if err := ctx.Err(); err != nil {
			<-sem
			return nil, err
		}
		return func() { <-sem }, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (e *Engine) currentUnitAuthzEpoch(unitID string, fallback uint64) uint64 {
	e.mu.Lock()
	defer e.mu.Unlock()
	if unit := e.units[unitID]; unit != nil {
		epoch := unit.record.AuthzEpoch
		if epoch == 0 {
			epoch = 1
		}
		return epoch
	}
	if fallback == 0 {
		return 1
	}
	return fallback
}

func (e *Engine) cutoverUnitSnapshot(unitID string) (*loadedUnit, []string) {
	e.mu.Lock()
	defer e.mu.Unlock()
	unit := e.units[unitID]
	if unit == nil {
		return nil, nil
	}
	return unit, slices.Clone(unit.collectorIDs)
}

func (e *Engine) stopCollectorsStrict(ctx context.Context, collectorIDs []string) ([]string, error) {
	if len(collectorIDs) == 0 {
		return nil, nil
	}
	stopCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), detachOperationTimeout)
	defer cancel()
	stopped := make([]string, 0, len(collectorIDs))
	var errs []error
	for _, collectorID := range collectorIDs {
		if err := e.cfg.Collectors.Stop(stopCtx, collectorID); err != nil {
			errs = append(errs, fmt.Errorf("engine: stop collector %q: %w", collectorID, err))
			continue
		}
		stopped = append(stopped, collectorID)
	}
	return stopped, errors.Join(errs...)
}

func (e *Engine) stopCollectorsQuiet(ctx context.Context, collectorIDs []string) error {
	if len(collectorIDs) == 0 {
		return nil
	}
	stopCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), detachOperationTimeout)
	defer cancel()
	var errs []error
	for _, collectorID := range collectorIDs {
		if err := e.cfg.Collectors.Stop(stopCtx, collectorID); err != nil {
			errs = append(errs, fmt.Errorf("engine: rollback stop collector %q: %w", collectorID, err))
		}
	}
	return errors.Join(errs...)
}

func (e *Engine) restartCutoverCollectors(ctx context.Context, oldUnit *loadedUnit, stoppedIDs []string) error {
	if oldUnit == nil || len(stoppedIDs) == 0 {
		return nil
	}
	want := make(map[string]struct{}, len(stoppedIDs))
	for _, collectorID := range stoppedIDs {
		want[collectorID] = struct{}{}
	}
	restartCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), detachOperationTimeout)
	defer cancel()
	var errs []error
	for idx := range oldUnit.plan.Signals {
		spec := e.collectorSpecFor(oldUnit, idx)
		if _, ok := want[spec.ID]; !ok {
			continue
		}
		if err := e.cfg.Collectors.Start(restartCtx, spec, e.collectorSink(oldUnit.unitID)); err != nil {
			errs = append(errs, fmt.Errorf("engine: restore collector %q: %w", spec.ID, err))
		}
	}
	return errors.Join(errs...)
}

func (e *Engine) cleanupCutoverState(ctx context.Context, unitID string, oldUnit *loadedUnit, rec store.UnitRecord, newEpoch uint64) (CutoverResult, error) {
	legacyUnit := oldUnit
	if legacyUnit == nil {
		legacyUnit = &loadedUnit{unitID: unitID, record: rec}
	}
	newIncarnation := legacyUnit.incarnation + 1
	if newIncarnation == 0 {
		newIncarnation = 1
	}
	canceledGates, gateErr := e.cleanupCutoverGates(ctx, unitID, newIncarnation)
	canceledTimeouts, timeoutErr := e.cleanupCutoverTimeouts(ctx, legacyUnit, unitID, newIncarnation, newEpoch)
	revokedReflexes, reflexErr := e.cleanupCutoverReflexes(ctx, legacyUnit, unitID, newEpoch)
	preservedCooldowns, cooldownErr := e.countCutoverCooldowns(ctx, unitID)
	neuronErr := errors.Join(e.revokeUnitNeurons(ctx, legacyUnit)...)
	return CutoverResult{
		UnitID:                  unitID,
		CanceledGates:           canceledGates,
		CanceledTimeouts:        canceledTimeouts,
		RevokedInFlightReflexes: revokedReflexes,
		PreservedCooldowns:      preservedCooldowns,
	}, errors.Join(gateErr, timeoutErr, reflexErr, cooldownErr, neuronErr)
}

func (e *Engine) cleanupCutoverGates(ctx context.Context, unitID string, newIncarnation uint64) (int, error) {
	gateIDs, err := e.cfg.Store.ListActors(ctx, "gate")
	var errs []error
	if err != nil {
		errs = append(errs, fmt.Errorf("engine: list gate actors during cutover: %w", err))
	}
	canceled := 0
	for _, actorID := range gateIDs {
		if !actorIDBelongsToUnit(actorID, unitID) || actorIDIncarnation(actorID) >= newIncarnation {
			continue
		}
		canceled++
		if err := e.cfg.Store.DeleteReminder(ctx, "gate", actorID, actorrt.DefaultAckReminderName); err != nil {
			errs = append(errs, fmt.Errorf("engine: delete gate reminder %q: %w", actorID, err))
			continue
		}
		if err := e.removeCutoverActorState(ctx, "gate", actorID, gategen.KeyGateDomainState); err != nil {
			errs = append(errs, err)
		}
	}
	return canceled, errors.Join(errs...)
}

func (e *Engine) cleanupCutoverTimeouts(ctx context.Context, legacyUnit *loadedUnit, unitID string, newIncarnation uint64, newEpoch uint64) (int, error) {
	timeoutIDs, err := e.cfg.Store.ListActors(ctx, "timeout")
	var errs []error
	if err != nil {
		errs = append(errs, fmt.Errorf("engine: list timeout actors during cutover: %w", err))
	}
	canceled := 0
	for _, actorID := range timeoutIDs {
		_, addr, key, ok := decodeActorID(actorID)
		if !ok || !actorIDBelongsToUnit(actorID, unitID) || actorIDIncarnation(actorID) >= newIncarnation {
			continue
		}
		canceled++
		actorUnit := &loadedUnit{unitID: legacyUnit.unitID, record: legacyUnit.record, incarnation: actorIDIncarnation(actorID)}
		if actor, actorErr := e.getTimeoutActor(actorUnit, addr, key); actorErr == nil {
			if _, revokeErr := actor.Revoke(ctx, timeoutgen.TimeoutRevokeReq{AuthzEpoch: newEpoch}); revokeErr != nil &&
				!errors.Is(revokeErr, actorrt.ErrPreconditionFailed) && !errors.Is(revokeErr, actorrt.ErrStateNotFound) {
				errs = append(errs, fmt.Errorf("engine: revoke timeout actor %q: %w", actorID, revokeErr))
			}
		} else {
			errs = append(errs, fmt.Errorf("engine: load timeout actor %q for revoke: %w", actorID, actorErr))
		}
		remindersCleared := true
		for _, reminderName := range []string{timeoutgen.TimeoutDueReminder, actorrt.DefaultAckReminderName} {
			if err := e.cfg.Store.DeleteReminder(ctx, "timeout", actorID, reminderName); err != nil {
				errs = append(errs, fmt.Errorf("engine: delete timeout reminder %q/%q: %w", actorID, reminderName, err))
				remindersCleared = false
			}
		}
		if !remindersCleared {
			continue
		}
		if err := e.removeCutoverActorState(ctx, "timeout", actorID, timeoutgen.KeyTimeoutDomainState); err != nil {
			errs = append(errs, err)
		}
	}
	return canceled, errors.Join(errs...)
}

func (e *Engine) cleanupCutoverReflexes(ctx context.Context, legacyUnit *loadedUnit, unitID string, newEpoch uint64) (int, error) {
	reflexIDs, err := e.cfg.Store.ListActors(ctx, "reflex")
	var errs []error
	if err != nil {
		errs = append(errs, fmt.Errorf("engine: list reflex actors during cutover: %w", err))
	}
	revoked := 0
	for _, actorID := range reflexIDs {
		_, addr, key, ok := decodeActorID(actorID)
		if !ok || !actorIDBelongsToUnit(actorID, unitID) {
			continue
		}
		persisted, stateErr := e.readPersistedReflex(ctx, actorID)
		if errors.Is(stateErr, actorrt.ErrStateNotFound) {
			continue
		}
		if stateErr != nil {
			errs = append(errs, fmt.Errorf("engine: read reflex actor %q during cutover: %w", actorID, stateErr))
			continue
		}
		if !cutoverRevocableReflexPhase(persisted.State.Phase) || persisted.State.Causal.AuthzEpoch >= newEpoch {
			continue
		}
		actor, actorErr := e.getReflexActor(legacyUnit, addr, key)
		if actorErr != nil {
			errs = append(errs, fmt.Errorf("engine: load reflex actor %q for revoke: %w", actorID, actorErr))
			continue
		}
		if _, revokeErr := actor.OnRevoke(ctx, reflexgen.ReflexRevokeReq{AuthzEpoch: newEpoch}); revokeErr != nil &&
			!errors.Is(revokeErr, actorrt.ErrPreconditionFailed) && !errors.Is(revokeErr, actorrt.ErrStateNotFound) {
			errs = append(errs, fmt.Errorf("engine: revoke reflex actor %q: %w", actorID, revokeErr))
			continue
		}
		revoked++
	}
	return revoked, errors.Join(errs...)
}

func (e *Engine) countCutoverCooldowns(ctx context.Context, unitID string) (int, error) {
	cooldownIDs, err := e.cfg.Store.ListActors(ctx, "reflex_cooldown")
	var errs []error
	if err != nil {
		errs = append(errs, fmt.Errorf("engine: list reflex cooldowns during cutover: %w", err))
	}
	preserved := 0
	for _, actorID := range cooldownIDs {
		if actorIDBelongsToUnit(actorID, unitID) {
			preserved++
		}
	}
	return preserved, errors.Join(errs...)
}

func (e *Engine) removeCutoverActorState(ctx context.Context, actorType, actorID, stateKey string) error {
	sm, err := e.cfg.Store.StateManager(actorType, actorID)
	if err != nil {
		return fmt.Errorf("engine: state manager %s/%q during cutover: %w", actorType, actorID, err)
	}
	if err := sm.Remove(ctx, stateKey); err != nil {
		return fmt.Errorf("engine: remove %s state %q: %w", actorType, actorID, err)
	}
	if err := sm.Remove(ctx, actorrt.KeyActorEnvelope); err != nil {
		return fmt.Errorf("engine: remove %s envelope %q: %w", actorType, actorID, err)
	}
	if err := sm.Save(ctx); err != nil {
		return fmt.Errorf("engine: save cleared %s state %q: %w", actorType, actorID, err)
	}
	return nil
}

func (e *Engine) evictCutoverCaches(unitID string, newIncarnation uint64) {
	e.actorsMu.Lock()
	for actorID := range e.gateActors {
		if actorIDBelongsToUnit(actorID, unitID) && actorIDIncarnation(actorID) < newIncarnation {
			delete(e.gateActors, actorID)
		}
	}
	for actorID := range e.timeoutActors {
		if actorIDBelongsToUnit(actorID, unitID) && actorIDIncarnation(actorID) < newIncarnation {
			delete(e.timeoutActors, actorID)
		}
	}
	for actorID := range e.neuronActors {
		if actorIDBelongsToUnit(actorID, unitID) && actorIDIncarnation(actorID) < newIncarnation {
			delete(e.neuronActors, actorID)
		}
	}
	e.actorsMu.Unlock()

	e.triggerMu.Lock()
	for actorID := range e.pendingGateTriggers {
		if actorIDBelongsToUnit(actorID, unitID) && actorIDIncarnation(actorID) < newIncarnation {
			delete(e.pendingGateTriggers, actorID)
		}
	}
	e.triggerMu.Unlock()

	e.neuronMu.Lock()
	for key := range e.pendingNeuronTriggers {
		actorID, _, _ := strings.Cut(key, "\x00")
		if actorIDBelongsToUnit(actorID, unitID) && actorIDIncarnation(actorID) < newIncarnation {
			delete(e.pendingNeuronTriggers, key)
		}
	}
	e.neuronMu.Unlock()

	e.expectedMu.Lock()
	for key := range e.expectedSnapshots {
		if actorIDBelongsToUnit(key.downstreamID, unitID) && actorIDIncarnation(key.downstreamID) < newIncarnation {
			delete(e.expectedSnapshots, key)
		}
	}
	e.expectedMu.Unlock()
}

func actorIDBelongsToUnit(actorID, unitID string) bool {
	uid, _, _, ok := decodeActorID(actorID)
	return ok && uid == unitID
}

func cutoverRevocableReflexPhase(phase reflexdomain.ReflexPhase) bool {
	switch phase {
	case reflexdomain.PhaseIdle, reflexdomain.PhaseDispatched, reflexdomain.PhaseReconciling, reflexdomain.PhaseUnknown:
		return true
	default:
		return false
	}
}
