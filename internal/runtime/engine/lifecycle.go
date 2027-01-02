package engine

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/lonegunmanb/nerv/contracts/actors"
	timeoutgen "github.com/lonegunmanb/nerv/internal/actor/gen/timeout"
	timeoutdomain "github.com/lonegunmanb/nerv/internal/actor/timeout/domain"
	"github.com/lonegunmanb/nerv/internal/actorrt"
	"github.com/lonegunmanb/nerv/internal/store"
)

const (
	timeoutFrozenActorType = "timeout_frozen"
	keyTimeoutFrozen       = "nerv:timeout:frozen"
)

// FrozenTimeoutRecord persists the remaining delay of an armed timeout while a unit sleeps.
type FrozenTimeoutRecord struct {
	ActorID     string    `json:"actor_id"`
	TickGen     uint64    `json:"tick_gen"`
	RemainingNS int64     `json:"remaining_ns"`
	FrozenAt    time.Time `json:"frozen_at"`
}

func (u *loadedUnit) lifecycleStatus() store.UnitStatus {
	if u == nil {
		return ""
	}
	if status := u.lifecycleState.Load(); status != nil {
		return *status
	}
	return u.record.Status
}

func (u *loadedUnit) setLifecycleStatus(status store.UnitStatus) {
	if u == nil {
		return
	}
	value := status
	u.lifecycleState.Store(&value)
}

func (e *Engine) acquireChangedUnitLifecycle(ctx context.Context, unitID string) (func(), error) {
	if ctx == nil {
		ctx = context.Background()
	}
	releaseEvent, err := e.acquireUnitEvent(ctx, unitID, true)
	if err != nil {
		return nil, err
	}
	releaseLifecycle, err := e.acquireUnitLifecycle(ctx, unitID)
	if err != nil {
		releaseEvent()
		return nil, err
	}
	return func() {
		releaseLifecycle()
		releaseEvent()
	}, nil
}

// SleepUnit stops active collectors and freezes timeout reminders while preserving
// in-flight actor state for a later WakeUnit call.
func (e *Engine) SleepUnit(ctx context.Context, unitID, _ string) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	release, err := e.acquireChangedUnitLifecycle(ctx, unitID)
	if err != nil {
		return err
	}
	defer release()

	record, found, err := e.cfg.Store.GetUnit(ctx, unitID)
	if err != nil {
		return err
	}
	if !found {
		return fmt.Errorf("%w: %q", ErrUnitNotFound, unitID)
	}
	switch record.Status {
	case store.UnitStatusDormant:
		return nil
	case store.UnitStatusArchived, store.UnitStatusResolved:
		return ErrUnitArchived
	case store.UnitStatusActive:
	default:
		return fmt.Errorf("engine: unit %q has unsupported status %q", unitID, record.Status)
	}

	collectorIDs, unit := e.takeUnitCollectorsForLifecycle(unitID)
	if len(collectorIDs) > 0 {
		stopped, stopErr := e.stopCollectorsStrict(ctx, collectorIDs)
		if stopErr != nil {
			restartErr := e.restartCutoverCollectors(ctx, unit, stopped)
			if restartErr == nil {
				e.setUnitCollectorsForLifecycle(unitID, collectorIDs)
			}
			return errors.Join(stopErr, restartErr)
		}
	}

	now := e.now().UTC().Truncate(time.Microsecond)
	frozen, freezeErr := e.freezeTimeoutReminders(ctx, unitID, unit, now)
	if freezeErr != nil {
		rollbackErr := e.rollbackFrozenTimeouts(ctx, frozen, now)
		restartErr := e.restartCutoverCollectors(ctx, unit, collectorIDs)
		if restartErr == nil {
			e.setUnitCollectorsForLifecycle(unitID, collectorIDs)
		}
		return errors.Join(freezeErr, rollbackErr, restartErr)
	}

	updated := record
	updated.Status = store.UnitStatusDormant
	updated.ArchivedAt = nil
	updated.UpdatedAt = now
	if err := updated.Validate(); err != nil {
		_, restoreErr := e.restoreFrozenTimeouts(ctx, unitID, unit, now)
		restartErr := e.restartCutoverCollectors(ctx, unit, collectorIDs)
		if restartErr == nil {
			e.setUnitCollectorsForLifecycle(unitID, collectorIDs)
		}
		return errors.Join(err, restoreErr, restartErr)
	}
	if err := e.cfg.Store.UpsertUnit(ctx, updated); err != nil {
		_, restoreErr := e.restoreFrozenTimeouts(ctx, unitID, unit, now)
		restartErr := e.restartCutoverCollectors(ctx, unit, collectorIDs)
		if restartErr == nil {
			e.setUnitCollectorsForLifecycle(unitID, collectorIDs)
		}
		return errors.Join(err, restoreErr, restartErr)
	}
	if unit != nil {
		unit.setLifecycleStatus(store.UnitStatusDormant)
		unit.taskGeneration.Add(1)
	}
	e.syncRouterUnitStatus(unitID, store.UnitStatusDormant)
	return nil
}

// WakeUnit resumes collectors and restores frozen timeout delays for a dormant unit.
func (e *Engine) WakeUnit(ctx context.Context, unitID, _ string) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	release, err := e.acquireChangedUnitLifecycle(ctx, unitID)
	if err != nil {
		return err
	}
	defer release()

	record, found, err := e.cfg.Store.GetUnit(ctx, unitID)
	if err != nil {
		return err
	}
	if !found {
		return fmt.Errorf("%w: %q", ErrUnitNotFound, unitID)
	}
	switch record.Status {
	case store.UnitStatusActive:
		e.syncRouterUnitStatus(unitID, store.UnitStatusActive)
		return nil
	case store.UnitStatusArchived, store.UnitStatusResolved:
		return ErrUnitArchived
	case store.UnitStatusDormant:
	default:
		return fmt.Errorf("engine: unit %q has unsupported status %q", unitID, record.Status)
	}

	unit := e.getUnit(unitID)
	if unit == nil {
		return fmt.Errorf("engine: dormant unit %q is not loaded", unitID)
	}
	started, err := e.startUnitCollectors(ctx, unit, nil)
	if err != nil {
		return err
	}
	now := e.now().UTC().Truncate(time.Microsecond)
	restored, restoreErr := e.restoreFrozenTimeouts(ctx, unitID, unit, now)
	if restoreErr != nil {
		return errors.Join(restoreErr, e.rollbackWake(ctx, unitID, started, restored))
	}

	updated := record
	updated.Status = store.UnitStatusActive
	updated.ArchivedAt = nil
	updated.UpdatedAt = e.now().UTC().Truncate(time.Microsecond)
	if err := updated.Validate(); err != nil {
		return errors.Join(err, e.rollbackWake(ctx, unitID, started, restored))
	}
	if err := e.cfg.Store.UpsertUnit(ctx, updated); err != nil {
		return errors.Join(err, e.rollbackWake(ctx, unitID, started, restored))
	}
	unit.setLifecycleStatus(store.UnitStatusActive)
	e.syncRouterUnitStatus(unitID, store.UnitStatusActive)
	return nil
}

// ResolveUnit transitions a unit into its terminal resolved state and removes it
// from the active runtime.
func (e *Engine) ResolveUnit(ctx context.Context, unitID, reason string) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	release, err := e.acquireChangedUnitLifecycle(ctx, unitID)
	if err != nil {
		return err
	}
	defer release()

	record, found, err := e.cfg.Store.GetUnit(ctx, unitID)
	if err != nil {
		return err
	}
	if !found {
		return fmt.Errorf("%w: %q", ErrUnitNotFound, unitID)
	}
	switch record.Status {
	case store.UnitStatusArchived:
		return nil
	case store.UnitStatusResolved:
		return e.finishResolvedUnit(ctx, unitID, record)
	case store.UnitStatusActive, store.UnitStatusDormant:
	default:
		return fmt.Errorf("engine: unit %q has unsupported status %q", unitID, record.Status)
	}

	runtime := e.beginResolveRuntime(unitID)
	if stopErr := runtime.stopCollectors(ctx); stopErr != nil {
		return errors.Join(stopErr, runtime.restore(ctx, unitID))
	}
	if revokeErrs := e.revokeResolveActors(ctx, unitID, record, runtime.unit); len(revokeErrs) > 0 {
		return errors.Join(errors.Join(revokeErrs...), runtime.restore(ctx, unitID))
	}
	if clearErr := e.clearFrozenTimeouts(ctx, unitID); clearErr != nil {
		return errors.Join(clearErr, runtime.restore(ctx, unitID))
	}

	now := e.now().UTC().Truncate(time.Microsecond)
	updated := record
	updated.Status = store.UnitStatusResolved
	updated.ArchivedAt = &now
	updated.RetireReason = reason
	updated.UpdatedAt = now
	if err := updated.Validate(); err != nil {
		return errors.Join(err, runtime.restore(ctx, unitID))
	}
	if err := e.cfg.Store.UpsertUnit(ctx, updated); err != nil {
		return errors.Join(fmt.Errorf("engine: resolve unit %q: %w", unitID, err), runtime.restore(ctx, unitID))
	}
	e.completeResolveRuntime(unitID, runtime.unit)
	e.syncRouterUnitStatus(unitID, store.UnitStatusResolved)
	return nil
}

type resolveRuntime struct {
	engine         *Engine
	unit           *loadedUnit
	previousStatus store.UnitStatus
	collectorIDs   []string
	stopped        []string
}

func (e *Engine) beginResolveRuntime(unitID string) *resolveRuntime {
	runtime := &resolveRuntime{engine: e, unit: e.getUnit(unitID)}
	if runtime.unit != nil {
		runtime.previousStatus = runtime.unit.lifecycleStatus()
		runtime.unit.setLifecycleStatus(store.UnitStatusResolved)
		runtime.collectorIDs, _ = e.takeUnitCollectorsForLifecycle(unitID)
	}
	return runtime
}

func (r *resolveRuntime) stopCollectors(ctx context.Context) error {
	if r.unit == nil || len(r.collectorIDs) == 0 {
		return nil
	}
	stopped, err := r.engine.stopCollectorsStrict(ctx, r.collectorIDs)
	r.stopped = stopped
	return err
}

func (r *resolveRuntime) restore(ctx context.Context, unitID string) error {
	if r.unit == nil {
		return nil
	}
	r.unit.setLifecycleStatus(r.previousStatus)
	if len(r.stopped) == 0 {
		if len(r.collectorIDs) > 0 {
			r.engine.setUnitCollectorsForLifecycle(unitID, r.collectorIDs)
		}
		return nil
	}
	restartErr := r.engine.restartCutoverCollectors(ctx, r.unit, r.stopped)
	if restartErr == nil {
		r.engine.setUnitCollectorsForLifecycle(unitID, r.collectorIDs)
	}
	return restartErr
}

func (e *Engine) revokeResolveActors(ctx context.Context, unitID string, record store.UnitRecord, unit *loadedUnit) []error {
	if unit != nil {
		return e.revokeUnitActors(ctx, unit)
	}
	return e.revokeResolvedUnitActorsByRecord(ctx, unitID, record)
}

func (e *Engine) completeResolveRuntime(unitID string, unit *loadedUnit) {
	if unit == nil {
		return
	}
	unit.setLifecycleStatus(store.UnitStatusResolved)
	_, _, admitted := e.detachUnit(unitID)
	if admitted {
		e.bg.done()
	}
}

// finishResolvedUnit retries cleanup for a unit whose terminal record was already
// persisted, so an earlier partial cleanup cannot be reported as idempotently done.
func (e *Engine) finishResolvedUnit(ctx context.Context, unitID string, record store.UnitRecord) error {
	unit := e.getUnit(unitID)
	var errs []error
	var collectorIDs []string
	var stopped []string
	if unit != nil {
		unit.setLifecycleStatus(store.UnitStatusResolved)
		collectorIDs, _ = e.takeUnitCollectorsForLifecycle(unitID)
		if len(collectorIDs) > 0 {
			var stopErr error
			stopped, stopErr = e.stopCollectorsStrict(ctx, collectorIDs)
			if stopErr != nil {
				errs = append(errs, stopErr)
				restartErr := e.restartCutoverCollectors(ctx, unit, stopped)
				if restartErr == nil {
					e.setUnitCollectorsForLifecycle(unitID, collectorIDs)
				}
				errs = append(errs, restartErr)
			}
		}
	}
	errs = append(errs, e.revokeResolveActors(ctx, unitID, record, unit)...)
	if clearErr := e.clearFrozenTimeouts(ctx, unitID); clearErr != nil {
		errs = append(errs, clearErr)
	}
	if len(errs) > 0 {
		return errors.Join(errs...)
	}
	e.completeResolveRuntime(unitID, unit)
	e.syncRouterUnitStatus(unitID, store.UnitStatusResolved)
	return nil
}

func (e *Engine) takeUnitCollectorsForLifecycle(unitID string) ([]string, *loadedUnit) {
	e.mu.Lock()
	defer e.mu.Unlock()
	unit := e.units[unitID]
	if unit == nil {
		return nil, nil
	}
	ids := make([]string, len(unit.collectorIDs))
	copy(ids, unit.collectorIDs)
	unit.collectorIDs = nil
	return ids, unit
}

func (e *Engine) setUnitCollectorsForLifecycle(unitID string, collectorIDs []string) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if unit := e.units[unitID]; unit != nil {
		unit.collectorIDs = append([]string(nil), collectorIDs...)
	}
}

func (e *Engine) freezeTimeoutReminders(ctx context.Context, unitID string, unit *loadedUnit, now time.Time) ([]FrozenTimeoutRecord, error) {
	actorIDs, err := e.cfg.Store.ListActors(ctx, "timeout")
	if err != nil {
		return nil, fmt.Errorf("engine: list timeout actors for sleep %q: %w", unitID, err)
	}
	frozen := make([]FrozenTimeoutRecord, 0)
	var errs []error
	for _, actorID := range actorIDs {
		if !lifecycleActorBelongsToUnit(actorID, unitID, unit) {
			continue
		}
		state, stateErr := e.readTimeoutState(ctx, actorID)
		if stateErr != nil && !errors.Is(stateErr, actorrt.ErrStateNotFound) {
			errs = append(errs, fmt.Errorf("engine: read timeout %q for sleep: %w", actorID, stateErr))
			continue
		}
		if stateErr == nil && timeoutStateNeedsReminder(state) {
			rec := FrozenTimeoutRecord{
				ActorID:     actorID,
				TickGen:     state.Generation,
				RemainingNS: int64(remainingTimeout(*state.NextFireAt, now)),
				FrozenAt:    now,
			}
			if err := e.writeFrozenTimeout(ctx, actorID, rec); err != nil {
				errs = append(errs, err)
				continue
			}
			frozen = append(frozen, rec)
		}
		if err := e.cfg.Store.DeleteReminder(ctx, "timeout", actorID, actors.TimeoutDueReminder); err != nil {
			errs = append(errs, fmt.Errorf("engine: delete timeout reminder %q during sleep: %w", actorID, err))
		}
	}
	return frozen, errors.Join(errs...)
}

func (e *Engine) rollbackFrozenTimeouts(ctx context.Context, frozen []FrozenTimeoutRecord, now time.Time) error {
	var errs []error
	for _, rec := range frozen {
		state, err := e.readTimeoutState(ctx, rec.ActorID)
		if err != nil {
			if !errors.Is(err, actorrt.ErrStateNotFound) {
				errs = append(errs, fmt.Errorf("engine: read timeout %q for sleep rollback: %w", rec.ActorID, err))
			}
		} else if timeoutStateNeedsReminder(state) {
			if schedErr := e.scheduler.Schedule(ctx, "timeout", rec.ActorID, actors.TimeoutDueReminder, remainingTimeout(*state.NextFireAt, now)); schedErr != nil {
				errs = append(errs, fmt.Errorf("engine: restore timeout reminder %q after failed sleep: %w", rec.ActorID, schedErr))
			}
		}
		if rmErr := e.removeFrozenTimeout(ctx, rec.ActorID); rmErr != nil {
			errs = append(errs, rmErr)
		}
	}
	return errors.Join(errs...)
}

func (e *Engine) restoreFrozenTimeouts(ctx context.Context, unitID string, unit *loadedUnit, now time.Time) ([]FrozenTimeoutRecord, error) {
	actorIDs, err := e.cfg.Store.ListActors(ctx, timeoutFrozenActorType)
	if err != nil {
		return nil, fmt.Errorf("engine: list frozen timeouts for wake %q: %w", unitID, err)
	}
	restored := make([]FrozenTimeoutRecord, 0)
	var errs []error
	for _, actorID := range actorIDs {
		if !lifecycleActorBelongsToUnit(actorID, unitID, unit) {
			continue
		}
		rec, wasRestored, err := e.restoreFrozenTimeout(ctx, actorID, now)
		if err != nil {
			errs = append(errs, err)
		}
		if wasRestored {
			restored = append(restored, rec)
		}
	}
	return restored, errors.Join(errs...)
}

func (e *Engine) restoreFrozenTimeout(ctx context.Context, actorID string, now time.Time) (FrozenTimeoutRecord, bool, error) {
	rec, found, err := e.readFrozenTimeout(ctx, actorID)
	if err != nil || !found {
		return rec, false, err
	}
	state, stateErr := e.readTimeoutState(ctx, actorID)
	if errors.Is(stateErr, actorrt.ErrStateNotFound) {
		return rec, false, e.removeFrozenTimeout(ctx, actorID)
	}
	if stateErr != nil {
		return rec, false, fmt.Errorf("engine: read timeout %q for wake: %w", actorID, stateErr)
	}
	if state.Generation != rec.TickGen || !timeoutStateNeedsReminder(state) {
		if err := e.scheduler.Cancel(ctx, "timeout", actorID, actors.TimeoutDueReminder); err != nil {
			return rec, false, err
		}
		return rec, false, e.removeFrozenTimeout(ctx, actorID)
	}
	remaining := rec.RemainingNS
	if remaining < 0 {
		remaining = 0
	}
	newFireAt := now.Add(time.Duration(remaining)).UTC().Truncate(time.Microsecond)
	state.NextFireAt = &newFireAt
	if err := e.saveTimeoutState(ctx, actorID, state); err != nil {
		return rec, false, err
	}
	if err := e.scheduler.Schedule(ctx, "timeout", actorID, actors.TimeoutDueReminder, time.Duration(remaining)); err != nil {
		return rec, false, fmt.Errorf("engine: schedule restored timeout %q: %w", actorID, err)
	}
	return rec, true, e.removeFrozenTimeout(ctx, actorID)
}

func (e *Engine) saveTimeoutState(ctx context.Context, actorID string, state timeoutdomain.TimeoutState) error {
	sm, err := e.cfg.Store.StateManager("timeout", actorID)
	if err != nil {
		return err
	}
	if err := sm.Set(ctx, timeoutgen.KeyTimeoutDomainState, state); err != nil {
		return fmt.Errorf("engine: stage restored timeout %q: %w", actorID, err)
	}
	if err := sm.Save(ctx); err != nil {
		return fmt.Errorf("engine: save restored timeout %q: %w", actorID, err)
	}
	return nil
}

func (e *Engine) rollbackWake(ctx context.Context, unitID string, started []string, restored []FrozenTimeoutRecord) error {
	var errs []error
	if err := e.stopCollectorsQuiet(ctx, started); err != nil {
		errs = append(errs, err)
	}
	e.setUnitCollectorsForLifecycle(unitID, nil)
	if len(restored) == 0 {
		return errors.Join(errs...)
	}
	now := e.now().UTC().Truncate(time.Microsecond)
	for _, rec := range restored {
		state, err := e.readTimeoutState(ctx, rec.ActorID)
		if err != nil {
			if !errors.Is(err, actorrt.ErrStateNotFound) {
				errs = append(errs, fmt.Errorf("engine: read timeout %q for wake rollback: %w", rec.ActorID, err))
			}
			continue
		}
		if state.NextFireAt != nil {
			rec.TickGen = state.Generation
			rec.RemainingNS = int64(remainingTimeout(*state.NextFireAt, now))
			rec.FrozenAt = now
			if err := e.writeFrozenTimeout(ctx, rec.ActorID, rec); err != nil {
				errs = append(errs, err)
			}
		}
		if err := e.scheduler.Cancel(ctx, "timeout", rec.ActorID, actors.TimeoutDueReminder); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

func (e *Engine) clearFrozenTimeouts(ctx context.Context, unitID string) error {
	actorIDs, err := e.cfg.Store.ListActors(ctx, timeoutFrozenActorType)
	if err != nil {
		return fmt.Errorf("engine: list frozen timeouts for resolve %q: %w", unitID, err)
	}
	var errs []error
	for _, actorID := range actorIDs {
		if !lifecycleActorBelongsToUnit(actorID, unitID, nil) {
			continue
		}
		if err := e.removeFrozenTimeout(ctx, actorID); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

func (e *Engine) writeFrozenTimeout(ctx context.Context, actorID string, rec FrozenTimeoutRecord) error {
	sm, err := e.cfg.Store.StateManager(timeoutFrozenActorType, actorID)
	if err != nil {
		return fmt.Errorf("engine: open frozen timeout %q: %w", actorID, err)
	}
	if err := sm.Set(ctx, keyTimeoutFrozen, rec); err != nil {
		return fmt.Errorf("engine: stage frozen timeout %q: %w", actorID, err)
	}
	if err := sm.Save(ctx); err != nil {
		return fmt.Errorf("engine: save frozen timeout %q: %w", actorID, err)
	}
	return nil
}

func (e *Engine) readFrozenTimeout(ctx context.Context, actorID string) (FrozenTimeoutRecord, bool, error) {
	sm, err := e.cfg.Store.StateManager(timeoutFrozenActorType, actorID)
	if err != nil {
		return FrozenTimeoutRecord{}, false, err
	}
	var rec FrozenTimeoutRecord
	if err := sm.Get(ctx, keyTimeoutFrozen, &rec); err != nil {
		if errors.Is(err, actorrt.ErrStateNotFound) {
			return FrozenTimeoutRecord{}, false, nil
		}
		return FrozenTimeoutRecord{}, false, fmt.Errorf("engine: read frozen timeout %q: %w", actorID, err)
	}
	return rec, true, nil
}

func (e *Engine) removeFrozenTimeout(ctx context.Context, actorID string) error {
	sm, err := e.cfg.Store.StateManager(timeoutFrozenActorType, actorID)
	if err != nil {
		return err
	}
	if err := sm.Remove(ctx, keyTimeoutFrozen); err != nil && !errors.Is(err, actorrt.ErrStateNotFound) {
		return fmt.Errorf("engine: remove frozen timeout %q: %w", actorID, err)
	}
	if err := sm.Save(ctx); err != nil {
		return fmt.Errorf("engine: save removed frozen timeout %q: %w", actorID, err)
	}
	return nil
}

func (e *Engine) revokeResolvedUnitActorsByRecord(ctx context.Context, unitID string, record store.UnitRecord) []error {
	var errs []error
	errs = append(errs, e.revokeUnitNeurons(ctx, &loadedUnit{unitID: unitID, record: record})...)
	revokeEpoch := record.AuthzEpoch + 1
	if revokeEpoch <= 1 {
		revokeEpoch = 2
	}
	timeoutIDs, err := e.cfg.Store.ListActors(ctx, "timeout")
	if err != nil {
		errs = append(errs, err)
	}
	for _, actorID := range timeoutIDs {
		uid, addr, key, ok := decodeActorID(actorID)
		if !ok || uid != unitID {
			continue
		}
		unit := &loadedUnit{unitID: unitID, record: record, incarnation: actorIDIncarnation(actorID)}
		actor, err := e.getTimeoutActor(unit, addr, key)
		if err != nil {
			errs = append(errs, err)
			continue
		}
		if _, err := actor.Revoke(ctx, actors.TimeoutRevokeReq{AuthzEpoch: revokeEpoch}); err != nil && !errors.Is(err, actorrt.ErrPreconditionFailed) {
			errs = append(errs, err)
		}
		if err := e.scheduler.Cancel(ctx, "timeout", actorID, actors.TimeoutDueReminder); err != nil {
			errs = append(errs, err)
		}
	}
	reflexIDs, err := e.cfg.Store.ListActors(ctx, "reflex")
	if err != nil {
		errs = append(errs, err)
	}
	for _, actorID := range reflexIDs {
		uid, addr, key, ok := decodeActorID(actorID)
		if !ok || uid != unitID {
			continue
		}
		unit := &loadedUnit{unitID: unitID, record: record, incarnation: actorIDIncarnation(actorID)}
		actor, err := e.getReflexActor(unit, addr, key)
		if err != nil {
			errs = append(errs, err)
			continue
		}
		if _, err := actor.OnRevoke(ctx, actors.ReflexRevokeReq{AuthzEpoch: revokeEpoch}); err != nil && !errors.Is(err, actorrt.ErrPreconditionFailed) {
			errs = append(errs, err)
		}
		if err := e.scheduler.Cancel(ctx, "reflex", actorID, actors.ReflexRetryReminder); err != nil {
			errs = append(errs, err)
		}
	}
	return errs
}

func lifecycleActorBelongsToUnit(actorID, unitID string, unit *loadedUnit) bool {
	uid, _, _, ok := decodeActorID(actorID)
	if !ok || uid != unitID {
		return false
	}
	return unit == nil || actorIDIncarnation(actorID) == unit.incarnation
}

func timeoutStateNeedsReminder(state timeoutdomain.TimeoutState) bool {
	return (state.Phase == timeoutdomain.PhaseArmed ||
		(state.Phase == timeoutdomain.PhaseExpired && state.RepeatEvery > 0)) &&
		state.NextFireAt != nil
}

func remainingTimeout(nextFireAt, now time.Time) time.Duration {
	if !nextFireAt.After(now) {
		return 0
	}
	return nextFireAt.Sub(now)
}
