package engine_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lonegunmanb/nerv/contracts/actors"
	reflexgen "github.com/lonegunmanb/nerv/internal/actor/gen/reflex"
	reflexdomain "github.com/lonegunmanb/nerv/internal/actor/reflex/domain"
	timeoutdomain "github.com/lonegunmanb/nerv/internal/actor/timeout/domain"
	"github.com/lonegunmanb/nerv/internal/actorrt"
	"github.com/lonegunmanb/nerv/internal/runtime/engine"
	"github.com/lonegunmanb/nerv/internal/spi"
	"github.com/lonegunmanb/nerv/internal/store"
)

func TestLifecycle_Adversarial(t *testing.T) {
	t.Run("Probe1_SleepFreezesTimeoutAndWakeRestoresPrecision", testSleepFreezesTimeoutAndWakeRestoresPrecision)
	t.Run("Probe2_DormantColdRestartResolveAndWakeRollback", testDormantColdRestartResolveAndWakeRollback)
	t.Run("Probe6_SleepPartialFreezeRollsBack", testSleepPartialFreezeRollsBack)
	t.Run("Probe7_ResolveFailureIsRetryable", testResolveFailureIsRetryable)
}

func testSleepFreezesTimeoutAndWakeRestoresPrecision(t *testing.T) {
	ctx := t.Context()
	s := store.NewMemStore()
	t.Cleanup(func() { must(t, s.Close()) })
	plan, path := compilePlan(t, fmt.Sprintf(engineRules, ""))
	now := epoch()
	collectors := &collectorLog{}
	log := &effectsLog{}
	e := newEngine(t, engine.EngineConfig{
		Store:      s,
		Collectors: collectors,
		Runner:     localRunner(t, log),
		Now:        func() time.Time { return now },
	})
	must(t, e.LoadUnit(ctx, unitA, path, plan))
	must(t, e.IngestEvent(ctx, unitA, statusEvent(t, "arm-timeout", resource, "queued", 1, now)))
	timerID := persistedID(unitA, timerAddr, resource)
	collectorID := engine.UnitCollectorID(unitA, signalAddr)
	assertTimeoutReminder(t, s, timerID, now.Add(after), 1)

	now = now.Add(10 * time.Minute)
	must(t, e.SleepUnit(ctx, unitA, "operator sleep"))
	requireUnit(t, s, unitA, store.UnitStatusDormant)
	if len(collectors.active) != 0 {
		t.Fatalf("sleep left active collectors: %v", collectors.active)
	}
	assertNoReminder(t, s, now.Add(2*time.Hour), "timeout", timerID, actors.TimeoutDueReminder)
	var frozen engine.FrozenTimeoutRecord
	sm := stateManager(t, s, "timeout_frozen", timerID)
	must(t, sm.Get(ctx, "nerv:timeout:frozen", &frozen))
	if frozen.TickGen != 1 || frozen.RemainingNS != int64(20*time.Minute) || !frozen.FrozenAt.Equal(now) {
		t.Fatalf("frozen timeout = %+v, want generation=1 remaining=20m frozen_at=%s", frozen, now)
	}

	now = now.Add(time.Hour)
	must(t, e.TickNow(ctx))
	requireEffects(t, log, resource, "fixture_alert", 0)

	must(t, e.WakeUnit(ctx, unitA, "operator wake"))
	requireUnit(t, s, unitA, store.UnitStatusActive)
	if !collectors.active[collectorID] {
		t.Fatalf("wake did not restart collector %q: active=%v", collectorID, collectors.active)
	}
	assertTimeoutReminder(t, s, timerID, now.Add(20*time.Minute), 1)

	must(t, e.SleepUnit(ctx, unitA, "sleep again"))
	now = now.Add(5 * time.Minute)
	must(t, e.WakeUnit(ctx, unitA, "wake again"))
	deadline := now.Add(20 * time.Minute)
	assertTimeoutReminder(t, s, timerID, deadline, 1)
	now = deadline.Add(-time.Minute)
	must(t, e.TickNow(ctx))
	requireEffects(t, log, resource, "fixture_alert", 0)
	now = deadline
	must(t, e.TickNow(ctx))
	requireEffects(t, log, resource, "fixture_alert", 1)
	state := readState[timeoutdomain.TimeoutState](t, s, "timeout", timerID, "nerv:timeout:domain")
	if state.Phase != timeoutdomain.PhaseExpired || state.FireCount != 1 {
		t.Fatalf("timeout after precise wake = %+v, want expired once", state)
	}
}

func testDormantColdRestartResolveAndWakeRollback(t *testing.T) {
	ctx := t.Context()
	s, reopen := openStore(t, "SQLiteStore")
	plan, path := compilePlan(t, fmt.Sprintf(engineRules, ""))
	now := epoch()
	firstCollectors := &collectorLog{}
	firstEffects := &effectsLog{}
	first := newEngine(t, engine.EngineConfig{
		Store:      s,
		Collectors: firstCollectors,
		Runner:     localRunner(t, firstEffects),
		Now:        func() time.Time { return now },
	})
	must(t, first.LoadUnit(ctx, unitA, path, plan))
	must(t, first.IngestEvent(ctx, unitA, statusEvent(t, "arm-before-sleep", resource, "queued", 1, now)))
	timerID := persistedID(unitA, timerAddr, resource)
	assertTimeoutReminder(t, s, timerID, now.Add(after), 1)
	now = now.Add(10 * time.Minute)
	must(t, first.SleepUnit(ctx, unitA, "cold sleep"))
	requireUnit(t, s, unitA, store.UnitStatusDormant)
	must(t, first.Stop(ctx))

	s = reopen()
	now = now.Add(time.Hour)
	secondCollectors := &collectorLog{}
	secondEffects := &effectsLog{}
	second := newEngine(t, engine.EngineConfig{
		Store:      s,
		Collectors: secondCollectors,
		Runner:     localRunner(t, secondEffects),
		Now:        func() time.Time { return now },
	})
	must(t, second.LoadUnit(ctx, unitA, path, plan))
	requireUnit(t, s, unitA, store.UnitStatusDormant)
	if len(secondCollectors.started) != 0 || len(secondCollectors.active) != 0 {
		t.Fatalf("dormant cold reload started collectors: started=%v active=%v", secondCollectors.started, secondCollectors.active)
	}
	must(t, second.Recover(ctx))
	must(t, second.TickNow(ctx))
	requireEffects(t, secondEffects, resource, "fixture_alert", 0)
	assertNoReminder(t, s, now.Add(2*time.Hour), "timeout", timerID, actors.TimeoutDueReminder)
	if len(secondCollectors.started) != 0 {
		t.Fatalf("Recover started dormant collectors: %v", secondCollectors.started)
	}

	must(t, second.WakeUnit(ctx, unitA, "cold wake"))
	requireUnit(t, s, unitA, store.UnitStatusActive)
	collectorID := engine.UnitCollectorID(unitA, signalAddr)
	if !secondCollectors.active[collectorID] {
		t.Fatalf("wake after cold restart did not start collector %q: active=%v", collectorID, secondCollectors.active)
	}
	assertTimeoutReminder(t, s, timerID, now.Add(20*time.Minute), 1)

	must(t, second.SleepUnit(ctx, unitA, "resolve dormant"))
	requireUnit(t, s, unitA, store.UnitStatusDormant)
	must(t, second.ResolveUnit(ctx, unitA, "observation complete"))
	resolved := requireUnit(t, s, unitA, store.UnitStatusResolved)
	if resolved.ArchivedAt == nil || resolved.ArchivedAt.IsZero() || resolved.RetireReason != "observation complete" {
		t.Fatalf("resolved record = %+v", resolved)
	}
	if len(secondCollectors.active) != 0 {
		t.Fatalf("resolve left active collectors: %v", secondCollectors.active)
	}
	frozenIDs, err := s.ListActors(ctx, "timeout_frozen")
	must(t, err)
	if len(frozenIDs) != 0 {
		t.Fatalf("resolve left frozen timeouts: %v", frozenIDs)
	}
	assertNoReminder(t, s, now.Add(24*time.Hour), "timeout", timerID, actors.TimeoutDueReminder)
	timeoutState := readState[timeoutdomain.TimeoutState](t, s, "timeout", timerID, "nerv:timeout:domain")
	if timeoutState.Phase != timeoutdomain.PhaseRevoked {
		t.Fatalf("resolve timeout phase = %s, want REVOKED", timeoutState.Phase)
	}
	must(t, second.ResolveUnit(ctx, unitA, "idempotent"))
	if err := second.WakeUnit(ctx, unitA, "revive"); !errors.Is(err, engine.ErrUnitArchived) {
		t.Fatalf("WakeUnit resolved err = %v, want ErrUnitArchived", err)
	}
	if err := second.LoadUnit(ctx, unitA, path, plan); !errors.Is(err, engine.ErrUnitArchived) {
		t.Fatalf("LoadUnit resolved err = %v, want ErrUnitArchived", err)
	}

	testWakeCollectorFailureRollback(t)
}

func testWakeCollectorFailureRollback(t *testing.T) {
	ctx := t.Context()
	s := store.NewMemStore()
	t.Cleanup(func() { must(t, s.Close()) })
	source := fmt.Sprintf(engineRules, "")
	source = strings.Replace(source, statusSignal, statusSignal+"\n"+`signal "fixture_status" "second" {}`, 1)
	plan, path := compilePlan(t, source)
	collectors := &collectorLog{}
	e := newEngine(t, engine.EngineConfig{
		Store:      s,
		Collectors: collectors,
		Runner:     localRunner(t, &effectsLog{}),
		Now:        epoch,
	})
	if err := e.SleepUnit(ctx, "missing-unit", "sleep"); !errors.Is(err, engine.ErrUnitNotFound) {
		t.Fatalf("SleepUnit missing err = %v, want ErrUnitNotFound", err)
	}
	must(t, e.LoadUnit(ctx, unitB, path, plan))
	must(t, e.SleepUnit(ctx, unitB, "sleep"))
	requireUnit(t, s, unitB, store.UnitStatusDormant)

	firstID := engine.UnitCollectorID(unitB, signalAddr)
	secondID := engine.UnitCollectorID(unitB, "signal.fixture_status.second")
	fault := errors.New("collector start failed")
	collectors.failID = secondID
	collectors.fault = fault
	err := e.WakeUnit(ctx, unitB, "wake")
	if !errors.Is(err, fault) {
		t.Fatalf("WakeUnit collector failure = %v, want %v", err, fault)
	}
	requireUnit(t, s, unitB, store.UnitStatusDormant)
	if collectors.active[firstID] || collectors.active[secondID] || len(collectors.active) != 0 {
		t.Fatalf("failed wake left collectors running: %v", collectors.active)
	}

	collectors.failID = ""
	collectors.fault = nil
	must(t, e.WakeUnit(ctx, unitB, "wake after rollback"))
	requireUnit(t, s, unitB, store.UnitStatusActive)
	if !collectors.active[firstID] || !collectors.active[secondID] {
		t.Fatalf("successful wake active collectors = %v, want both", collectors.active)
	}
}

type deleteReminderFaultStore struct {
	store.Store
	actorID  string
	fault    error
	failNext atomic.Bool
}

func (s *deleteReminderFaultStore) DeleteReminder(ctx context.Context, actorType, actorID, name string) error {
	if actorType == "timeout" && actorID == s.actorID && name == actors.TimeoutDueReminder && s.failNext.Swap(false) {
		return s.fault
	}
	return s.Store.DeleteReminder(ctx, actorType, actorID, name)
}

type actorSaveFaultStore struct {
	store.Store
	actorType string
	actorID   string
	fault     error
	failNext  atomic.Bool
}

func (s *actorSaveFaultStore) StateManager(actorType, actorID string) (actorrt.StateManager, error) {
	sm, err := s.Store.StateManager(actorType, actorID)
	if err != nil || actorType != s.actorType || actorID != s.actorID {
		return sm, err
	}
	return &actorSaveFaultStateManager{StateManager: sm, store: s}, nil
}

type actorSaveFaultStateManager struct {
	actorrt.StateManager
	store *actorSaveFaultStore
}

func (m *actorSaveFaultStateManager) Save(ctx context.Context) error {
	if m.store.failNext.Swap(false) {
		return m.store.fault
	}
	return m.StateManager.Save(ctx)
}

type resolvedUpsertFaultStore struct {
	store.Store
	fault    error
	failNext atomic.Bool
}

func (s *resolvedUpsertFaultStore) UpsertUnit(ctx context.Context, rec store.UnitRecord) error {
	if rec.Status == store.UnitStatusResolved && s.failNext.Swap(false) {
		return s.fault
	}
	return s.Store.UpsertUnit(ctx, rec)
}

func testSleepPartialFreezeRollsBack(t *testing.T) {
	ctx := t.Context()
	s := store.NewMemStore()
	t.Cleanup(func() { must(t, s.Close()) })
	plan, path := compilePlan(t, fmt.Sprintf(engineRules, "")+`
timeout "sla2" {
 while = gate.pr_auto_merge.active
 after = "45m"
}
`)
	now := epoch()
	collectors := &collectorLog{}
	log := &effectsLog{}
	firstTimer := persistedID(unitA, timerAddr, resource)
	secondTimer := persistedID(unitA, "timeout.sla2", resource)
	fault := errors.New("fixture: delete reminder failed")
	faultStore := &deleteReminderFaultStore{Store: s, actorID: secondTimer, fault: fault}
	e := newEngine(t, engine.EngineConfig{
		Store:      faultStore,
		Collectors: collectors,
		Runner:     localRunner(t, log),
		Now:        func() time.Time { return now },
	})
	must(t, e.LoadUnit(ctx, unitA, path, plan))
	must(t, e.IngestEvent(ctx, unitA, statusEvent(t, "arm-two-timeouts", resource, "queued", 1, now)))
	assertTimeoutReminder(t, s, firstTimer, now.Add(after), 1)
	assertTimeoutReminder(t, s, secondTimer, now.Add(45*time.Minute), 1)

	now = now.Add(10 * time.Minute)
	faultStore.failNext.Store(true)
	err := e.SleepUnit(ctx, unitA, "partial freeze fault")
	if !errors.Is(err, fault) {
		t.Fatalf("SleepUnit error = %v, want %v", err, fault)
	}
	requireUnit(t, s, unitA, store.UnitStatusActive)
	collectorID := engine.UnitCollectorID(unitA, signalAddr)
	if !collectors.active[collectorID] {
		t.Fatalf("failed sleep did not restart collector %q: active=%v", collectorID, collectors.active)
	}
	assertTimeoutReminder(t, s, firstTimer, now.Add(20*time.Minute), 1)
	assertTimeoutReminder(t, s, secondTimer, now.Add(35*time.Minute), 1)
	frozenIDs, err := s.ListActors(ctx, "timeout_frozen")
	must(t, err)
	if len(frozenIDs) != 0 {
		t.Fatalf("failed sleep left frozen timeouts: %v", frozenIDs)
	}

	now = now.Add(20 * time.Minute)
	must(t, e.TickNow(ctx))
	requireEffects(t, log, resource, "fixture_alert", 1)
	firstState := readState[timeoutdomain.TimeoutState](t, s, "timeout", firstTimer, "nerv:timeout:domain")
	if firstState.Phase != timeoutdomain.PhaseExpired || firstState.FireCount != 1 {
		t.Fatalf("first timeout after rollback = %+v, want expired once", firstState)
	}
}

func testResolveFailureIsRetryable(t *testing.T) {
	t.Run("RevokeSaveFailure", testResolveRevokeFailureIsRetryable)
	t.Run("UpsertFailure", testResolveUpsertFailureIsRetryable)
}

func testResolveRevokeFailureIsRetryable(t *testing.T) {
	ctx := t.Context()
	s := store.NewMemStore()
	t.Cleanup(func() { must(t, s.Close()) })
	plan, path := compilePlan(t, fmt.Sprintf(engineRules, ""))
	now := epoch()
	collectors := &collectorLog{}
	log := &effectsLog{}
	timerID := persistedID(unitA, timerAddr, resource)
	fault := errors.New("fixture: revoke save failed")
	faultStore := &actorSaveFaultStore{Store: s, actorType: "timeout", actorID: timerID, fault: fault}
	e := newEngine(t, engine.EngineConfig{
		Store:      faultStore,
		Collectors: collectors,
		Runner:     localRunner(t, log),
		Now:        func() time.Time { return now },
	})
	seedUnit(t, s, unitA, path, plan)
	must(t, e.LoadUnit(ctx, unitA, path, plan))
	must(t, e.IngestEvent(ctx, unitA, statusEvent(t, "arm-resolve", resource, "queued", 1, now)))
	reflexID := seedReflex(t, s, unitA, plan, reflexCut{
		name: "resolve", addr: mergeAddr, mode: spi.IdempotencyIdempotent, want: reflexdomain.PhaseDispatched,
	}, localRunner(t, log))
	assertTimeoutReminder(t, s, timerID, now.Add(after), 1)

	must(t, e.SleepUnit(ctx, unitA, "freeze before resolve"))
	requireUnit(t, s, unitA, store.UnitStatusDormant)
	frozenIDs, err := s.ListActors(ctx, "timeout_frozen")
	must(t, err)
	if len(frozenIDs) != 1 || frozenIDs[0] != timerID {
		t.Fatalf("sleep frozen actors = %v, want [%s]", frozenIDs, timerID)
	}

	faultStore.failNext.Store(true)
	err = e.ResolveUnit(ctx, unitA, "resolve with revoke fault")
	if !errors.Is(err, fault) {
		t.Fatalf("ResolveUnit error = %v, want %v", err, fault)
	}
	requireUnit(t, s, unitA, store.UnitStatusDormant)
	frozenIDs, err = s.ListActors(ctx, "timeout_frozen")
	must(t, err)
	if len(frozenIDs) != 1 {
		t.Fatalf("failed resolve cleared frozen timeouts: %v", frozenIDs)
	}

	must(t, e.ResolveUnit(ctx, unitA, "resolved after retry"))
	resolved := requireUnit(t, s, unitA, store.UnitStatusResolved)
	if resolved.RetireReason != "resolved after retry" || resolved.ArchivedAt == nil || resolved.ArchivedAt.IsZero() {
		t.Fatalf("resolved record = %+v", resolved)
	}
	timeoutState := readState[timeoutdomain.TimeoutState](t, s, "timeout", timerID, "nerv:timeout:domain")
	if timeoutState.Phase != timeoutdomain.PhaseRevoked {
		t.Fatalf("timeout phase = %s, want REVOKED", timeoutState.Phase)
	}
	reflexState := readState[reflexgen.PersistedReflexDomain](t, s, "reflex", reflexID, reflexgen.KeyReflexDomainState)
	if !reflexState.State.Revoked {
		t.Fatalf("reflex state after resolve = %+v, want revoke", reflexState.State)
	}
	frozenIDs, err = s.ListActors(ctx, "timeout_frozen")
	must(t, err)
	if len(frozenIDs) != 0 {
		t.Fatalf("resolve left frozen timeouts: %v", frozenIDs)
	}
	assertNoReminder(t, s, now.Add(24*time.Hour), "timeout", timerID, actors.TimeoutDueReminder)
	if len(collectors.active) != 0 {
		t.Fatalf("resolve left active collectors: %v", collectors.active)
	}
	if err := e.WakeUnit(ctx, unitA, "revive"); !errors.Is(err, engine.ErrUnitArchived) {
		t.Fatalf("WakeUnit resolved err = %v, want ErrUnitArchived", err)
	}
}

func testResolveUpsertFailureIsRetryable(t *testing.T) {
	ctx := t.Context()
	s := store.NewMemStore()
	t.Cleanup(func() { must(t, s.Close()) })
	plan, path := compilePlan(t, fmt.Sprintf(engineRules, ""))
	now := epoch()
	collectors := &collectorLog{}
	log := &effectsLog{}
	timerID := persistedID(unitA, timerAddr, resource)
	fault := errors.New("fixture: resolved upsert failed")
	faultStore := &resolvedUpsertFaultStore{Store: s, fault: fault}
	e := newEngine(t, engine.EngineConfig{
		Store:      faultStore,
		Collectors: collectors,
		Runner:     localRunner(t, log),
		Now:        func() time.Time { return now },
	})
	seedUnit(t, s, unitA, path, plan)
	must(t, e.LoadUnit(ctx, unitA, path, plan))
	must(t, e.IngestEvent(ctx, unitA, statusEvent(t, "arm-resolve", resource, "queued", 1, now)))
	reflexID := seedReflex(t, s, unitA, plan, reflexCut{
		name: "resolve", addr: mergeAddr, mode: spi.IdempotencyIdempotent, want: reflexdomain.PhaseDispatched,
	}, localRunner(t, log))
	collectorID := engine.UnitCollectorID(unitA, signalAddr)
	if !collectors.active[collectorID] {
		t.Fatalf("setup collector not active: %v", collectors.active)
	}

	faultStore.failNext.Store(true)
	err := e.ResolveUnit(ctx, unitA, "resolve with upsert fault")
	if !errors.Is(err, fault) {
		t.Fatalf("ResolveUnit error = %v, want %v", err, fault)
	}
	requireUnit(t, s, unitA, store.UnitStatusActive)
	if !collectors.active[collectorID] {
		t.Fatalf("failed resolve stranded unit without collector %q: active=%v", collectorID, collectors.active)
	}

	must(t, e.ResolveUnit(ctx, unitA, "resolved after retry"))
	requireUnit(t, s, unitA, store.UnitStatusResolved)
	timeoutState := readState[timeoutdomain.TimeoutState](t, s, "timeout", timerID, "nerv:timeout:domain")
	if timeoutState.Phase != timeoutdomain.PhaseRevoked {
		t.Fatalf("timeout phase = %s, want REVOKED", timeoutState.Phase)
	}
	reflexState := readState[reflexgen.PersistedReflexDomain](t, s, "reflex", reflexID, reflexgen.KeyReflexDomainState)
	if !reflexState.State.Revoked {
		t.Fatalf("reflex state after resolve = %+v, want revoke", reflexState.State)
	}
	frozenIDs, err := s.ListActors(ctx, "timeout_frozen")
	must(t, err)
	if len(frozenIDs) != 0 {
		t.Fatalf("resolve left frozen timeouts: %v", frozenIDs)
	}
	if len(collectors.active) != 0 {
		t.Fatalf("resolve left active collectors: %v", collectors.active)
	}
	if err := e.WakeUnit(ctx, unitA, "revive"); !errors.Is(err, engine.ErrUnitArchived) {
		t.Fatalf("WakeUnit resolved err = %v, want ErrUnitArchived", err)
	}
}
