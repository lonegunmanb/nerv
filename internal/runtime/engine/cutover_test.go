package engine_test

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lonegunmanb/nerv/contracts/actors"
	gatedomain "github.com/lonegunmanb/nerv/internal/actor/gate/domain"
	gategen "github.com/lonegunmanb/nerv/internal/actor/gen/gate"
	reflexgen "github.com/lonegunmanb/nerv/internal/actor/gen/reflex"
	timeoutgen "github.com/lonegunmanb/nerv/internal/actor/gen/timeout"
	reflexdomain "github.com/lonegunmanb/nerv/internal/actor/reflex/domain"
	timeoutdomain "github.com/lonegunmanb/nerv/internal/actor/timeout/domain"
	"github.com/lonegunmanb/nerv/internal/actorrt"
	"github.com/lonegunmanb/nerv/internal/lang"
	"github.com/lonegunmanb/nerv/internal/policy"
	"github.com/lonegunmanb/nerv/internal/protocol"
	"github.com/lonegunmanb/nerv/internal/relay"
	"github.com/lonegunmanb/nerv/internal/runtime/engine"
	"github.com/lonegunmanb/nerv/internal/runtime/judgepool"
	"github.com/lonegunmanb/nerv/internal/runtime/local"
	"github.com/lonegunmanb/nerv/internal/spi"
	"github.com/lonegunmanb/nerv/internal/store"
	"github.com/lonegunmanb/nerv/pkg/plugin"
	"github.com/lonegunmanb/nerv/providers/github"
)

const cutoverSignal = `signal "fixture_status" "run" {}`

const cutoverV1Rules = cutoverSignal + `
gate "old_gate" {
  key_by = string
  on "status" {
    from = signal.fixture_status.run
    key = self.event.id
  }
  merge {
    status = latest_by_revision(on.status.rev, on.status.status)
  }
  derived {
    ready = status == "ready"
    active = status != null && status != "closed"
  }
}
timeout "wait_30m" {
  while = gate.old_gate.active
  after = "30m"
}
timeout "keep_timeout" {
  while = gate.old_gate.active
  after = "30m"
}
reflex "fixture_merge" "merge" {
  on = rising(gate.old_gate.ready)
  subject = self.key
  require {
    condition = gate.old_gate.ready
    unchanged = [gate.old_gate.status]
  }
}
reflex "fixture_alert" "notice" {
  on = timeout.keep_timeout.expired
  subject = self.key
}
`

const cutoverV2Rules = cutoverSignal + `
gate "new_gate" {
  key_by = string
  on "status" {
    from = signal.fixture_status.run
    key = self.event.id
  }
  merge {
    status = latest_by_revision(on.status.rev, on.status.status)
  }
  derived {
    ready = status == "ready" && status != "closed"
    active = status != null && status != "closed"
  }
}
timeout "keep_timeout" {
  while = gate.new_gate.active
  after = "15m"
}
reflex "fixture_merge" "merge" {
  on = rising(gate.new_gate.ready)
  subject = self.key
  require {
    condition = gate.new_gate.ready
    unchanged = [gate.new_gate.status]
  }
}
reflex "fixture_alert" "notice" {
  on = timeout.keep_timeout.expired
  subject = self.key
}
`

const cutoverCooldownV1Rules = cutoverSignal + `
gate "pr_auto_merge" {
  key_by = string
  on "status" {
    from = signal.fixture_status.run
    key = self.event.id
  }
  merge {
    status = latest_by_revision(on.status.rev, on.status.status)
  }
  derived {
    ready = status == "ready"
    active = status != null && status != "closed"
  }
}
reflex "fixture_merge" "merge" {
  on = rising(gate.pr_auto_merge.ready)
  subject = self.key
  cooldown = "5m"
  require {
    condition = gate.pr_auto_merge.ready
    unchanged = [gate.pr_auto_merge.status]
  }
}
`

const cutoverCooldownV2Rules = cutoverSignal + `
gate "pr_auto_merge" {
  key_by = string
  on "status" {
    from = signal.fixture_status.run
    key = self.event.id
  }
  merge {
    status = latest_by_revision(on.status.rev, on.status.status)
  }
  derived {
    ready = status == "ready"
    active = status != null
  }
}
reflex "fixture_merge" "merge" {
  on = rising(gate.pr_auto_merge.ready)
  subject = self.key
  cooldown = "5m"
  require {
    condition = gate.pr_auto_merge.ready
    unchanged = [gate.pr_auto_merge.status]
  }
}
`

func TestCutoverHotUpdate_Adversarial(t *testing.T) {
	// Probe 1: renamed gate + deleted/retained timeouts leave zero orphan state,
	// produce zero ghost timeout alerts, and re-arm the same-name timeout from idle.
	// Probe 2: an in-flight DISPATCHED reflex absorbs its receipt after cutover,
	// preserved cooldown windows keep suppressing jitter, and stale judge results
	// are discarded via StaleCheck.
	// Probe 3: nil/invalid plans and collector start failures leave the old unit
	// untouched, and archived/unknown units fail closed.
	t.Parallel()
	t.Run("Probe1_GateTimeoutCleanup", func(t *testing.T) {
		t.Parallel()
		for _, driver := range []string{"MemStore", "SQLiteStore"} {
			t.Run(driver, func(t *testing.T) {
				t.Parallel()
				testCutoverProbe1(t, driver)
			})
		}
	})
	t.Run("Probe2_InFlightReflexCooldownStaleJudge", func(t *testing.T) {
		t.Parallel()
		for _, driver := range []string{"MemStore", "SQLiteStore"} {
			t.Run(driver, func(t *testing.T) {
				t.Parallel()
				testCutoverProbe2(t, driver)
			})
		}
	})
	t.Run("Probe3_RollbackAndFailClosed", func(t *testing.T) {
		t.Parallel()
		for _, driver := range []string{"MemStore", "SQLiteStore"} {
			t.Run(driver, func(t *testing.T) {
				t.Parallel()
				testCutoverProbe3(t, driver)
			})
		}
	})
	t.Run("QC002_SnapshotReseed", testQC002SnapshotReseed)
	t.Run("QC003_EventAndJudgeFence", testQC003EventAndJudgeFence)
	t.Run("QC005_RetryExecuteFence", testQC005RetryExecuteFence)
	t.Run("QC006_OutboxGeneration", testQC006OutboxGeneration)
	t.Run("QC007_TimeoutOperationIdentity", testQC007TimeoutOperationIdentity)
	t.Run("QC008_CooldownWindow", testQC008CooldownWindow)
	t.Run("QC010_RetireRace", testQC010RetireRace)
	t.Run("QC013_DueReminderIdentity", testQC013DueReminderIdentity)
	t.Run("QC020_RedeliveredEvent", testQC020RedeliveredEvent)
}

func testCutoverProbe1(t *testing.T, driver string) {
	t.Helper()
	s, _ := openStore(t, driver)
	planV1, pathV1 := compilePlan(t, cutoverV1Rules)
	planV2, pathV2 := compilePlan(t, cutoverV2Rules)
	if planV1.PlanRevision == planV2.PlanRevision {
		t.Fatal("cutover fixtures must have distinct plan revisions")
	}
	start := epoch()
	now := start
	host := &collectorLog{}
	log := &effectsLog{}
	e := newEngine(t, engine.EngineConfig{
		Store: s, Collectors: host, Runner: localRunner(t, log), Now: func() time.Time { return now },
	})
	original := seedUnit(t, s, unitA, pathV1, planV1)
	original.DirPath = "/ops/ci"
	original.Visibility = store.VisibilityInternal
	must(t, s.UpsertUnit(t.Context(), original))
	must(t, e.LoadUnit(t.Context(), unitA, pathV1, planV1))

	must(t, e.IngestEvent(t.Context(), unitA, statusEvent(t, "wait-42", resource, "waiting", 1, now)))
	oldGateID := persistedID(unitA, "gate.old_gate", resource)
	_ = readState[gatedomain.GateState](t, s, "gate", oldGateID, gategen.KeyGateDomainState)
	for _, addr := range []string{"timeout.wait_30m", "timeout.keep_timeout"} {
		id := persistedID(unitA, addr, resource)
		if state := readState[timeoutdomain.TimeoutState](t, s, "timeout", id, timeoutgen.KeyTimeoutDomainState); state.Phase != timeoutdomain.PhaseArmed {
			t.Fatalf("v1 %s phase = %s, want ARMED", addr, state.Phase)
		}
	}

	result, err := e.CutoverUnit(t.Context(), unitA, pathV2, planV2)
	must(t, err)
	if result.UnitID != unitA || result.OldPlanRevision != planV1.PlanRevision || result.NewPlanRevision != planV2.PlanRevision ||
		result.OldAuthzEpoch != original.AuthzEpoch || result.NewAuthzEpoch != original.AuthzEpoch+1 ||
		result.CanceledGates != 1 || result.CanceledTimeouts != 2 {
		t.Fatalf("cutover result = %+v", result)
	}
	updated := requireUnit(t, s, unitA, store.UnitStatusActive)
	if updated.AuthzEpoch != original.AuthzEpoch+1 || updated.PlanRevision != planV2.PlanRevision ||
		updated.SourcePath != pathV2 || updated.DirPath != original.DirPath || updated.Visibility != original.Visibility ||
		!updated.CreatedAt.Equal(original.CreatedAt) {
		t.Fatalf("cutover changed unit identity or metadata: before=%+v after=%+v", original, updated)
	}
	if gateIDs, err := s.ListActors(t.Context(), "gate"); err != nil || len(gateIDs) != 0 {
		t.Fatalf("gate actors survived cutover: ids=%v err=%v", gateIDs, err)
	}
	if timeoutIDs, err := s.ListActors(t.Context(), "timeout"); err != nil || len(timeoutIDs) != 0 {
		t.Fatalf("timeout actors survived cutover: ids=%v err=%v", timeoutIDs, err)
	}

	now = start.Add(40 * time.Minute)
	must(t, e.TickNow(t.Context()))
	requireEffects(t, log, resource, "fixture_alert", 0)
	requireEffects(t, log, resource, "fixture_merge", 0)

	must(t, e.IngestEvent(t.Context(), unitA, statusEvent(t, "ready-42", resource, "ready", 2, now)))
	requireEffects(t, log, resource, "fixture_merge", 1)
	newGateID := cutoverPersistedID(unitA, "gate.new_gate", resource, 1)
	_ = readState[gatedomain.GateState](t, s, "gate", newGateID, gategen.KeyGateDomainState)
	keepID := cutoverPersistedID(unitA, "timeout.keep_timeout", resource, 1)
	keepState := readState[timeoutdomain.TimeoutState](t, s, "timeout", keepID, timeoutgen.KeyTimeoutDomainState)
	if keepState.Phase != timeoutdomain.PhaseArmed || keepState.NextFireAt == nil || !keepState.NextFireAt.Equal(now.Add(15*time.Minute)) {
		t.Fatalf("same-name keep_timeout did not re-arm at 15m: %+v", keepState)
	}
	if _, exists := host.active[engine.CutoverCollectorID(unitA, "signal.fixture_status.run", planV2.PlanRevision)]; !exists {
		t.Fatalf("new signal collector is not active: %v", host.active)
	}

	now = now.Add(16 * time.Minute)
	must(t, e.TickNow(t.Context()))
	requireEffects(t, log, resource, "fixture_alert", 1)
}

type cutoverBlockingRunner struct {
	inner    spi.ActionRunner
	blockKey string
	entered  chan struct{}
	release  chan struct{}
	once     sync.Once
}

func (r *cutoverBlockingRunner) Kind() string { return r.inner.Kind() }

func (r *cutoverBlockingRunner) Execute(ctx context.Context, req spi.ActionRequest) (spi.ActionReceipt, error) {
	if req.Causal.ResourceKey == r.blockKey && req.ActionType == "fixture_merge" {
		r.once.Do(func() {
			close(r.entered)
			select {
			case <-r.release:
			case <-ctx.Done():
			}
		})
	}
	return r.inner.Execute(ctx, req)
}

func (r *cutoverBlockingRunner) Reconcile(ctx context.Context, operationID, remoteRef string) (spi.ActionReceipt, error) {
	return r.inner.Reconcile(ctx, operationID, remoteRef)
}

func testCutoverProbe2(t *testing.T, driver string) {
	t.Helper()
	s, _ := openStore(t, driver)
	planV1, pathV1 := compilePlan(t, cutoverCooldownV1Rules)
	planV2, pathV2 := compilePlan(t, cutoverCooldownV2Rules)
	if planV1.PlanRevision == planV2.PlanRevision {
		t.Fatal("cooldown cutover fixtures must have distinct plan revisions")
	}
	start := epoch()
	now := start
	log := &effectsLog{}
	blocker := &cutoverBlockingRunner{
		inner:    localRunner(t, log),
		blockKey: "org|repo#41",
		entered:  make(chan struct{}),
		release:  make(chan struct{}),
	}
	e := newEngine(t, engine.EngineConfig{
		Store: s, Collectors: &collectorLog{}, Runner: blocker, Now: func() time.Time { return now },
	})
	must(t, e.LoadUnit(t.Context(), unitA, pathV1, planV1))

	key40 := "org|repo#40"
	key41 := "org|repo#41"
	must(t, e.IngestEvent(t.Context(), unitA, statusEvent(t, "rise-40", key40, "ready", 1, now)))
	requireEffects(t, log, key40, "fixture_merge", 1)
	cooldownID := persistedID(unitA, mergeAddr, key40)
	beforeCooldown := readState[cooldownRecord](t, s, "reflex_cooldown", cooldownID, "nerv:reflex:cooldown")

	ingestDone := make(chan error, 1)
	go func() {
		ingestDone <- e.IngestEvent(context.Background(), unitA, statusEvent(t, "rise-41", key41, "ready", 1, now))
	}()
	await(t, t.Context(), blocker.entered, "in-flight reflex Execute to block")

	result, err := e.CutoverUnit(t.Context(), unitA, pathV2, planV2)
	must(t, err)
	if result.RevokedInFlightReflexes != 1 || result.PreservedCooldowns != 1 {
		t.Fatalf("cutover result = %+v, want 1 revoked in-flight reflex and 1 preserved cooldown", result)
	}
	inflight := findReflexStateByKey(t, s, key41)
	if inflight.Phase != reflexdomain.PhaseDispatched || !inflight.Revoked || inflight.MinAuthzEpoch != result.NewAuthzEpoch {
		t.Fatalf("in-flight reflex after revoke = %+v", inflight)
	}
	preserved := readState[cooldownRecord](t, s, "reflex_cooldown", cooldownID, "nerv:reflex:cooldown")
	if !preserved.LastSucceededAt.Equal(beforeCooldown.LastSucceededAt) || preserved.SuppressedCount != 0 {
		t.Fatalf("cooldown changed during cutover: before=%+v after=%+v", beforeCooldown, preserved)
	}

	close(blocker.release)
	if err := await(t, t.Context(), ingestDone, "in-flight reflex receipt"); err != nil {
		t.Fatalf("in-flight ingest: %v", err)
	}
	afterReceipt := findReflexStateByKey(t, s, key41)
	if afterReceipt.Phase != reflexdomain.PhaseSucceeded || !afterReceipt.Revoked {
		t.Fatalf("in-flight receipt was not absorbed: %+v", afterReceipt)
	}
	requireEffects(t, log, key41, "fixture_merge", 1)

	now = start.Add(2 * time.Minute)
	must(t, e.IngestEvent(t.Context(), unitA, statusEvent(t, "jitter-40", key40, "ready", 2, now)))
	requireEffects(t, log, key40, "fixture_merge", 1)
	suppressed := readState[cooldownRecord](t, s, "reflex_cooldown", cooldownID, "nerv:reflex:cooldown")
	if suppressed.SuppressedCount != 1 || !suppressed.LastSucceededAt.Equal(beforeCooldown.LastSucceededAt) {
		t.Fatalf("preserved cooldown did not suppress jitter: %+v", suppressed)
	}
	assertCooldownPhase(t, s, "jitter-40", reflexdomain.PhaseAborted)

	testCutoverStaleJudge(t, driver)
}

func testCutoverStaleJudge(t *testing.T, driver string) {
	t.Helper()
	s, _ := openStore(t, driver)
	planV1, pathV1 := compileJudgePlan(t, judgeChoiceRules)
	planV2, pathV2 := compileJudgePlan(t, strings.Replace(judgeChoiceRules, `criteria = "triage issue"`, `criteria = "triage issue v2"`, 1))
	if planV1.PlanRevision == planV2.PlanRevision {
		t.Fatal("judge cutover fixtures must have distinct plan revisions")
	}
	entered := make(chan struct{})
	release := make(chan struct{})
	var (
		once      sync.Once
		mu        sync.Mutex
		operation string
		blocked   bool
	)
	eval := &fakeJudgeEvaluator{fn: func(_ context.Context, req spi.JudgeRequest) (protocol.JudgeResultEnvelope, error) {
		mu.Lock()
		operation = req.OperationID
		first := !blocked
		blocked = true
		mu.Unlock()
		if first {
			once.Do(func() { close(entered) })
			<-release
		}
		return answeredChoiceEnvelope(req, "bug", map[string]float64{"bug": 0.95, "question": 0.03, "other": 0.02}), nil
	}}
	pool := newJudgePool(t, judgepool.PoolConfig{MaxConcurrency: 1, DefaultTimeout: 5 * time.Second, CacheSize: 0})
	log := &effectsLog{}
	e := newEngine(t, engine.EngineConfig{
		Store: s, Collectors: &collectorLog{}, Runner: localRunner(t, log), Now: epoch,
		JudgePool: pool, JudgeResolver: fixedChoiceResolver(eval, policy.EndpointLocal, "localhost"),
	})
	must(t, e.LoadUnit(t.Context(), unitA, pathV1, planV1))
	must(t, e.IngestEvent(t.Context(), unitA, statusEvent(t, "judge-42", resource, "bug", 1, epoch())))
	await(t, t.Context(), entered, "in-flight judge evaluation to block")

	if _, err := e.CutoverUnit(t.Context(), unitA, pathV2, planV2); err != nil {
		t.Fatalf("judge cutover: %v", err)
	}
	close(release)
	waitCtx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	must(t, e.WaitJudgeIdle(waitCtx))

	mu.Lock()
	opID := operation
	mu.Unlock()
	auditKey := engine.JudgeAuditStateKey(opID)
	judgeSM, err := s.StateManager("judge_result", persistedID(unitA, "judge.typesafe_choice.triage", resource))
	must(t, err)
	var record engine.JudgeTelemetryRecord
	must(t, judgeSM.Get(waitCtx, auditKey, &record))
	if record.Outcome != protocol.JudgeOutcomeStale {
		t.Fatalf("stale judge telemetry outcome = %q, want %q", record.Outcome, protocol.JudgeOutcomeStale)
	}
	requireEffects(t, log, resource, "fixture_merge", 0)
	requireEffects(t, log, resource, "fixture_alert", 0)
}

func findReflexStateByKey(t *testing.T, s store.Store, key string) reflexdomain.ReflexState {
	t.Helper()
	ids, err := s.ListActors(t.Context(), "reflex")
	must(t, err)
	for _, id := range ids {
		state := readState[reflexgen.PersistedReflexDomain](t, s, "reflex", id, reflexgen.KeyReflexDomainState).State
		if state.Causal.ResourceKey == key {
			return state
		}
	}
	t.Fatalf("no reflex actor state found for key %q (ids=%v)", key, ids)
	return reflexdomain.ReflexState{}
}

func testCutoverProbe3(t *testing.T, driver string) {
	t.Helper()
	s, _ := openStore(t, driver)
	planV1, pathV1 := compilePlan(t, cutoverV1Rules)
	planV2, pathV2 := compilePlan(t, cutoverV2Rules)
	start := epoch()
	now := start
	host := &collectorLog{}
	log := &effectsLog{}
	e := newEngine(t, engine.EngineConfig{
		Store: s, Collectors: host, Runner: localRunner(t, log), Now: func() time.Time { return now },
	})
	original := seedUnit(t, s, unitA, pathV1, planV1)
	must(t, e.LoadUnit(t.Context(), unitA, pathV1, planV1))

	if _, err := e.CutoverUnit(t.Context(), unitA, pathV2, nil); err == nil {
		t.Fatal("CutoverUnit accepted a nil plan")
	}
	bad := *planV2
	bad.Gates = slices.Clone(planV2.Gates)
	bad.Gates[0].Derived = maps.Clone(bad.Gates[0].Derived)
	bad.Gates[0].Derived["ready"] = "("
	if _, err := e.CutoverUnit(t.Context(), unitA, pathV2, &bad); err == nil {
		t.Fatal("CutoverUnit accepted an invalid expression plan")
	}
	assertCutoverUntouched(t, s, unitA, original, host, unitA+":signal.fixture_status.run")

	planV2TwoSignals, pathV2TwoSignals := compilePlan(t, cutoverV2Rules+`signal "fixture_status" "second" {}`)
	secondCollector := engine.CutoverCollectorID(unitA, "signal.fixture_status.second", planV2TwoSignals.PlanRevision)
	fault := errors.New("fixture: new collector refuses start")
	host.failID = secondCollector
	host.fault = fault
	if _, err := e.CutoverUnit(t.Context(), unitA, pathV2TwoSignals, planV2TwoSignals); !errors.Is(err, fault) {
		t.Fatalf("collector failure cutover err = %v, want %v", err, fault)
	}
	assertCutoverUntouched(t, s, unitA, original, host, unitA+":signal.fixture_status.run")
	if host.active[secondCollector] {
		t.Fatalf("failed new collector remained active: %v", host.active)
	}
	must(t, e.IngestEvent(t.Context(), unitA, statusEvent(t, "still-v1", resource, "ready", 1, now)))
	requireEffects(t, log, resource, "fixture_merge", 1)

	host.failID = ""
	host.fault = nil
	if _, err := e.CutoverUnit(t.Context(), unitA, pathV2, planV2); err != nil {
		t.Fatalf("retry cutover after collector repair: %v", err)
	}

	archivedPlan, archivedPath := compilePlan(t, cutoverV1Rules)
	seedUnit(t, s, unitB, archivedPath, archivedPlan)
	must(t, s.ArchiveUnit(t.Context(), unitB, "retired", start))
	if _, err := e.CutoverUnit(t.Context(), unitB, archivedPath, archivedPlan); !errors.Is(err, engine.ErrUnitArchived) {
		t.Fatalf("archived cutover err = %v, want ErrUnitArchived", err)
	}
	if _, err := e.CutoverUnit(t.Context(), "missing-unit", archivedPath, archivedPlan); !errors.Is(err, engine.ErrUnitNotFound) {
		t.Fatalf("missing unit cutover err = %v, want ErrUnitNotFound", err)
	}
}

func assertCutoverUntouched(t *testing.T, s store.Store, unitID string, original store.UnitRecord, host *collectorLog, collectorID string) {
	t.Helper()
	got := requireUnit(t, s, unitID, store.UnitStatusActive)
	if got.AuthzEpoch != original.AuthzEpoch || got.PlanRevision != original.PlanRevision || got.SourcePath != original.SourcePath {
		t.Fatalf("failed cutover mutated unit record: before=%+v after=%+v", original, got)
	}
	if !host.active[collectorID] {
		t.Fatalf("old collector %q is not running after rollback: active=%v", collectorID, host.active)
	}
}

func cutoverPersistedID(unit, addr, key string, incarnation uint64) string {
	if incarnation == 0 {
		return persistedID(unit, addr, key)
	}
	return fmt.Sprintf("%d:%s|v%d|%d:%s|%s", len(unit), unit, incarnation, len(addr), addr, key)
}

// --- QC regression coverage for cutover blockers ---

type cutoverSecretResolver struct{}

func (cutoverSecretResolver) Resolve(context.Context, string) (plugin.SecretValue, error) {
	return plugin.NewSecretValue("fixture-token"), nil
}

type configurableCollectorHost struct {
	inner      *local.LocalCollectorHost
	mu         sync.RWMutex
	configs    map[string][]byte
	active     map[string]bool
	beforeSink func(string, spi.EventSink) spi.EventSink
}

func (h *configurableCollectorHost) Kind() string { return h.inner.Kind() }

func (h *configurableCollectorHost) Start(ctx context.Context, spec spi.CollectorSpec, sink spi.EventSink) error {
	if h.beforeSink != nil {
		sink = h.beforeSink(spec.ID, sink)
	}
	h.mu.RLock()
	cfg := h.configs[spec.ID]
	h.mu.RUnlock()
	if len(cfg) > 0 {
		spec.ConfigJSON = append([]byte(nil), cfg...)
	}
	if err := h.inner.Start(ctx, spec, sink); err != nil {
		return err
	}
	h.mu.Lock()
	if h.active == nil {
		h.active = make(map[string]bool)
	}
	h.active[spec.ID] = true
	h.mu.Unlock()
	return nil
}

func (h *configurableCollectorHost) Stop(ctx context.Context, collectorID string) error {
	err := h.inner.Stop(ctx, collectorID)
	if err == nil {
		h.mu.Lock()
		delete(h.active, collectorID)
		h.mu.Unlock()
	}
	return err
}

func (h *configurableCollectorHost) isActive(collectorID string) bool {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return h.active[collectorID]
}

func (h *configurableCollectorHost) setConfig(collectorID string, cfg []byte) {
	h.mu.Lock()
	if h.configs == nil {
		h.configs = make(map[string][]byte)
	}
	h.configs[collectorID] = append([]byte(nil), cfg...)
	h.mu.Unlock()
}

func newTestLocalHost(t *testing.T, s store.Store, now func() time.Time) *configurableCollectorHost {
	t.Helper()
	inner, err := local.NewLocalCollectorHost(local.CollectorHostOptions{
		Cursors: s, DefaultInterval: time.Hour, BaseBackoff: time.Millisecond, MaxBackoff: 10 * time.Millisecond, Now: now,
	})
	must(t, err)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = inner.Close(ctx)
	})
	return &configurableCollectorHost{inner: inner}
}

func waitCutoverCondition(t *testing.T, desc string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(4 * time.Second)
	for {
		if cond() {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", desc)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func compileGitHubPlan(t *testing.T, source string) (*lang.CompiledPlan, string) {
	t.Helper()
	dir := t.TempDir()
	path := filepath.Join(dir, "github.nerv.hcl")
	must(t, os.WriteFile(path, []byte(source), 0o600))
	reg := lang.NewSchemaRegistry()
	providers := plugin.NewRegistry()
	must(t, providers.Register(github.NewProvider()))
	must(t, providers.RegisterSchemas(reg))
	plan, diags, err := lang.CompileDir(t.Context(), dir, reg, lang.ValidateOptions{})
	if err != nil || diags.HasErrors() || plan == nil {
		t.Fatalf("compile github fixture: err=%v diagnostics=%s", err, lang.FormatDiagnostics(diags))
	}
	return plan, path
}

func testSignalName(collectorID string) string {
	_, address, found := strings.Cut(collectorID, ":")
	if !found {
		address = collectorID
	}
	if idx := strings.IndexByte(address, '#'); idx >= 0 {
		address = address[:idx]
	}
	if idx := strings.LastIndex(address, "."); idx >= 0 && idx+1 < len(address) {
		return address[idx+1:]
	}
	return address
}

func testQC002SnapshotReseed(t *testing.T) {
	t.Helper()
	s, _ := openStore(t, "SQLiteStore")
	now := epoch()
	var responses atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("If-None-Match") == `"fixture-etag"` {
			w.WriteHeader(http.StatusNotModified)
			return
		}
		responses.Add(1)
		w.Header().Set("ETag", `"fixture-etag"`)
		w.Header().Set("Content-Type", "application/json")
		_, _ = fmt.Fprint(w, `[{"number":42,"state":"open","updated_at":"2025-01-01T00:00:00Z","merged_at":null,"draft":false,"head":{"sha":"fixture-head","ref":"feature"},"base":{"ref":"main"},"user":{"login":"maintainer"},"labels":[]}]`)
	}))
	defer srv.Close()

	source := func(gate, after string) string {
		return fmt.Sprintf(`signal "github_pr_state" "pr" {
  repo = "org/repo"
  token_ref = secret.github.ref
  base_url = %q
}
gate %q {
  key_by = string
  on "state" {
    from = signal.github_pr_state.pr
    key = self.event.head_sha
  }
  merge {
    status = latest_by_revision(on.state.revision, on.state.state)
  }
  derived {
    active = status == "open"
  }
}
timeout "pr_timeout" {
  while = gate.%s.active
  after = %q
}
`, srv.URL, gate, gate, after)
	}
	planV1, pathV1 := compileGitHubPlan(t, source("waiting", "30m"))
	planV2, pathV2 := compileGitHubPlan(t, source("waiting_v2", "15m"))
	if planV1.PlanRevision == planV2.PlanRevision {
		t.Fatal("github cutover fixtures need distinct plan revisions")
	}

	host := newTestLocalHost(t, s, func() time.Time { return now })
	must(t, host.inner.RegisterPoller("github", github.PullRequestStateSignal, func(spec spi.CollectorSpec) (local.PollFunc, error) {
		pollSpec := spec
		pollSpec.ID = testSignalName(spec.ID)
		poll, err := github.NewProvider().NewPoller(pollSpec, plugin.ProviderDeps{
			Secrets: cutoverSecretResolver{}, HTTPClient: srv.Client(), Now: func() time.Time { return now },
		})
		if err != nil {
			return nil, err
		}
		return func(ctx context.Context, cursor string) (local.PollResult, error) {
			res, err := poll(ctx, cursor)
			return local.PollResult{Events: res.Events, NextCursor: res.NextCursor, RetryAfter: res.RetryAfter}, err
		}, nil
	}))
	cfg := []byte(fmt.Sprintf(`{"repo":"org/repo","token_ref":"secret.github.ref","base_url":%q}`, srv.URL))
	legacyID := engine.UnitCollectorID(unitA, "signal.github_pr_state.pr")
	replacementID := engine.CutoverCollectorID(unitA, "signal.github_pr_state.pr", planV2.PlanRevision)
	host.setConfig(legacyID, cfg)
	host.setConfig(replacementID, cfg)

	log := &effectsLog{}
	e := newEngine(t, engine.EngineConfig{Store: s, Collectors: host, Runner: localRunner(t, log), Now: func() time.Time { return now }})
	must(t, e.LoadUnit(t.Context(), unitA, pathV1, planV1))
	waitCutoverCondition(t, "v1 github snapshot cursor", func() bool {
		cursor, _, err := s.LoadCursor(t.Context(), legacyID)
		return err == nil && cursor != ""
	})
	waitCutoverCondition(t, "v1 gate hydration", func() bool {
		var state gatedomain.GateState
		sm, err := s.StateManager("gate", persistedID(unitA, "gate.waiting", "fixture-head"))
		return err == nil && sm.Get(t.Context(), gategen.KeyGateDomainState, &state) == nil
	})
	if _, err := e.CutoverUnit(t.Context(), unitA, pathV2, planV2); err != nil {
		t.Fatalf("snapshot reseed cutover: %v", err)
	}
	waitCutoverCondition(t, "v2 gate snapshot from unchanged response", func() bool {
		var state gatedomain.GateState
		sm, err := s.StateManager("gate", cutoverPersistedID(unitA, "gate.waiting_v2", "fixture-head", 1))
		return err == nil && sm.Get(t.Context(), gategen.KeyGateDomainState, &state) == nil
	})
	waitCutoverCondition(t, "v2 timer armed by replacement poll", func() bool {
		var state timeoutdomain.TimeoutState
		sm, err := s.StateManager("timeout", cutoverPersistedID(unitA, "timeout.pr_timeout", "fixture-head", 1))
		return err == nil && sm.Get(t.Context(), timeoutgen.KeyTimeoutDomainState, &state) == nil &&
			state.Phase == timeoutdomain.PhaseArmed && state.NextFireAt != nil && state.NextFireAt.Equal(now.Add(15*time.Minute))
	})
	if responses.Load() < 2 {
		t.Fatalf("expected fresh v2 snapshot request to receive 200, got %d responses", responses.Load())
	}
	requireEffects(t, log, "fixture-head", "fixture_merge", 0)
}

func testQC003EventAndJudgeFence(t *testing.T) {
	t.Helper()
	t.Run("candidate_event_discarded_on_second_factory_failure", func(t *testing.T) {
		s, _ := openStore(t, "MemStore")
		now := epoch()
		planV1, pathV1 := compilePlan(t, cutoverV1Rules)
		planV2, pathV2 := compilePlan(t, cutoverV2Rules+`signal "fixture_status" "second" {}`)
		firstID := engine.CutoverCollectorID(unitA, "signal.fixture_status.run", planV2.PlanRevision)
		secondID := engine.CutoverCollectorID(unitA, "signal.fixture_status.second", planV2.PlanRevision)
		host := newTestLocalHost(t, s, func() time.Time { return now })
		done := make(chan struct{})
		sinkEntered := make(chan struct{})
		var once, enteredOnce sync.Once
		host.beforeSink = func(id string, sink spi.EventSink) spi.EventSink {
			if id != firstID {
				return sink
			}
			return func(ctx context.Context, ev protocol.EventEnvelope) error {
				enteredOnce.Do(func() { close(sinkEntered) })
				err := sink(ctx, ev)
				once.Do(func() { close(done) })
				return err
			}
		}
		must(t, host.inner.RegisterPoller("fixture", "fixture_status", func(spec spi.CollectorSpec) (local.PollFunc, error) {
			if spec.ID == secondID {
				select {
				case <-sinkEntered:
				case <-time.After(2 * time.Second):
					return nil, errors.New("fixture: first candidate poll never reached sink")
				}
				return nil, errors.New("fixture: second candidate poller rejected")
			}
			if spec.ID == firstID {
				return func(context.Context, string) (local.PollResult, error) {
					return local.PollResult{
						Events:     []protocol.EventEnvelope{statusEvent(t, "candidate-event", resource, "ready", 1, now)},
						NextCursor: "candidate-cursor",
					}, nil
				}, nil
			}
			return func(context.Context, string) (local.PollResult, error) { return local.PollResult{}, nil }, nil
		}))
		log := &effectsLog{}
		e := newEngine(t, engine.EngineConfig{Store: s, Collectors: host, Runner: localRunner(t, log), Now: func() time.Time { return now }})
		must(t, e.LoadUnit(t.Context(), unitA, pathV1, planV1))
		must(t, e.IngestEvent(t.Context(), unitA, statusEvent(t, "v1-wait", resource, "waiting", 1, now)))
		before := readState[gatedomain.GateState](t, s, "gate", persistedID(unitA, "gate.old_gate", resource), gategen.KeyGateDomainState)

		if _, err := e.CutoverUnit(t.Context(), unitA, pathV2, planV2); err == nil || !strings.Contains(err.Error(), "second candidate poller rejected") {
			t.Fatalf("candidate failure cutover err = %v", err)
		}
		select {
		case <-done:
		case <-time.After(2 * time.Second):
			t.Fatal("candidate event sink did not abort promptly")
		}
		after := readState[gatedomain.GateState](t, s, "gate", persistedID(unitA, "gate.old_gate", resource), gategen.KeyGateDomainState)
		if !reflect.DeepEqual(before, after) {
			t.Fatalf("candidate event mutated v1 gate: before=%+v after=%+v", before, after)
		}
		requireEffects(t, log, resource, "fixture_merge", 0)
		if cursor, _, err := s.LoadCursor(t.Context(), firstID); err != nil || cursor != "" {
			t.Fatalf("rejected candidate committed cursor %q err=%v", cursor, err)
		}
	})

	t.Run("stale_judge_completion_blocked_before_admission", func(t *testing.T) {
		s, _ := openStore(t, "MemStore")
		planV1, pathV1 := compileJudgePlan(t, judgeChoiceRules)
		planV2, pathV2 := compileJudgePlan(t, strings.Replace(judgeChoiceRules, `criteria = "triage issue"`, `criteria = "triage issue v2"`, 1))
		eval := &fakeJudgeEvaluator{fn: func(_ context.Context, req spi.JudgeRequest) (protocol.JudgeResultEnvelope, error) {
			return answeredChoiceEnvelope(req, "bug", map[string]float64{"bug": 0.95, "question": 0.03, "other": 0.02}), nil
		}}
		pool := newJudgePool(t, judgepool.PoolConfig{MaxConcurrency: 1, DefaultTimeout: 5 * time.Second, CacheSize: 0})
		log := &effectsLog{}
		e := newEngine(t, engine.EngineConfig{
			Store: s, Collectors: &collectorLog{}, Runner: localRunner(t, log), Now: epoch,
			JudgePool: pool, JudgeResolver: fixedChoiceResolver(eval, policy.EndpointLocal, "localhost"),
		})
		must(t, e.LoadUnit(t.Context(), unitA, pathV1, planV1))
		entered := make(chan struct{})
		release := make(chan struct{})
		e.SetDrainInternalHookForTest(func(isJudge bool) {
			if !isJudge {
				return
			}
			select {
			case <-entered:
			default:
				close(entered)
			}
			<-release
		})
		ingestDone := make(chan error, 1)
		go func() {
			ingestDone <- e.IngestEvent(context.Background(), unitA, statusEvent(t, "judge-admission", resource, "bug", 1, epoch()))
		}()
		await(t, t.Context(), entered, "judge completion at drain admission")
		if _, err := e.CutoverUnit(t.Context(), unitA, pathV2, planV2); err != nil {
			t.Fatalf("judge fence cutover: %v", err)
		}
		close(release)
		waitCtx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
		defer cancel()
		must(t, e.WaitJudgeIdle(waitCtx))
		if err := await(t, waitCtx, ingestDone, "judge ingest"); err != nil {
			t.Fatalf("judge ingest: %v", err)
		}
		requireEffects(t, log, resource, "fixture_merge", 0)
		requireEffects(t, log, resource, "fixture_alert", 0)
		gateIDs, err := s.ListActors(t.Context(), "gate")
		must(t, err)
		if len(gateIDs) != 0 {
			t.Fatalf("stale judge mutated v2 gate state: %v", gateIDs)
		}
	})
}

func testQC020RedeliveredEvent(t *testing.T) {
	t.Helper()
	s, _ := openStore(t, "MemStore")
	now := epoch()
	v1Rules := cutoverSignal + `
gate "redelivery_gate" {
  key_by = string
  on "status" {
    from = signal.fixture_status.run
    key = self.event.id
  }
  merge {
    status = latest_by_revision(on.status.rev, on.status.status)
  }
  derived {
    ready = status == "ready"
  }
}
reflex "fixture_merge" "merge" {
  on = signal.fixture_status.run
  subject = self.event.id
}
`
	v2Rules := v1Rules + `timeout "unused" {
  while = gate.redelivery_gate.ready
  after = "30m"
}
`
	planV1, pathV1 := compilePlan(t, v1Rules)
	planV2, pathV2 := compilePlan(t, v2Rules)
	if planV1.PlanRevision == planV2.PlanRevision {
		t.Fatal("redelivery fixtures need distinct plan revisions")
	}
	host := newTestLocalHost(t, s, func() time.Time { return now })
	keyE, keyF := "redelivery-E", "redelivery-F"
	must(t, host.inner.RegisterPoller("fixture", "fixture_status", func(spec spi.CollectorSpec) (local.PollFunc, error) {
		if strings.Contains(spec.ID, "#") {
			return func(context.Context, string) (local.PollResult, error) {
				return local.PollResult{
					Events: []protocol.EventEnvelope{
						statusEvent(t, "redeliver-E", keyE, "ready", 1, now),
						statusEvent(t, "redeliver-F", keyF, "ready", 1, now),
					},
					NextCursor: "cursor-after-EF",
				}, nil
			}, nil
		}
		return func(context.Context, string) (local.PollResult, error) { return local.PollResult{}, nil }, nil
	}))
	log := &effectsLog{}
	e := newEngine(t, engine.EngineConfig{Store: s, Collectors: host, Runner: localRunner(t, log), Now: func() time.Time { return now }})
	must(t, e.LoadUnit(t.Context(), unitA, pathV1, planV1))
	must(t, e.IngestEvent(t.Context(), unitA, statusEvent(t, "redeliver-E", keyE, "ready", 1, now)))
	requireEffects(t, log, keyE, "fixture_merge", 1)
	v1Receipt := findReflexStateByKey(t, s, keyE)
	if v1Receipt.Phase != reflexdomain.PhaseSucceeded || v1Receipt.OperationID == "" {
		t.Fatalf("v1 receipt before cutover = %+v", v1Receipt)
	}
	if _, err := e.CutoverUnit(t.Context(), unitA, pathV2, planV2); err != nil {
		t.Fatalf("redelivery cutover: %v", err)
	}
	v2CollectorID := engine.CutoverCollectorID(unitA, "signal.fixture_status.run", planV2.PlanRevision)
	waitCutoverCondition(t, "redelivery cursor advancement and F delivery", func() bool {
		cursor, _, err := s.LoadCursor(t.Context(), v2CollectorID)
		if err != nil || cursor != "cursor-after-EF" {
			return false
		}
		writes, _ := log.snapshot()
		foundF := false
		for _, req := range writes {
			if req.Causal.ResourceKey == keyF && req.ActionType == "fixture_merge" {
				foundF = true
			}
		}
		return foundF
	})
	requireEffects(t, log, keyE, "fixture_merge", 1)
	requireEffects(t, log, keyF, "fixture_merge", 1)
	rebuilt := findReflexStateByKey(t, s, keyE)
	if rebuilt.OperationID != v1Receipt.OperationID || rebuilt.Phase != reflexdomain.PhaseSucceeded {
		t.Fatalf("v1 receipt was not preserved across redelivery: before=%+v after=%+v", v1Receipt, rebuilt)
	}
	if state := readState[gatedomain.GateState](t, s, "gate", cutoverPersistedID(unitA, "gate.redelivery_gate", keyE, 1), gategen.KeyGateDomainState); len(state.Slots) == 0 {
		t.Fatalf("redelivered E did not rebuild gate state: %+v", state)
	}
}

func findReflexStateByOperation(t *testing.T, s store.Store, operationID string) reflexdomain.ReflexState {
	t.Helper()
	ids, err := s.ListActors(t.Context(), "reflex")
	must(t, err)
	for _, id := range ids {
		state := readState[reflexgen.PersistedReflexDomain](t, s, "reflex", id, reflexgen.KeyReflexDomainState).State
		if state.OperationID == operationID {
			return state
		}
	}
	t.Fatalf("no reflex actor state found for operation %q (ids=%v)", operationID, ids)
	return reflexdomain.ReflexState{}
}

type cutoverBlockingUpsertStore struct {
	store.Store
	revision string
	entered  chan struct{}
	release  chan struct{}
	once     sync.Once
}

func (s *cutoverBlockingUpsertStore) UpsertUnit(ctx context.Context, rec store.UnitRecord) error {
	if err := s.Store.UpsertUnit(ctx, rec); err != nil {
		return err
	}
	if rec.PlanRevision == s.revision && rec.AuthzEpoch > 1 {
		s.once.Do(func() {
			close(s.entered)
			<-s.release
		})
	}
	return nil
}

func testQC005RetryExecuteFence(t *testing.T) {
	t.Helper()
	t.Run("queued_retry_cannot_execute_after_epoch_write", func(t *testing.T) {
		base, _ := openStore(t, "MemStore")
		now := epoch()
		v1 := cutoverSignal + `
reflex "fixture_merge" "merge" {
  on = signal.fixture_status.run
  subject = self.event.id
}
`
		v2 := strings.Replace(v1, `subject = self.event.id`, `subject = self.event.id
  cooldown = "1m"`, 1)
		planV1, pathV1 := compilePlan(t, v1)
		planV2, pathV2 := compilePlan(t, v2)
		op := fmt.Sprintf("reflex:%s:reflex.fixture_merge.merge:%s:signal:%s", planV1.PlanRevision, resource, "retry-event")
		log := &effectsLog{loseWrites: map[string]bool{op: true}}
		blocking := &cutoverBlockingUpsertStore{
			Store: base, revision: planV2.PlanRevision, entered: make(chan struct{}), release: make(chan struct{}),
		}
		e := newEngine(t, engine.EngineConfig{Store: blocking, Collectors: &collectorLog{}, Runner: localRunner(t, log), Now: func() time.Time { return now }})
		must(t, e.LoadUnit(t.Context(), unitA, pathV1, planV1))
		_ = e.IngestEvent(t.Context(), unitA, statusEvent(t, "retry-event", resource, "waiting", 1, now))
		requireEffects(t, log, resource, "fixture_merge", 1)
		var retryActorID string
		ids, err := base.ListActors(t.Context(), "reflex")
		must(t, err)
		for _, id := range ids {
			state := readState[reflexgen.PersistedReflexDomain](t, base, "reflex", id, reflexgen.KeyReflexDomainState).State
			if state.Causal.EventID == "retry-event" {
				retryActorID = id
				break
			}
		}
		if retryActorID == "" {
			t.Fatalf("retry reflex actor was not persisted: %v", ids)
		}
		onlyReminder(t, base, now.Add(2*time.Second), "reflex", retryActorID, actors.ReflexRetryReminder)

		cutDone := make(chan error, 1)
		go func() { _, cutErr := e.CutoverUnit(context.Background(), unitA, pathV2, planV2); cutDone <- cutErr }()
		await(t, t.Context(), blocking.entered, "cutover epoch upsert to pause")
		now = now.Add(2 * time.Second)
		must(t, e.TickNow(t.Context()))
		requireEffects(t, log, resource, "fixture_merge", 1)
		close(blocking.release)
		if err := await(t, t.Context(), cutDone, "cutover completion"); err != nil {
			t.Fatalf("cutover after retry fence: %v", err)
		}
		requireEffects(t, log, resource, "fixture_merge", 1)
	})

	t.Run("already_started_execute_settles_v1_actor", func(t *testing.T) {
		s, _ := openStore(t, "MemStore")
		now := epoch()
		v1 := cutoverSignal + `
reflex "fixture_merge" "merge" {
  on = signal.fixture_status.run
  subject = self.event.id
}
`
		v2 := strings.Replace(v1, `subject = self.event.id`, `subject = self.event.id
  cooldown = "1m"`, 1)
		planV1, pathV1 := compilePlan(t, v1)
		planV2, pathV2 := compilePlan(t, v2)
		log := &effectsLog{}
		blocker := &cutoverBlockingRunner{
			inner: localRunner(t, log), blockKey: resource, entered: make(chan struct{}), release: make(chan struct{}),
		}
		e := newEngine(t, engine.EngineConfig{Store: s, Collectors: &collectorLog{}, Runner: blocker, Now: func() time.Time { return now }})
		must(t, e.LoadUnit(t.Context(), unitA, pathV1, planV1))
		done := make(chan error, 1)
		go func() {
			done <- e.IngestEvent(context.Background(), unitA, statusEvent(t, "started-exec", resource, "waiting", 1, now))
		}()
		await(t, t.Context(), blocker.entered, "already-started v1 Execute")
		if _, err := e.CutoverUnit(t.Context(), unitA, pathV2, planV2); err != nil {
			t.Fatalf("cutover with started execute: %v", err)
		}
		close(blocker.release)
		if err := await(t, t.Context(), done, "started execute completion"); err != nil {
			t.Fatalf("started execute ingest: %v", err)
		}
		state := findReflexStateByKey(t, s, resource)
		if state.Phase != reflexdomain.PhaseSucceeded || !state.Revoked {
			t.Fatalf("started v1 execute did not settle revoked actor: %+v", state)
		}
		requireEffects(t, log, resource, "fixture_merge", 1)
	})
}

func testQC006OutboxGeneration(t *testing.T) {
	t.Helper()
	t.Run("queued_v1_timeout_delivery_dropped", func(t *testing.T) {
		s, _ := openStore(t, "MemStore")
		start := epoch()
		now := start
		planV1, pathV1 := compilePlan(t, cutoverV1Rules)
		planV2, pathV2 := compilePlan(t, cutoverV2Rules)
		log := &effectsLog{}
		e := newEngine(t, engine.EngineConfig{Store: s, Collectors: &collectorLog{}, Runner: localRunner(t, log), Now: func() time.Time { return now }})
		entered := make(chan struct{})
		release := make(chan struct{})
		var once sync.Once
		e.SetOutboxPublishHookForTest(func(_ context.Context, env protocol.OutboxEnvelope) error {
			if env.SourceActorType == "timeout" {
				once.Do(func() {
					close(entered)
					<-release
				})
			}
			return nil
		})
		must(t, e.LoadUnit(t.Context(), unitA, pathV1, planV1))
		must(t, e.IngestEvent(t.Context(), unitA, statusEvent(t, "v1-wait", resource, "waiting", 1, now)))
		now = start.Add(30 * time.Minute)
		tickDone := make(chan error, 1)
		go func() { tickDone <- e.TickNow(context.Background()) }()
		await(t, t.Context(), entered, "v1 timeout outbox before relay delivery")
		if _, err := e.CutoverUnit(t.Context(), unitA, pathV2, planV2); err != nil {
			t.Fatalf("cutover while v1 expiry queued: %v", err)
		}
		must(t, e.IngestEvent(t.Context(), unitA, statusEvent(t, "v2-wait", resource, "waiting", 1, now)))
		close(release)
		if err := await(t, t.Context(), tickDone, "v1 tick completion"); err != nil {
			t.Fatalf("v1 tick: %v", err)
		}
		time.Sleep(50 * time.Millisecond)
		requireEffects(t, log, resource, "fixture_alert", 0)
	})

	t.Run("old_ack_cannot_pop_recreated_actor_head", func(t *testing.T) {
		s, _ := openStore(t, "MemStore")
		start := epoch()
		now := start
		planV1, pathV1 := compilePlan(t, cutoverV1Rules)
		planV2, pathV2 := compilePlan(t, cutoverV2Rules)
		log := &effectsLog{}
		e := newEngine(t, engine.EngineConfig{Store: s, Collectors: &collectorLog{}, Runner: localRunner(t, log), Now: func() time.Time { return now }})
		oldAckEntered := make(chan struct{})
		releaseOldAck := make(chan struct{})
		v2PublishEntered := make(chan struct{})
		releaseV2Publish := make(chan struct{})
		var oldAckOnce, v2PublishOnce sync.Once
		var v2Publishing atomic.Bool
		e.SetAckOutboxHookForTest(func(_ context.Context, actorType, actorID string, _ relay.AckOutboxRequest) error {
			if actorType == "gate" && !strings.Contains(actorID, "|v1|") {
				oldAckOnce.Do(func() {
					close(oldAckEntered)
					<-releaseOldAck
				})
			}
			return nil
		})
		e.SetOutboxPublishHookForTest(func(_ context.Context, env protocol.OutboxEnvelope) error {
			if env.SourceActorType == "gate" && v2Publishing.Load() {
				v2PublishOnce.Do(func() {
					close(v2PublishEntered)
					<-releaseV2Publish
				})
			}
			return nil
		})
		must(t, e.LoadUnit(t.Context(), unitA, pathV1, planV1))
		v1IngestDone := make(chan error, 1)
		go func() {
			v1IngestDone <- e.IngestEvent(context.Background(), unitA, statusEvent(t, "v1-ready", resource, "ready", 1, now))
		}()
		await(t, t.Context(), oldAckEntered, "v1 gate ACK to pause")
		waitCutoverCondition(t, "v1 reflex write before delayed ACK release", func() bool {
			writes, _ := log.snapshot()
			count := 0
			for _, req := range writes {
				if req.Causal.ResourceKey == resource && req.ActionType == "fixture_merge" {
					count++
				}
			}
			return count == 1
		})
		if _, err := e.CutoverUnit(t.Context(), unitA, pathV2, planV2); err != nil {
			t.Fatalf("cutover with delayed v1 ACK: %v", err)
		}
		v2Publishing.Store(true)
		v2IngestDone := make(chan error, 1)
		go func() {
			v2IngestDone <- e.IngestEvent(context.Background(), unitA, statusEvent(t, "v2-ready", resource, "ready", 1, now))
		}()
		await(t, t.Context(), v2PublishEntered, "v2 gate head before relay delivery")
		close(releaseOldAck)
		if err := await(t, t.Context(), v1IngestDone, "v1 ingest completion after delayed ACK"); err != nil {
			t.Fatalf("v1 ingest: %v", err)
		}
		time.Sleep(50 * time.Millisecond)
		requireEffects(t, log, resource, "fixture_merge", 1)
		v2GateID := cutoverPersistedID(unitA, "gate.new_gate", resource, 1)
		env := readState[actorrt.PersistedEnvelope[actors.GateControl, struct{}]](t, s, "gate", v2GateID, actorrt.KeyActorEnvelope)
		if len(env.Outbox) == 0 || env.Outbox[0].Seq != 1 {
			t.Fatalf("old ACK consumed v2 gate head: %+v", env.Outbox)
		}
		close(releaseV2Publish)
		if err := await(t, t.Context(), v2IngestDone, "v2 gate delivery"); err != nil {
			t.Fatalf("v2 ingest: %v", err)
		}
		waitCutoverCondition(t, "v2 reflex delivery once", func() bool {
			writes, _ := log.snapshot()
			count := 0
			for _, req := range writes {
				if req.Causal.ResourceKey == resource && req.ActionType == "fixture_merge" {
					count++
				}
			}
			return count == 2
		})
		waitCutoverCondition(t, "v2 gate head acknowledged", func() bool {
			env := readState[actorrt.PersistedEnvelope[actors.GateControl, struct{}]](t, s, "gate", v2GateID, actorrt.KeyActorEnvelope)
			return len(env.Outbox) == 0
		})
		requireEffects(t, log, resource, "fixture_merge", 2)
	})
}

func testQC007TimeoutOperationIdentity(t *testing.T) {
	t.Helper()
	s, _ := openStore(t, "MemStore")
	start := epoch()
	now := start
	planV1, pathV1 := compilePlan(t, cutoverV1Rules)
	planV2, pathV2 := compilePlan(t, cutoverV2Rules)
	log := &effectsLog{}
	e := newEngine(t, engine.EngineConfig{Store: s, Collectors: &collectorLog{}, Runner: localRunner(t, log), Now: func() time.Time { return now }})
	must(t, e.LoadUnit(t.Context(), unitA, pathV1, planV1))
	must(t, e.IngestEvent(t.Context(), unitA, statusEvent(t, "v1-wait", resource, "waiting", 1, now)))
	now = start.Add(30 * time.Minute)
	must(t, e.TickNow(t.Context()))
	waitCutoverCondition(t, "v1 timeout alert write", func() bool {
		writes, _ := log.snapshot()
		return len(writes) == 1
	})
	writes, _ := log.snapshot()
	v1Op := writes[0].Causal.OperationID
	v1Receipt := findReflexStateByOperation(t, s, v1Op)
	if v1Receipt.Phase != reflexdomain.PhaseSucceeded {
		t.Fatalf("v1 receipt = %+v", v1Receipt)
	}

	if _, err := e.CutoverUnit(t.Context(), unitA, pathV2, planV2); err != nil {
		t.Fatalf("timeout identity cutover: %v", err)
	}
	must(t, e.IngestEvent(t.Context(), unitA, statusEvent(t, "v2-wait", resource, "waiting", 1, now)))
	v2DueAt := now.Add(15 * time.Minute)
	v2ActorID := cutoverPersistedID(unitA, "timeout.keep_timeout", resource, 1)
	savedDue := onlyReminder(t, s, v2DueAt, "timeout", v2ActorID, timeoutgen.TimeoutDueReminder)
	now = v2DueAt
	must(t, e.TickNow(t.Context()))
	waitCutoverCondition(t, "v2 timeout alert write", func() bool {
		writes, _ := log.snapshot()
		return len(writes) == 2
	})
	writes, _ = log.snapshot()
	v2Op := writes[1].Causal.OperationID
	if v2Op == v1Op {
		t.Fatalf("v2 timeout reused v1 operation ID %q", v1Op)
	}
	if retained := findReflexStateByOperation(t, s, v1Op); retained.OperationID != v1Receipt.OperationID || retained.Phase != reflexdomain.PhaseSucceeded {
		t.Fatalf("v1 receipt was not retained: before=%+v after=%+v", v1Receipt, retained)
	}
	must(t, s.UpsertReminder(t.Context(), savedDue))
	must(t, e.TickNow(t.Context()))
	time.Sleep(50 * time.Millisecond)
	requireEffects(t, log, resource, "fixture_alert", 2)
}

func testQC008CooldownWindow(t *testing.T) {
	t.Helper()
	for _, omitCooldown := range []bool{false, true} {
		name := "shortened"
		if omitCooldown {
			name = "omitted"
		}
		t.Run(name, func(t *testing.T) {
			s, _ := openStore(t, "MemStore")
			start := epoch()
			now := start
			v1 := cutoverSignal + `
reflex "fixture_merge" "merge" {
  on = signal.fixture_status.run
  subject = self.event.id
  cooldown = "5m"
}
`
			v2 := cutoverSignal + `
reflex "fixture_merge" "merge" {
  on = signal.fixture_status.run
  subject = self.event.id
}
`
			if !omitCooldown {
				v2 = strings.Replace(v2, `subject = self.event.id`, `subject = self.event.id
  cooldown = "1m"`, 1)
			}
			planV1, pathV1 := compilePlan(t, v1)
			planV2, pathV2 := compilePlan(t, v2)
			log := &effectsLog{}
			e := newEngine(t, engine.EngineConfig{Store: s, Collectors: &collectorLog{}, Runner: localRunner(t, log), Now: func() time.Time { return now }})
			must(t, e.LoadUnit(t.Context(), unitA, pathV1, planV1))
			must(t, e.IngestEvent(t.Context(), unitA, statusEvent(t, "cooldown-v1", resource, "ready", 1, now)))
			requireEffects(t, log, resource, "fixture_merge", 1)
			waitCutoverCondition(t, "v1 cooldown deadline persisted", func() bool {
				rec := readState[cutoverCooldownRecord](t, s, "reflex_cooldown", persistedID(unitA, mergeAddr, resource), "nerv:reflex:cooldown")
				return rec.LastSucceededAt.Equal(start) && rec.Deadline.Equal(start.Add(5*time.Minute))
			})
			if _, err := e.CutoverUnit(t.Context(), unitA, pathV2, planV2); err != nil {
				t.Fatalf("cooldown cutover: %v", err)
			}
			now = start.Add(2 * time.Minute)
			must(t, e.IngestEvent(t.Context(), unitA, statusEvent(t, "cooldown-2m", resource, "ready", 2, now)))
			requireEffects(t, log, resource, "fixture_merge", 1)
			now = start.Add(5 * time.Minute)
			must(t, e.IngestEvent(t.Context(), unitA, statusEvent(t, "cooldown-5m", resource, "ready", 3, now)))
			requireEffects(t, log, resource, "fixture_merge", 2)
		})
	}
}

func testQC010RetireRace(t *testing.T) {
	t.Helper()
	s, _ := openStore(t, "MemStore")
	now := epoch()
	v1 := `nerv {
  retire "closed" {
    on = signal.fixture_status.run
    when = self.event.status == "closed"
  }
}
` + cutoverSignal + `
gate "old_gate" {
  key_by = string
  on "status" {
    from = signal.fixture_status.run
    key = self.event.id
  }
  merge {
    status = latest_by_revision(on.status.rev, on.status.status)
  }
  derived {
    ready = status == "ready"
  }
}
reflex "fixture_merge" "merge" {
  on = rising(gate.old_gate.ready)
  subject = self.key
}
`
	v2 := strings.ReplaceAll(v1, "old_gate", "new_gate")
	planV1, pathV1 := compilePlan(t, v1)
	planV2, pathV2 := compilePlan(t, v2)
	host := newTestLocalHost(t, s, func() time.Time { return now })
	constructed := make(chan struct{})
	releaseConstruction := make(chan struct{})
	replacementID := engine.CutoverCollectorID(unitA, "signal.fixture_status.run", planV2.PlanRevision)
	must(t, host.inner.RegisterPoller("fixture", "fixture_status", func(spec spi.CollectorSpec) (local.PollFunc, error) {
		if spec.ID == replacementID {
			close(constructed)
			<-releaseConstruction
		}
		return func(context.Context, string) (local.PollResult, error) { return local.PollResult{}, nil }, nil
	}))
	archiveEntered := make(chan struct{})
	releaseArchive := make(chan struct{})
	e := newEngine(t, engine.EngineConfig{
		Store: s, Collectors: host, Runner: localRunner(t, &effectsLog{}), Now: func() time.Time { return now },
		OnUnitRetired: func(context.Context, string, string) error {
			close(archiveEntered)
			<-releaseArchive
			return nil
		},
	})
	must(t, e.LoadUnit(t.Context(), unitA, pathV1, planV1))
	cutDone := make(chan error, 1)
	go func() { _, err := e.CutoverUnit(context.Background(), unitA, pathV2, planV2); cutDone <- err }()
	await(t, t.Context(), constructed, "replacement collector construction")
	retireDone := make(chan error, 1)
	go func() {
		retireDone <- e.IngestEvent(context.Background(), unitA, statusEvent(t, "retire-now", resource, "closed", 1, now))
	}()
	await(t, t.Context(), archiveEntered, "native ArchiveUnit commit")
	close(releaseConstruction)
	if err := await(t, t.Context(), cutDone, "cutover after native retire"); !errors.Is(err, engine.ErrUnitArchived) {
		t.Fatalf("cutover after retire err = %v, want ErrUnitArchived", err)
	}
	close(releaseArchive)
	if err := await(t, t.Context(), retireDone, "retire callback completion"); err != nil {
		t.Fatalf("retire ingest: %v", err)
	}
	requireUnit(t, s, unitA, store.UnitStatusArchived)
	if host.isActive(replacementID) {
		t.Fatalf("archived unit left replacement collector active: %s", replacementID)
	}
	if _, err := e.CutoverUnit(t.Context(), unitA, pathV2, planV2); !errors.Is(err, engine.ErrUnitArchived) {
		t.Fatalf("archived unit accepted cutover retry: %v", err)
	}
}

type cutoverCooldownRecord struct {
	LastSucceededAt time.Time
	Deadline        time.Time
	CooldownNS      int64
	SuppressedCount uint64
	UpdatedAt       time.Time
}

type blockingDueStore struct {
	store.Store
	block    atomic.Bool
	rowsRead chan []store.ReminderRecord
	release  chan struct{}
}

func (s *blockingDueStore) ListDueReminders(ctx context.Context, at time.Time) ([]store.ReminderRecord, error) {
	rows, err := s.Store.ListDueReminders(ctx, at)
	if err == nil && s.block.CompareAndSwap(true, false) {
		s.rowsRead <- rows
		<-s.release
	}
	return rows, err
}

func testQC013DueReminderIdentity(t *testing.T) {
	t.Helper()
	base, _ := openStore(t, "MemStore")
	wrapped := &blockingDueStore{Store: base, rowsRead: make(chan []store.ReminderRecord, 1), release: make(chan struct{})}
	start := epoch()
	now := start
	planV1, pathV1 := compilePlan(t, cutoverV1Rules)
	planV2, pathV2 := compilePlan(t, cutoverV2Rules)
	log := &effectsLog{}
	e := newEngine(t, engine.EngineConfig{Store: wrapped, Collectors: &collectorLog{}, Runner: localRunner(t, log), Now: func() time.Time { return now }})
	must(t, e.LoadUnit(t.Context(), unitA, pathV1, planV1))
	must(t, e.IngestEvent(t.Context(), unitA, statusEvent(t, "v1-wait", resource, "waiting", 1, now)))
	v1TimeoutID := persistedID(unitA, "timeout.keep_timeout", resource)
	now = start.Add(30 * time.Minute)
	wrapped.block.Store(true)
	tickDone := make(chan error, 1)
	go func() { tickDone <- e.TickNow(context.Background()) }()
	var batch []store.ReminderRecord
	select {
	case batch = <-wrapped.rowsRead:
	case <-time.After(2 * time.Second):
		t.Fatal("scheduler did not read due reminder batch")
	}
	foundV1 := false
	for _, row := range batch {
		if row.ActorID == v1TimeoutID && row.Name == timeoutgen.TimeoutDueReminder {
			foundV1 = true
		}
	}
	if !foundV1 {
		t.Fatalf("scheduler batch did not contain v1 timeout due row: %+v", batch)
	}
	if _, err := e.CutoverUnit(t.Context(), unitA, pathV2, planV2); err != nil {
		t.Fatalf("due reminder cutover: %v", err)
	}
	must(t, e.IngestEvent(t.Context(), unitA, statusEvent(t, "v2-wait", resource, "waiting", 1, now)))
	v2DueAt := now.Add(15 * time.Minute)
	v2TimeoutID := cutoverPersistedID(unitA, "timeout.keep_timeout", resource, 1)
	onlyReminder(t, base, v2DueAt, "timeout", v2TimeoutID, timeoutgen.TimeoutDueReminder)
	close(wrapped.release)
	if err := await(t, t.Context(), tickDone, "stale scheduler batch completion"); err != nil {
		t.Fatalf("stale scheduler batch: %v", err)
	}
	onlyReminder(t, base, v2DueAt, "timeout", v2TimeoutID, timeoutgen.TimeoutDueReminder)
	requireEffects(t, log, resource, "fixture_alert", 0)
	now = v2DueAt
	must(t, e.TickNow(t.Context()))
	waitCutoverCondition(t, "v2 timeout expiry after stale batch", func() bool {
		writes, _ := log.snapshot()
		return len(writes) == 1
	})
	requireEffects(t, log, resource, "fixture_alert", 1)
}
