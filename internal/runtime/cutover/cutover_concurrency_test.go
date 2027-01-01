package cutover_test

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	reflexgen "github.com/lonegunmanb/nerv/internal/actor/gen/reflex"
	timeoutgen "github.com/lonegunmanb/nerv/internal/actor/gen/timeout"
	reflexdomain "github.com/lonegunmanb/nerv/internal/actor/reflex/domain"
	"github.com/lonegunmanb/nerv/internal/actorrt"
	"github.com/lonegunmanb/nerv/internal/lang"
	"github.com/lonegunmanb/nerv/internal/policy"
	"github.com/lonegunmanb/nerv/internal/protocol"
	"github.com/lonegunmanb/nerv/internal/replay"
	"github.com/lonegunmanb/nerv/internal/runtime/engine"
	"github.com/lonegunmanb/nerv/internal/runtime/judgepool"
	"github.com/lonegunmanb/nerv/internal/spi"
	"github.com/lonegunmanb/nerv/internal/store"
	"github.com/zclconf/go-cty/cty"
)

const (
	unitID            = "cutover-unit-a"
	resourceKey       = "org|repo#1"
	mergeAddr         = "reflex.fixture_merge.merge"
	nonReplayableAddr = "reflex.fixture_nonreplayable.merge"
	cooldownAddr      = "reflex.fixture_merge.merge"
	cooldownKey       = "nerv:reflex:cooldown"
	statusSignal      = `signal "fixture_status" "run" {}`
)

const cutoverV1Rules = statusSignal + `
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

const cutoverV2Rules = statusSignal + `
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

const cooldownV1Rules = statusSignal + `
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

const cooldownV2Rules = statusSignal + `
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

const reconcileV1Rules = statusSignal + `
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
reflex "fixture_reconcile" "merge" {
  on = rising(gate.pr_auto_merge.ready)
  subject = self.key
  require {
    condition = gate.pr_auto_merge.ready
    unchanged = [gate.pr_auto_merge.status]
  }
}
`

const reconcileV2Rules = statusSignal + `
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
reflex "fixture_reconcile" "merge" {
  on = rising(gate.pr_auto_merge.ready)
  subject = self.key
  require {
    condition = gate.pr_auto_merge.ready
    unchanged = [gate.pr_auto_merge.status]
  }
}
`

const judgeV1Rules = statusSignal + `
judge "typesafe_choice" "triage" {
  on = signal.fixture_status.run
  text = self.event.status
  criteria = "triage issue"
  options = ["bug", "question", "other"]
  model = "gpt-4.1-2025-04-14"
}

reflex "fixture_merge" "auto_fix" {
  on = judge.typesafe_choice.triage.completed
  subject = self.key
  when = match_answer(judge.typesafe_choice.triage.answer, { min_prob = 0.70 }, { bug = "auto_fix", uncertain = "needs_human" }) == "auto_fix"
}

reflex "fixture_alert" "needs_human" {
  on = judge.typesafe_choice.triage.completed
  subject = self.key
  when = match_answer(judge.typesafe_choice.triage.answer, { min_prob = 0.70 }, { bug = "auto_fix", uncertain = "needs_human" }) == "needs_human"
}
`

var judgeV2Rules = strings.Replace(judgeV1Rules, `criteria = "triage issue"`, `criteria = "triage issue v2"`, 1)

const unknownV1Rules = statusSignal + `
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
reflex "fixture_nonreplayable" "merge" {
  on = rising(gate.pr_auto_merge.ready)
  subject = self.key
  cooldown = "5m"
  require {
    condition = gate.pr_auto_merge.ready
    unchanged = [gate.pr_auto_merge.status]
  }
}
`

const unknownV2Rules = statusSignal + `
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
reflex "fixture_nonreplayable" "merge" {
  on = rising(gate.pr_auto_merge.ready)
  subject = self.key
  cooldown = "5m"
  require {
    condition = gate.pr_auto_merge.ready
    unchanged = [gate.pr_auto_merge.status]
  }
}
`

func TestCutoverConcurrency_StaleEpochNeverFiresNewReflex(t *testing.T) {
	t.Parallel()
	t.Run("delayed_judge_callback", testStaleEpochDelayedJudge)
	t.Run("stale_gate_and_timeout_callbacks", testStaleEpochGateAndTimeout)
}

func testStaleEpochDelayedJudge(t *testing.T) {
	t.Helper()
	s := newMemStore(t)
	planV1, pathV1 := compileCutoverPlan(t, judgeV1Rules)
	planV2, pathV2 := compileCutoverPlan(t, judgeV2Rules)
	if planV1.PlanRevision == planV2.PlanRevision {
		t.Fatal("judge cutover fixtures must have distinct plan revisions")
	}
	eval := &blockingJudgeEvaluator{
		entered: make(chan struct{}),
		release: make(chan struct{}),
	}
	t.Cleanup(eval.unblock)
	pool := newJudgePool(t, judgepool.PoolConfig{MaxConcurrency: 1, DefaultTimeout: 5 * time.Second, CacheSize: 0})
	runner := &controlledRunner{}
	now := cutoverEpoch()
	e := newTestEngine(t, engine.EngineConfig{
		Store: s, Collectors: &noopCollectorHost{}, Runner: runner, Now: func() time.Time { return now },
		JudgePool:     pool,
		JudgeResolver: fixedChoiceBinding(eval),
	})
	seedUnit(t, s, unitID, pathV1, planV1)
	mustT(t, e.LoadUnit(t.Context(), unitID, pathV1, planV1))
	mustT(t, e.IngestEvent(t.Context(), unitID, statusEvent(t, "judge-v1", resourceKey, "bug", 1, now)))
	awaitClosed(t, eval.entered, "in-flight judge evaluation")
	staleOpID := eval.operationID()

	result, err := e.CutoverUnit(t.Context(), unitID, pathV2, planV2)
	mustT(t, err)
	if result.OldAuthzEpoch != 7 || result.NewAuthzEpoch != 8 {
		t.Fatalf("cutover epochs = %d -> %d, want 7 -> 8", result.OldAuthzEpoch, result.NewAuthzEpoch)
	}

	eval.unblock()
	waitCtx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	mustT(t, e.WaitJudgeIdle(waitCtx))

	judgeActorID := persistedID(unitID, "judge.typesafe_choice.triage", resourceKey)
	record := readState[engine.JudgeTelemetryRecord](t, s, "judge_result", judgeActorID, engine.JudgeAuditStateKey(staleOpID))
	if record.Outcome != protocol.JudgeOutcomeStale {
		t.Fatalf("stale judge telemetry outcome = %q, want %q", record.Outcome, protocol.JudgeOutcomeStale)
	}
	if got := runner.executeCountForEvent("judge-v1"); got != 0 {
		t.Fatalf("delayed judge callback from old epoch fired %d reflex executes, want 0", got)
	}
	if got := runner.totalExecutes(); got != 0 {
		t.Fatalf("stale judge callback produced %d external effects, want 0", got)
	}

	mustT(t, e.IngestEvent(t.Context(), unitID, statusEvent(t, "judge-v2", resourceKey, "bug", 2, now)))
	mustT(t, e.WaitJudgeIdle(waitCtx))
	waitFor(t, "fresh v2 judge reflex effect", func() bool {
		return runner.totalExecutes() == 1
	})
	executes := runner.snapshotExecutes()
	if len(executes) != 1 || executes[0].Causal.AuthzEpoch != result.NewAuthzEpoch ||
		executes[0].Causal.PlanRevision != planV2.PlanRevision || executes[0].Causal.ResourceKey != resourceKey {
		t.Fatalf("fresh v2 judge reflex execute = %+v, want exactly one at epoch %d revision %s",
			executes, result.NewAuthzEpoch, planV2.PlanRevision)
	}
}

func testStaleEpochGateAndTimeout(t *testing.T) {
	t.Helper()
	base := newMemStore(t)
	wrapped := &blockingDueStore{
		Store:    base,
		rowsRead: make(chan []store.ReminderRecord, 1),
		release:  make(chan struct{}),
	}
	planV1, pathV1 := compileCutoverPlan(t, cutoverV1Rules)
	planV2, pathV2 := compileCutoverPlan(t, cutoverV2Rules)
	runner := &controlledRunner{}
	start := cutoverEpoch()
	now := start
	e := newTestEngine(t, engine.EngineConfig{
		Store: wrapped, Collectors: &noopCollectorHost{}, Runner: runner, Now: func() time.Time { return now },
	})
	seedUnit(t, base, unitID, pathV1, planV1)
	mustT(t, e.LoadUnit(t.Context(), unitID, pathV1, planV1))
	mustT(t, e.IngestEvent(t.Context(), unitID, statusEvent(t, "v1-wait", resourceKey, "waiting", 1, now)))

	oldGateID := persistedID(unitID, "gate.old_gate", resourceKey)
	oldTimeoutID := persistedID(unitID, "timeout.keep_timeout", resourceKey)
	mustT(t, wrapped.UpsertReminder(t.Context(), store.ReminderRecord{
		ActorType: "gate", ActorID: oldGateID, Name: actorrt.DefaultAckReminderName,
		DueAt: start.Add(30 * time.Minute), UpdatedAt: now,
	}))

	now = start.Add(30 * time.Minute)
	wrapped.block.Store(true)
	tickDone := make(chan error, 1)
	go func() { tickDone <- e.TickNow(context.Background()) }()

	var batch []store.ReminderRecord
	select {
	case batch = <-wrapped.rowsRead:
	case <-time.After(3 * time.Second):
		t.Fatal("scheduler did not read due reminder batch")
	}
	hasGate, hasTimeout := false, false
	for _, row := range batch {
		if row.ActorType == "gate" && row.ActorID == oldGateID && row.Name == actorrt.DefaultAckReminderName {
			hasGate = true
		}
		if row.ActorType == "timeout" && row.ActorID == oldTimeoutID && row.Name == timeoutgen.TimeoutDueReminder {
			hasTimeout = true
		}
	}
	if !hasGate || !hasTimeout {
		t.Fatalf("stale batch missing old-epoch callbacks: gate=%t timeout=%t rows=%+v", hasGate, hasTimeout, batch)
	}

	if _, err := e.CutoverUnit(t.Context(), unitID, pathV2, planV2); err != nil {
		t.Fatalf("cutover while stale batch is queued: %v", err)
	}
	mustT(t, e.IngestEvent(t.Context(), unitID, statusEvent(t, "v2-wait", resourceKey, "waiting", 1, now)))
	close(wrapped.release)
	if err := awaitErr(t, tickDone, "stale scheduler batch completion"); err != nil {
		t.Fatalf("stale scheduler batch: %v", err)
	}
	if got := runner.totalExecutes(); got != 0 {
		t.Fatalf("stale old-epoch gate/timeout callbacks produced %d external effects, want 0", got)
	}

	now = now.Add(16 * time.Minute)
	mustT(t, e.TickNow(t.Context()))
	waitFor(t, "fresh v2 timeout effect", func() bool {
		return runner.executeCountForType("fixture_alert") == 1
	})
	if got := runner.totalExecutes(); got != 1 {
		t.Fatalf("fresh v2 timeout produced %d external effects, want 1", got)
	}
}

func TestCutoverConcurrency_InFlightReflexCompletesExactlyOnceAcrossCutover(t *testing.T) {
	t.Parallel()
	t.Run("dispatched_success_receipt", testInFlightDispatchedSuccess)
	t.Run("dispatched_lost_receipt_reconciles", testInFlightDispatchedLostReceiptReconciles)
}

func testInFlightDispatchedSuccess(t *testing.T) {
	t.Helper()
	s := newMemStore(t)
	planV1, pathV1 := compileCutoverPlan(t, reconcileV1Rules)
	planV2, pathV2 := compileCutoverPlan(t, reconcileV2Rules)
	if planV1.PlanRevision == planV2.PlanRevision {
		t.Fatal("reconcile cutover fixtures must have distinct plan revisions")
	}
	key := "org|repo#41"
	runner := &controlledRunner{blockKey: key, entered: make(chan struct{}), release: make(chan struct{})}
	t.Cleanup(runner.unblock)
	now := cutoverEpoch()
	e := newTestEngine(t, engine.EngineConfig{
		Store: s, Collectors: &noopCollectorHost{}, Runner: runner, Now: func() time.Time { return now },
	})
	seedUnit(t, s, unitID, pathV1, planV1)
	mustT(t, e.LoadUnit(t.Context(), unitID, pathV1, planV1))

	ev := statusEvent(t, "inflight-41", key, "ready", 1, now)
	ingestDone := make(chan error, 1)
	go func() { ingestDone <- e.IngestEvent(context.Background(), unitID, ev) }()
	awaitClosed(t, runner.entered, "in-flight reflex Execute")

	result, err := e.CutoverUnit(t.Context(), unitID, pathV2, planV2)
	mustT(t, err)
	if result.RevokedInFlightReflexes != 1 {
		t.Fatalf("cutover revoked %d in-flight reflexes, want 1", result.RevokedInFlightReflexes)
	}
	inflight := findReflexStateByResource(t, s, key)
	if inflight.Phase != reflexdomain.PhaseDispatched || !inflight.Revoked || inflight.MinAuthzEpoch != result.NewAuthzEpoch {
		t.Fatalf("in-flight reflex after cutover = %+v, want DISPATCHED/revoked/epoch %d", inflight, result.NewAuthzEpoch)
	}

	runner.unblock()
	if err := awaitErr(t, ingestDone, "in-flight reflex receipt"); err != nil {
		t.Fatalf("in-flight ingest: %v", err)
	}
	waitFor(t, "in-flight receipt absorption", func() bool {
		return findReflexStateByResource(t, s, key).Phase == reflexdomain.PhaseSucceeded
	})
	done := findReflexStateByResource(t, s, key)
	if !done.Revoked || done.LastSucceededAt == nil {
		t.Fatalf("succeeded in-flight reflex = %+v, want revoked=true with recorded succeeded time", done)
	}
	if got := runner.executeCountForResource(key); got != 1 {
		t.Fatalf("in-flight reflex executed %d external effects, want exactly 1", got)
	}
	if got := runner.totalReconciles(); got != 0 {
		t.Fatalf("successful receipt triggered %d reconciles, want 0", got)
	}
	mustT(t, e.TickNow(t.Context()))
	if got := runner.executeCountForResource(key); got != 1 {
		t.Fatalf("post-cutover tick re-executed in-flight reflex: %d effects, want 1", got)
	}
}

func testInFlightDispatchedLostReceiptReconciles(t *testing.T) {
	t.Helper()
	s := newMemStore(t)
	planV1, pathV1 := compileCutoverPlan(t, reconcileV1Rules)
	planV2, pathV2 := compileCutoverPlan(t, reconcileV2Rules)
	key := "org|repo#42"
	runner := &controlledRunner{
		blockKey: key,
		entered:  make(chan struct{}),
		release:  make(chan struct{}),
		loseKeys: map[string]bool{key: true},
	}
	t.Cleanup(runner.unblock)
	start := cutoverEpoch()
	now := start
	e := newTestEngine(t, engine.EngineConfig{
		Store: s, Collectors: &noopCollectorHost{}, Runner: runner, Now: func() time.Time { return now },
	})
	seedUnit(t, s, unitID, pathV1, planV1)
	mustT(t, e.LoadUnit(t.Context(), unitID, pathV1, planV1))

	ev := statusEvent(t, "inflight-reconcile-42", key, "ready", 1, now)
	ingestDone := make(chan error, 1)
	go func() { ingestDone <- e.IngestEvent(context.Background(), unitID, ev) }()
	awaitClosed(t, runner.entered, "in-flight reconcilable reflex Execute")

	result, err := e.CutoverUnit(t.Context(), unitID, pathV2, planV2)
	mustT(t, err)
	if result.RevokedInFlightReflexes != 1 {
		t.Fatalf("cutover revoked %d in-flight reflexes, want 1", result.RevokedInFlightReflexes)
	}

	runner.unblock()
	if err := awaitErr(t, ingestDone, "lost in-flight reflex receipt"); err != nil {
		t.Fatalf("in-flight ingest with lost receipt: %v", err)
	}
	waitFor(t, "revoked lost receipt enters RECONCILING", func() bool {
		return findReflexStateByResource(t, s, key).Phase == reflexdomain.PhaseReconciling
	})
	reconciling := findReflexStateByResource(t, s, key)
	if !reconciling.Revoked || reconciling.MinAuthzEpoch != result.NewAuthzEpoch {
		t.Fatalf("reconciling reflex = %+v, want revoked at epoch %d", reconciling, result.NewAuthzEpoch)
	}
	if got := runner.executeCountForResource(key); got != 1 {
		t.Fatalf("in-flight reflex executed %d external effects, want 1", got)
	}
	if got := runner.totalReconciles(); got != 0 {
		t.Fatalf("reconcile ran before retry reminder: %d", got)
	}

	now = start.Add(2 * time.Second)
	mustT(t, e.TickNow(t.Context()))
	waitFor(t, "reconciled receipt confirmation", func() bool {
		return findReflexStateByResource(t, s, key).Phase == reflexdomain.PhaseSucceeded
	})
	confirmed := findReflexStateByResource(t, s, key)
	if confirmed.LastSucceededAt == nil || !confirmed.Revoked {
		t.Fatalf("reconciled reflex = %+v, want succeeded receipt and revoked=true", confirmed)
	}
	if got := runner.executeCountForResource(key); got != 1 {
		t.Fatalf("reconciliation double-executed external effect: %d executes, want 1", got)
	}
	if got := runner.totalReconciles(); got != 1 {
		t.Fatalf("reconcile calls = %d, want exactly 1", got)
	}

	now = now.Add(5 * time.Second)
	mustT(t, e.TickNow(t.Context()))
	if got := runner.totalReconciles(); got != 1 {
		t.Fatalf("repeated tick re-ran reconciliation: %d reconcile calls, want 1", got)
	}
	if got := runner.executeCountForResource(key); got != 1 {
		t.Fatalf("repeated tick re-executed external effect: %d executes, want 1", got)
	}
}

func TestCutoverConcurrency_CooldownPreservedAcrossCutover(t *testing.T) {
	t.Parallel()
	t.Run("mem_store", func(t *testing.T) { testCooldownPreservedAcrossCutover(t) })
}

func TestCutoverConcurrency_UnknownRevokedAcrossCutoverPreservesReceipt(t *testing.T) {
	t.Parallel()
	t.Run("action_status_unknown", func(t *testing.T) {
		key := "org|repo#51"
		testUnknownRevokedAcrossCutover(t, &controlledRunner{unknownKeys: map[string]bool{key: true}}, key)
	})
	t.Run("lost_receipt_error", func(t *testing.T) {
		key := "org|repo#52"
		testUnknownRevokedAcrossCutover(t, &controlledRunner{loseKeys: map[string]bool{key: true}}, key)
	})
}

func testCooldownPreservedAcrossCutover(t *testing.T) {
	t.Helper()
	s := newMemStore(t)
	planV1, pathV1 := compileCutoverPlan(t, cooldownV1Rules)
	planV2, pathV2 := compileCutoverPlan(t, cooldownV2Rules)
	if planV1.PlanRevision == planV2.PlanRevision {
		t.Fatal("cooldown cutover fixtures must have distinct plan revisions")
	}
	runner := &controlledRunner{}
	start := cutoverEpoch()
	now := start
	e := newTestEngine(t, engine.EngineConfig{
		Store: s, Collectors: &noopCollectorHost{}, Runner: runner, Now: func() time.Time { return now },
	})
	seedUnit(t, s, unitID, pathV1, planV1)
	mustT(t, e.LoadUnit(t.Context(), unitID, pathV1, planV1))

	mustT(t, e.IngestEvent(t.Context(), unitID, statusEvent(t, "rise-40", resourceKey, "ready", 1, now)))
	waitFor(t, "initial reflex execution", func() bool {
		return runner.executeCountForType("fixture_merge") == 1
	})
	cooldownID := persistedID(unitID, cooldownAddr, resourceKey)
	before := readState[cooldownSnapshot](t, s, "reflex_cooldown", cooldownID, cooldownKey)
	if !before.LastSucceededAt.Equal(start) || !before.Deadline.Equal(start.Add(5*time.Minute)) || before.SuppressedCount != 0 {
		t.Fatalf("initial cooldown record = %+v, want success=%v deadline=%v", before, start, start.Add(5*time.Minute))
	}

	now = start.Add(time.Minute)
	result, err := e.CutoverUnit(t.Context(), unitID, pathV2, planV2)
	mustT(t, err)
	if result.PreservedCooldowns != 1 {
		t.Fatalf("cutover preserved %d cooldowns, want 1", result.PreservedCooldowns)
	}
	afterCutover := readState[cooldownSnapshot](t, s, "reflex_cooldown", cooldownID, cooldownKey)
	if !afterCutover.LastSucceededAt.Equal(before.LastSucceededAt) || !afterCutover.Deadline.Equal(before.Deadline) ||
		afterCutover.SuppressedCount != before.SuppressedCount || !afterCutover.Deadline.After(now) {
		t.Fatalf("cooldown changed across cutover: before=%+v after=%+v now=%v", before, afterCutover, now)
	}

	now = start.Add(2 * time.Minute)
	mustT(t, e.IngestEvent(t.Context(), unitID, statusEvent(t, "fall-40", resourceKey, "queued", 2, now)))
	mustT(t, e.IngestEvent(t.Context(), unitID, statusEvent(t, "jitter-40", resourceKey, "ready", 3, now)))
	if got := runner.executeCountForType("fixture_merge"); got != 1 {
		t.Fatalf("preserved cooldown failed to suppress jitter: %d executes, want 1", got)
	}
	suppressed := readState[cooldownSnapshot](t, s, "reflex_cooldown", cooldownID, cooldownKey)
	if suppressed.SuppressedCount != 1 || !suppressed.LastSucceededAt.Equal(before.LastSucceededAt) ||
		!suppressed.Deadline.Equal(before.Deadline) {
		t.Fatalf("suppressed cooldown record = %+v, want suppression without deadline reset", suppressed)
	}
	if state := findReflexStateByEvent(t, s, "jitter-40"); state.Phase != reflexdomain.PhaseAborted {
		t.Fatalf("jitter reflex phase = %s, want ABORTED", state.Phase)
	}

	now = start.Add(6 * time.Minute)
	mustT(t, e.IngestEvent(t.Context(), unitID, statusEvent(t, "fall-40b", resourceKey, "queued", 4, now)))
	mustT(t, e.IngestEvent(t.Context(), unitID, statusEvent(t, "late-40", resourceKey, "ready", 5, now)))
	waitFor(t, "reflex after preserved cooldown expires", func() bool {
		return runner.executeCountForType("fixture_merge") == 2
	})
	renewed := readState[cooldownSnapshot](t, s, "reflex_cooldown", cooldownID, cooldownKey)
	if !renewed.LastSucceededAt.Equal(now) || !renewed.Deadline.Equal(now.Add(5*time.Minute)) {
		t.Fatalf("renewed cooldown record = %+v, want success=%v deadline=%v", renewed, now, now.Add(5*time.Minute))
	}
	if state := findReflexStateByEvent(t, s, "late-40"); state.Phase != reflexdomain.PhaseSucceeded {
		t.Fatalf("post-expiry reflex phase = %s, want SUCCEEDED", state.Phase)
	}
}

func testUnknownRevokedAcrossCutover(t *testing.T, runner *controlledRunner, key string) {
	t.Helper()
	s := newMemStore(t)
	planV1, pathV1 := compileCutoverPlan(t, unknownV1Rules)
	planV2, pathV2 := compileCutoverPlan(t, unknownV2Rules)
	if planV1.PlanRevision == planV2.PlanRevision {
		t.Fatal("UNKNOWN cutover fixtures must have distinct plan revisions")
	}
	start := cutoverEpoch()
	now := start
	e := newTestEngine(t, engine.EngineConfig{
		Store: s, Collectors: &noopCollectorHost{}, Runner: runner, Now: func() time.Time { return now },
	})
	seedUnit(t, s, unitID, pathV1, planV1)
	mustT(t, e.LoadUnit(t.Context(), unitID, pathV1, planV1))

	mustT(t, e.IngestEvent(t.Context(), unitID, statusEvent(t, "unknown-51", key, "ready", 1, now)))
	waitFor(t, "non-replayable reflex enters UNKNOWN", func() bool {
		return findReflexStateByResource(t, s, key).Phase == reflexdomain.PhaseUnknown
	})
	unknown := findReflexStateByResource(t, s, key)
	if unknown.Revoked {
		t.Fatalf("pre-cutover UNKNOWN reflex unexpectedly revoked: %+v", unknown)
	}
	if unknown.OperationID == "" {
		t.Fatalf("pre-cutover UNKNOWN reflex missing operation id: %+v", unknown)
	}
	if got := runner.executeCountForResource(key); got != 1 {
		t.Fatalf("pre-cutover UNKNOWN reflex executed %d external effects, want 1", got)
	}
	opID := unknown.OperationID

	result, err := e.CutoverUnit(t.Context(), unitID, pathV2, planV2)
	mustT(t, err)
	if result.RevokedInFlightReflexes != 1 {
		t.Fatalf("cutover revoked %d in-flight reflexes, want 1 (UNKNOWN must be revocable)", result.RevokedInFlightReflexes)
	}
	revoked := findReflexStateByResource(t, s, key)
	if revoked.Phase != reflexdomain.PhaseUnknown || !revoked.Revoked || revoked.MinAuthzEpoch != result.NewAuthzEpoch {
		t.Fatalf("UNKNOWN reflex after cutover = %+v, want UNKNOWN/revoked/epoch %d", revoked, result.NewAuthzEpoch)
	}
	if revoked.OperationID != opID {
		t.Fatalf("cutover lost UNKNOWN operation id: got %q want %q", revoked.OperationID, opID)
	}
	if got := runner.executeCountForResource(key); got != 1 {
		t.Fatalf("cutover re-executed UNKNOWN reflex: %d external effects, want 1", got)
	}

	now = start.Add(2 * time.Second)
	mustT(t, e.TickNow(t.Context()))
	if got := runner.executeCountForResource(key); got != 1 {
		t.Fatalf("post-cutover tick re-executed UNKNOWN reflex: %d external effects, want 1", got)
	}
	_, retryErr := e.TriageAction(t.Context(), engine.TriageRequest{
		UnitID: unitID, ReflexAddr: nonReplayableAddr, ResourceKey: key, OperationID: opID,
		Decision: "force_retry", Reason: "new execute must be refused after cutover",
		OperatorType: "operator", OperatorID: "op-1",
	})
	if !errors.Is(retryErr, engine.ErrActionRevoked) {
		t.Fatalf("force_retry on revoked UNKNOWN reflex error = %v, want ErrActionRevoked", retryErr)
	}
	if got := runner.executeCountForResource(key); got != 1 {
		t.Fatalf("force_retry after cutover executed %d external effects, want 1", got)
	}

	snapshot, err := e.TriageAction(t.Context(), engine.TriageRequest{
		UnitID: unitID, ReflexAddr: nonReplayableAddr, ResourceKey: key, OperationID: opID,
		Decision: "confirm_succeeded", Reason: "read-only reconciliation returned receipt",
		OperatorType: "operator", OperatorID: "op-1",
	})
	mustT(t, err)
	if snapshot.Phase != string(reflexdomain.PhaseSucceeded) {
		t.Fatalf("confirmed UNKNOWN reflex snapshot phase = %q, want %q", snapshot.Phase, reflexdomain.PhaseSucceeded)
	}
	confirmed := findReflexStateByResource(t, s, key)
	if confirmed.Phase != reflexdomain.PhaseSucceeded || !confirmed.Revoked || confirmed.MinAuthzEpoch != result.NewAuthzEpoch ||
		confirmed.LastSucceededAt == nil || !confirmed.LastSucceededAt.Equal(now) {
		t.Fatalf("reconciled UNKNOWN reflex = %+v, want SUCCEEDED/revoked at epoch %d with LastSucceededAt=%v",
			confirmed, result.NewAuthzEpoch, now)
	}
	if got := runner.executeCountForResource(key); got != 1 {
		t.Fatalf("receipt reconciliation double-executed UNKNOWN reflex: %d external effects, want 1", got)
	}
	cooldownID := persistedID(unitID, nonReplayableAddr, key)
	cooldown := readState[cooldownSnapshot](t, s, "reflex_cooldown", cooldownID, cooldownKey)
	if !cooldown.LastSucceededAt.Equal(now) || !cooldown.Deadline.Equal(now.Add(5*time.Minute)) {
		t.Fatalf("reconciled UNKNOWN reflex cooldown = %+v, want success=%v deadline=%v", cooldown, now, now.Add(5*time.Minute))
	}
}

// --- fixtures and helpers ---

func newMemStore(t *testing.T) store.Store {
	t.Helper()
	s := store.NewMemStore()
	t.Cleanup(func() { mustT(t, s.Close()) })
	return s
}

func mustT(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func cutoverEpoch() time.Time {
	return time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
}

// persistedID mirrors engine.encodeActorID: the storage/wire contract uses byte lengths.
func persistedID(unit, addr, key string) string {
	return fmt.Sprintf("%d:%s|%d:%s|%s", len(unit), unit, len(addr), addr, key)
}

func compileCutoverPlan(t *testing.T, source string) (*lang.CompiledPlan, string) {
	t.Helper()
	dir := t.TempDir()
	path := filepath.Join(dir, "cutover.nerv.hcl")
	mustT(t, os.WriteFile(path, []byte(source), 0o600))
	registry := lang.NewSchemaRegistry()
	mustT(t, registry.Register(lang.BlockSchema{
		Kind: lang.KindSignal, Provider: "fixture", TypeName: "fixture_status", Execution: spi.ExecutionPureNetworkIO,
		Outputs: map[string]cty.Type{"id": cty.String, "rev": cty.Number, "status": cty.String},
	}))
	for _, reflexType := range []struct {
		name string
		mode spi.IdempotencyClass
	}{
		{"fixture_merge", spi.IdempotencyIdempotent},
		{"fixture_alert", spi.IdempotencyIdempotent},
		{"fixture_reconcile", spi.IdempotencyReconcilable},
		{"fixture_nonreplayable", spi.IdempotencyNonReplayable},
	} {
		mustT(t, registry.Register(lang.BlockSchema{
			Kind: lang.KindReflex, Provider: "fixture", TypeName: reflexType.name,
			Execution: spi.ExecutionPureNetworkIO, Idempotency: reflexType.mode,
			Attributes: map[string]lang.AttrSchema{"subject": {Name: "subject", Type: cty.String, Required: true}},
		}))
	}
	mustT(t, registry.Register(lang.BlockSchema{
		Kind: lang.KindJudge, Provider: "typesafe", TypeName: "typesafe_choice",
		Execution: spi.ExecutionPureNetworkIO,
		Attributes: map[string]lang.AttrSchema{
			"text":     {Name: "text", Type: cty.String, Required: true},
			"criteria": {Name: "criteria", Type: cty.String},
			"options":  {Name: "options", Type: cty.List(cty.String), Required: true},
		},
		OutputAnswers: map[string]lang.AnswerKind{"answer": lang.AnswerClass},
	}))
	plan, diags, err := lang.CompileDir(t.Context(), dir, registry, lang.ValidateOptions{})
	if err != nil || diags.HasErrors() || plan == nil || plan.PlanRevision == "" {
		t.Fatalf("compile cutover fixture %q: err=%v diagnostics=%s", source, err, diags)
	}
	_, err = replay.NewExprEvaluator(plan)
	mustT(t, err)
	return plan, path
}

func seedUnit(t *testing.T, s store.Store, id, path string, plan *lang.CompiledPlan) {
	t.Helper()
	at := cutoverEpoch().Add(-time.Hour)
	rec := store.UnitRecord{
		UnitID: id, SourcePath: path, PlanRevision: plan.PlanRevision, Status: store.UnitStatusActive,
		AuthzEpoch: 7, CreatedAt: at, UpdatedAt: at,
	}
	mustT(t, s.UpsertUnit(t.Context(), rec))
}

func statusEvent(t *testing.T, id, key, status string, rev int, at time.Time) protocol.EventEnvelope {
	t.Helper()
	ev := protocol.EventEnvelope{
		EventID: id, RootEventIDs: []string{id}, SignalType: "fixture_status", SignalName: "run",
		ResourceKey: key, ObservedAt: at, OccurredAt: &at,
		Payload: []byte(fmt.Sprintf(`{"id":%q,"rev":%d,"status":%q}`, key, rev, status)),
	}
	mustT(t, ev.Validate())
	return ev
}

func newTestEngine(t *testing.T, cfg engine.EngineConfig) *engine.Engine {
	t.Helper()
	if cfg.Collectors == nil {
		cfg.Collectors = &noopCollectorHost{}
	}
	e, err := engine.NewEngine(cfg)
	mustT(t, err)
	if e == nil {
		t.Fatal("NewEngine returned a nil engine")
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		if stopErr := e.Stop(ctx); stopErr != nil {
			t.Errorf("stop engine: %v", stopErr)
		}
	})
	return e
}

func newJudgePool(t *testing.T, cfg judgepool.PoolConfig) *judgepool.Pool {
	t.Helper()
	pool, err := judgepool.NewPool(cfg)
	mustT(t, err)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = pool.Close(ctx)
	})
	return pool
}

func readState[T any](t *testing.T, s store.Store, actorType, id, key string) T {
	t.Helper()
	sm, err := s.StateManager(actorType, id)
	mustT(t, err)
	var out T
	mustT(t, sm.Get(t.Context(), key, &out))
	return out
}

func listReflexStates(t *testing.T, s store.Store) []reflexdomain.ReflexState {
	t.Helper()
	ids, err := s.ListActors(t.Context(), "reflex")
	mustT(t, err)
	states := make([]reflexdomain.ReflexState, 0, len(ids))
	for _, id := range ids {
		states = append(states, readState[reflexgen.PersistedReflexDomain](t, s, "reflex", id, reflexgen.KeyReflexDomainState).State)
	}
	return states
}

func findReflexStateByResource(t *testing.T, s store.Store, key string) reflexdomain.ReflexState {
	t.Helper()
	var matches []reflexdomain.ReflexState
	for _, state := range listReflexStates(t, s) {
		if state.Causal.ResourceKey == key {
			matches = append(matches, state)
		}
	}
	if len(matches) != 1 {
		t.Fatalf("reflex actors for resource %q: got %d, want exactly 1 (%+v)", key, len(matches), matches)
	}
	return matches[0]
}

func findReflexStateByEvent(t *testing.T, s store.Store, eventID string) reflexdomain.ReflexState {
	t.Helper()
	var matches []reflexdomain.ReflexState
	for _, state := range listReflexStates(t, s) {
		if state.Causal.EventID == eventID {
			matches = append(matches, state)
		}
	}
	if len(matches) != 1 {
		t.Fatalf("reflex actors for event %q: got %d, want exactly 1 (%+v)", eventID, len(matches), matches)
	}
	return matches[0]
}

func waitFor(t *testing.T, desc string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", desc)
		}
		time.Sleep(2 * time.Millisecond)
	}
}

func awaitClosed(t *testing.T, ch <-chan struct{}, desc string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(3 * time.Second):
		t.Fatalf("timed out waiting for %s", desc)
	}
}

func awaitErr(t *testing.T, ch <-chan error, desc string) error {
	t.Helper()
	select {
	case err := <-ch:
		return err
	case <-time.After(5 * time.Second):
		t.Fatalf("timed out waiting for %s", desc)
		return nil
	}
}

type cooldownSnapshot struct {
	LastSucceededAt time.Time
	Deadline        time.Time
	CooldownNS      int64
	SuppressedCount uint64
	UpdatedAt       time.Time
}

type noopCollectorHost struct{}

func (*noopCollectorHost) Kind() string { return "fixture" }

func (*noopCollectorHost) Start(_ context.Context, spec spi.CollectorSpec, _ spi.EventSink) error {
	return spec.Validate()
}

func (*noopCollectorHost) Stop(_ context.Context, _ string) error { return nil }

type reconcileCall struct {
	operationID string
	remoteRef   string
}

type controlledRunner struct {
	mu          sync.Mutex
	executes    []spi.ActionRequest
	reconciles  []reconcileCall
	blockKey    string
	entered     chan struct{}
	release     chan struct{}
	unblockOne  sync.Once
	loseKeys    map[string]bool
	unknownKeys map[string]bool
}

func (r *controlledRunner) Kind() string { return "fixture" }

func (r *controlledRunner) Execute(ctx context.Context, req spi.ActionRequest) (spi.ActionReceipt, error) {
	r.mu.Lock()
	r.executes = append(r.executes, req)
	r.mu.Unlock()
	if r.blockKey != "" && req.Causal.ResourceKey == r.blockKey {
		if r.entered != nil {
			select {
			case <-r.entered:
			default:
				close(r.entered)
			}
		}
		select {
		case <-r.release:
		case <-ctx.Done():
			return spi.ActionReceipt{}, ctx.Err()
		}
	}
	if r.loseKeys[req.Causal.ResourceKey] {
		return spi.ActionReceipt{}, errors.New("fixture: receipt lost after remote side effect")
	}
	if r.unknownKeys[req.Causal.ResourceKey] {
		return spi.ActionReceipt{OperationID: req.Causal.OperationID, Status: spi.ActionStatusUnknown}, nil
	}
	return spi.ActionReceipt{
		OperationID: req.Causal.OperationID,
		Status:      spi.ActionStatusSucceeded,
		RemoteRef:   "remote/" + req.Causal.ResourceKey,
	}, nil
}

func (r *controlledRunner) Reconcile(_ context.Context, operationID, remoteRef string) (spi.ActionReceipt, error) {
	r.mu.Lock()
	r.reconciles = append(r.reconciles, reconcileCall{operationID: operationID, remoteRef: remoteRef})
	r.mu.Unlock()
	return spi.ActionReceipt{OperationID: operationID, Status: spi.ActionStatusSucceeded, RemoteRef: "remote/reconciled"}, nil
}

func (r *controlledRunner) unblock() {
	r.unblockOne.Do(func() {
		if r.release != nil {
			close(r.release)
		}
	})
}

func (r *controlledRunner) snapshotExecutes() []spi.ActionRequest {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]spi.ActionRequest(nil), r.executes...)
}

func (r *controlledRunner) totalExecutes() int { return len(r.snapshotExecutes()) }

func (r *controlledRunner) executeCountForResource(key string) int {
	count := 0
	for _, req := range r.snapshotExecutes() {
		if req.Causal.ResourceKey == key {
			count++
		}
	}
	return count
}

func (r *controlledRunner) executeCountForEvent(eventID string) int {
	count := 0
	for _, req := range r.snapshotExecutes() {
		if req.Causal.EventID == eventID {
			count++
		}
	}
	return count
}

func (r *controlledRunner) executeCountForType(actionType string) int {
	count := 0
	for _, req := range r.snapshotExecutes() {
		if req.ActionType == actionType {
			count++
		}
	}
	return count
}

func (r *controlledRunner) totalReconciles() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.reconciles)
}

type blockingJudgeEvaluator struct {
	mu       sync.Mutex
	entered  chan struct{}
	release  chan struct{}
	blocked  bool
	lastOpID string
	once     sync.Once
}

func (j *blockingJudgeEvaluator) Kind() string { return "fixture" }

func (j *blockingJudgeEvaluator) Evaluate(ctx context.Context, req spi.JudgeRequest) (protocol.JudgeResultEnvelope, error) {
	j.mu.Lock()
	j.lastOpID = req.OperationID
	first := !j.blocked
	j.blocked = true
	j.mu.Unlock()
	if first {
		j.once.Do(func() {
			if j.entered != nil {
				close(j.entered)
			}
		})
		select {
		case <-j.release:
		case <-ctx.Done():
			return protocol.JudgeResultEnvelope{}, ctx.Err()
		}
	}
	return protocol.JudgeResultEnvelope{
		OperationID: req.OperationID,
		Model:       req.Model,
		ObservedAt:  cutoverEpoch(),
		Outcome:     protocol.JudgeOutcomeAnswered,
		Answer: &protocol.JudgeAnswer{Class: &protocol.ClassAnswer{
			Distribution: map[string]float64{"bug": 0.95, "question": 0.03, "other": 0.02},
			TopLabel:     "bug",
		}},
	}, nil
}

func (j *blockingJudgeEvaluator) operationID() string {
	j.mu.Lock()
	defer j.mu.Unlock()
	return j.lastOpID
}

func (j *blockingJudgeEvaluator) unblock() {
	j.once.Do(func() {
		if j.entered != nil {
			close(j.entered)
		}
	})
	if j.release != nil {
		select {
		case <-j.release:
		default:
			close(j.release)
		}
	}
}

func fixedChoiceBinding(eval *blockingJudgeEvaluator) func(unitID, judgeAddr, provider, judgeType string) (engine.JudgeBinding, bool) {
	return func(_, _, _, judgeType string) (engine.JudgeBinding, bool) {
		if judgeType != "typesafe_choice" {
			return engine.JudgeBinding{}, false
		}
		return engine.JudgeBinding{Evaluator: eval, EndpointTrust: policy.EndpointLocal, EndpointHost: "localhost"}, true
	}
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
		select {
		case s.rowsRead <- rows:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
		select {
		case <-s.release:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	return rows, err
}
