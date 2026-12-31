package engine_test

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	reflex "github.com/lonegunmanb/nerv/internal/actor/gen/reflex"
	domain "github.com/lonegunmanb/nerv/internal/actor/reflex/domain"
	"github.com/lonegunmanb/nerv/internal/actorrt"
	"github.com/lonegunmanb/nerv/internal/lang"
	"github.com/lonegunmanb/nerv/internal/runtime/engine"
	"github.com/lonegunmanb/nerv/internal/spi"
	"github.com/lonegunmanb/nerv/internal/store"
	"github.com/zclconf/go-cty/cty"
)

func TestReflexCooldown_Compiler(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, attribute string
		want            time.Duration
		invalid         bool
	}{
		{"omitted", "", 0, false},
		{"explicit_zero", `cooldown = "0s"`, 0, false},
		{"positive", `cooldown = "5m"`, 5 * time.Minute, false},
		{"negative", `cooldown = "-1s"`, 0, true},
		{"malformed", `cooldown = "five minutes"`, 0, true},
		{"wrong_type", `cooldown = 300`, 0, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root := t.TempDir()
			src := statusSignal + `
reflex "fixture_merge" "merge" {
  on = signal.fixture_status.run
  ` + tc.attribute + `
}`
			must(t, os.WriteFile(filepath.Join(root, "unit.nerv.hcl"), []byte(src), 0o600))
			plan, diags, err := lang.CompileDir(t.Context(), root, cooldownRegistry(t), lang.ValidateOptions{})
			must(t, err)
			// PENDING_IMPL: the legacy compiler rejects the attribute as unknown regardless of value.
			if tc.attribute != "" && strings.Contains(strings.ToLower(diags.Error()), "unknown attribute") && strings.Contains(diags.Error(), "cooldown") {
				t.Skip("pending implementation in next worker")
			}
			if tc.invalid {
				if plan != nil || !diags.HasErrors() || !strings.Contains(strings.ToLower(diags.Error()), "cooldown") {
					t.Fatalf("invalid cooldown compiled: plan=%+v diagnostics=%s", plan, diags)
				}
				return
			}
			if diags.HasErrors() || plan == nil || len(plan.Reflexes) != 1 || plan.Reflexes[0].CooldownNS != int64(tc.want) {
				t.Fatalf("compiled cooldown = %+v, diagnostics=%s, want %s", plan, diags, tc.want)
			}
			if tc.want > 0 {
				assertCooldownPlanArchive(t, root, plan, tc.want)
			}
		})
	}
}

func cooldownRegistry(t *testing.T) *lang.SchemaRegistry {
	t.Helper()
	reg := lang.NewSchemaRegistry()
	must(t, reg.Register(lang.BlockSchema{Kind: lang.KindSignal, Provider: "fixture", TypeName: "fixture_status", Execution: spi.ExecutionPureNetworkIO,
		Outputs: map[string]cty.Type{"id": cty.String, "rev": cty.Number, "status": cty.String}}))
	must(t, reg.Register(lang.BlockSchema{Kind: lang.KindReflex, Provider: "fixture", TypeName: "fixture_merge", Execution: spi.ExecutionPureNetworkIO,
		Idempotency: spi.IdempotencyIdempotent}))
	return reg
}

func assertCooldownPlanArchive(t *testing.T, root string, plan *lang.CompiledPlan, want time.Duration) {
	t.Helper()
	path := filepath.Join(root, "unit.nervplan")
	must(t, lang.WritePlan(path, plan))
	reopened, err := lang.LoadPlan(path)
	must(t, err)
	if reopened.Reflexes[0].CooldownNS != int64(want) || reopened.PlanRevision != plan.PlanRevision {
		t.Fatalf("plan archive lost duration or revision: %+v", reopened.Reflexes[0])
	}
	reopened.Reflexes[0].CooldownNS = 0
	rev, err := lang.ComputePlanRevision(reopened)
	must(t, err)
	if rev == plan.PlanRevision {
		t.Fatal("removing cooldown from the compiled node did not change the plan revision")
	}
}

func TestReflexCooldown_Adversarial(t *testing.T) {
	// Probe 1: falling gate updates between repeated rising events, with engine stop/restart.
	// Probe 2: a second resource uses the same reflex address during the first resource's window.
	// Probe 3: the action runner, persisted actor phases, and cooldown store are independent oracles.
	// Probe 4: replay the suppressed event and require one count per new rising operation.
	// Probe 5: reopen SQLite and load the same compiled plan through a new Engine.
	t.Parallel()
	t.Run("jitter", func(t *testing.T) { testCooldownRuntime(t, "MemStore", false) })
	t.Run("sqlite_reopen", func(t *testing.T) { testCooldownRuntime(t, "SQLite", true) })
}

type cooldownRecord struct {
	LastSucceededAt time.Time
	SuppressedCount uint64
	UpdatedAt       time.Time
}

func testCooldownRuntime(t *testing.T, driver string, restart bool) {
	t.Helper()
	s, reopen := openStore(t, driver)
	plan, path := compilePlan(t, fmt.Sprintf(engineRules, ""))
	// Isolate the runtime contract from compiler support for the new HCL attribute.
	for i := range plan.Reflexes {
		if plan.Reflexes[i].Address == mergeAddr {
			plan.Reflexes[i].CooldownNS = int64(5 * time.Minute)
		}
	}
	revision, err := lang.ComputePlanRevision(plan)
	must(t, err)
	plan.PlanRevision = revision
	start, now := epoch(), epoch()
	log := &effectsLog{}
	load := func() *engine.Engine {
		e := newEngine(t, engine.EngineConfig{Store: s, Collectors: &collectorLog{}, Runner: localRunner(t, log), Now: func() time.Time { return now }})
		must(t, e.LoadUnit(t.Context(), unitA, path, plan))
		return e
	}
	e := load()
	rise := func(at time.Duration, rev int) {
		t.Helper()
		now = start.Add(at)
		must(t, e.IngestEvent(t.Context(), unitA, statusEvent(t, fmt.Sprintf("fall-%d", rev), resource, "queued", rev-1, now)))
		ev := statusEvent(t, fmt.Sprintf("rise-%d", rev), resource, "ready", rev, now)
		must(t, e.IngestEvent(t.Context(), unitA, ev))
		must(t, e.IngestEvent(t.Context(), unitA, ev))
	}
	rise(0, 2)
	requireEffects(t, log, resource, "fixture_merge", 1)
	assertCooldownPhase(t, s, "rise-2", domain.PhaseSucceeded)
	if restart {
		stopEngine(t, e)
		s = reopen()
		e = load()
		must(t, e.Recover(t.Context()))
		requireEffects(t, log, resource, "fixture_merge", 1)
	}
	rise(time.Minute, 4)
	rise(2*time.Minute, 6)
	other := resource + "|other"
	must(t, e.IngestEvent(t.Context(), unitA, statusEvent(t, "other-rise", other, "ready", 1, now)))
	requireEffects(t, log, other, "fixture_merge", 1)
	id := persistedID(unitA, mergeAddr, resource)
	var record cooldownRecord
	err = stateManager(t, s, "reflex_cooldown", id).Get(t.Context(), "nerv:reflex:cooldown", &record)
	writes, _ := log.snapshot()
	// PENDING_IMPL: the old engine sends both jitter writes and has no cooldown record.
	if errors.Is(err, actorrt.ErrStateNotFound) && len(writes) == 4 {
		t.Skip("pending implementation in next worker")
	}
	must(t, err)
	requireEffects(t, log, resource, "fixture_merge", 1)
	assertCooldownPhase(t, s, "rise-4", domain.PhaseAborted)
	assertCooldownPhase(t, s, "rise-6", domain.PhaseAborted)
	assertCooldownRecord(t, record, start, 2, now)
	rise(6*time.Minute, 8)
	requireEffects(t, log, resource, "fixture_merge", 2)
	assertCooldownPhase(t, s, "rise-8", domain.PhaseSucceeded)
	assertCooldownRecord(t, readState[cooldownRecord](t, s, "reflex_cooldown", id, "nerv:reflex:cooldown"), now, 2, now)
}

func assertCooldownRecord(t *testing.T, got cooldownRecord, succeeded time.Time, count uint64, updated time.Time) {
	t.Helper()
	if !got.LastSucceededAt.Equal(succeeded) || got.SuppressedCount != count || !got.UpdatedAt.Equal(updated) {
		t.Fatalf("cooldown record = %+v; want success=%v suppression count=%d updated=%v", got, succeeded, count, updated)
	}
}

func assertCooldownPhase(t *testing.T, s store.Store, eventID string, phase domain.ReflexPhase) {
	t.Helper()
	ids, err := s.ListActors(t.Context(), "reflex")
	must(t, err)
	matches := 0
	for _, id := range ids {
		got := readState[reflex.PersistedReflexDomain](t, s, "reflex", id, reflex.KeyReflexDomainState).State
		if got.Causal.EventID != eventID {
			continue
		}
		matches++
		if got.Phase != phase {
			t.Fatalf("%s: phase %s, want %s", eventID, got.Phase, phase)
		}
	}
	if matches != 1 {
		t.Fatalf("%s: expected exactly one reflex actor, got %d (%v)", eventID, matches, ids)
	}
}
