package engine_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"go/parser"
	"go/token"
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/lonegunmanb/nerv/contracts/actors"
	neurongen "github.com/lonegunmanb/nerv/internal/actor/gen/neuron"
	neurondomain "github.com/lonegunmanb/nerv/internal/actor/neuron/domain"
	"github.com/lonegunmanb/nerv/internal/actorrt"
	"github.com/lonegunmanb/nerv/internal/lang"
	"github.com/lonegunmanb/nerv/internal/protocol"
	"github.com/lonegunmanb/nerv/internal/replay"
	"github.com/lonegunmanb/nerv/internal/runtime/blindspot"
	"github.com/lonegunmanb/nerv/internal/runtime/engine"
	"github.com/lonegunmanb/nerv/internal/runtime/local"
	"github.com/lonegunmanb/nerv/internal/runtime/thalamus"
	"github.com/lonegunmanb/nerv/internal/spi"
	"github.com/lonegunmanb/nerv/internal/store"
	"github.com/zclconf/go-cty/cty"
)

const neuronWireRulesV1 = `signal "fixture_status" "run" {}

neuron "euv_story_research" {
  key_by    = string
  threshold = 1.0
  decay     = "2h"
  cooldown  = { mute_for = "1h" }

  input "substantive_breakthrough" {
    from  = signal.fixture_status.run
    key   = self.event.id
    score = self.event.rev
  }

  emit "launch_study" {
    headline = self.event.content
  }
}

reflex "erya_record_observation" "record" {
  on       = signal.fixture_status.run
  subject  = self.key
  headline = self.event.content
}

reflex "r42_new_research" "study" {
  on            = neuron.euv_story_research.fired["launch_study"]
  subject       = self.key
  workflow_plan = "s3://machine-plans/r42/study.r42plan"
  seed_text     = self.event.headline
}
`

const neuronWireRulesV2 = `signal "fixture_status" "run" {}

neuron "euv_story_research" {
  key_by    = string
  threshold = 2.0
  decay     = "2h"
  cooldown  = { mute_for = "30m" }

  input "substantive_breakthrough" {
    from  = signal.fixture_status.run
    key   = self.event.id
    score = self.event.rev
  }

  emit "launch_study" {
    headline = self.event.content
  }
}

reflex "erya_record_observation" "record" {
  on       = signal.fixture_status.run
  subject  = self.key
  headline = self.event.content
}

reflex "r42_new_research" "study" {
  on            = neuron.euv_story_research.fired["launch_study"]
  subject       = self.key
  workflow_plan = "s3://machine-plans/r42/study-v2.r42plan"
  seed_text     = self.event.headline
}
`

const neuronNumericKeyRules = `signal "fixture_status" "run" {}

neuron "numeric_story" {
  key_by    = number
  threshold = 1.0
  decay     = "2h"

  input "entry" {
    from  = signal.fixture_status.run
    key   = self.event.id
    score = self.event.rev
  }

  emit "launch_study" {
    pr_number = self.key + 1
  }
}
`

func compileNeuronPlan(t *testing.T, source string) (*lang.CompiledPlan, string) {
	t.Helper()
	dir := t.TempDir()
	path := filepath.Join(dir, "neuron.nerv.hcl")
	must(t, os.WriteFile(path, []byte(source), 0o600))
	registry := lang.NewSchemaRegistry()
	must(t, registry.Register(lang.BlockSchema{
		Kind: lang.KindSignal, Provider: "fixture", TypeName: "fixture_status", Execution: spi.ExecutionPureNetworkIO,
		Outputs: map[string]cty.Type{
			"id":      cty.String,
			"rev":     cty.Number,
			"status":  cty.String,
			"content": cty.String,
		},
	}))
	must(t, registry.Register(lang.BlockSchema{
		Kind: lang.KindReflex, Provider: "erya", TypeName: "erya_record_observation",
		Execution: spi.ExecutionPureNetworkIO, Idempotency: spi.IdempotencyIdempotent,
		Attributes: map[string]lang.AttrSchema{
			"subject":  {Name: "subject", Type: cty.String, Required: true},
			"headline": {Name: "headline", Type: cty.String},
		},
	}))
	must(t, registry.Register(lang.BlockSchema{
		Kind: lang.KindReflex, Provider: "r42", TypeName: "r42_new_research",
		Execution: spi.ExecutionPureNetworkIO, Idempotency: spi.IdempotencyIdempotent,
		Attributes: map[string]lang.AttrSchema{
			"subject":       {Name: "subject", Type: cty.String, Required: true},
			"workflow_plan": {Name: "workflow_plan", Type: cty.String},
			"seed_text":     {Name: "seed_text", Type: cty.String},
		},
	}))
	plan, diags, err := lang.CompileDir(t.Context(), dir, registry, lang.ValidateOptions{})
	if err != nil || diags.HasErrors() || plan == nil || plan.PlanRevision == "" {
		t.Fatalf("compile neuron fixture: err=%v diagnostics=%s", err, diags)
	}
	_, err = replay.NewExprEvaluator(plan)
	must(t, err)
	return plan, path
}

func neuronEvent(t *testing.T, id, cluster string, weight float64, at time.Time) protocol.EventEnvelope {
	t.Helper()
	payload := fmt.Sprintf(`{"id":%q,"rev":%v,"status":"news","content":%q}`, cluster, weight, "headline-"+id)
	ev := protocol.EventEnvelope{
		EventID:      id,
		RootEventIDs: []string{id},
		SignalType:   "fixture_status",
		SignalName:   "run",
		ResourceKey:  "news-wire",
		ObservedAt:   at,
		OccurredAt:   &at,
		Payload:      []byte(payload),
	}
	must(t, ev.Validate())
	return ev
}

func neuronRunner(t *testing.T, log *effectsLog) *local.LocalActionRunner {
	t.Helper()
	runner := localRunner(t, log)
	must(t, runner.RegisterHandler("erya", "erya_record_observation", log))
	must(t, runner.RegisterHandler("r42", "r42_new_research", log))
	return runner
}

func awaitCondition(t *testing.T, timeout time.Duration, what string, fn func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		if fn() {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func decodeActionPayload(t *testing.T, req spi.ActionRequest) map[string]any {
	t.Helper()
	var payload map[string]any
	must(t, json.Unmarshal(req.PayloadJSON, &payload))
	return payload
}

func requireActionPayload(t *testing.T, log *effectsLog, key, typ string) map[string]any {
	t.Helper()
	writes, _ := log.snapshot()
	for _, req := range writes {
		if req.Causal.ResourceKey == key && req.ActionType == typ {
			return decodeActionPayload(t, req)
		}
	}
	t.Fatalf("no %s action for key %q (writes=%+v)", typ, key, writes)
	return nil
}

func TestReplayNeuronEvaluation(t *testing.T) {
	t.Parallel()
	plan, _ := compileNeuronPlan(t, neuronWireRulesV1)
	eval, err := replay.NewExprEvaluator(plan)
	must(t, err)
	key, weight, evidenceKey, matched, err := eval.EvalNeuronInput("neuron.euv_story_research", "substantive_breakthrough", replay.EvalContext{
		SelfKey:   "fallback",
		SelfEvent: map[string]any{"id": "cluster-1", "rev": 2.0, "content": "breaking"},
	})
	must(t, err)
	if !matched || key != "cluster-1" || weight != 2.0 || evidenceKey != "" {
		t.Fatalf("EvalNeuronInput = key=%q weight=%v evidence=%q matched=%v", key, weight, evidenceKey, matched)
	}
	attrs, err := eval.EvalNeuronEmitAttrs("neuron.euv_story_research", "launch_study", replay.EvalContext{
		SelfEvent: map[string]any{"content": "breaking"},
	})
	must(t, err)
	if attrs["headline"] != "breaking" {
		t.Fatalf("emit attrs = %+v, want headline=breaking", attrs)
	}
	if _, _, _, _, err := eval.EvalNeuronInput("neuron.missing", "input", replay.EvalContext{}); err == nil {
		t.Fatal("expected unknown neuron error")
	}

	numericPlan, _ := compileNeuronPlan(t, neuronNumericKeyRules)
	numericEval, err := replay.NewExprEvaluator(numericPlan)
	must(t, err)
	numKey, _, _, numMatched, err := numericEval.EvalNeuronInput("neuron.numeric_story", "entry", replay.EvalContext{
		SelfEvent: map[string]any{"id": "41", "rev": 2.0},
	})
	must(t, err)
	if !numMatched || numKey != "41" {
		t.Fatalf("numeric EvalNeuronInput = key=%q matched=%v, want 41/true", numKey, numMatched)
	}
	numericAttrs, err := numericEval.EvalNeuronEmitAttrs("neuron.numeric_story", "launch_study", replay.EvalContext{
		SelfKey: "41",
	})
	must(t, err)
	if got := fmt.Sprint(numericAttrs["pr_number"]); got != "42" {
		t.Fatalf("numeric emit pr_number = %v, want 42", numericAttrs["pr_number"])
	}
}

func TestEngineNeuronThalamus_Adversarial(t *testing.T) {
	// Probe 1: Neuron threshold firing + cooldown throttles r42 without muting bypass erya.
	// Probe 2: BoundaryNeuronToReflex SQLite cold restart rehydrates complete TopEvidence.
	// Probe 3: Dormant passive wake, wake-failure no-loop, and global blindspot sampling.
	// Probe 4: ResolveUnit and CutoverUnit revoke old NeuronActor and resync HybridRouter.
	// Probe 5: Engine non-test sources stay free of authz/server/sqlite/nib imports.
	t.Run("Probe1_FireCooldownAndBypass", testNeuronProbe1FireCooldownAndBypass)
	t.Run("Probe2_SQLiteColdRestartTopEvidence", testNeuronProbe2SQLiteColdRestart)
	t.Run("Probe3_PassiveWakeAndBlindspot", testNeuronProbe3PassiveWakeAndBlindspot)
	t.Run("Probe4_ResolveAndCutoverRevoke", testNeuronProbe4ResolveAndCutover)
	t.Run("Probe5_ForbiddenImports", testNeuronProbe5ForbiddenImports)
}

func testNeuronProbe1FireCooldownAndBypass(t *testing.T) {
	ctx := t.Context()
	s := store.NewMemStore()
	t.Cleanup(func() { must(t, s.Close()) })
	plan, path := compileNeuronPlan(t, neuronWireRulesV1)
	now := epoch()
	log := &effectsLog{}
	e := newEngine(t, engine.EngineConfig{
		Store:      s,
		Collectors: &collectorLog{},
		Runner:     neuronRunner(t, log),
		Now:        func() time.Time { return now },
	})
	must(t, e.LoadUnit(ctx, unitA, path, plan))
	for _, ev := range []protocol.EventEnvelope{
		neuronEvent(t, "ev-1", "cluster-1", 1, now),
		neuronEvent(t, "ev-2", "cluster-1", 1, now),
		neuronEvent(t, "ev-3", "cluster-1", -1, now),
	} {
		must(t, e.IngestEvent(ctx, unitA, ev))
	}
	requireEffects(t, log, "news-wire", "erya_record_observation", 3)
	requireEffects(t, log, "cluster-1", "r42_new_research", 1)
	payload := requireActionPayload(t, log, "cluster-1", "r42_new_research")
	if payload["seed_text"] != "headline-ev-1" {
		t.Fatalf("r42 payload seed_text = %v, want headline-ev-1", payload["seed_text"])
	}
	snapshots, err := e.ListNeuronSnapshots(ctx, unitA)
	must(t, err)
	if len(snapshots) != 1 {
		t.Fatalf("snapshots = %+v, want 1 neuron", snapshots)
	}
	snap := snapshots[0]
	if snap.NeuronAddr != "neuron.euv_story_research" || snap.ResourceKey != "cluster-1" {
		t.Fatalf("snapshot identity = %+v", snap)
	}
	if math.Abs(snap.Potential-1.0) > 1e-9 || snap.Threshold != 1.0 {
		t.Fatalf("snapshot potential/threshold = %v/%v, want 1.0/1.0", snap.Potential, snap.Threshold)
	}
	if !snap.InCooldown || snap.SuppressedCount != 2 || snap.Revoked {
		t.Fatalf("snapshot cooldown/suppressed/revoked = %v/%d/%v, want true/2/false", snap.InCooldown, snap.SuppressedCount, snap.Revoked)
	}
	pos, neg := 0, 0
	for _, line := range snap.TopEvidence {
		if line.MaxPos > 0 {
			pos++
		}
		if line.MaxNeg > 0 {
			neg++
		}
	}
	if pos != 2 || neg != 1 {
		t.Fatalf("top evidence pos/neg = %d/%d, want 2/1 (%+v)", pos, neg, snap.TopEvidence)
	}
	now = now.Add(2 * time.Hour)
	expired, err := e.ListNeuronSnapshots(ctx, unitA)
	must(t, err)
	if len(expired) != 1 || expired[0].InCooldown || expired[0].Threshold != 1.0 {
		t.Fatalf("expired snapshot = %+v, want cooldown cleared with threshold 1.0", expired)
	}
}

func testNeuronProbe2SQLiteColdRestart(t *testing.T) {
	ctx := t.Context()
	s, reopen := openStore(t, "SQLiteStore")
	plan, path := compileNeuronPlan(t, neuronWireRulesV1)
	now := epoch()
	firstLog := &effectsLog{}
	first := newEngine(t, engine.EngineConfig{
		Store:      s,
		Collectors: &collectorLog{},
		Runner:     neuronRunner(t, firstLog),
		Now:        func() time.Time { return now },
	})
	first.SetOutboxPublishHookForTest(func(_ context.Context, env protocol.OutboxEnvelope) error {
		if env.SourceActorType == "neuron" {
			return errors.New("simulated crash before neuron outbox delivery")
		}
		return nil
	})
	must(t, first.LoadUnit(ctx, unitA, path, plan))
	if err := first.IngestEvent(ctx, unitA, neuronEvent(t, "ev-1", "cluster-1", 1, now)); err == nil {
		t.Fatal("expected simulated neuron outbox publish failure")
	}
	snapshots, err := first.ListNeuronSnapshots(ctx, unitA)
	must(t, err)
	if len(snapshots) != 1 || math.Abs(snapshots[0].Potential-1.0) > 1e-9 {
		t.Fatalf("pre-restart snapshots = %+v, want potential 1.0", snapshots)
	}
	must(t, first.TickNow(ctx))
	stopEngine(t, first)

	s = reopen()
	secondLog := &effectsLog{}
	second := newEngine(t, engine.EngineConfig{
		Store:      s,
		Collectors: &collectorLog{},
		Runner:     neuronRunner(t, secondLog),
		Now:        func() time.Time { return now },
	})
	must(t, second.LoadUnit(ctx, unitA, path, plan))
	must(t, second.Recover(ctx))
	requireEffects(t, secondLog, "cluster-1", "r42_new_research", 1)
	payload := requireActionPayload(t, secondLog, "cluster-1", "r42_new_research")
	if payload["seed_text"] != "headline-ev-1" {
		t.Fatalf("cold restart payload seed_text = %v, want headline-ev-1", payload["seed_text"])
	}
	if got, _ := payload["potential"].(float64); math.Abs(got-1.0) > 1e-9 {
		t.Fatalf("cold restart payload potential = %v, want 1.0", payload["potential"])
	}
	top, ok := payload["top_evidence"].([]any)
	if !ok || len(top) != 1 {
		t.Fatalf("cold restart payload top_evidence = %v, want 1 lineage entry", payload["top_evidence"])
	}
	firstLine, _ := top[0].(map[string]any)
	if firstLine["evidence_key"] != "ev-1" {
		t.Fatalf("cold restart top_evidence[0] = %v, want evidence_key ev-1", firstLine)
	}
	requireEffects(t, secondLog, "cluster-1", "r42_new_research", 1)
	actorID := persistedID(unitA, "neuron.euv_story_research", "cluster-1")
	env := readState[actorrt.PersistedEnvelope[actors.NeuronControl, struct{}]](t, s, "neuron", actorID, actorrt.KeyActorEnvelope)
	if len(env.Outbox) != 0 {
		t.Fatalf("pending neuron outbox after recovery = %d, want 0", len(env.Outbox))
	}
	must(t, second.Recover(ctx))
	requireEffects(t, secondLog, "cluster-1", "r42_new_research", 1)
}

func testNeuronProbe3PassiveWakeAndBlindspot(t *testing.T) {
	ctx := t.Context()
	s := store.NewMemStore()
	t.Cleanup(func() { must(t, s.Close()) })
	plan, path := compileNeuronPlan(t, neuronWireRulesV1)
	now := epoch()
	router := thalamus.NewHybridRouter()
	reservoir, err := blindspot.NewReservoir(s, blindspot.ReservoirConfig{Now: func() time.Time { return now }})
	must(t, err)
	collectors := &collectorLog{}
	e := newEngine(t, engine.EngineConfig{
		Store:      s,
		Collectors: collectors,
		Runner:     neuronRunner(t, &effectsLog{}),
		Now:        func() time.Time { return now },
		Router:     router,
		Blindspot:  reservoir,
	})
	must(t, e.LoadUnit(ctx, unitA, path, plan))
	must(t, e.IngestEvent(ctx, unitA, neuronEvent(t, "ev-1", "cluster-1", 1, now)))

	must(t, e.SleepUnit(ctx, unitA, "operator sleep"))
	requireUnit(t, s, unitA, store.UnitStatusDormant)
	must(t, e.IngestEvent(ctx, unitA, neuronEvent(t, "ev-2", "cluster-1", 1, now)))
	awaitCondition(t, 2*time.Second, "dormant unit passive wake", func() bool {
		rec, found, getErr := s.GetUnit(ctx, unitA)
		return getErr == nil && found && rec.Status == store.UnitStatusActive
	})
	awaitCondition(t, 2*time.Second, "event re-ingested after wake", func() bool {
		snaps, snapErr := e.ListNeuronSnapshots(ctx, unitA)
		return snapErr == nil && len(snaps) == 1 && len(snaps[0].TopEvidence) == 2
	})
	if got := collectors.activeCount(); got != 1 {
		t.Fatalf("collectors after wake = %v, want unit collector restarted", collectors.active)
	}

	// Wake failure must converge without a retry loop.
	collectorID := engine.UnitCollectorID(unitA, "signal.fixture_status.run")
	must(t, e.SleepUnit(ctx, unitA, "sleep before failing wake"))
	attemptsBeforeFailure := collectors.attemptCount(collectorID)
	failureObserved := collectors.expectStartFailure(collectorID, errors.New("collector unavailable"))
	must(t, e.IngestEvent(ctx, unitA, neuronEvent(t, "ev-fail", "cluster-1", 1, now)))
	select {
	case <-failureObserved:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for passive wake collector failure")
	}
	requireUnit(t, s, unitA, store.UnitStatusDormant)

	// Unmatched wild signal goes to the global blindspot reservoir.
	wild := protocol.EventEnvelope{
		EventID:      "wild-1",
		RootEventIDs: []string{"wild-1"},
		SignalType:   "wild_signal",
		SignalName:   "noise",
		ResourceKey:  "wild-key",
		ObservedAt:   now,
		Payload:      []byte(`{"unexpected":"signal"}`),
	}
	must(t, wild.Validate())
	must(t, e.IngestEvent(ctx, unitA, wild))
	samples, seen, _, err := reservoir.ListSamples(ctx, "global", 10)
	must(t, err)
	if seen != 1 || len(samples) != 1 || samples[0].SignalID != "wild-1" {
		t.Fatalf("blindspot global samples = %+v seen=%d, want 1 wild-1", samples, seen)
	}

	stopDone := make(chan error, 1)
	go func() { stopDone <- e.Stop(ctx) }()
	select {
	case stopErr := <-stopDone:
		must(t, stopErr)
	case <-time.After(2 * time.Second):
		t.Fatal("engine stop blocked: passive wake retry loop")
	}
	if got := collectors.attemptCount(collectorID); got != attemptsBeforeFailure+1 {
		t.Fatalf("collector attempts after passive wake failure = %d, want %d", got, attemptsBeforeFailure+1)
	}
	if got := collectors.failedAttemptCount(collectorID); got != 1 {
		t.Fatalf("failed collector attempts = %d, want 1", got)
	}
	requireUnit(t, s, unitA, store.UnitStatusDormant)
}

func testNeuronProbe4ResolveAndCutover(t *testing.T) {
	ctx := t.Context()
	s := store.NewMemStore()
	t.Cleanup(func() { must(t, s.Close()) })
	plan, path := compileNeuronPlan(t, neuronWireRulesV1)
	now := epoch()
	router := thalamus.NewHybridRouter()
	log := &effectsLog{}
	e := newEngine(t, engine.EngineConfig{
		Store:      s,
		Collectors: &collectorLog{},
		Runner:     neuronRunner(t, log),
		Now:        func() time.Time { return now },
		Router:     router,
	})
	must(t, e.LoadUnit(ctx, unitA, path, plan))
	must(t, e.IngestEvent(ctx, unitA, neuronEvent(t, "ev-1", "cluster-1", 1, now)))
	requireEffects(t, log, "cluster-1", "r42_new_research", 1)
	actorID := persistedID(unitA, "neuron.euv_story_research", "cluster-1")
	before := readState[actorrt.PersistedEnvelope[actors.NeuronControl, struct{}]](t, s, "neuron", actorID, actorrt.KeyActorEnvelope)
	if before.Control.Revoked {
		t.Fatal("neuron actor revoked before ResolveUnit")
	}
	must(t, e.ResolveUnit(ctx, unitA, "observation done"))
	after := readState[actorrt.PersistedEnvelope[actors.NeuronControl, struct{}]](t, s, "neuron", actorID, actorrt.KeyActorEnvelope)
	if !after.Control.Revoked {
		t.Fatal("neuron actor envelope not revoked after ResolveUnit")
	}
	domainState := readState[neurondomain.NeuronState](t, s, "neuron", actorID, neurongen.KeyNeuronDomainState)
	if !domainState.Revoked {
		t.Fatal("neuron domain state not revoked after ResolveUnit")
	}
	if routed := router.Route(neuronEvent(t, "ev-resolve", "cluster-1", 1, now)); routed.Matched {
		t.Fatalf("router still routes resolved unit: %+v", routed)
	}
	resolvedSnaps, err := e.ListNeuronSnapshots(ctx, unitA)
	must(t, err)
	if len(resolvedSnaps) != 1 || resolvedSnaps[0].Threshold != 1.0 || !resolvedSnaps[0].Revoked {
		t.Fatalf("resolved snapshots = %+v, want revoked neuron with threshold 1.0", resolvedSnaps)
	}

	// Cutover revokes the old incarnation and registers the new revision's routes.
	s2 := store.NewMemStore()
	t.Cleanup(func() { must(t, s2.Close()) })
	router2 := thalamus.NewHybridRouter()
	log2 := &effectsLog{}
	e2 := newEngine(t, engine.EngineConfig{
		Store:      s2,
		Collectors: &collectorLog{},
		Runner:     neuronRunner(t, log2),
		Now:        func() time.Time { return now },
		Router:     router2,
	})
	plan2, path2 := compileNeuronPlan(t, neuronWireRulesV2)
	must(t, e2.LoadUnit(ctx, unitA, path, plan))
	must(t, e2.IngestEvent(ctx, unitA, neuronEvent(t, "ev-1", "cluster-1", 1, now)))
	requireEffects(t, log2, "cluster-1", "r42_new_research", 1)
	result, err := e2.CutoverUnit(ctx, unitA, path2, plan2)
	must(t, err)
	if result.NewPlanRevision != plan2.PlanRevision {
		t.Fatalf("cutover result = %+v, want revision %s", result, plan2.PlanRevision)
	}
	oldEnvelope := readState[actorrt.PersistedEnvelope[actors.NeuronControl, struct{}]](t, s2, "neuron", actorID, actorrt.KeyActorEnvelope)
	if !oldEnvelope.Control.Revoked {
		t.Fatal("old neuron actor not revoked after CutoverUnit")
	}
	if routed := router2.Route(neuronEvent(t, "ev-route", "cluster-1", 1, now)); len(routed.ActiveUnitIDs) != 1 || routed.ActiveUnitIDs[0] != unitA {
		t.Fatalf("router after cutover = %+v, want active unitA", routed)
	}
}

func testNeuronProbe5ForbiddenImports(t *testing.T) {
	for _, entry := range mustReadDir(t, ".") {
		name := entry.Name()
		if entry.IsDir() || !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
			continue
		}
		file, err := parser.ParseFile(token.NewFileSet(), name, nil, parser.ImportsOnly)
		must(t, err)
		for _, imp := range file.Imports {
			importPath := strings.Trim(imp.Path.Value, `"`)
			if forbiddenEngineImport(importPath) {
				t.Fatalf("%s imports forbidden package %q", name, importPath)
			}
		}
	}
}

func mustReadDir(t *testing.T, dir string) []os.DirEntry {
	t.Helper()
	entries, err := os.ReadDir(dir)
	must(t, err)
	return entries
}

func forbiddenEngineImport(importPath string) bool {
	if importPath == "github.com/lonegunmanb/nerv/internal/authz" ||
		importPath == "github.com/lonegunmanb/nerv/internal/server" ||
		importPath == "modernc.org/sqlite" || strings.HasPrefix(importPath, "modernc.org/sqlite/") {
		return true
	}
	for _, segment := range strings.Split(importPath, "/") {
		if segment == "nib" {
			return true
		}
	}
	return false
}
