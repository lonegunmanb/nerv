package engine_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	gatedomain "github.com/lonegunmanb/nerv/internal/actor/gate/domain"
	gategen "github.com/lonegunmanb/nerv/internal/actor/gen/gate"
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
	taskLookupAddr   = "task.fixture_read.lookup"
	taskSuccessBody  = `{"answer":"ok","score":0.9,"rev":1}`
	taskSuccessRules = statusSignal + `
task "fixture_read" "lookup" {
  on = signal.fixture_status.run
  when = self.event.status == "ready"
  query = self.event.id
  timeout = "90s"
}

gate "task_gate" {
  key_by = string
  on "lookup" {
    from = task.fixture_read.lookup.succeeded
    key = self.event.id
  }
  merge {
    answer = latest_by_revision(on.lookup.rev, on.lookup.answer)
    score = latest_by_revision(on.lookup.rev, on.lookup.score)
  }
  derived {
    confident = score > 0.5 && answer == "ok"
  }
}

reflex "fixture_merge" "after_task" {
  on = task.fixture_read.lookup.succeeded
  subject = self.key
  when = self.result.answer == "ok" && task.fixture_read.lookup.answer == "ok"
}

reflex "fixture_alert" "fallback" {
  on = task.fixture_read.lookup.succeeded
  subject = self.key
  when = self.result.answer == "bad"
}
`
)

type fakeTaskRunner struct {
	mu       sync.Mutex
	requests []spi.TaskRequest
	fn       func(context.Context, spi.TaskRequest) (spi.TaskResult, error)
}

func (f *fakeTaskRunner) RunTask(ctx context.Context, req spi.TaskRequest) (spi.TaskResult, error) {
	f.mu.Lock()
	f.requests = append(f.requests, req)
	f.mu.Unlock()
	if f.fn != nil {
		return f.fn(ctx, req)
	}
	return spi.TaskResult{
		OperationID: req.OperationID,
		Status:      spi.TaskStatusSucceeded,
		OutputJSON:  []byte(taskSuccessBody),
	}, nil
}

func (f *fakeTaskRunner) Kind() string { return "fake-task" }

func (f *fakeTaskRunner) recorded() []spi.TaskRequest {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]spi.TaskRequest(nil), f.requests...)
}

func compileTaskPlan(t *testing.T, source string) (*lang.CompiledPlan, string) {
	t.Helper()
	dir := t.TempDir()
	path := filepath.Join(dir, "task.nerv.hcl")
	must(t, os.WriteFile(path, []byte(source), 0o600))
	registry := lang.NewSchemaRegistry()
	must(t, registry.Register(lang.BlockSchema{
		Kind: lang.KindSignal, Provider: "fixture", TypeName: "fixture_status", Execution: spi.ExecutionPureNetworkIO,
		Outputs: map[string]cty.Type{
			"id": cty.String, "rev": cty.Number, "status": cty.String,
			"title": cty.String, "open": cty.Bool, "body": cty.String,
		},
	}))
	must(t, registry.Register(lang.BlockSchema{
		Kind: lang.KindTask, Provider: "fixture", TypeName: "fixture_read", Execution: spi.ExecutionComplexOffload,
		MaxTimeout: spi.MaxTaskTimeout,
		Attributes: map[string]lang.AttrSchema{"query": {Name: "query", Type: cty.String}},
		Outputs:    map[string]cty.Type{"answer": cty.String, "score": cty.Number, "rev": cty.Number},
	}))
	for _, tc := range []struct {
		typ  string
		mode spi.IdempotencyClass
	}{
		{"fixture_merge", spi.IdempotencyIdempotent},
		{"fixture_alert", spi.IdempotencyIdempotent},
		{"fixture_reconcile", spi.IdempotencyReconcilable},
		{"fixture_once", spi.IdempotencyNonReplayable},
	} {
		must(t, registry.Register(lang.BlockSchema{
			Kind: lang.KindReflex, Provider: "fixture", TypeName: tc.typ, Execution: spi.ExecutionPureNetworkIO, Idempotency: tc.mode,
			Attributes: map[string]lang.AttrSchema{"subject": {Name: "subject", Type: cty.String, Required: true}},
		}))
	}
	must(t, registry.Register(lang.BlockSchema{
		Kind: lang.KindJudge, Provider: "typesafe", TypeName: "typesafe_choice", Execution: spi.ExecutionPureNetworkIO,
		Attributes: map[string]lang.AttrSchema{
			"text":     {Name: "text", Type: cty.String, Required: true},
			"criteria": {Name: "criteria", Type: cty.String},
			"options":  {Name: "options", Type: cty.List(cty.String), Required: true},
		},
		OutputAnswers: map[string]lang.AnswerKind{"answer": lang.AnswerClass},
	}))
	plan, diags, err := lang.CompileDir(t.Context(), dir, registry, lang.ValidateOptions{NibEnabled: true})
	if err != nil || diags.HasErrors() || plan == nil || plan.PlanRevision == "" {
		t.Fatalf("compile task fixture: err=%v diagnostics=%s", err, diags)
	}
	_, err = replay.NewExprEvaluator(plan)
	must(t, err)
	return plan, path
}

func newTaskEngine(t *testing.T, runner spi.TaskRunner) (*engine.Engine, store.Store, *effectsLog) {
	t.Helper()
	st := store.NewMemStore()
	t.Cleanup(func() { must(t, st.Close()) })
	log := &effectsLog{}
	e := newEngine(t, engine.EngineConfig{
		Store:      st,
		Collectors: &collectorLog{},
		Runner:     localRunner(t, log),
		Tasks:      runner,
		Now:        epoch,
	})
	return e, st, log
}

func awaitTaskStart(t *testing.T, ctx context.Context, ch <-chan spi.TaskRequest) spi.TaskRequest {
	t.Helper()
	select {
	case req := <-ch:
		return req
	case <-ctx.Done():
		t.Fatalf("task did not start: %v", ctx.Err())
		return spi.TaskRequest{}
	}
}

func readTaskTelemetry(t *testing.T, st store.Store, resourceKey string) engine.TaskTelemetryRecord {
	t.Helper()
	return readState[engine.TaskTelemetryRecord](t, st, "task_result",
		persistedID(unitA, taskLookupAddr, resourceKey), engine.KeyTaskResult)
}

func TestTaskWire_Adversarial(t *testing.T) {
	// Probe 1: SPI validation and fail-closed local runner are covered by internal/spi/task_test.go and internal/runtime/local/task_runner_test.go.
	// Probe 2: Probe2_FailClosedWithoutNib proves nil Tasks fails closed with denied telemetry and zero effects.
	// Probe 3: Probe3_SuccessFanout and Probe3_ConcurrentResources prove lock-external success fanout and result bindings.
	// Probe 4: Probe4_StaleCutover, Probe4_StaleSleep, and Probe4_StaleResolve prove in-flight stale task drop on lifecycle/authz changes.
	// Probe 5: Probe5_TimeoutCancellation and Probe5_StopWaitsInflight prove timeout cancellation, Stop join, and restart admission.
	t.Run("Probe2_FailClosedWithoutNib", testTaskProbe2)
	t.Run("Probe3_SuccessFanout", testTaskProbe3)
	t.Run("Probe3_ConcurrentResources", testTaskProbe3Concurrent)
	t.Run("Probe4_StaleCutover", testTaskProbe4Cutover)
	t.Run("Probe4_StaleSleep", testTaskProbe4Sleep)
	t.Run("Probe4_StaleResolve", testTaskProbe4Resolve)
	t.Run("Probe5_TimeoutCancellation", testTaskProbe5Timeout)
	t.Run("Probe5_StopWaitsInflight", testTaskProbe5Stop)
}

func testTaskProbe2(t *testing.T) {
	t.Parallel()
	plan, path := compileTaskPlan(t, taskSuccessRules)
	st := store.NewMemStore()
	t.Cleanup(func() { must(t, st.Close()) })
	log := &effectsLog{}
	e := newEngine(t, engine.EngineConfig{
		Store:      st,
		Collectors: &collectorLog{},
		Runner:     localRunner(t, log),
		Now:        epoch,
	})
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	must(t, e.LoadUnit(ctx, unitA, path, plan))
	must(t, e.IngestEvent(ctx, unitA, statusEvent(t, "ev-denied", resource, "ready", 1, epoch())))
	must(t, e.WaitTaskIdle(ctx))
	if record := readTaskTelemetry(t, st, resource); record.Status != spi.TaskStatusDenied {
		t.Fatalf("task telemetry status = %q, want denied", record.Status)
	}
	requireEffects(t, log, resource, "fixture_merge", 0)
	requireEffects(t, log, resource, "fixture_alert", 0)
}

func testTaskProbe3(t *testing.T) {
	t.Parallel()
	plan, path := compileTaskPlan(t, taskSuccessRules)
	runner := &fakeTaskRunner{}
	e, st, log := newTaskEngine(t, runner)
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	must(t, e.LoadUnit(ctx, unitA, path, plan))
	must(t, e.IngestEvent(ctx, unitA, statusEvent(t, "ev-ok", resource, "ready", 1, epoch())))
	must(t, e.WaitTaskIdle(ctx))

	requests := runner.recorded()
	if len(requests) != 1 {
		t.Fatalf("task requests = %d, want 1", len(requests))
	}
	req := requests[0]
	if req.TaskType != "fixture_read" || req.Provider != "fixture" ||
		req.Execution != spi.ExecutionComplexOffload || req.Timeout != 90*time.Second ||
		!strings.HasPrefix(req.OperationID, "task:") {
		t.Fatalf("unexpected task request: %+v", req)
	}
	payload := map[string]any{}
	must(t, json.Unmarshal(req.PayloadJSON, &payload))
	if payload["query"] != resource {
		t.Fatalf("task payload query = %v, want %q", payload["query"], resource)
	}
	requireEffects(t, log, resource, "fixture_merge", 1)
	requireEffects(t, log, resource, "fixture_alert", 0)
	gateState := readState[gatedomain.GateState](t, st, "gate",
		persistedID(unitA, "gate.task_gate", resource), gategen.KeyGateDomainState)
	if gateState.Pins["confident"] != gatedomain.TriTrue {
		t.Fatalf("gate confident pin = %v, want TriTrue (state=%+v)", gateState.Pins["confident"], gateState)
	}
	if slot, ok := gateState.Slots["answer"]; !ok || string(slot.ValueJSON) != `"ok"` {
		t.Fatalf("gate answer slot = %+v (ok=%v), want \"ok\"", slot, ok)
	}
}

func testTaskProbe3Concurrent(t *testing.T) {
	t.Parallel()
	plan, path := compileTaskPlan(t, taskSuccessRules)
	runner := &fakeTaskRunner{}
	e, _, log := newTaskEngine(t, runner)
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	must(t, e.LoadUnit(ctx, unitA, path, plan))
	const total = 4
	errs := make(chan error, total)
	var wg sync.WaitGroup
	for i := 0; i < total; i++ {
		key := fmt.Sprintf("org|repo#%d", i)
		id := fmt.Sprintf("ev-concurrent-%d", i)
		wg.Add(1)
		go func() {
			defer wg.Done()
			errs <- e.IngestEvent(ctx, unitA, statusEvent(t, id, key, "ready", 1, epoch()))
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		must(t, err)
	}
	must(t, e.WaitTaskIdle(ctx))
	if got := len(runner.recorded()); got != total {
		t.Fatalf("task requests = %d, want %d", got, total)
	}
	for i := 0; i < total; i++ {
		requireEffects(t, log, fmt.Sprintf("org|repo#%d", i), "fixture_merge", 1)
	}
}

func runStaleScenario(t *testing.T, invalidate func(context.Context, *engine.Engine)) {
	t.Helper()
	plan, path := compileTaskPlan(t, taskSuccessRules)
	started := make(chan spi.TaskRequest, 1)
	release := make(chan struct{})
	runner := &fakeTaskRunner{fn: func(ctx context.Context, req spi.TaskRequest) (spi.TaskResult, error) {
		started <- req
		select {
		case <-release:
			return spi.TaskResult{OperationID: req.OperationID, Status: spi.TaskStatusSucceeded, OutputJSON: []byte(taskSuccessBody)}, nil
		case <-ctx.Done():
			return spi.TaskResult{OperationID: req.OperationID, Status: spi.TaskStatusTimeout}, ctx.Err()
		}
	}}
	e, st, log := newTaskEngine(t, runner)
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	must(t, e.LoadUnit(ctx, unitA, path, plan))
	must(t, e.IngestEvent(ctx, unitA, statusEvent(t, "ev-stale", resource, "ready", 1, epoch())))
	awaitTaskStart(t, ctx, started)
	invalidate(ctx, e)
	close(release)
	must(t, e.WaitTaskIdle(ctx))
	if record := readTaskTelemetry(t, st, resource); record.Status != spi.TaskStatusStale {
		t.Fatalf("task telemetry status = %q, want stale", record.Status)
	}
	requireEffects(t, log, resource, "fixture_merge", 0)
	requireEffects(t, log, resource, "fixture_alert", 0)
}

func testTaskProbe4Cutover(t *testing.T) {
	t.Parallel()
	taskV2 := strings.Replace(taskSuccessRules, `timeout = "90s"`, `timeout = "100s"`, 1)
	planV2, pathV2 := compileTaskPlan(t, taskV2)
	runStaleScenario(t, func(ctx context.Context, e *engine.Engine) {
		_, err := e.CutoverUnit(ctx, unitA, pathV2, planV2)
		must(t, err)
	})
}

func testTaskProbe4Sleep(t *testing.T) {
	t.Parallel()
	runStaleScenario(t, func(ctx context.Context, e *engine.Engine) {
		must(t, e.SleepUnit(ctx, unitA, "test sleep"))
	})
}

func testTaskProbe4Resolve(t *testing.T) {
	t.Parallel()
	runStaleScenario(t, func(ctx context.Context, e *engine.Engine) {
		must(t, e.ResolveUnit(ctx, unitA, "test resolve"))
	})
}

func testTaskProbe5Timeout(t *testing.T) {
	t.Parallel()
	started := make(chan spi.TaskRequest, 1)
	canceled := make(chan error, 1)
	runner := &fakeTaskRunner{fn: func(ctx context.Context, req spi.TaskRequest) (spi.TaskResult, error) {
		started <- req
		<-ctx.Done()
		canceled <- ctx.Err()
		return spi.TaskResult{OperationID: req.OperationID, Status: spi.TaskStatusTimeout}, ctx.Err()
	}}
	source := strings.Replace(taskSuccessRules, `timeout = "90s"`, `timeout = "50ms"`, 1)
	plan, path := compileTaskPlan(t, source)
	e, st, log := newTaskEngine(t, runner)
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	must(t, e.LoadUnit(ctx, unitA, path, plan))
	must(t, e.IngestEvent(ctx, unitA, statusEvent(t, "ev-timeout", resource, "ready", 1, epoch())))
	must(t, e.WaitTaskIdle(ctx))
	select {
	case err := <-canceled:
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("task context error = %v, want DeadlineExceeded", err)
		}
	case <-ctx.Done():
		t.Fatalf("task context was not canceled: %v", ctx.Err())
	}
	if record := readTaskTelemetry(t, st, resource); record.Status != spi.TaskStatusTimeout {
		t.Fatalf("task telemetry status = %q, want timeout", record.Status)
	}
	requireEffects(t, log, resource, "fixture_merge", 0)
	requireEffects(t, log, resource, "fixture_alert", 0)
}

func testTaskProbe5Stop(t *testing.T) {
	t.Parallel()
	started := make(chan spi.TaskRequest, 1)
	canceled := make(chan error, 1)
	runner := &fakeTaskRunner{fn: func(ctx context.Context, req spi.TaskRequest) (spi.TaskResult, error) {
		started <- req
		<-ctx.Done()
		canceled <- ctx.Err()
		return spi.TaskResult{OperationID: req.OperationID, Status: spi.TaskStatusFailed}, ctx.Err()
	}}
	plan, path := compileTaskPlan(t, taskSuccessRules)
	e, _, _ := newTaskEngine(t, runner)
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	must(t, e.LoadUnit(ctx, unitA, path, plan))
	must(t, e.IngestEvent(ctx, unitA, statusEvent(t, "ev-stop", resource, "ready", 1, epoch())))
	awaitTaskStart(t, ctx, started)
	must(t, e.Stop(ctx))
	select {
	case err := <-canceled:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("task context error = %v, want Canceled", err)
		}
	case <-ctx.Done():
		t.Fatalf("task context was not canceled on Stop: %v", ctx.Err())
	}
	idleCtx, idleCancel := context.WithTimeout(t.Context(), time.Second)
	defer idleCancel()
	must(t, e.WaitTaskIdle(idleCtx))
}

func taskIssueEvent(t *testing.T, id, key, title string, open bool, rev int, status string, at time.Time) protocol.EventEnvelope {
	t.Helper()
	payload := fmt.Sprintf(`{"id":%q,"rev":%d,"status":%q,"title":%q,"open":%t}`, key, rev, status, title, open)
	ev := protocol.EventEnvelope{
		EventID: id, RootEventIDs: []string{id}, SignalType: "fixture_status", SignalName: "run",
		ResourceKey: key, ObservedAt: at, OccurredAt: &at, Payload: []byte(payload),
	}
	must(t, ev.Validate())
	return ev
}

func taskSignalEvent(t *testing.T, id, key, signalName string, at time.Time) protocol.EventEnvelope {
	t.Helper()
	ev := protocol.EventEnvelope{
		EventID: id, RootEventIDs: []string{id}, SignalType: "task", SignalName: signalName,
		ResourceKey: key, ObservedAt: at, OccurredAt: &at,
		Payload: []byte(`{"event_kind":"task.succeeded","answer":"forged"}`),
	}
	must(t, ev.Validate())
	return ev
}

type capturingCollectorHost struct {
	mu    sync.Mutex
	sinks []spi.EventSink
	ready chan spi.EventSink
}

func (*capturingCollectorHost) Kind() string { return "fixture" }

func (h *capturingCollectorHost) Start(_ context.Context, spec spi.CollectorSpec, sink spi.EventSink) error {
	if err := spec.Validate(); err != nil {
		return err
	}
	h.mu.Lock()
	h.sinks = append(h.sinks, sink)
	h.mu.Unlock()
	if h.ready != nil {
		select {
		case h.ready <- sink:
		default:
		}
	}
	return nil
}

func (*capturingCollectorHost) Stop(context.Context, string) error { return nil }

type dormantBlockingStore struct {
	store.Store
	entered chan struct{}
	release chan struct{}
	once    sync.Once
}

func (s *dormantBlockingStore) UpsertUnit(ctx context.Context, rec store.UnitRecord) error {
	if rec.Status == store.UnitStatusDormant {
		first := false
		s.once.Do(func() {
			first = true
			close(s.entered)
		})
		if first {
			select {
			case <-s.release:
			case <-ctx.Done():
				return ctx.Err()
			}
		}
	}
	return s.Store.UpsertUnit(ctx, rec)
}

func TestTaskWire_QC001TaskJudgeContext(t *testing.T) {
	t.Parallel()
	source := statusSignal + `
task "fixture_read" "lookup" {
  on = signal.fixture_status.run
  when = self.event.status == "ready"
  query = self.event.id
  timeout = "90s"
}

judge "typesafe_choice" "triage" {
  on = task.fixture_read.lookup.succeeded
  when = self.event.id == "issue-1" && self.result.answer == "ok" && task.fixture_read.lookup.answer == "ok"
  text = "${self.event.id}:${self.result.answer}:${task.fixture_read.lookup.answer}"
  criteria = "triage task output"
  options = ["bug", "question", "other"]
  model = "gpt-4.1-2025-04-14"
}
`
	plan, path := compileTaskPlan(t, source)
	runner := &fakeTaskRunner{fn: func(_ context.Context, req spi.TaskRequest) (spi.TaskResult, error) {
		return spi.TaskResult{OperationID: req.OperationID, Status: spi.TaskStatusSucceeded, OutputJSON: []byte(`{"answer":"ok"}`)}, nil
	}}
	eval := &fakeJudgeEvaluator{fn: func(_ context.Context, req spi.JudgeRequest) (protocol.JudgeResultEnvelope, error) {
		return answeredChoiceEnvelope(req, "bug", map[string]float64{"bug": 0.9, "question": 0.1}), nil
	}}
	pool := newJudgePool(t, judgepool.PoolConfig{MaxConcurrency: 1, DefaultTimeout: time.Second, CacheSize: 0})
	st := store.NewMemStore()
	t.Cleanup(func() { must(t, st.Close()) })
	log := &effectsLog{}
	e := newEngine(t, engine.EngineConfig{
		Store: st, Collectors: &collectorLog{}, Runner: localRunner(t, log), Tasks: runner,
		JudgePool: pool, JudgeResolver: fixedChoiceResolver(eval, policy.EndpointLocal, "localhost"), Now: epoch,
	})
	seedJudgeUnit(t, st, unitA, path, plan, "/", store.VisibilityPublic)
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	must(t, e.LoadUnit(ctx, unitA, path, plan))
	must(t, e.IngestEvent(ctx, unitA, statusEvent(t, "ev-task-judge", "issue-1", "ready", 1, epoch())))
	must(t, e.WaitTaskIdle(ctx))
	must(t, e.WaitJudgeIdle(ctx))

	if got := eval.calls.Load(); got != 1 {
		t.Fatalf("evaluator calls = %d, want 1", got)
	}
	requests := eval.receivedRequests()
	if len(requests) != 1 || requests[0].Text != "issue-1:ok:ok" {
		t.Fatalf("judge requests = %+v, want one with text %q", requests, "issue-1:ok:ok")
	}
	record := readState[engine.JudgeTelemetryRecord](t, st, "judge_result",
		persistedID(unitA, "judge.typesafe_choice.triage", "issue-1"), engine.KeyJudgeResult)
	if record.Outcome != protocol.JudgeOutcomeAnswered {
		t.Fatalf("judge telemetry outcome = %q, want answered", record.Outcome)
	}
}

func TestTaskWire_QC002SleepWakeStale(t *testing.T) {
	t.Parallel()
	plan, path := compileTaskPlan(t, taskSuccessRules)
	started := make(chan spi.TaskRequest, 1)
	release := make(chan struct{})
	var calls atomic.Int32
	runner := &fakeTaskRunner{fn: func(ctx context.Context, req spi.TaskRequest) (spi.TaskResult, error) {
		if calls.Add(1) == 1 {
			started <- req
			select {
			case <-release:
			case <-ctx.Done():
				return spi.TaskResult{OperationID: req.OperationID, Status: spi.TaskStatusTimeout}, ctx.Err()
			}
		}
		return spi.TaskResult{OperationID: req.OperationID, Status: spi.TaskStatusSucceeded, OutputJSON: []byte(taskSuccessBody)}, nil
	}}
	e, st, log := newTaskEngine(t, runner)
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	must(t, e.LoadUnit(ctx, unitA, path, plan))
	must(t, e.IngestEvent(ctx, unitA, statusEvent(t, "ev-sleep-wake", resource, "ready", 1, epoch())))
	first := awaitTaskStart(t, ctx, started)
	must(t, e.SleepUnit(ctx, unitA, "sleep before completion"))
	must(t, e.WakeUnit(ctx, unitA, "wake before stale result"))
	close(release)
	must(t, e.WaitTaskIdle(ctx))

	original := readState[engine.TaskTelemetryRecord](t, st, "task_result",
		persistedID(unitA, taskLookupAddr, resource), engine.TaskAuditStateKey(first.OperationID))
	if original.Status != spi.TaskStatusStale {
		t.Fatalf("pre-sleep task audit status = %q, want stale", original.Status)
	}
	requireEffects(t, log, resource, "fixture_merge", 0)
	requireEffects(t, log, resource, "fixture_alert", 0)

	must(t, e.IngestEvent(ctx, unitA, statusEvent(t, "ev-after-wake", resource, "ready", 1, epoch())))
	must(t, e.WaitTaskIdle(ctx))
	if latest := readTaskTelemetry(t, st, resource); latest.Status != spi.TaskStatusSucceeded {
		t.Fatalf("post-wake task telemetry status = %q, want succeeded", latest.Status)
	}
	if got := len(runner.recorded()); got != 2 {
		t.Fatalf("task requests after wake = %d, want 2 total", got)
	}
	requireEffects(t, log, resource, "fixture_merge", 1)
	requireEffects(t, log, resource, "fixture_alert", 0)
}

func TestTaskWire_QC003UnchangedBaseline(t *testing.T) {
	t.Parallel()
	source := statusSignal + `
task "fixture_read" "lookup" {
  on = signal.fixture_status.run
  when = self.event.rev == 1
  query = self.event.id
  timeout = "90s"
}

gate "issue_tracker" {
  key_by = string
  on "issue" {
    from = signal.fixture_status.run
    key = self.event.id
  }
  merge {
    title = latest_by_revision(on.issue.rev, on.issue.title)
    open = latest_by_revision(on.issue.rev, on.issue.open)
  }
  derived {
    active = open == true
  }
}

reflex "fixture_merge" "draft" {
  on = task.fixture_read.lookup.succeeded
  subject = self.key
  require {
    condition = gate.issue_tracker[self.key].active
    unchanged = [gate.issue_tracker[self.key].title]
  }
}
`
	plan, path := compileTaskPlan(t, source)
	runCase := func(t *testing.T, secondTitle, secondStatus string, want int) {
		t.Helper()
		started := make(chan spi.TaskRequest, 1)
		release := make(chan struct{})
		runner := &fakeTaskRunner{fn: func(ctx context.Context, req spi.TaskRequest) (spi.TaskResult, error) {
			started <- req
			select {
			case <-release:
				return spi.TaskResult{OperationID: req.OperationID, Status: spi.TaskStatusSucceeded, OutputJSON: []byte(taskSuccessBody)}, nil
			case <-ctx.Done():
				return spi.TaskResult{OperationID: req.OperationID, Status: spi.TaskStatusTimeout}, ctx.Err()
			}
		}}
		e, _, log := newTaskEngine(t, runner)
		ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
		defer cancel()
		must(t, e.LoadUnit(ctx, unitA, path, plan))
		must(t, e.IngestEvent(ctx, unitA, taskIssueEvent(t, "ev-title-1", resource, "A", true, 1, "ready", epoch())))
		awaitTaskStart(t, ctx, started)
		must(t, e.IngestEvent(ctx, unitA, taskIssueEvent(t, "ev-title-2", resource, secondTitle, true, 2, secondStatus, epoch())))
		close(release)
		must(t, e.WaitTaskIdle(ctx))
		requireEffects(t, log, resource, "fixture_merge", want)
	}
	t.Run("changed_dependency_suppresses", func(t *testing.T) {
		runCase(t, "B", "update", 0)
	})
	t.Run("unchanged_dependency_fires", func(t *testing.T) {
		runCase(t, "A", "comment", 1)
	})
}

func TestTaskWire_QC004LargeRevisionExact(t *testing.T) {
	t.Parallel()
	source := statusSignal + `
task "fixture_read" "lookup" {
  on = signal.fixture_status.run
  when = self.event.status == "ready"
  query = self.event.id
  timeout = "90s"
}

gate "task_gate" {
  key_by = string
  on "lookup" {
    from = task.fixture_read.lookup.succeeded
    key = self.event.id
  }
  merge {
    rev = latest_by_revision(on.lookup.rev, on.lookup.rev)
    answer = latest_by_revision(on.lookup.rev, on.lookup.answer)
  }
  derived {
    ready = answer != ""
  }
}

reflex "fixture_merge" "large_result" {
  on = task.fixture_read.lookup.succeeded
  subject = self.result.answer
  when = self.result.rev > 9007199254740992
}
`
	plan, path := compileTaskPlan(t, source)
	var calls atomic.Int32
	runner := &fakeTaskRunner{fn: func(_ context.Context, req spi.TaskRequest) (spi.TaskResult, error) {
		output := `{"answer":"first","rev":9007199254740992}`
		if calls.Add(1) == 2 {
			output = `{"answer":"second","rev":9007199254740993}`
		}
		return spi.TaskResult{OperationID: req.OperationID, Status: spi.TaskStatusSucceeded, OutputJSON: []byte(output)}, nil
	}}
	e, st, log := newTaskEngine(t, runner)
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	must(t, e.LoadUnit(ctx, unitA, path, plan))
	must(t, e.IngestEvent(ctx, unitA, statusEvent(t, "ev-big-1", resource, "ready", 1, epoch())))
	must(t, e.WaitTaskIdle(ctx))
	gateID := persistedID(unitA, "gate.task_gate", resource)
	first := readState[gatedomain.GateState](t, st, "gate", gateID, gategen.KeyGateDomainState)
	if first.Conflict || first.Slots["rev"].Rev != 9007199254740992 || string(first.Slots["rev"].ValueJSON) != "9007199254740992" {
		t.Fatalf("first gate revision = %+v conflict=%v, want exact 9007199254740992", first.Slots["rev"], first.Conflict)
	}
	must(t, e.IngestEvent(ctx, unitA, statusEvent(t, "ev-big-2", resource, "ready", 2, epoch())))
	must(t, e.WaitTaskIdle(ctx))
	second := readState[gatedomain.GateState](t, st, "gate", gateID, gategen.KeyGateDomainState)
	if second.Conflict {
		t.Fatalf("large revisions produced gate conflict: %+v", second)
	}
	revSlot, revOK := second.Slots["rev"]
	answerSlot, answerOK := second.Slots["answer"]
	if !revOK || !revSlot.HasRev || revSlot.Rev != 9007199254740993 || string(revSlot.ValueJSON) != "9007199254740993" {
		t.Fatalf("gate rev slot = %+v (ok=%v), want exact 9007199254740993", revSlot, revOK)
	}
	if !answerOK || !answerSlot.HasRev || answerSlot.Rev != 9007199254740993 || string(answerSlot.ValueJSON) != `"second"` {
		t.Fatalf("gate answer slot = %+v (ok=%v), want second at exact revision", answerSlot, answerOK)
	}
	writes, _ := log.snapshot()
	if len(writes) != 1 || writes[0].ActionType != "fixture_merge" {
		t.Fatalf("task reflex writes = %+v, want one fixture_merge", writes)
	}
	var payload map[string]any
	must(t, json.Unmarshal(writes[0].PayloadJSON, &payload))
	if payload["subject"] != "second" {
		t.Fatalf("reflex subject = %v, want second from larger self.result", payload["subject"])
	}
}

func TestTaskWire_QC005StopWaitsForTaskAudit(t *testing.T) {
	t.Parallel()
	plan, path := compileTaskPlan(t, taskSuccessRules)
	started := make(chan spi.TaskRequest, 1)
	var calls atomic.Int32
	runner := &fakeTaskRunner{fn: func(ctx context.Context, req spi.TaskRequest) (spi.TaskResult, error) {
		if calls.Add(1) == 1 {
			started <- req
			<-ctx.Done()
			return spi.TaskResult{
				OperationID: req.OperationID, Status: spi.TaskStatusFailed, ErrorMessage: ctx.Err().Error(),
			}, ctx.Err()
		}
		return spi.TaskResult{OperationID: req.OperationID, Status: spi.TaskStatusSucceeded, OutputJSON: []byte(taskSuccessBody)}, nil
	}}
	base := store.NewMemStore()
	t.Cleanup(func() { must(t, base.Close()) })
	saveEntered := make(chan struct{})
	saveRelease := make(chan struct{})
	var saveOnce sync.Once
	wrapped := &saveHookStore{
		Store: base,
		before: func(ctx context.Context, actorType, _ string, _ actorrt.StateManager) error {
			if actorType != "task_result" {
				return nil
			}
			saveOnce.Do(func() { close(saveEntered) })
			select {
			case <-saveRelease:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		},
	}
	log := &effectsLog{}
	e := newEngine(t, engine.EngineConfig{
		Store: wrapped, Collectors: &collectorLog{}, Runner: localRunner(t, log), Tasks: runner, Now: epoch,
	})
	ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
	defer cancel()
	must(t, e.LoadUnit(ctx, unitA, path, plan))
	must(t, e.IngestEvent(ctx, unitA, statusEvent(t, "ev-stop-wait", resource, "ready", 1, epoch())))
	first := awaitTaskStart(t, ctx, started)

	stopCtx, stopCancel := newDoneSignalContext(ctx)
	defer stopCancel()
	stopDone := make(chan error, 1)
	go func() { stopDone <- e.Stop(stopCtx) }()
	select {
	case <-saveEntered:
	case err := <-stopDone:
		t.Fatalf("Stop returned before the task audit save began: %v", err)
	case <-ctx.Done():
		t.Fatalf("timed out waiting for task audit save: %v", ctx.Err())
	}
	select {
	case <-stopCtx.done:
	case err := <-stopDone:
		t.Fatalf("Stop returned without waiting for the in-flight task: %v", err)
	case <-ctx.Done():
		t.Fatalf("timed out waiting for Stop to reach the task gate: %v", ctx.Err())
	}
	select {
	case err := <-stopDone:
		t.Fatalf("Stop returned while the task audit save was blocked: %v", err)
	default:
	}
	close(saveRelease)
	select {
	case err := <-stopDone:
		must(t, err)
	case <-ctx.Done():
		t.Fatalf("Stop did not return after releasing task audit save: %v", ctx.Err())
	}

	audit := readState[engine.TaskTelemetryRecord](t, base, "task_result",
		persistedID(unitA, taskLookupAddr, resource), engine.TaskAuditStateKey(first.OperationID))
	if audit.Status != spi.TaskStatusFailed {
		t.Fatalf("durable task audit status = %q, want failed", audit.Status)
	}
	requireEffects(t, log, resource, "fixture_merge", 0)
	requireEffects(t, log, resource, "fixture_alert", 0)

	must(t, e.Start(ctx))
	must(t, e.IngestEvent(ctx, unitA, statusEvent(t, "ev-stop-restart", resource, "ready", 1, epoch())))
	must(t, e.WaitTaskIdle(ctx))
	if got := len(runner.recorded()); got != 2 {
		t.Fatalf("task requests after restart = %d, want 2 total", got)
	}
	requireEffects(t, log, resource, "fixture_merge", 1)
	requireEffects(t, log, resource, "fixture_alert", 0)
}

func TestTaskWire_QC006InternalTaskTriggers(t *testing.T) {
	t.Parallel()
	t.Run("reflex_receipt_and_nonmatching", func(t *testing.T) {
		source := statusSignal + `
reflex "fixture_merge" "trigger" {
  on = signal.fixture_status.run
  when = self.event.status == "ready"
  subject = self.key
}
reflex "fixture_alert" "other" {
  on = signal.fixture_status.run
  when = self.event.status == "other"
  subject = self.key
}
task "fixture_read" "lookup" {
  on = reflex.fixture_merge.trigger.succeeded
  query = self.event.resource_key
  timeout = "90s"
}
`
		plan, path := compileTaskPlan(t, source)
		runner := &fakeTaskRunner{}
		e, _, log := newTaskEngine(t, runner)
		ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
		defer cancel()
		must(t, e.LoadUnit(ctx, unitA, path, plan))
		must(t, e.IngestEvent(ctx, unitA, statusEvent(t, "ev-other-reflex", resource, "other", 1, epoch())))
		must(t, e.WaitTaskIdle(ctx))
		if got := len(runner.recorded()); got != 0 {
			t.Fatalf("nonmatching reflex receipt dispatched %d tasks, want 0", got)
		}
		requireEffects(t, log, resource, "fixture_alert", 1)
		requireEffects(t, log, resource, "fixture_merge", 0)

		must(t, e.IngestEvent(ctx, unitA, statusEvent(t, "ev-ready-reflex", resource, "ready", 1, epoch())))
		must(t, e.WaitTaskIdle(ctx))
		requests := runner.recorded()
		if len(requests) != 1 {
			t.Fatalf("reflex receipt task requests = %d, want 1", len(requests))
		}
		req := requests[0]
		if req.Causal.ResourceKey != resource || !strings.HasPrefix(req.Causal.EventID, "reflex.succeeded:") ||
			!strings.Contains(req.Causal.EventID, "reflex.fixture_merge.trigger") {
			t.Fatalf("reflex receipt task request = %+v, want resource and reflex source event", req)
		}
		var payload map[string]any
		must(t, json.Unmarshal(req.PayloadJSON, &payload))
		if payload["query"] != resource {
			t.Fatalf("reflex receipt task query = %v, want %q", payload["query"], resource)
		}
		requireEffects(t, log, resource, "fixture_merge", 1)
		requireEffects(t, log, resource, "fixture_alert", 1)
	})

	t.Run("timeout_expiry_and_nonmatching", func(t *testing.T) {
		source := statusSignal + `
gate "timeout_gate" {
  key_by = string
  on "status" {
    from = signal.fixture_status.run
    key = self.event.id
  }
  merge {
    status = latest_by_revision(on.status.rev, on.status.status)
  }
  derived {
    active = status == "ready"
  }
}
timeout "sla" {
  while = gate.timeout_gate.active
  after = "30m"
}
task "fixture_read" "lookup" {
  on = timeout.sla.expired
  query = self.event.resource_key
  timeout = "90s"
}
`
		plan, path := compileTaskPlan(t, source)
		runner := &fakeTaskRunner{}
		st := store.NewMemStore()
		t.Cleanup(func() { must(t, st.Close()) })
		now := epoch()
		log := &effectsLog{}
		e := newEngine(t, engine.EngineConfig{
			Store: st, Collectors: &collectorLog{}, Runner: localRunner(t, log), Tasks: runner,
			Now: func() time.Time { return now },
		})
		ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
		defer cancel()
		must(t, e.LoadUnit(ctx, unitA, path, plan))
		must(t, e.IngestEvent(ctx, unitA, statusEvent(t, "ev-queued-timeout", resource, "queued", 1, now)))
		must(t, e.TickNow(ctx))
		must(t, e.IngestEvent(ctx, unitA, statusEvent(t, "ev-arm-timeout", resource, "ready", 2, now)))
		must(t, e.TickNow(ctx))
		must(t, e.WaitTaskIdle(ctx))
		if got := len(runner.recorded()); got != 0 {
			t.Fatalf("nonmatching timeout dispatched %d tasks, want 0", got)
		}

		now = now.Add(after)
		must(t, e.TickNow(ctx))
		must(t, e.WaitTaskIdle(ctx))
		requests := runner.recorded()
		if len(requests) != 1 {
			t.Fatalf("timeout expiry task requests = %d, want 1", len(requests))
		}
		req := requests[0]
		if req.Causal.ResourceKey != resource || !strings.HasPrefix(req.Causal.EventID, "timeout:") ||
			!strings.Contains(req.Causal.EventID, "timeout.sla") {
			t.Fatalf("timeout expiry task request = %+v, want resource and timeout source event", req)
		}
		var payload map[string]any
		must(t, json.Unmarshal(req.PayloadJSON, &payload))
		if payload["query"] != resource {
			t.Fatalf("timeout expiry task query = %v, want %q", payload["query"], resource)
		}
	})
}

func TestTaskWire_QC008LateSuccessDeadline(t *testing.T) {
	t.Parallel()
	source := strings.Replace(taskSuccessRules, `timeout = "90s"`, `timeout = "50ms"`, 1)
	plan, path := compileTaskPlan(t, source)
	runner := &fakeTaskRunner{fn: func(ctx context.Context, req spi.TaskRequest) (spi.TaskResult, error) {
		if req.Causal.EventID == "ev-late-success" {
			<-ctx.Done()
			return spi.TaskResult{OperationID: req.OperationID, Status: spi.TaskStatusSucceeded, OutputJSON: []byte(taskSuccessBody)}, nil
		}
		return spi.TaskResult{OperationID: req.OperationID, Status: spi.TaskStatusSucceeded, OutputJSON: []byte(taskSuccessBody)}, nil
	}}
	e, st, log := newTaskEngine(t, runner)
	var taskCompletions atomic.Int32
	e.SetInternalEventHookForTest(func(signalType, _ string, _ bool) {
		if signalType == "task" {
			taskCompletions.Add(1)
		}
	})
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	must(t, e.LoadUnit(ctx, unitA, path, plan))
	must(t, e.IngestEvent(ctx, unitA, statusEvent(t, "ev-late-success", resource, "ready", 1, epoch())))
	must(t, e.WaitTaskIdle(ctx))
	requests := runner.recorded()
	if len(requests) != 1 {
		t.Fatalf("late success task requests = %d, want 1", len(requests))
	}
	record := readState[engine.TaskTelemetryRecord](t, st, "task_result",
		persistedID(unitA, taskLookupAddr, resource), engine.TaskAuditStateKey(requests[0].OperationID))
	if record.Status != spi.TaskStatusTimeout {
		t.Fatalf("late success telemetry status = %q, want timeout", record.Status)
	}
	if taskCompletions.Load() != 0 {
		t.Fatalf("late success queued %d task completions, want 0", taskCompletions.Load())
	}
	requireEffects(t, log, resource, "fixture_merge", 0)
	requireEffects(t, log, resource, "fixture_alert", 0)

	must(t, e.IngestEvent(ctx, unitA, statusEvent(t, "ev-on-time-success", resource, "ready", 2, epoch())))
	must(t, e.WaitTaskIdle(ctx))
	if latest := readTaskTelemetry(t, st, resource); latest.Status != spi.TaskStatusSucceeded {
		t.Fatalf("on-time task telemetry status = %q, want succeeded", latest.Status)
	}
	if taskCompletions.Load() != 1 {
		t.Fatalf("on-time success queued %d task completions, want 1", taskCompletions.Load())
	}
	requireEffects(t, log, resource, "fixture_merge", 1)
	requireEffects(t, log, resource, "fixture_alert", 0)
}

func TestTaskWire_QC009WriteCoordinators(t *testing.T) {
	t.Parallel()
	e, _, _ := newTaskEngine(t, &fakeTaskRunner{})
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	waitCalls := make(chan string, 8)
	e.SetTaskWriteWaitHookForTest(func(key string) { waitCalls <- key })
	const key = "unit-a|task.fixture_read.lookup|org|repo#1"
	releaseHolder, err := e.AcquireTaskWriteForTest(ctx, key)
	must(t, err)

	waiterCtx, cancelWaiter := context.WithCancel(ctx)
	waiterDone := make(chan error, 1)
	go func() {
		release, acquireErr := e.AcquireTaskWriteForTest(waiterCtx, key)
		if acquireErr == nil {
			release()
		}
		waiterDone <- acquireErr
	}()
	select {
	case got := <-waitCalls:
		if got != key {
			t.Fatalf("write wait hook key = %q, want %q", got, key)
		}
	case <-ctx.Done():
		t.Fatalf("timed out waiting for contending write: %v", ctx.Err())
	}
	cancelWaiter()
	select {
	case err := <-waiterDone:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("canceled waiter error = %v, want context.Canceled", err)
		}
	case <-ctx.Done():
		t.Fatalf("timed out waiting for canceled write waiter: %v", ctx.Err())
	}

	acquired := make(chan struct{})
	releaseWaiter := make(chan struct{})
	waiter2Done := make(chan error, 1)
	go func() {
		release, acquireErr := e.AcquireTaskWriteForTest(ctx, key)
		if acquireErr != nil {
			waiter2Done <- acquireErr
			return
		}
		close(acquired)
		<-releaseWaiter
		release()
		waiter2Done <- nil
	}()
	select {
	case <-waitCalls:
	case <-ctx.Done():
		t.Fatalf("timed out waiting for second contending write: %v", ctx.Err())
	}
	select {
	case <-acquired:
		t.Fatal("task write waiter acquired while the same actor key was held")
	default:
	}
	releaseHolder()
	select {
	case <-acquired:
	case err := <-waiter2Done:
		t.Fatalf("second write waiter returned before acquire: %v", err)
	case <-ctx.Done():
		t.Fatalf("timed out waiting for serialized write acquire: %v", ctx.Err())
	}
	close(releaseWaiter)
	select {
	case err := <-waiter2Done:
		must(t, err)
	case <-ctx.Done():
		t.Fatalf("timed out waiting for serialized write release: %v", ctx.Err())
	}
	if got := e.TaskWriteCoordinatorCountForTest(); got != 0 {
		t.Fatalf("task write coordinators after final release = %d, want 0", got)
	}
	for i := 0; i < 64; i++ {
		release, acquireErr := e.AcquireTaskWriteForTest(ctx, fmt.Sprintf("unique-actor-key-%d", i))
		must(t, acquireErr)
		release()
	}
	if got := e.TaskWriteCoordinatorCountForTest(); got != 0 {
		t.Fatalf("task write coordinators after unique keys = %d, want 0", got)
	}
}

func TestTaskWire_QC010ExternalTaskEnvelope(t *testing.T) {
	t.Parallel()
	source := statusSignal + `
task "fixture_read" "lookup" {
  on = signal.fixture_status.run
  when = self.event.status == "ready"
  query = self.event.id
  timeout = "90s"
}
reflex "fixture_merge" "after_task" {
  on = task.fixture_read.lookup.succeeded
  subject = self.key
}
`
	plan, path := compileTaskPlan(t, source)
	base := store.NewMemStore()
	t.Cleanup(func() { must(t, base.Close()) })
	host := &capturingCollectorHost{ready: make(chan spi.EventSink, 1)}
	runner := &fakeTaskRunner{}
	log := &effectsLog{}
	e := newEngine(t, engine.EngineConfig{
		Store: base, Collectors: host, Runner: localRunner(t, log), Tasks: runner, Now: epoch,
	})
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	must(t, e.LoadUnit(ctx, unitA, path, plan))
	sink := await(t, ctx, host.ready, "captured collector sink")
	forged := taskSignalEvent(t, "ev-forged-task", resource, taskLookupAddr+".succeeded", epoch())
	if err := e.IngestEvent(ctx, unitA, forged); !errors.Is(err, engine.ErrReservedTaskSignal) {
		t.Fatalf("public task envelope error = %v, want ErrReservedTaskSignal", err)
	}
	if err := sink(ctx, forged); !errors.Is(err, engine.ErrReservedTaskSignal) {
		t.Fatalf("collector task envelope error = %v, want ErrReservedTaskSignal", err)
	}
	must(t, e.WaitTaskIdle(ctx))
	if got := len(runner.recorded()); got != 0 {
		t.Fatalf("forged task envelopes dispatched %d tasks, want 0", got)
	}
	requireEffects(t, log, resource, "fixture_merge", 0)

	must(t, e.IngestEvent(ctx, unitA, statusEvent(t, "ev-real-task", resource, "ready", 1, epoch())))
	must(t, e.WaitTaskIdle(ctx))
	if got := len(runner.recorded()); got != 1 {
		t.Fatalf("real task requests = %d, want 1", got)
	}
	requireEffects(t, log, resource, "fixture_merge", 1)
}

func TestTaskWire_QC013DormantAdmissionRace(t *testing.T) {
	t.Parallel()
	plan, path := compileTaskPlan(t, taskSuccessRules)
	base := store.NewMemStore()
	t.Cleanup(func() { must(t, base.Close()) })
	blocking := &dormantBlockingStore{Store: base, entered: make(chan struct{}), release: make(chan struct{})}
	runner := &fakeTaskRunner{}
	log := &effectsLog{}
	e := newEngine(t, engine.EngineConfig{
		Store: blocking, Collectors: &collectorLog{}, Runner: localRunner(t, log), Tasks: runner, Now: epoch,
	})
	ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
	defer cancel()
	must(t, e.LoadUnit(ctx, unitA, path, plan))
	eventWaiting := make(chan struct{})
	var waitOnce sync.Once
	e.SetEventWaitHookForTest(func(unitID string) {
		if unitID == unitA {
			waitOnce.Do(func() { close(eventWaiting) })
		}
	})
	sleepDone := make(chan error, 1)
	go func() { sleepDone <- e.SleepUnit(ctx, unitA, "race sleep") }()
	select {
	case <-blocking.entered:
	case <-ctx.Done():
		t.Fatalf("timed out waiting for SleepUnit to pause before Dormant persistence: %v", ctx.Err())
	}
	ingestDone := make(chan error, 1)
	go func() {
		ingestDone <- e.IngestEvent(ctx, unitA, statusEvent(t, "ev-dormant-race", resource, "ready", 1, epoch()))
	}()
	select {
	case <-eventWaiting:
	case <-ctx.Done():
		t.Fatalf("timed out waiting for ready event at the admission gate: %v", ctx.Err())
	}
	close(blocking.release)
	select {
	case err := <-sleepDone:
		must(t, err)
	case <-ctx.Done():
		t.Fatalf("SleepUnit did not finish: %v", ctx.Err())
	}
	select {
	case err := <-ingestDone:
		must(t, err)
	case <-ctx.Done():
		t.Fatalf("waiting ingest did not finish: %v", ctx.Err())
	}
	must(t, e.WaitTaskIdle(ctx))
	if got := len(runner.recorded()); got != 0 {
		t.Fatalf("dormant admission race dispatched %d tasks, want 0", got)
	}
	requireEffects(t, log, resource, "fixture_merge", 0)

	must(t, e.WakeUnit(ctx, unitA, "race wake"))
	must(t, e.IngestEvent(ctx, unitA, statusEvent(t, "ev-after-race-wake", resource, "ready", 1, epoch())))
	must(t, e.WaitTaskIdle(ctx))
	if got := len(runner.recorded()); got != 1 {
		t.Fatalf("post-wake task requests = %d, want 1", got)
	}
	requireEffects(t, log, resource, "fixture_merge", 1)
}

func TestTaskWire_QC014GateTaskResultBindings(t *testing.T) {
	t.Parallel()
	source := statusSignal + `
task "fixture_read" "lookup" {
  on = signal.fixture_status.run
  when = self.event.status == "ready"
  query = self.event.id
  timeout = "90s"
}
gate "task_gate" {
  key_by = string
  on "lookup" {
    from = task.fixture_read.lookup.succeeded
    key = self.event.id
  }
  merge {
    answer = latest_by_revision(on.lookup.rev, on.lookup.answer)
    score = latest_by_revision(on.lookup.rev, on.lookup.score)
  }
  derived {
    confident = score > 0.5 && answer == "ok"
  }
}
reflex "fixture_merge" "rising_answer" {
  on = rising(gate.task_gate.confident)
  subject = task.fixture_read.lookup.answer
}
`
	plan, path := compileTaskPlan(t, source)
	e, st, log := newTaskEngine(t, &fakeTaskRunner{})
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	must(t, e.LoadUnit(ctx, unitA, path, plan))
	must(t, e.IngestEvent(ctx, unitA, statusEvent(t, "ev-gate-task", resource, "ready", 1, epoch())))
	must(t, e.WaitTaskIdle(ctx))
	gateState := readState[gatedomain.GateState](t, st, "gate",
		persistedID(unitA, "gate.task_gate", resource), gategen.KeyGateDomainState)
	if gateState.Pins["confident"] != gatedomain.TriTrue {
		t.Fatalf("gate confident pin = %v, want TriTrue (state=%+v)", gateState.Pins["confident"], gateState)
	}
	writes, _ := log.snapshot()
	if len(writes) != 1 || writes[0].ActionType != "fixture_merge" {
		t.Fatalf("rising-gate reflex writes = %+v, want one fixture_merge", writes)
	}
	var payload map[string]any
	must(t, json.Unmarshal(writes[0].PayloadJSON, &payload))
	if payload["subject"] != "ok" {
		t.Fatalf("rising-gate reflex subject = %v, want ok from task namespace", payload["subject"])
	}
}

func TestTaskWire_QC015ParenthesizedTaskTrigger(t *testing.T) {
	t.Parallel()
	const (
		plainSignalOn = "on = signal.fixture_status.run"
		plainTaskOn   = "on = task.fixture_read.lookup.succeeded"
		parenSignalOn = "on = (signal.fixture_status.run)"
		parenTaskOn   = "on = (task.fixture_read.lookup.succeeded)"
	)
	cases := []struct {
		name string
		src  string
	}{
		{
			name: "parenthesized_signal_task",
			src:  strings.Replace(taskSuccessRules, plainSignalOn, parenSignalOn, 1),
		},
		{
			name: "parenthesized_success_listener",
			src:  strings.Replace(taskSuccessRules, plainTaskOn, parenTaskOn, 1),
		},
		{
			name: "both",
			src: strings.Replace(
				strings.Replace(taskSuccessRules, plainSignalOn, parenSignalOn, 1),
				plainTaskOn, parenTaskOn, 1,
			),
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			plan, path := compileTaskPlan(t, tc.src)
			runner := &fakeTaskRunner{}
			e, st, log := newTaskEngine(t, runner)
			ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
			defer cancel()
			must(t, e.LoadUnit(ctx, unitA, path, plan))
			must(t, e.IngestEvent(ctx, unitA, statusEvent(t, "ev-parenthesized", resource, "ready", 1, epoch())))
			must(t, e.WaitTaskIdle(ctx))
			if got := len(runner.recorded()); got != 1 {
				t.Fatalf("parenthesized trigger task requests = %d, want 1", got)
			}
			gateState := readState[gatedomain.GateState](t, st, "gate",
				persistedID(unitA, "gate.task_gate", resource), gategen.KeyGateDomainState)
			if gateState.Pins["confident"] != gatedomain.TriTrue {
				t.Fatalf("gate confident pin = %v, want TriTrue (state=%+v)", gateState.Pins["confident"], gateState)
			}
			requireEffects(t, log, resource, "fixture_merge", 1)
			requireEffects(t, log, resource, "fixture_alert", 0)
		})
	}
}

func TestTaskWire_QC017NativeTriggerScope(t *testing.T) {
	t.Parallel()
	const fixture = `gate "status" {
  key_by = string
  on "status" {
    from = signal.fixture_status.run
    key = self.event.id
  }
  merge {
    status = latest_by_revision(on.status.rev, on.status.status)
  }
  derived {
    active = status == "ready"
  }
}
timeout "sla" {
  while = gate.status.active
  after = "30m"
}
task "fixture_read" "lookup" {
  on = TRIGGER
  query = QUERY
  timeout = "90s"
}
`
	const key = "issue-1"
	cases := []struct {
		name    string
		trigger string
		query   string
		timeout bool
	}{
		{name: "rising_literal_control", trigger: "rising(gate.status.active)", query: `"ready"`},
		{name: "rising_bound_gate", trigger: "rising(gate.status.active)", query: "gate.status.status"},
		{name: "rising_parenthesized_bound_gate", trigger: "rising((gate.status.active))", query: "gate.status.status"},
		{name: "timeout_literal_control", trigger: "timeout.sla.expired", query: `"ready"`, timeout: true},
		{name: "timeout_bound_gate", trigger: "timeout.sla.expired", query: "gate.status.status", timeout: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			source := statusSignal + "\n" + strings.NewReplacer("TRIGGER", tc.trigger, "QUERY", tc.query).Replace(fixture)
			plan, path := compileTaskPlan(t, source)
			runner := &fakeTaskRunner{}
			st := store.NewMemStore()
			t.Cleanup(func() { must(t, st.Close()) })
			log := &effectsLog{}
			now := epoch()
			e := newEngine(t, engine.EngineConfig{
				Store: st, Collectors: &collectorLog{}, Runner: localRunner(t, log), Tasks: runner,
				Now: func() time.Time { return now },
			})
			ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
			defer cancel()
			must(t, e.LoadUnit(ctx, unitA, path, plan))
			must(t, e.IngestEvent(ctx, unitA, statusEvent(t, "ev-native-scope", key, "ready", 1, now)))
			if tc.timeout {
				now = now.Add(after)
				must(t, e.TickNow(ctx))
			}
			must(t, e.WaitTaskIdle(ctx))
			requests := runner.recorded()
			if len(requests) != 1 {
				t.Fatalf("%s task requests = %d, want 1", tc.trigger, len(requests))
			}
			req := requests[0]
			if req.Causal.ResourceKey != key {
				t.Fatalf("%s task key = %q, want %q", tc.trigger, req.Causal.ResourceKey, key)
			}
			var payload map[string]any
			must(t, json.Unmarshal(req.PayloadJSON, &payload))
			if payload["query"] != "ready" {
				t.Fatalf("%s task query = %v, want ready", tc.trigger, payload["query"])
			}
			audit := readState[engine.TaskTelemetryRecord](t, st, "task_result",
				persistedID(unitA, taskLookupAddr, key), engine.TaskAuditStateKey(req.OperationID))
			if audit.Status != spi.TaskStatusSucceeded {
				t.Fatalf("%s task audit status = %q, want succeeded", tc.trigger, audit.Status)
			}
		})
	}
}
