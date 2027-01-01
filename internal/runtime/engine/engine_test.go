package engine_test

import (
	"context"
	"errors"
	"fmt"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lonegunmanb/nerv/contracts/actors"
	gatedomain "github.com/lonegunmanb/nerv/internal/actor/gate/domain"
	"github.com/lonegunmanb/nerv/internal/actor/gen/gate"
	"github.com/lonegunmanb/nerv/internal/actor/gen/reflex"
	"github.com/lonegunmanb/nerv/internal/actor/gen/timeout"
	reflexdomain "github.com/lonegunmanb/nerv/internal/actor/reflex/domain"
	timeoutdomain "github.com/lonegunmanb/nerv/internal/actor/timeout/domain"
	"github.com/lonegunmanb/nerv/internal/actorrt"
	"github.com/lonegunmanb/nerv/internal/lang"
	"github.com/lonegunmanb/nerv/internal/protocol"
	"github.com/lonegunmanb/nerv/internal/replay"
	"github.com/lonegunmanb/nerv/internal/runtime/engine"
	"github.com/lonegunmanb/nerv/internal/runtime/local"
	"github.com/lonegunmanb/nerv/internal/spi"
	"github.com/lonegunmanb/nerv/internal/store"
	"github.com/zclconf/go-cty/cty"
)

const (
	unitA      = "unit-a"
	unitB      = "unit-b"
	resource   = "org|repo#1"
	gateAddr   = "gate.pr_auto_merge"
	timerAddr  = "timeout.sla"
	mergeAddr  = "reflex.fixture_merge.merge"
	signalAddr = "signal.fixture_status.run"
	after      = 30 * time.Minute
	repeat     = 12 * time.Hour
)

func TestEngine_CollectorSpecCarriesConfiguredPollInterval(t *testing.T) {
	source := fmt.Sprintf(strings.Replace(engineRules, statusSignal, `signal "fixture_status" "run" { poll_interval = "37ms" }
`, 1), "")
	plan, path := compilePlan(t, source)
	if len(plan.Signals) != 1 || plan.Signals[0].PollIntervalNS != int64(37*time.Millisecond) {
		t.Fatalf("compiled signal interval = %+v", plan.Signals)
	}
	collectors := &collectorLog{}
	st := store.NewMemStore()
	t.Cleanup(func() { must(t, st.Close()) })
	e := newEngine(t, engine.EngineConfig{Store: st, Collectors: collectors, Runner: localRunner(t, &effectsLog{}), Now: epoch})
	must(t, e.LoadUnit(t.Context(), unitA, path, plan))
	if len(collectors.specs) != 1 || collectors.specs[0].PollInterval != 37*time.Millisecond {
		t.Fatalf("collector specs = %+v, want PollInterval 37ms", collectors.specs)
	}
}

func TestEngine_Adversarial(t *testing.T) {
	// Probe 1: RepeatAndPoison and ReminderRollback cover rearm, stale preconditions, and failed dispatch rollback.
	// Probe 2: UnitIsolation collides gate addresses, event IDs, and a resource key containing a pipe.
	// Probe 3: RetireFromCollector exercises the real collector sink and observes durable archive, callback, and Stop independently.
	// Probe 4: LoadRollback and Lifecycle verify partial start rollback, archive refusal, and repeat Start/Stop.
	// Probe 5: ColdRestart reopens real SQLite with fresh routes, recovers durable work, and proves forbidden writes stay at zero.
	for _, driver := range []string{"MemStore", "SQLiteStore"} {
		t.Run(driver, func(t *testing.T) {
			t.Parallel()
			withStore := func(test func(*testing.T, store.Store)) func(*testing.T) {
				return func(t *testing.T) {
					s, _ := openStore(t, driver)
					test(t, s)
				}
			}
			t.Run("RepeatAndPoison", withStore(testRepeatAndPoison))
			t.Run("ReminderRollback", withStore(testReminderRollback))
			t.Run("ReminderRollbackRace", withStore(testReminderRollbackRace))
			t.Run("UnitIsolation", withStore(testUnitIsolation))
			t.Run("RetireFromCollector", withStore(testRetireFromCollector))
			t.Run("RetireStopBarrier", withStore(testRetireStopBarrier))
			t.Run("LoadRollback", withStore(testLoadRollback))
			t.Run("Lifecycle", withStore(testLifecycle))
			t.Run("ColdRestart", func(t *testing.T) {
				s, reopen := openStore(t, driver)
				testColdRestart(t, s, reopen)
			})
		})
	}
}

// A fresh engine uses the same MemStore's committed data. For SQLite it must use
// a new connection to the same file, so no in-memory state can satisfy recovery.
func openStore(t *testing.T, driver string) (store.Store, func() store.Store) {
	t.Helper()
	if driver == "MemStore" {
		s := store.NewMemStore()
		t.Cleanup(func() { must(t, s.Close()) })
		return s, func() store.Store { return s }
	}
	path := filepath.Join(t.TempDir(), "engine.sqlite")
	s, err := local.OpenSQLiteStore(t.Context(), path)
	must(t, err)
	t.Cleanup(func() { must(t, s.Close()) })
	return s, func() store.Store {
		must(t, s.Close())
		s, err = local.OpenSQLiteStore(t.Context(), path)
		must(t, err)
		return s
	}
}

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func stateManager(t *testing.T, s store.StateStore, actorType, id string) actorrt.StateManager {
	t.Helper()
	sm, err := s.StateManager(actorType, id)
	must(t, err)
	return sm
}

func readState[T any](t *testing.T, s store.StateStore, actorType, id, key string) T {
	t.Helper()
	var value T
	must(t, stateManager(t, s, actorType, id).Get(t.Context(), key, &value))
	return value
}

func due(t *testing.T, ctx context.Context, s store.ReminderStore, at time.Time) []store.ReminderRecord {
	t.Helper()
	rows, err := s.ListDueReminders(ctx, at)
	must(t, err)
	return rows
}

func onlyReminder(t *testing.T, s store.ReminderStore, through time.Time, typ, id, name string) store.ReminderRecord {
	t.Helper()
	var matches []store.ReminderRecord
	for _, row := range due(t, t.Context(), s, through) {
		if row.ActorType == typ && row.ActorID == id && row.Name == name {
			matches = append(matches, row)
		}
	}
	if len(matches) != 1 {
		t.Fatalf("reminders for %s/%s/%s at %s: got %v, want exactly one", typ, id, name, through, matches)
	}
	return matches[0]
}

func assertNoReminder(t *testing.T, s store.ReminderStore, through time.Time, typ, id, name string) {
	t.Helper()
	for _, row := range due(t, t.Context(), s, through) {
		if row.ActorType == typ && row.ActorID == id && row.Name == name {
			t.Fatalf("unexpected persisted reminder: %+v", row)
		}
	}
}

func epoch() time.Time { return time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC) }

// The storage/wire contract uses lengths in bytes; the key is the entire suffix.
func persistedID(unit, addr, key string) string {
	return fmt.Sprintf("%d:%s|%d:%s|%s", len(unit), unit, len(addr), addr, key)
}

const statusSignal = `signal "fixture_status" "run" {}`

const engineRules = statusSignal + `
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
timeout "sla" {
 while = gate.pr_auto_merge.active
 after = "30m"
 %s
}
reflex "fixture_merge" "merge" {
 on = rising(gate.pr_auto_merge.ready)
 subject = self.key
 require {
  condition = gate.pr_auto_merge.ready
  unchanged = [gate.pr_auto_merge.status]
 }
}
reflex "fixture_alert" "notice" {
 on = timeout.sla.expired
 subject = self.key
}
`

func compilePlan(t *testing.T, source string) (*lang.CompiledPlan, string) {
	t.Helper()
	dir := t.TempDir()
	path := filepath.Join(dir, "engine.nerv.hcl")
	must(t, os.WriteFile(path, []byte(source), 0o600))
	registry := lang.NewSchemaRegistry()
	must(t, registry.Register(lang.BlockSchema{
		Kind: lang.KindSignal, Provider: "fixture", TypeName: "fixture_status", Execution: spi.ExecutionPureNetworkIO,
		Outputs: map[string]cty.Type{"id": cty.String, "rev": cty.Number, "status": cty.String},
	}))
	for _, tc := range []struct {
		typ  string
		mode spi.IdempotencyClass
	}{
		{"fixture_merge", spi.IdempotencyIdempotent}, {"fixture_alert", spi.IdempotencyIdempotent},
		{"fixture_reconcile", spi.IdempotencyReconcilable}, {"fixture_once", spi.IdempotencyNonReplayable},
	} {
		must(t, registry.Register(lang.BlockSchema{
			Kind: lang.KindReflex, Provider: "fixture", TypeName: tc.typ, Execution: spi.ExecutionPureNetworkIO, Idempotency: tc.mode,
			Attributes: map[string]lang.AttrSchema{"subject": {Name: "subject", Type: cty.String, Required: true}},
		}))
	}
	plan, diags, err := lang.CompileDir(t.Context(), dir, registry, lang.ValidateOptions{})
	if err != nil || diags.HasErrors() || plan == nil || plan.PlanRevision == "" {
		t.Fatalf("compile engine fixture: err=%v diagnostics=%s", err, diags)
	}
	_, err = replay.NewExprEvaluator(plan)
	must(t, err)
	return plan, path
}

func statusEvent(t *testing.T, id, key, status string, rev int, at time.Time) protocol.EventEnvelope {
	t.Helper()
	ev := protocol.EventEnvelope{
		EventID: id, RootEventIDs: []string{id}, SignalType: "fixture_status", SignalName: "run", ResourceKey: key,
		ObservedAt: at, OccurredAt: &at, Payload: []byte(fmt.Sprintf(`{"id":%q,"rev":%d,"status":%q}`, key, rev, status)),
	}
	must(t, ev.Validate())
	return ev
}

func newEngine(t *testing.T, cfg engine.EngineConfig) *engine.Engine {
	t.Helper()
	e, err := engine.NewEngine(cfg)
	must(t, err)
	if e == nil {
		t.Fatal("NewEngine returned a nil engine")
	}
	t.Cleanup(func() { stopEngine(t, e) })
	return e
}

func stopEngine(t *testing.T, e *engine.Engine) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	must(t, e.Stop(ctx))
}

func requireUnit(t *testing.T, s store.Store, unitID string, want store.UnitStatus) store.UnitRecord {
	t.Helper()
	got, ok, err := s.GetUnit(t.Context(), unitID)
	must(t, err)
	if !ok || got.Status != want {
		t.Fatalf("unit %s: got %+v (exists=%v), want %s", unitID, got, ok, want)
	}
	return got
}

func seedUnit(t *testing.T, s store.Store, id, path string, plan *lang.CompiledPlan) store.UnitRecord {
	t.Helper()
	at := epoch().Add(-time.Hour)
	rec := store.UnitRecord{UnitID: id, SourcePath: path, PlanRevision: plan.PlanRevision, Status: store.UnitStatusActive,
		AuthzEpoch: 7, CreatedAt: at, UpdatedAt: at}
	must(t, s.UpsertUnit(t.Context(), rec))
	return rec
}

// Action effects are counted at the registered handler, below the real local runner.
type effectsLog struct {
	mu         sync.Mutex
	writes     []spi.ActionRequest
	reads      []string
	loseWrites map[string]bool // immutable after construction
}

func (l *effectsLog) Execute(_ context.Context, req spi.ActionRequest) (spi.ActionReceipt, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.writes = append(l.writes, req)
	if l.loseWrites[req.Causal.OperationID] {
		return spi.ActionReceipt{}, errors.New("fixture: receipt lost")
	}
	return spi.ActionReceipt{OperationID: req.Causal.OperationID, Status: spi.ActionStatusSucceeded}, nil
}

func (l *effectsLog) Reconcile(_ context.Context, op, remoteRef string) (spi.ActionReceipt, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.reads = append(l.reads, op)
	if remoteRef != "" {
		return spi.ActionReceipt{}, fmt.Errorf("fixture expected empty remote reference, got %q", remoteRef)
	}
	return spi.ActionReceipt{OperationID: op, Status: spi.ActionStatusSucceeded}, nil
}

func (l *effectsLog) snapshot() ([]spi.ActionRequest, []string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return slices.Clone(l.writes), slices.Clone(l.reads)
}

func requireEffects(t *testing.T, log *effectsLog, key, typ string, want int) {
	t.Helper()
	writes, _ := log.snapshot()
	count := 0
	for _, req := range writes {
		if req.Causal.ResourceKey == key && req.ActionType == typ {
			count++
		}
	}
	if count != want {
		t.Fatalf("%s writes for %q: got %d, want %d (all writes: %+v)", typ, key, count, want, writes)
	}
}

func localRunner(t *testing.T, log *effectsLog) *local.LocalActionRunner {
	t.Helper()
	runner, err := local.NewLocalActionRunner(local.ActionRunnerOptions{})
	must(t, err)
	for _, typ := range []string{"fixture_merge", "fixture_alert", "fixture_reconcile", "fixture_once"} {
		must(t, runner.RegisterHandler("fixture", typ, log))
	}
	return runner
}

func TestPersistentReminderScheduler_Validation(t *testing.T) {
	t.Run("constructor rejects nil dependencies", func(t *testing.T) {
		validReminders := store.NewMemStore()
		validStates := store.NewMemStore()
		cases := []struct {
			name      string
			reminders store.ReminderStore
			states    store.StateStore
		}{
			{name: "nil reminders", reminders: nil, states: validStates},
			{name: "nil states", reminders: validReminders, states: nil},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				scheduler, err := engine.NewPersistentReminderScheduler(tc.reminders, tc.states, epoch)
				if scheduler != nil {
					_ = scheduler.Schedule(t.Context(), "gate", "probe", "validation", time.Minute)
				}
				if err == nil {
					t.Fatal("NewPersistentReminderScheduler accepted a nil dependency")
				}
			})
		}
	})

	t.Run("schedule rejects invalid inputs without persistence", func(t *testing.T) {
		cases := []struct {
			name      string
			ctx       func(context.Context) context.Context
			actorType string
			actorID   string
			reminder  string
		}{
			{name: "canceled context", ctx: func(ctx context.Context) context.Context {
				canceled, cancel := context.WithCancel(ctx)
				cancel()
				return canceled
			}, actorType: "gate", actorID: "actor", reminder: "retry"},
			{name: "empty actor type", ctx: func(ctx context.Context) context.Context { return ctx }, actorType: "", actorID: "actor", reminder: "retry"},
			{name: "whitespace actor type", ctx: func(ctx context.Context) context.Context { return ctx }, actorType: " \t ", actorID: "actor", reminder: "retry"},
			{name: "empty actor id", ctx: func(ctx context.Context) context.Context { return ctx }, actorType: "gate", actorID: "", reminder: "retry"},
			{name: "whitespace actor id", ctx: func(ctx context.Context) context.Context { return ctx }, actorType: "gate", actorID: "\n", reminder: "retry"},
			{name: "empty reminder name", ctx: func(ctx context.Context) context.Context { return ctx }, actorType: "gate", actorID: "actor", reminder: ""},
			{name: "whitespace reminder name", ctx: func(ctx context.Context) context.Context { return ctx }, actorType: "gate", actorID: "actor", reminder: "  "},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				s := store.NewMemStore()
				scheduler, err := engine.NewPersistentReminderScheduler(s, s, epoch)
				must(t, err)
				err = scheduler.Schedule(tc.ctx(t.Context()), tc.actorType, tc.actorID, tc.reminder, time.Minute)
				if err == nil {
					t.Fatal("Schedule accepted invalid input")
				}
				if rows := due(t, t.Context(), s, epoch().Add(time.Hour)); len(rows) != 0 {
					t.Fatalf("invalid Schedule persisted reminders: %v", rows)
				}
			})
		}
	})
}

func TestPersistentReminderScheduler_CapturesCommittedTimeout(t *testing.T) {
	s := store.NewMemStore()
	at := epoch().In(time.FixedZone("fixture", 8*60*60)).Add(314 * time.Nanosecond)
	deadline := at.Add(42 * time.Minute)
	sm := stateManager(t, s, "timeout", "timer|一")
	must(t, sm.Set(t.Context(), timeout.KeyTimeoutDomainState, timeoutdomain.TimeoutState{Generation: 71, NextFireAt: &deadline}))
	must(t, sm.Save(t.Context()))
	if rows := due(t, t.Context(), s, deadline); len(rows) != 0 {
		t.Fatalf("fixture started with reminders: %v", rows)
	}
	scheduler, err := engine.NewPersistentReminderScheduler(s, s, func() time.Time { return at })
	must(t, err)
	err = scheduler.Schedule(t.Context(), "timeout", "timer|一", timeout.TimeoutDueReminder, time.Second)
	must(t, err)
	wantDue := deadline.UTC().Truncate(time.Microsecond)
	assertNoReminder(t, s, wantDue.Add(-time.Microsecond), "timeout", "timer|一", timeout.TimeoutDueReminder)
	row := onlyReminder(t, s, wantDue, "timeout", "timer|一", timeout.TimeoutDueReminder)
	if row.TickGen != 71 || row.DueAt != wantDue || row.UpdatedAt != at.UTC().Truncate(time.Microsecond) {
		t.Fatalf("wrong durable timeout: %+v", row)
	}
	must(t, scheduler.Schedule(t.Context(), "timeout", "timer|一", "other", time.Second))
	other := onlyReminder(t, s, at.Add(time.Second), "timeout", "timer|一", "other")
	if other.TickGen != 0 || other.DueAt != at.Add(time.Second).UTC().Truncate(time.Microsecond) {
		t.Fatalf("ordinary reminder did not use TTL: %+v", other)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := scheduler.Schedule(ctx, "timeout", "timer|一", timeout.TimeoutDueReminder, time.Hour); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled schedule: %v", err)
	}
	if got := onlyReminder(t, s, wantDue, "timeout", "timer|一", timeout.TimeoutDueReminder); got != row {
		t.Fatalf("canceled schedule changed reminder: %+v", got)
	}
	must(t, scheduler.Cancel(t.Context(), "timeout", "timer|一", timeout.TimeoutDueReminder))
	must(t, scheduler.Cancel(t.Context(), "timeout", "timer|一", timeout.TimeoutDueReminder))
	assertNoReminder(t, s, wantDue, "timeout", "timer|一", timeout.TimeoutDueReminder)
	if got := onlyReminder(t, s, wantDue, "timeout", "timer|一", "other"); got != other {
		t.Fatalf("cancel affected a sibling reminder: %+v", got)
	}
}

type reminderWriteFault struct {
	store.ReminderStore
	failNext error
}

func (s *reminderWriteFault) UpsertReminder(ctx context.Context, row store.ReminderRecord) error {
	if s.failNext != nil {
		err := s.failNext
		s.failNext = nil
		return err
	}
	return s.ReminderStore.UpsertReminder(ctx, row)
}

type blockingReminderStore struct {
	store.ReminderStore
	blockDueAt      time.Time
	rollbackEntered chan struct{}
	releaseRollback chan struct{}
	once            sync.Once
}

func (s *blockingReminderStore) UpsertReminder(ctx context.Context, row store.ReminderRecord) error {
	if row.DueAt.Equal(s.blockDueAt) {
		s.once.Do(func() {
			close(s.rollbackEntered)
			<-s.releaseRollback
		})
	}
	return s.ReminderStore.UpsertReminder(ctx, row)
}

func testReminderRollbackRace(t *testing.T, s store.Store) {
	ctx := t.Context()
	now := epoch()
	old := store.ReminderRecord{
		ActorType: "timeout",
		ActorID:   "timer|rollback-race",
		Name:      timeout.TimeoutDueReminder,
		DueAt:     now.Add(-time.Minute),
		UpdatedAt: now.Add(-time.Hour),
		TickGen:   7,
	}
	must(t, s.UpsertReminder(ctx, old))
	newDeadline := now.Add(repeat)
	sm := stateManager(t, s, old.ActorType, old.ActorID)
	must(t, sm.Set(ctx, timeout.KeyTimeoutDomainState, timeoutdomain.TimeoutState{Generation: 9, NextFireAt: &newDeadline}))
	must(t, sm.Save(ctx))

	blocking := &blockingReminderStore{
		ReminderStore:   s,
		blockDueAt:      old.DueAt,
		rollbackEntered: make(chan struct{}),
		releaseRollback: make(chan struct{}),
	}
	scheduler, err := engine.NewPersistentReminderScheduler(blocking, s, func() time.Time { return now })
	must(t, err)

	dispatchErr := errors.New("dispatch transient")
	pollDone := make(chan error, 1)
	go func() {
		_, pollErr := scheduler.PollDue(ctx, func(context.Context, store.ReminderRecord) error {
			return dispatchErr
		})
		pollDone <- pollErr
	}()

	await(t, ctx, blocking.rollbackEntered, "rollback upsert to pause")
	must(t, scheduler.Schedule(ctx, old.ActorType, old.ActorID, old.Name, repeat))
	close(blocking.releaseRollback)

	pollErr := await(t, ctx, pollDone, "PollDue to finish")
	if !errors.Is(pollErr, dispatchErr) {
		t.Fatalf("poll error: %v, want %v", pollErr, dispatchErr)
	}

	want := store.ReminderRecord{
		ActorType: old.ActorType,
		ActorID:   old.ActorID,
		Name:      old.Name,
		DueAt:     newDeadline,
		UpdatedAt: now,
		TickGen:   9,
	}
	if got := onlyReminder(t, s, newDeadline, old.ActorType, old.ActorID, old.Name); got != want {
		t.Fatalf("persisted after rollback race: got %+v, want %+v", got, want)
	}

	now = old.DueAt
	dispatched, err := scheduler.PollDue(ctx, func(context.Context, store.ReminderRecord) error {
		return errors.New("replacement dispatched at old DueAt")
	})
	must(t, err)
	if dispatched != 0 {
		t.Fatalf("poll at old DueAt dispatched %d reminders, want 0", dispatched)
	}
}

func testReminderRollback(t *testing.T, s store.Store) {
	for _, name := range []string{"NoReschedule", "SameKey", "SiblingKey", "FailedSchedule"} {
		t.Run(name, func(t *testing.T) { testReminderDispatchFailure(t, s, name) })
	}
	t.Run("WholeBatch", func(t *testing.T) { testReminderErrorBatch(t, s) })
}

func testReminderDispatchFailure(t *testing.T, s store.Store, scenario string) {
	ctx, now := t.Context(), epoch()
	old := store.ReminderRecord{ActorType: "timeout", ActorID: "timer|" + scenario, Name: timeout.TimeoutDueReminder,
		DueAt: now.Add(-time.Minute), UpdatedAt: now.Add(-time.Hour), TickGen: 7}
	must(t, s.UpsertReminder(ctx, old))
	if got := onlyReminder(t, s, now, old.ActorType, old.ActorID, old.Name); got != old {
		t.Fatalf("invalid rollback fixture: got %+v, want %+v", got, old)
	}
	newDeadline := now.Add(repeat)
	sm := stateManager(t, s, old.ActorType, old.ActorID)
	must(t, sm.Set(ctx, timeout.KeyTimeoutDomainState, timeoutdomain.TimeoutState{Generation: 9, NextFireAt: &newDeadline}))
	must(t, sm.Save(ctx))
	faults := &reminderWriteFault{ReminderStore: s}
	scheduler, err := engine.NewPersistentReminderScheduler(faults, s, func() time.Time { return now })
	must(t, err)
	dispatchErr, writeErr := errors.New("dispatch transient"), errors.New("reschedule write failed")
	calls := 0
	_, err = scheduler.PollDue(ctx, func(ctx context.Context, got store.ReminderRecord) error {
		calls++
		if got != old {
			t.Fatalf("dispatch received %+v, want original %+v", got, old)
		}
		assertNoReminder(t, s, now, old.ActorType, old.ActorID, old.Name)
		switch scenario {
		case "SameKey":
			must(t, scheduler.Schedule(ctx, old.ActorType, old.ActorID, old.Name, time.Second))
		case "SiblingKey":
			// Same actor type and ID, different reminder name. Its sequence must be independent.
			must(t, scheduler.Schedule(ctx, old.ActorType, old.ActorID, "sibling", time.Hour))
		case "FailedSchedule":
			faults.failNext = writeErr
			if err := scheduler.Schedule(ctx, old.ActorType, old.ActorID, old.Name, time.Second); !errors.Is(err, writeErr) {
				t.Fatalf("schedule returned %v, want injected write failure", err)
			}
		}
		return dispatchErr
	})
	if !errors.Is(err, dispatchErr) || calls != 1 {
		t.Fatalf("first poll: dispatches=%d err=%v", calls, err)
	}
	want := old
	if scenario == "SameKey" {
		want.DueAt, want.UpdatedAt, want.TickGen = newDeadline, now, 9
		assertNoReminder(t, s, now, old.ActorType, old.ActorID, old.Name)
	}
	if got := onlyReminder(t, s, newDeadline, old.ActorType, old.ActorID, old.Name); got != want {
		t.Fatalf("persisted after failure: got %+v, want %+v", got, want)
	}
	if scenario == "SameKey" {
		now = newDeadline
	}
	n, err := scheduler.PollDue(ctx, func(_ context.Context, got store.ReminderRecord) error {
		if got != want {
			t.Fatalf("retried with %+v, want %+v", got, want)
		}
		return nil
	})
	must(t, err)
	if n != 1 {
		t.Fatalf("retry dispatched %d reminders, want 1", n)
	}
	assertNoReminder(t, s, newDeadline, old.ActorType, old.ActorID, old.Name)
	if scenario == "SiblingKey" {
		_ = onlyReminder(t, s, newDeadline, old.ActorType, old.ActorID, "sibling")
		must(t, scheduler.Cancel(ctx, old.ActorType, old.ActorID, "sibling"))
	}
}

func testReminderErrorBatch(t *testing.T, s store.Store) {
	ctx, now := t.Context(), epoch()
	faults := []error{errors.New("first dispatch failed"), errors.New("second dispatch failed")}
	for i := range faults {
		must(t, s.UpsertReminder(ctx, store.ReminderRecord{ActorType: "gate", ActorID: fmt.Sprintf("batch-%d", i),
			Name: "retry", DueAt: now, UpdatedAt: now}))
	}
	scheduler, err := engine.NewPersistentReminderScheduler(s, s, func() time.Time { return now })
	must(t, err)
	var dispatched []string
	_, err = scheduler.PollDue(ctx, func(_ context.Context, rec store.ReminderRecord) error {
		dispatched = append(dispatched, rec.ActorID)
		switch rec.ActorID {
		case "batch-0":
			return faults[0]
		case "batch-1":
			return faults[1]
		default:
			return fmt.Errorf("unexpected due record: %+v", rec)
		}
	})
	if !slices.Equal(dispatched, []string{"batch-0", "batch-1"}) || !errors.Is(err, faults[0]) || !errors.Is(err, faults[1]) {
		t.Fatalf("batch: dispatched=%v err=%v", dispatched, err)
	}
	for _, id := range dispatched {
		_ = onlyReminder(t, s, now, "gate", id, "retry")
	}
}

type collectorLog struct {
	mu               sync.Mutex
	started, stopped []string
	specs            []spi.CollectorSpec
	active           map[string]bool
	failID           string
	fault            error
	attempts         map[string]int
	failedAttempts   map[string]int
	failNotify       map[string]chan struct{}
}

func (*collectorLog) Kind() string { return "fixture" }

func (h *collectorLog) expectStartFailure(id string, fault error) <-chan struct{} {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.failID = id
	h.fault = fault
	if h.failNotify == nil {
		h.failNotify = make(map[string]chan struct{})
	}
	ch := make(chan struct{}, 1)
	h.failNotify[id] = ch
	return ch
}

func (h *collectorLog) attemptCount(id string) int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.attempts[id]
}

func (h *collectorLog) failedAttemptCount(id string) int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.failedAttempts[id]
}

func (h *collectorLog) activeCount() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return len(h.active)
}

func (h *collectorLog) Start(_ context.Context, spec spi.CollectorSpec, sink spi.EventSink) error {
	if err := spec.Validate(); err != nil {
		return err
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if sink == nil || h.active[spec.ID] {
		return fmt.Errorf("invalid or duplicate collector start: %s", spec.ID)
	}
	if h.attempts == nil {
		h.attempts = make(map[string]int)
	}
	h.attempts[spec.ID]++
	h.started = append(h.started, spec.ID)
	h.specs = append(h.specs, spec)
	if spec.ID == h.failID {
		if h.failedAttempts == nil {
			h.failedAttempts = make(map[string]int)
		}
		h.failedAttempts[spec.ID]++
		if ch := h.failNotify[spec.ID]; ch != nil {
			select {
			case ch <- struct{}{}:
			default:
			}
		}
		return h.fault
	}
	if h.active == nil {
		h.active = make(map[string]bool)
	}
	h.active[spec.ID] = true
	return nil
}

func (h *collectorLog) Stop(_ context.Context, id string) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	if !h.active[id] {
		return fmt.Errorf("unexpected collector stop: %s", id)
	}
	delete(h.active, id)
	h.stopped = append(h.stopped, id)
	return nil
}

type timeoutReadFault struct {
	store.Store
	id       string
	fault    error
	failNext atomic.Bool
}

func (s *timeoutReadFault) StateManager(typ, id string) (actorrt.StateManager, error) {
	sm, err := s.Store.StateManager(typ, id)
	if err != nil || typ != "timeout" || id != s.id {
		return sm, err
	}
	return timeoutStateFault{StateManager: sm, store: s}, nil
}

type timeoutStateFault struct {
	actorrt.StateManager
	store *timeoutReadFault
}

func (s timeoutStateFault) Get(ctx context.Context, key string, out any) error {
	if key == timeout.KeyTimeoutDomainState && s.store.failNext.Swap(false) {
		return s.store.fault
	}
	return s.StateManager.Get(ctx, key, out)
}

func testRepeatAndPoison(t *testing.T, s store.Store) {
	plan, path := compilePlan(t, fmt.Sprintf(engineRules, `repeat_every = "12h"`))
	ctx, now := t.Context(), epoch()
	runner := &effectsLog{}
	timerID := persistedID(unitA, timerAddr, resource)
	fault := &timeoutReadFault{Store: s, id: timerID, fault: errors.New("fixture: transient timeout state read")}
	e := newEngine(t, engine.EngineConfig{Store: fault, Collectors: &collectorLog{}, Runner: localRunner(t, runner), Now: func() time.Time { return now }})
	input := statusEvent(t, "start", resource, "waiting", 1, now)
	poison := reflexCut{name: "stale", addr: mergeAddr, mode: spi.IdempotencyIdempotent, revoked: true, want: reflexdomain.PhaseDispatched}
	id := seedReflex(t, s, unitA, plan, poison, localRunner(t, &effectsLog{}))
	// Verify the real actor behind this persisted retry would produce the permanent error.
	actor := reflex.NewReflexActor(id, reflex.ReflexActorConfig{State: stateManager(t, s, "reflex", id)})
	if err := actor.DispatchReminder(ctx, actors.ReflexRetryReminder); !errors.Is(err, actorrt.ErrPreconditionFailed) {
		t.Fatalf("poison fixture does not reach ErrPreconditionFailed: %v", err)
	}
	orphan := persistedID("missing-unit", timerAddr, resource)
	for _, row := range []store.ReminderRecord{
		{ActorType: "reflex", ActorID: id, Name: actors.ReflexRetryReminder, DueAt: now, UpdatedAt: now},
		{ActorType: "timeout", ActorID: orphan, Name: timeout.TimeoutDueReminder, DueAt: now, UpdatedAt: now, TickGen: 1},
	} {
		must(t, s.UpsertReminder(ctx, row))
	}
	loadErr := e.LoadUnit(ctx, unitA, path, plan)
	must(t, loadErr)
	ingestErr := e.IngestEvent(ctx, unitA, input)
	must(t, ingestErr)
	var current store.ReminderRecord
	assertTimeoutReminder(t, s, timerID, now.Add(after), 1)
	requireEffects(t, runner, resource, "fixture_alert", 0)
	current = onlyReminder(t, s, now.Add(after), "timeout", timerID, timeout.TimeoutDueReminder)
	stale := current
	stale.TickGen--
	must(t, s.UpsertReminder(ctx, stale))
	now = now.Add(after)
	err := e.TickNow(ctx)
	must(t, err)
	assertNoReminder(t, s, now.Add(repeat), "reflex", id, actors.ReflexRetryReminder)
	assertNoReminder(t, s, now.Add(repeat), "timeout", orphan, timeout.TimeoutDueReminder)
	// The dispatcher must pass through the persisted generation; it cannot
	// substitute the live generation and turn this stale tick into an expiry.
	requireEffects(t, runner, resource, "fixture_alert", 0)
	assertNoReminder(t, s, now, "timeout", timerID, timeout.TimeoutDueReminder)
	if state := readState[timeoutdomain.TimeoutState](t, s, "timeout", timerID, timeout.KeyTimeoutDomainState); state.Phase != timeoutdomain.PhaseArmed || state.FireCount != 0 {
		t.Fatalf("stale generation changed armed timeout: %+v", state)
	}
	must(t, s.UpsertReminder(ctx, current))
	fault.failNext.Store(true)
	if err := e.TickNow(ctx); !errors.Is(err, fault.fault) {
		t.Fatalf("TickNow did not propagate the transient read failure: %v", err)
	}
	if got := onlyReminder(t, s, now, "timeout", timerID, timeout.TimeoutDueReminder); got != current {
		t.Fatalf("failed tick changed the reminder: got %+v, want %+v", got, current)
	}
	requireEffects(t, runner, resource, "fixture_alert", 0)
	must(t, e.TickNow(ctx))
	requireEffects(t, runner, resource, "fixture_alert", 1)
	assertTimeoutReminder(t, s, timerID, now.Add(repeat), 1)
	state := readState[timeoutdomain.TimeoutState](t, s, "timeout", timerID, timeout.KeyTimeoutDomainState)
	if state.Phase != timeoutdomain.PhaseExpired || state.FireCount != 1 || state.NextFireAt == nil || !state.NextFireAt.Equal(now.Add(repeat)) {
		t.Fatalf("first tick did not commit expiry and rearm: %+v", state)
	}
	now = now.Add(repeat - time.Microsecond)
	must(t, e.TickNow(ctx))
	requireEffects(t, runner, resource, "fixture_alert", 1)
	now = now.Add(time.Microsecond)
	must(t, e.TickNow(ctx))
	must(t, e.TickNow(ctx))
	requireEffects(t, runner, resource, "fixture_alert", 2)
	assertTimeoutReminder(t, s, timerID, now.Add(repeat), 1)
}

func assertTimeoutReminder(t *testing.T, s store.ReminderStore, id string, deadline time.Time, gen uint64) {
	t.Helper()
	assertNoReminder(t, s, deadline.Add(-time.Microsecond), "timeout", id, timeout.TimeoutDueReminder)
	row := onlyReminder(t, s, deadline, "timeout", id, timeout.TimeoutDueReminder)
	if !row.DueAt.Equal(deadline) || row.TickGen != gen {
		t.Fatalf("timeout reminder got %+v, want due=%s generation=%d", row, deadline, gen)
	}
}

func testUnitIsolation(t *testing.T, s store.Store) {
	plan, path := compilePlan(t, fmt.Sprintf(engineRules, ""))
	ctx, now := t.Context(), epoch()
	log := &effectsLog{}
	e := newEngine(t, engine.EngineConfig{Store: s, Collectors: &collectorLog{}, Runner: localRunner(t, log), Now: func() time.Time { return now }})
	inputA := statusEvent(t, "shared-event", resource, "queued-a", 1, now)
	loadA := e.LoadUnit(ctx, unitA, path, plan)
	must(t, loadA)
	loadB := e.LoadUnit(ctx, unitB, path, plan)
	must(t, loadB)
	err := e.IngestEvent(ctx, unitA, inputA)
	must(t, err)
	dueA := now.Add(after)
	now = now.Add(10 * time.Minute)
	dueB := now.Add(after)
	must(t, e.IngestEvent(ctx, unitB, statusEvent(t, "shared-event", resource, "queued-b", 1, now)))
	gateA, gateB := persistedID(unitA, gateAddr, resource), persistedID(unitB, gateAddr, resource)
	gateIDs, err := s.ListActors(ctx, "gate")
	must(t, err)
	if !slices.Equal(gateIDs, []string{gateA, gateB}) {
		t.Fatalf("durable gate IDs: got %q, want %q and %q", gateIDs, gateA, gateB)
	}
	assertGateStatus(t, s, gateA, "queued-a")
	assertGateStatus(t, s, gateB, "queued-b")
	timerA, timerB := persistedID(unitA, timerAddr, resource), persistedID(unitB, timerAddr, resource)
	assertTimeoutReminder(t, s, timerA, dueA, 1)
	assertTimeoutReminder(t, s, timerB, dueB, 1)
	must(t, e.IngestEvent(ctx, unitA, statusEvent(t, "close-a", resource, "closed", 2, now)))
	assertGateStatus(t, s, gateA, "closed")
	assertGateStatus(t, s, gateB, "queued-b")
	assertNoReminder(t, s, dueB, "timeout", timerA, timeout.TimeoutDueReminder)
	assertTimeoutReminder(t, s, timerB, dueB, 1)
	now = dueA
	must(t, e.TickNow(ctx))
	requireEffects(t, log, resource, "fixture_alert", 0)
	now = dueB
	must(t, e.TickNow(ctx))
	requireEffects(t, log, resource, "fixture_alert", 1)
	for id, want := range map[string]timeoutdomain.TimeoutPhase{timerA: timeoutdomain.PhaseIdle, timerB: timeoutdomain.PhaseExpired} {
		if got := readState[timeoutdomain.TimeoutState](t, s, "timeout", id, timeout.KeyTimeoutDomainState); got.Phase != want {
			t.Fatalf("%s: timeout phase %s, want %s", id, got.Phase, want)
		}
	}
}

func assertGateStatus(t *testing.T, s store.Store, id, want string) {
	t.Helper()
	state := readState[gatedomain.GateState](t, s, "gate", id, gate.KeyGateDomainState)
	if got := string(state.Slots["status"].ValueJSON); got != strconv.Quote(want) || state.Conflict {
		t.Fatalf("gate %s: status=%q conflict=%v, want %q without conflict", id, got, state.Conflict, want)
	}
}

func testLoadRollback(t *testing.T, s store.Store) {
	plan, path := compilePlan(t, statusSignal+"\n"+`signal "fixture_status" "second" {}`)
	if len(plan.Signals) != 2 {
		t.Fatalf("rollback fixture needs two signals, got %v", plan.Signals)
	}
	ctx := t.Context()
	first, second := unitA+":"+plan.Signals[0].Address, unitA+":"+plan.Signals[1].Address
	fault := errors.New("fixture: second collector refuses start")
	host := &collectorLog{failID: second, fault: fault}
	e := newEngine(t, engine.EngineConfig{Store: s, Collectors: host, Runner: localRunner(t, &effectsLog{})})
	err := e.LoadUnit(ctx, unitA, path, plan)
	if !errors.Is(err, fault) || !slices.Equal(host.started, []string{first, second}) ||
		!slices.Equal(host.stopped, []string{first}) || len(host.active) != 0 {
		t.Fatalf("partial load: err=%v started=%v stopped=%v active=%v", err, host.started, host.stopped, host.active)
	}
	host.failID = ""
	must(t, e.LoadUnit(ctx, unitA, path, plan))
	if len(host.active) != 2 || !host.active[first] || !host.active[second] {
		t.Fatalf("retry did not start both collectors: %v", host.active)
	}
	must(t, e.UnloadUnit(ctx, unitA, "explicit unload"))
	if len(host.active) != 0 {
		t.Fatalf("UnloadUnit returned before synchronous collector stop: %v", host.active)
	}
	if got := requireUnit(t, s, unitA, store.UnitStatusArchived); got.RetireReason != "explicit unload" {
		t.Fatalf("unload archive: %+v", got)
	}
}

func testLifecycle(t *testing.T, s store.Store) {
	plan, path := compilePlan(t, statusSignal)
	ctx := t.Context()
	original := seedUnit(t, s, unitA, path, plan)
	seedUnit(t, s, unitB, path, plan)
	must(t, s.ArchiveUnit(ctx, unitB, "already retired", epoch()))
	host := &collectorLog{}
	e := newEngine(t, engine.EngineConfig{Store: s, Collectors: host, Runner: localRunner(t, &effectsLog{}),
		Now: epoch, ReminderPollInterval: time.Hour})
	err := e.LoadUnit(ctx, unitB, path, plan)
	if !errors.Is(err, engine.ErrUnitArchived) || len(host.started) != 0 {
		t.Fatalf("archived reload: err=%v collector starts=%v", err, host.started)
	}
	must(t, e.LoadUnit(ctx, unitA, path, plan))
	active := requireUnit(t, s, unitA, store.UnitStatusActive)
	if active.AuthzEpoch != original.AuthzEpoch || !active.CreatedAt.Equal(original.CreatedAt) {
		t.Fatalf("active reload changed authorization or creation time: before=%+v after=%+v", original, active)
	}
	must(t, e.Start(ctx))
	if err := e.Start(ctx); !errors.Is(err, engine.ErrEngineAlreadyRunning) {
		t.Fatalf("second Start: %v", err)
	}
	must(t, e.Stop(ctx))
	must(t, e.Stop(ctx))
	if !slices.Equal(host.stopped, []string{unitA + ":" + signalAddr}) || len(host.active) != 0 {
		t.Fatalf("collector stop lifecycle: stopped=%v active=%v", host.stopped, host.active)
	}
	afterStop := requireUnit(t, s, unitA, store.UnitStatusActive)
	if afterStop.ArchivedAt != nil || afterStop.AuthzEpoch != original.AuthzEpoch {
		t.Fatalf("Stop changed active record: %+v", afterStop)
	}
}

type retireCtxKey struct{}

type sinkResult struct {
	id  string
	err error
}

type retirementResult struct {
	id, reason string
	archived   bool
	ctxValue   any
	err        error
}

type observedCollector struct {
	*local.LocalCollectorHost
	cancelSink chan context.CancelFunc
	sinkDone   chan sinkResult
	stopDone   chan sinkResult
}

func (h *observedCollector) Start(ctx context.Context, spec spi.CollectorSpec, sink spi.EventSink) error {
	return h.LocalCollectorHost.Start(ctx, spec, func(ctx context.Context, ev protocol.EventEnvelope) error {
		ctx, cancel := context.WithCancel(context.WithValue(ctx, retireCtxKey{}, ev.EventID))
		defer cancel()
		if ev.EventID == "ready" {
			select {
			case h.cancelSink <- cancel:
			default:
			}
		}
		err := sink(ctx, ev)
		select {
		case h.sinkDone <- sinkResult{id: ev.EventID, err: err}:
		default:
		}
		return err
	})
}

func (h *observedCollector) Stop(ctx context.Context, id string) error {
	err := h.LocalCollectorHost.Stop(ctx, id)
	select {
	case h.stopDone <- sinkResult{id: id, err: err}:
	default:
	}
	return err
}

// Cancel the incoming sink context at the archive boundary. Without the
// engine's detached context the real store will return context.Canceled.
type cancelOnArchive struct {
	store.Store
	cancelSink <-chan context.CancelFunc
}

func (s cancelOnArchive) ArchiveUnit(ctx context.Context, id, reason string, at time.Time) error {
	select {
	case cancel := <-s.cancelSink:
		cancel()
	default:
		return errors.New("fixture: archive did not originate from the ready collector sink")
	}
	return s.Store.ArchiveUnit(ctx, id, reason, at)
}

func await[T any](t *testing.T, ctx context.Context, ch <-chan T, what string) T {
	t.Helper()
	select {
	case got := <-ch:
		return got
	case <-ctx.Done():
		t.Fatalf("timed out waiting for %s: %v", what, ctx.Err())
		return *new(T)
	}
}

// Collector Start can poll before LoadUnit registers the unit with the engine.
func pollAfterLoad(loaded <-chan struct{}, inputs []protocol.EventEnvelope) local.PollFunc {
	return func(ctx context.Context, _ string) (local.PollResult, error) {
		select {
		case <-loaded:
			return local.PollResult{Events: inputs, RetryAfter: time.Hour}, nil
		case <-ctx.Done():
			return local.PollResult{}, ctx.Err()
		}
	}
}

func testRetireFromCollector(t *testing.T, s store.Store) {
	plan, path := compilePlan(t, fmt.Sprintf(engineRules, "")+`
nerv {
 retire "merged" {
  on = reflex.fixture_merge.merge.succeeded
 }
}
`)
	if len(plan.RetireRules) != 1 || plan.RetireRules[0].Reason != "merged" {
		t.Fatalf("invalid retire fixture: %v", plan.RetireRules)
	}
	localHost, err := local.NewLocalCollectorHost(local.CollectorHostOptions{Cursors: s, Now: epoch})
	must(t, err)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		must(t, localHost.Close(ctx))
	})
	host := &observedCollector{LocalCollectorHost: localHost, cancelSink: make(chan context.CancelFunc, 1),
		sinkDone: make(chan sinkResult, 4), stopDone: make(chan sinkResult, 2)}
	inputs := []protocol.EventEnvelope{
		statusEvent(t, "waiting", resource, "waiting", 1, epoch()),
		statusEvent(t, "ready", resource, "ready", 2, epoch()),
	}
	loaded := make(chan struct{})
	must(t, localHost.RegisterPoller("fixture", "fixture_status", func(spec spi.CollectorSpec) (local.PollFunc, error) {
		if spec.ID != unitA+":"+signalAddr {
			return nil, fmt.Errorf("unexpected collector ID %s", spec.ID)
		}
		return pollAfterLoad(loaded, inputs), nil
	}))
	callbacks := make(chan retirementResult, 2)
	log := &effectsLog{}
	e := newEngine(t, engine.EngineConfig{Store: cancelOnArchive{s, host.cancelSink}, Collectors: host, Runner: localRunner(t, log), Now: epoch,
		OnUnitRetired: func(ctx context.Context, id, reason string) error {
			unit, found, err := s.GetUnit(ctx, id)
			select {
			case callbacks <- retirementResult{id, reason, found && unit.Status == store.UnitStatusArchived, ctx.Value(retireCtxKey{}), err}:
			default:
				return errors.New("fixture: too many retirement callbacks")
			}
			return err
		},
	})
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	must(t, e.LoadUnit(ctx, unitA, path, plan))
	close(loaded)
	for _, input := range inputs {
		got := await(t, ctx, host.sinkDone, "collector sink to return for "+input.EventID)
		if got.id != input.EventID || got.err != nil {
			t.Fatalf("sink result: got %+v, want successful %s", got, input.EventID)
		}
	}
	cb := await(t, ctx, callbacks, "retirement callback")
	if cb.id != unitA || cb.reason != "merged" || !cb.archived || cb.ctxValue != "ready" || cb.err != nil {
		t.Fatalf("unexpected retirement callback: %+v", cb)
	}
	archived := requireUnit(t, s, unitA, store.UnitStatusArchived)
	if archived.RetireReason != "merged" || archived.ArchivedAt == nil {
		t.Fatalf("invalid archive: %+v", archived)
	}
	state := readState[timeoutdomain.TimeoutState](t, s, "timeout", persistedID(unitA, timerAddr, resource), timeout.KeyTimeoutDomainState)
	if state.Phase != timeoutdomain.PhaseRevoked {
		t.Fatalf("retire left timeout in %s", state.Phase)
	}
	assertNoReminder(t, s, epoch().Add(after), "timeout", persistedID(unitA, timerAddr, resource), timeout.TimeoutDueReminder)
	must(t, e.Stop(ctx))
	// Stop's return is the barrier: only the already-completed Stop is accepted.
	select {
	case stopped := <-host.stopDone:
		if stopped.id != unitA+":"+signalAddr || stopped.err != nil {
			t.Fatalf("real collector Stop: %+v", stopped)
		}
	default:
		t.Fatal("Engine.Stop returned before the retire goroutine completed the real collector Stop")
	}
	must(t, e.IngestEvent(t.Context(), unitA, statusEvent(t, "late", resource+"|late", "ready", 1, epoch())))
	requireEffects(t, log, resource, "fixture_merge", 1)
	requireEffects(t, log, resource+"|late", "fixture_merge", 0)
	select {
	case extra := <-callbacks:
		t.Fatalf("duplicate retirement callback: %+v", extra)
	default:
	}
}

type stopBarrierCollector struct {
	*local.LocalCollectorHost
	unitACollectorID string
	unitBCollectorID string
	unitBStopStarted chan string
	unitAStopDone    chan string
	stopCount        atomic.Int64
}

func (h *stopBarrierCollector) Stop(ctx context.Context, id string) error {
	h.stopCount.Add(1)
	if id == h.unitBCollectorID {
		select {
		case h.unitBStopStarted <- id:
		default:
		}
	}
	err := h.LocalCollectorHost.Stop(ctx, id)
	if id == h.unitACollectorID {
		select {
		case h.unitAStopDone <- id:
		default:
		}
	}
	return err
}

func testRetireStopBarrier(t *testing.T, s store.Store) {
	planA, pathA := compilePlan(t, fmt.Sprintf(engineRules, "")+`
nerv {
 retire "merged" {
  on = reflex.fixture_merge.merge.succeeded
 }
}
`)
	planB, pathB := compilePlan(t, statusSignal)
	localHost, err := local.NewLocalCollectorHost(local.CollectorHostOptions{Cursors: s, Now: epoch})
	must(t, err)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		must(t, localHost.Close(ctx))
	})
	inputs := []protocol.EventEnvelope{
		statusEvent(t, "waiting", resource, "waiting", 1, epoch()),
		statusEvent(t, "ready", resource, "ready", 2, epoch()),
	}
	unitACollector := unitA + ":" + signalAddr
	unitBCollector := unitB + ":" + signalAddr
	loaded := make(chan struct{})
	must(t, localHost.RegisterPoller("fixture", "fixture_status", func(spec spi.CollectorSpec) (local.PollFunc, error) {
		switch spec.ID {
		case unitACollector:
			return pollAfterLoad(loaded, inputs), nil
		case unitBCollector:
			return func(context.Context, string) (local.PollResult, error) {
				return local.PollResult{RetryAfter: time.Hour}, nil
			}, nil
		default:
			return nil, fmt.Errorf("unexpected collector ID %s", spec.ID)
		}
	}))
	host := &stopBarrierCollector{
		LocalCollectorHost: localHost,
		unitACollectorID:   unitACollector,
		unitBCollectorID:   unitBCollector,
		unitBStopStarted:   make(chan string, 1),
		unitAStopDone:      make(chan string, 1),
	}
	retirePaused := make(chan struct{})
	releaseRetire := make(chan struct{})
	e := newEngine(t, engine.EngineConfig{
		Store:      s,
		Collectors: host,
		Runner:     localRunner(t, &effectsLog{}),
		Now:        epoch,
		OnUnitRetired: func(_ context.Context, id, _ string) error {
			if id == unitA {
				close(retirePaused)
				<-releaseRetire
			}
			return nil
		},
	})
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	must(t, e.LoadUnit(ctx, unitA, pathA, planA))
	must(t, e.LoadUnit(ctx, unitB, pathB, planB))
	close(loaded)

	await(t, ctx, retirePaused, "retirement to pause before background collector Stop")
	stopDone := make(chan error, 1)
	go func() { stopDone <- e.Stop(ctx) }()

	await(t, ctx, host.unitBStopStarted, "Engine.Stop to begin stopping active collectors")
	select {
	case err := <-stopDone:
		t.Fatalf("Engine.Stop returned before paused retirement registered its collector Stop: %v", err)
	case <-time.After(100 * time.Millisecond):
	}
	close(releaseRetire)

	select {
	case id := <-host.unitAStopDone:
		if id != unitACollector {
			t.Fatalf("unexpected collector Stop completion: %q", id)
		}
	case err := <-stopDone:
		t.Fatalf("Engine.Stop returned before collector Stop completed: %v", err)
	case <-ctx.Done():
		t.Fatal("timed out waiting for collector Stop completion")
	}
	select {
	case err := <-stopDone:
		must(t, err)
	case <-ctx.Done():
		t.Fatal("Engine.Stop did not return after collector Stop completed")
	}
	if got := host.stopCount.Load(); got != 2 {
		t.Fatalf("collector Stop count = %d, want 2", got)
	}
	must(t, e.Stop(ctx))
	if got := host.stopCount.Load(); got != 2 {
		t.Fatalf("second Engine.Stop launched extra background collector Stop: count=%d", got)
	}
}

// Model a crash after a real actor commits, but before volatile delivery. No
// scheduler or publisher state is shared with the engine that recovers it.
type cutTransport struct{}

func (cutTransport) PublishWake(context.Context, protocol.WakeEnvelope) error     { return nil }
func (cutTransport) PublishOutbox(context.Context, protocol.OutboxEnvelope) error { return nil }
func (cutTransport) Schedule(context.Context, string, string, string, time.Duration) error {
	return nil
}
func (cutTransport) Cancel(context.Context, string, string, string) error { return nil }

type reflexCut struct {
	name, addr string
	mode       spi.IdempotencyClass
	revoked    bool
	step       bool
	want       reflexdomain.ReflexPhase
}

func (c reflexCut) key() string { return c.name + "|订单#42" }
func (c reflexCut) op() string  { return "op-" + c.name }

func seedReflex(t *testing.T, s store.Store, unit string, plan *lang.CompiledPlan, cut reflexCut, runner spi.ActionRunner) string {
	t.Helper()
	id := persistedID(unit, cut.addr, cut.key())
	sm := stateManager(t, s, "reflex", id)
	actor := reflex.NewReflexActor(id, reflex.ReflexActorConfig{
		State: sm, Domain: reflex.ReflexDomainAdapter{State: sm, LogicalNow: epoch},
		Effects:   (&reflex.ReflexEffectsAdapter{State: sm, Runner: runner}).ActorEffects(),
		Publisher: cutTransport{}, Reminders: cutTransport{},
	})
	_, tail, _ := strings.Cut(cut.addr, ".")
	typ, _, _ := strings.Cut(tail, ".")
	req := spi.ActionRequest{
		Causal: protocol.CausalEnvelope{ResourceKey: cut.key(), EventID: "event-" + cut.name, OperationID: cut.op(),
			PlanRevision: plan.PlanRevision, SnapshotRevision: 1, AuthzEpoch: 7},
		Provider: "fixture", ActionType: typ, Execution: spi.ExecutionPureNetworkIO, Idempotency: cut.mode,
		PayloadJSON: []byte(fmt.Sprintf(`{"subject":%q}`, cut.key())),
	}
	must(t, req.Validate())
	decision, err := actor.EvaluateAndDispatch(t.Context(), actors.ReflexDispatchReq{ActionSpec: req,
		Require: reflexdomain.RequireSnapshot{ActiveAuthzEpoch: 7, ConditionMet: true}})
	must(t, err)
	if decision.Kind != reflexdomain.DecisionExecute {
		t.Fatalf("fixture dispatch: %+v", decision)
	}
	if cut.step {
		must(t, actor.RunStep(t.Context()))
	}
	if cut.revoked {
		_, err := actor.OnRevoke(t.Context(), actors.ReflexRevokeReq{AuthzEpoch: 8})
		must(t, err)
	}
	assertReflexCut(t, s, id, cut, cut.want)
	return id
}

func assertReflexCut(t *testing.T, s store.Store, id string, cut reflexCut, phase reflexdomain.ReflexPhase) {
	t.Helper()
	state := readState[reflex.PersistedReflexDomain](t, s, "reflex", id, reflex.KeyReflexDomainState)
	if state.State.Phase != phase || state.State.Revoked != cut.revoked || state.State.RemoteRef != "" ||
		state.State.Mode != reflexdomain.IdempotencyMode(cut.mode) || state.State.OperationID != cut.op() {
		t.Fatalf("%s: state=%+v, want phase=%s mode=%s revoked=%v op=%s with empty remote ref",
			cut.name, state.State, phase, cut.mode, cut.revoked, cut.op())
	}
}

func seedGateOutbox(t *testing.T, s store.Store, unit, key string, plan *lang.CompiledPlan) string {
	t.Helper()
	id := persistedID(unit, gateAddr, key)
	sm := stateManager(t, s, "gate", id)
	eval, err := replay.NewExprEvaluator(plan)
	must(t, err)
	actor := gate.NewGateActor(id, gate.GateActorConfig{
		State: sm, Publisher: cutTransport{}, Reminders: cutTransport{},
		Domain: gate.GateDomainAdapter{State: sm, Derived: eval.BuildGateDerivedFunc(gateAddr, replay.EvalContext{SelfKey: key, BoundGate: gateAddr}, nil)},
	})
	result, err := actor.ApplyEvent(t.Context(), gate.GateApplyReq{
		Observations: []gatedomain.SlotObservation{{Slot: "status", Op: gatedomain.OpLatestByRevision, Rev: 1, ValueJSON: []byte(`"ready"`)}},
		LogicalNow:   epoch(), DownstreamID: id, OperationID: "cut-gate-edge",
	})
	must(t, err)
	if !slices.Contains(result.Rising, "ready") {
		t.Fatalf("cold Outbox fixture did not produce the gate edge: %+v", result)
	}
	assertGateOutbox(t, s, id, 1)
	return id
}

func assertGateOutbox(t *testing.T, s store.Store, id string, want int) {
	t.Helper()
	env := readState[actorrt.PersistedEnvelope[actors.GateControl, struct{}]](t, s, "gate", id, actorrt.KeyActorEnvelope)
	if len(env.Outbox) != want || (want == 1 && (env.Outbox[0].TargetActorID != id || env.Outbox[0].OperationID != "cut-gate-edge")) {
		t.Fatalf("persisted gate Outbox for %q: got %+v, want %d items", id, env.Outbox, want)
	}
}

func seedArmedTimer(t *testing.T, s store.Store, unit, key string) string {
	t.Helper()
	id := persistedID(unit, timerAddr, key)
	sm := stateManager(t, s, "timeout", id)
	actor := timeout.NewTimeoutActor(id, timeout.TimeoutActorConfig{
		State: sm, Domain: timeout.TimeoutDomainAdapter{State: sm}, Reminders: cutTransport{}, Publisher: cutTransport{},
	})
	_, err := actor.Arm(t.Context(), timeout.TimeoutArmReq{LogicalNow: epoch(), After: after})
	must(t, err)
	assertNoReminder(t, s, epoch().Add(after), "timeout", id, timeout.TimeoutDueReminder)
	return id
}

type bindingLog struct {
	*local.LocalActionRunner
	mu    sync.Mutex
	bound []string
}

var _ engine.OperationBinder = (*bindingLog)(nil)

func (b *bindingLog) BindOperation(op, provider, typ string) error {
	b.mu.Lock()
	b.bound = append(b.bound, op)
	b.mu.Unlock()
	return b.LocalActionRunner.BindOperation(op, provider, typ)
}

func (b *bindingLog) wasBound(op string) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	return slices.Contains(b.bound, op)
}

const recoveryRules = `
reflex "fixture_reconcile" "recover" {
 on = signal.fixture_status.run
 when = false
 subject = self.event.id
}
reflex "fixture_once" "recover" {
 on = signal.fixture_status.run
 when = false
 subject = self.event.id
}
`

func testColdRestart(t *testing.T, s store.Store, reopen func() store.Store) {
	const (
		unit     = "unit|恢复"
		gateKey  = "gate|仓库#1"
		timerKey = "timeout|仓库#1"
		liveKey  = "live|仓库#1"
		readAddr = "reflex.fixture_reconcile.recover"
		onceAddr = "reflex.fixture_once.recover"
	)
	plan, path := compilePlan(t, fmt.Sprintf(engineRules, "")+recoveryRules)
	ctx, now := t.Context(), epoch()
	before := seedUnit(t, s, unit, path, plan)
	cuts := []reflexCut{
		{name: "succeeded", addr: mergeAddr, mode: spi.IdempotencyIdempotent, step: true, want: reflexdomain.PhaseSucceeded},
		{name: "reconciling", addr: readAddr, mode: spi.IdempotencyReconcilable, step: true, want: reflexdomain.PhaseReconciling},
		{name: "revoked-reconciling", addr: readAddr, mode: spi.IdempotencyReconcilable, step: true, revoked: true, want: reflexdomain.PhaseReconciling},
		{name: "non-replayable", addr: onceAddr, mode: spi.IdempotencyNonReplayable, want: reflexdomain.PhaseDispatched},
		{name: "revoked-dispatch", addr: mergeAddr, mode: spi.IdempotencyIdempotent, revoked: true, want: reflexdomain.PhaseDispatched},
		{name: "idempotent-dispatch", addr: mergeAddr, mode: spi.IdempotencyIdempotent, want: reflexdomain.PhaseDispatched},
		{name: "reconcilable-dispatch", addr: readAddr, mode: spi.IdempotencyReconcilable, want: reflexdomain.PhaseDispatched},
	}
	log := &effectsLog{loseWrites: map[string]bool{"op-reconciling": true, "op-revoked-reconciling": true}}
	runner := localRunner(t, log)
	for _, cut := range cuts {
		seedReflex(t, s, unit, plan, cut, runner)
	}
	gateID := seedGateOutbox(t, s, unit, gateKey, plan)
	timerID := seedArmedTimer(t, s, unit, timerKey)
	requireEffects(t, log, cuts[0].key(), "fixture_merge", 1)
	requireEffects(t, log, gateKey, "fixture_merge", 0)

	first := newEngine(t, engine.EngineConfig{Store: s, Collectors: &collectorLog{}, Runner: runner, Now: func() time.Time { return now }})
	loadFirst := first.LoadUnit(ctx, unit, path, plan)
	must(t, loadFirst)
	liveErr := first.IngestEvent(ctx, unit, statusEvent(t, "live", liveKey, "ready", 1, now))
	must(t, liveErr)
	requireEffects(t, log, liveKey, "fixture_merge", 1)
	must(t, first.IngestEvent(ctx, unit, statusEvent(t, "live-closed", liveKey, "closed", 2, now)))
	stopErr := first.Stop(ctx)
	must(t, stopErr)
	s = reopen()
	assertGateOutbox(t, s, gateID, 1)
	if state := readState[timeoutdomain.TimeoutState](t, s, "timeout", timerID, timeout.KeyTimeoutDomainState); state.Phase != timeoutdomain.PhaseArmed || state.Generation != 1 {
		t.Fatalf("reopened store lost armed timer: %+v", state)
	}
	for _, cut := range cuts {
		assertReflexCut(t, s, persistedID(unit, cut.addr, cut.key()), cut, cut.want)
	}
	fresh := &bindingLog{LocalActionRunner: localRunner(t, log)}
	if _, err := fresh.Reconcile(ctx, cuts[1].op(), ""); !errors.Is(err, local.ErrHandlerNotRegistered) {
		t.Fatalf("fresh runner already has operation route: %v", err)
	}
	second := newEngine(t, engine.EngineConfig{Store: s, Collectors: &collectorLog{}, Runner: fresh, Now: func() time.Time { return now }})
	loadSecond := second.LoadUnit(ctx, unit, path, plan)
	must(t, loadSecond)
	err := second.Recover(ctx)
	must(t, errors.Join(err, loadFirst, liveErr, stopErr, loadSecond))
	got := requireUnit(t, s, unit, store.UnitStatusActive)
	if !got.CreatedAt.Equal(before.CreatedAt) || got.AuthzEpoch != before.AuthzEpoch {
		t.Fatalf("cold reload changed unit epoch or creation: before=%+v after=%+v", before, got)
	}
	assertGateOutbox(t, s, gateID, 0)
	requireEffects(t, log, gateKey, "fixture_merge", 1)
	assertTimeoutReminder(t, s, timerID, now.Add(after), 1)
	for _, cut := range cuts {
		wantBind := cut.want == reflexdomain.PhaseReconciling ||
			(cut.want == reflexdomain.PhaseDispatched && !cut.revoked && cut.mode != spi.IdempotencyNonReplayable)
		if fresh.wasBound(cut.op()) != wantBind {
			t.Fatalf("%s: BindOperation called=%v, want %v", cut.name, fresh.wasBound(cut.op()), wantBind)
		}
		if !wantBind {
			assertNoReminder(t, s, now.Add(time.Hour), "reflex", persistedID(unit, cut.addr, cut.key()), actors.ReflexRetryReminder)
		}
	}
	now = now.Add(time.Minute)
	must(t, second.TickNow(ctx))
	requireEffects(t, log, timerKey, "fixture_alert", 0)
	now = epoch().Add(after)
	must(t, second.TickNow(ctx))
	must(t, second.Recover(ctx))
	now = now.Add(time.Minute)
	must(t, second.TickNow(ctx))
	assertColdEffects(t, s, unit, cuts, log)
	requireEffects(t, log, liveKey, "fixture_merge", 1)
	requireEffects(t, log, gateKey, "fixture_merge", 1)
	requireEffects(t, log, timerKey, "fixture_alert", 1)
	assertGateOutbox(t, s, gateID, 0)
	assertNoReminder(t, s, now, "timeout", timerID, timeout.TimeoutDueReminder)
}

func assertColdEffects(t *testing.T, s store.Store, unit string, cuts []reflexCut, log *effectsLog) {
	t.Helper()
	writes, reads := log.snapshot()
	for _, cut := range cuts {
		var wantWrites, wantReads int
		wantPhase := cut.want
		switch cut.want {
		case reflexdomain.PhaseSucceeded:
			wantWrites = 1 // The write before shutdown must be the only write.
		case reflexdomain.PhaseReconciling:
			wantWrites, wantReads, wantPhase = 1, 1, reflexdomain.PhaseSucceeded
		case reflexdomain.PhaseDispatched:
			if !cut.revoked && cut.mode != spi.IdempotencyNonReplayable {
				wantWrites, wantPhase = 1, reflexdomain.PhaseSucceeded
			}
		}
		var writeCount, readCount int
		for _, req := range writes {
			if req.Causal.OperationID == cut.op() || req.Causal.ResourceKey == cut.key() {
				writeCount++
			}
		}
		for _, op := range reads {
			if op == cut.op() {
				readCount++
			}
		}
		if writeCount != wantWrites || readCount != wantReads {
			t.Fatalf("%s: writes=%d reads=%d; want writes=%d reads=%d", cut.name, writeCount, readCount, wantWrites, wantReads)
		}
		assertReflexCut(t, s, persistedID(unit, cut.addr, cut.key()), cut, wantPhase)
	}
}

func TestEngine_RejectsInvalidConfig(t *testing.T) {
	s := store.NewMemStore()
	valid := engine.EngineConfig{Store: s, Collectors: &collectorLog{}, Runner: localRunner(t, &effectsLog{})}
	for _, tc := range []struct {
		name   string
		change func(*engine.EngineConfig)
	}{
		{"Store", func(c *engine.EngineConfig) { c.Store = nil }},
		{"Collectors", func(c *engine.EngineConfig) { c.Collectors = nil }},
		{"Runner", func(c *engine.EngineConfig) { c.Runner = nil }},
		{"PollInterval", func(c *engine.EngineConfig) { c.ReminderPollInterval = -time.Second }},
		{"DrainSteps", func(c *engine.EngineConfig) { c.MaxDrainSteps = -1 }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := valid
			tc.change(&cfg)
			e, err := engine.NewEngine(cfg)
			if err == nil || e != nil {
				t.Fatalf("NewEngine(%s): engine=%v err=%v, want nil engine and error", tc.name, e, err)
			}
		})
	}
}

func TestEngine_DrainLimit(t *testing.T) {
	s := store.NewMemStore()
	plan, path := compilePlan(t, fmt.Sprintf(engineRules, "")+`
reflex "fixture_alert" "on_ready" {
 on = rising(gate.pr_auto_merge.ready)
 subject = self.key
}
`)
	e := newEngine(t, engine.EngineConfig{Store: s, Collectors: &collectorLog{}, Runner: localRunner(t, &effectsLog{}),
		MaxDrainSteps: 1, Now: epoch})
	input := statusEvent(t, "drain", resource, "ready", 1, epoch())
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	loadErr := e.LoadUnit(ctx, unitA, path, plan)
	must(t, loadErr)
	err := e.IngestEvent(ctx, unitA, input)
	if !errors.Is(err, engine.ErrMaxDrainStepsExceeded) {
		t.Fatalf("IngestEvent drain budget: %v", err)
	}
}

func TestEngine_ProductionImports(t *testing.T) {
	files, err := os.ReadDir(".")
	must(t, err)
	for _, f := range files {
		name := f.Name()
		if f.IsDir() || !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
			continue
		}
		parsed, err := parser.ParseFile(token.NewFileSet(), name, nil, parser.ImportsOnly)
		must(t, err)
		for _, spec := range parsed.Imports {
			path, err := strconv.Unquote(spec.Path.Value)
			must(t, err)
			if path == "database/sql" || strings.HasPrefix(path, "database/sql/") ||
				path == "modernc.org/sqlite" || strings.HasPrefix(path, "modernc.org/sqlite/") ||
				path == "github.com/lonegunmanb/nerv/internal/runtime/local" ||
				strings.HasPrefix(path, "github.com/lonegunmanb/nerv/internal/runtime/local/") ||
				slices.Contains(strings.Split(path, "/"), "nib") {
				t.Errorf("%s imports forbidden production dependency %s", name, path)
			}
		}
	}
}
