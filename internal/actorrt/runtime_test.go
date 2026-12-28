package actorrt_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/lonegunmanb/nerv/internal/actorrt"
	"github.com/lonegunmanb/nerv/internal/protocol"
)

type domain struct {
	Values map[string][]int `json:"values"`
}

type envelope = actorrt.PersistedEnvelope[string, domain]
type config = actorrt.Config[string, domain]
type runtime = actorrt.Runtime[string, domain]

func message(seq uint64) protocol.OutboxEnvelope {
	return protocol.OutboxEnvelope{
		Seq: seq, Boundary: protocol.BoundaryGateToReflex, AuthzEpoch: 1,
		SourceActorType: "gate", SourceActorID: "source", TargetActorType: "reflex",
		TargetActorID: "target", TargetMethod: "apply", OperationID: "operation",
		Payload: []byte(`{"key":"雪"}`),
	}
}

func fixture(seqs ...uint64) envelope {
	env := envelope{Control: "ready", Domain: domain{Values: map[string][]int{"雪/\"": {1, 2}}}}
	for _, seq := range seqs {
		env.Outbox = append(env.Outbox, message(seq))
		env.NextOutboxSeq = seq
	}
	return env
}

func equal[T any](t *testing.T, name string, got, want T) {
	t.Helper()
	if !reflect.DeepEqual(got, want) {
		t.Errorf("%s = %#v, want %#v", name, got, want)
	}
}

func requireOK(t *testing.T, name string, err error) {
	t.Helper()
	if err != nil {
		t.Fatalf("%s: %v", name, err)
	}
}

func requireError(t *testing.T, name string, got, want error) {
	t.Helper()
	if !errors.Is(got, want) {
		t.Errorf("%s error = %v, want %v", name, got, want)
	}
}

// stateSpy exposes actual JSON bytes and call order independently of Runtime
// baselines and of the MemStateManager being tested elsewhere. Only one key is valid.
type stateSpy struct {
	committed, staged                 []byte
	calls                             []string
	setErr, saveErr, flushErr, getErr error
	beforeSave                        func()
	flushContextErr                   error
	flushContextValue                 any
}

func seededState(t *testing.T, env envelope) *stateSpy {
	t.Helper()
	raw, err := json.Marshal(env)
	requireOK(t, "encode fixture", err)
	return &stateSpy{committed: raw}
}

func (s *stateSpy) visible() []byte {
	if s.staged != nil {
		return s.staged
	}
	return s.committed
}

func checkKey(key string) error {
	if key != "nerv:actor:envelope" {
		return fmt.Errorf("unexpected state key %q", key)
	}
	return nil
}

func (s *stateSpy) Get(ctx context.Context, key string, out any) error {
	if err := checkKey(key); err != nil {
		return err
	}
	if s.getErr != nil {
		err := s.getErr
		s.getErr = nil
		return err
	}
	if len(s.visible()) == 0 {
		return actorrt.ErrStateNotFound
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return json.Unmarshal(s.visible(), out)
}

func (s *stateSpy) Set(ctx context.Context, key string, val any) error {
	s.calls = append(s.calls, "set")
	if err := checkKey(key); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	raw, err := json.Marshal(val)
	if err != nil {
		return err
	}
	s.staged = raw // A failing Set may already have dirtied the cache.
	return s.setErr
}

func (s *stateSpy) Contains(ctx context.Context, key string) (bool, error) {
	if err := checkKey(key); err != nil {
		return false, err
	}
	return len(s.visible()) != 0, ctx.Err()
}

func (s *stateSpy) Save(ctx context.Context) error {
	s.calls = append(s.calls, "save")
	if s.beforeSave != nil {
		s.beforeSave()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if s.saveErr != nil {
		return s.saveErr
	}
	if s.staged != nil {
		s.committed, s.staged = s.staged, nil
	}
	return nil
}

type contextKey struct{}

func (s *stateSpy) Flush(ctx context.Context) error {
	s.calls = append(s.calls, "flush")
	s.flushContextErr = ctx.Err()
	s.flushContextValue = ctx.Value(contextKey{})
	if s.flushContextErr != nil {
		return s.flushContextErr
	}
	if s.flushErr != nil {
		return s.flushErr
	}
	s.staged = nil
	return nil
}

func (s *stateSpy) Remove(ctx context.Context, key string) error {
	if err := checkKey(key); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	s.staged = []byte{} // A staged tombstone; nil would reveal the old commit.
	return nil
}

func assertCommitted(t *testing.T, s *stateSpy, want envelope) {
	t.Helper()
	assertEnvelopeJSON(t, "committed envelope", s.committed, want)
}

func assertEnvelopeJSON(t *testing.T, label string, raw []byte, want envelope) {
	t.Helper()
	var got envelope
	requireOK(t, "decode "+label, json.Unmarshal(raw, &got))
	if want.Outbox == nil {
		want.Outbox = []protocol.OutboxEnvelope{}
	}
	equal(t, label, got, want)
}

func TestActorRuntime_Adversarial(t *testing.T) {
	// Probe 1: Ack transitions, duplicate/stale sequence, and next delivery interleave.
	// Probe 2: Same envelope key and sequence numbers stay isolated by actor ID.
	// Probe 3: Storage and delivery spies count real calls; cold restart reads the commit.
	// Probe 4: Set/Save failures, cancellation, and invalid enqueue leave no dirty state.
	// Probe 5: Real constructors and JSON seams; nil/empty outbox and spare slice capacity.
	t.Parallel()
	t.Run("AckTransitions4x4", testAckMatrix)
	t.Run("AckEffectsAndFailures", testAckEffectsAndFailures)
	t.Run("AckWithoutReminders", testAckWithoutReminders)
	t.Run("PoisonAckWithoutDeadLetterHook", testPoisonAckWithoutDeadLetterHook)
	t.Run("IsolatedActorsAndColdRestart", testHarnessIsolation)
	t.Run("SkipUnchangedSave", testSkipUnchangedSave)
	t.Run("FailedFlushReloadRecovery", testFailedFlushReloadRecovery)
	t.Run("ScheduleBeforeDelivery", testScheduleBeforeDelivery)
	t.Run("SaveAtomicRollback", testSaveRollback)
	t.Run("EnqueueOutboxNoPollution", testEnqueue)
	t.Run("MemHarnessStagedAndCommitted", testMemState)
	t.Run("ColdRestartDiscardsStaging", testColdRestartDiscardsStaging)
	t.Run("SeqAppendSpareCapacity", testSeqAppend)
}

func testSaveRollback(t *testing.T) {
	fault := errors.New("write failed")
	for _, row := range []struct {
		name                          string
		setErr, saveErr, flushErr     error
		cancelAtSave, cancelBeforeSet bool
		calls                         []string
		want                          error
	}{
		{name: "save", saveErr: fault, calls: []string{"set", "save", "flush"}, want: fault},
		{name: "set", setErr: fault, calls: []string{"set", "flush"}, want: fault},
		{name: "in_flight_cancellation", cancelAtSave: true, calls: []string{"set", "save", "flush"}, want: context.Canceled},
		{name: "already_canceled", cancelBeforeSet: true, calls: []string{"set", "flush"}, want: context.Canceled},
		{name: "flush_failure", saveErr: fault, flushErr: errors.New("flush failed"), calls: []string{"set", "save", "flush"}, want: fault},
	} {
		t.Run(row.name, func(t *testing.T) {
			t.Parallel()
			ctx := context.WithValue(t.Context(), contextKey{}, "turn")
			old, next := fixture(7), fixture(7, 8)
			s := seededState(t, old)
			requireOK(t, "read fixture", s.Get(ctx, actorrt.KeyActorEnvelope, new(envelope)))
			rt := actorrt.NewRuntime(config{State: s, SkipUnchangedSave: true})
			loaded, exists, loadErr := rt.Load(ctx)
			turn, cancel := context.WithCancel(ctx)
			defer cancel()
			s.setErr, s.saveErr, s.flushErr = row.setErr, row.saveErr, row.flushErr
			if row.cancelAtSave {
				s.beforeSave = cancel
			}
			if row.cancelBeforeSet {
				requireOK(t, "seed staged write", s.Set(ctx, actorrt.KeyActorEnvelope, next))
				s.calls = nil
				cancel()
			}
			err := rt.SaveAtomic(turn, next)
			t.Logf("load: control=%q exists=%t err=%v; save: %v", loaded.Control, exists, loadErr, err)
			requireOK(t, "load baseline", loadErr)
			equal(t, "baseline exists", exists, true)
			equal(t, "loaded baseline", loaded, old)
			requireError(t, "failed write", err, row.want)
			equal(t, "attempt order", s.calls, row.calls)
			requireOK(t, "flush context", s.flushContextErr)
			equal[any](t, "flush context value", s.flushContextValue, "turn")
			assertCommitted(t, s, old)
			retry := next
			if row.flushErr == nil {
				equal(t, "discarded staged bytes", s.staged, []byte(nil))
				var visible envelope
				requireOK(t, "read after rollback", s.Get(ctx, actorrt.KeyActorEnvelope, &visible))
				equal(t, "visible after rollback", visible, old)
			} else {
				// Failed Flush makes even the old baseline unsafe to skip.
				retry = old
			}
			s.setErr, s.saveErr, s.flushErr, s.beforeSave, s.calls = nil, nil, nil, nil, nil
			requireOK(t, "retry save", rt.SaveAtomic(ctx, retry))
			equal(t, "retry writes", s.calls, []string{"set", "save"})
			assertCommitted(t, s, retry)
		})
	}
}

type transientFlushState struct {
	*actorrt.MemStateManager
	flushFault  error
	failFlushes int
}

func (s *transientFlushState) Flush(ctx context.Context) error {
	if s.failFlushes > 0 {
		s.failFlushes--
		return s.flushFault
	}
	return s.MemStateManager.Flush(ctx)
}

func testFailedFlushReloadRecovery(t *testing.T) {
	t.Parallel()
	old := fixture()
	old.Control = "old"
	old.Outbox = nil
	next := fixture()
	next.Control = "new"
	next.Outbox = nil

	t.Run("load_recovers_staging_before_retry", func(t *testing.T) {
		t.Parallel()
		ctx := t.Context()
		sm := &transientFlushState{MemStateManager: &actorrt.MemStateManager{}}
		rt := actorrt.NewRuntime(config{State: sm, SkipUnchangedSave: true})
		requireOK(t, "commit old", rt.SaveAtomic(ctx, old))
		saveFault := errors.New("commit unavailable")
		sm.FailNextSave(saveFault)
		sm.flushFault = errors.New("cache invalidation unavailable")
		sm.failFlushes = 1
		requireError(t, "failed write preserves original error", rt.SaveAtomic(ctx, next), saveFault)
		recovered, exists, err := rt.Load(ctx)
		requireOK(t, "recovery load", err)
		equal(t, "recovery load exists", exists, true)
		equal(t, "recovery load must not expose staged value", recovered.Control, old.Control)
		requireOK(t, "retry save after recovery", rt.SaveAtomic(ctx, next))
		requireOK(t, "explicitly discard staging", sm.MemStateManager.Flush(ctx))
		durable, exists, err := rt.Load(ctx)
		requireOK(t, "durable load", err)
		equal(t, "durable exists", exists, true)
		equal(t, "durable control", durable.Control, next.Control)
	})

	t.Run("direct_retry_cannot_skip", func(t *testing.T) {
		t.Parallel()
		ctx := t.Context()
		sm := &transientFlushState{MemStateManager: &actorrt.MemStateManager{}}
		rt := actorrt.NewRuntime(config{State: sm, SkipUnchangedSave: true})
		requireOK(t, "commit old", rt.SaveAtomic(ctx, old))
		saveFault := errors.New("commit unavailable")
		sm.FailNextSave(saveFault)
		sm.flushFault = errors.New("cache invalidation unavailable")
		sm.failFlushes = 1
		requireError(t, "failed write", rt.SaveAtomic(ctx, next), saveFault)
		requireOK(t, "direct retry must write", rt.SaveAtomic(ctx, next))
		requireOK(t, "explicitly discard staging", sm.MemStateManager.Flush(ctx))
		durable, exists, err := rt.Load(ctx)
		requireOK(t, "durable load", err)
		equal(t, "durable exists", exists, true)
		equal(t, "durable control", durable.Control, next.Control)
	})

	t.Run("failed_recovery_load_fails_closed", func(t *testing.T) {
		t.Parallel()
		ctx := t.Context()
		sm := &transientFlushState{MemStateManager: &actorrt.MemStateManager{}}
		rt := actorrt.NewRuntime(config{State: sm, SkipUnchangedSave: true})
		requireOK(t, "commit old", rt.SaveAtomic(ctx, old))
		saveFault := errors.New("commit unavailable")
		flushFault := errors.New("cache invalidation unavailable")
		sm.FailNextSave(saveFault)
		sm.flushFault = flushFault
		sm.failFlushes = 2
		requireError(t, "failed write", rt.SaveAtomic(ctx, next), saveFault)
		_, _, err := rt.Load(ctx)
		requireError(t, "failed recovery load", err, flushFault)
		recovered, exists, err := rt.Load(ctx)
		requireOK(t, "second recovery load", err)
		equal(t, "second recovery load exists", exists, true)
		equal(t, "second recovery load must not expose staged value", recovered.Control, old.Control)
	})
}

func testSkipUnchangedSave(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	original := fixture()
	s := seededState(t, original) // Preexisting JSON contains outbox:null.
	if !bytes.Contains(s.committed, []byte(`"outbox":null`)) {
		t.Fatal("fixture must use null outbox")
	}
	rt := actorrt.NewRuntime(config{State: s, SkipUnchangedSave: true, InitEnvelope: func() envelope { return original }})
	loaded, exists, loadErr := rt.Load(ctx)
	unchanged := original
	unchanged.Outbox = []protocol.OutboxEnvelope{}
	saveErr := rt.SaveAtomic(ctx, unchanged)
	t.Logf("load: control=%q exists=%t err=%v; save: %v", loaded.Control, exists, loadErr, saveErr)
	requireOK(t, "initial load", loadErr)
	equal(t, "original exists", exists, true)
	equal(t, "loaded domain", loaded.Domain, original.Domain)
	requireOK(t, "unchanged save", saveErr)
	equal(t, "unchanged write calls", len(s.calls), 0)
	fault := errors.New("transient read failure")
	s.getErr = fault
	_, _, err := rt.Load(ctx)
	requireError(t, "load failure", err, fault)
	requireOK(t, "save after failed load", rt.SaveAtomic(ctx, unchanged))
	equal(t, "failed load preserved baseline", len(s.calls), 0)
	requireOK(t, "external remove", s.Remove(ctx, actorrt.KeyActorEnvelope))
	requireOK(t, "commit removal", s.Save(ctx))
	missing, exists, err := rt.Load(ctx)
	requireOK(t, "load absent key", err)
	equal(t, "missing exists", exists, false)
	equal(t, "initializer envelope", missing, original)
	s.calls = nil
	requireOK(t, "save after deletion", rt.SaveAtomic(ctx, missing))
	equal(t, "resave after deletion", s.calls, []string{"set", "save"})
	assertCommitted(t, s, unchanged)
}

type reminderKey struct{ actorType, actorID, name string }

type deliverySpy struct {
	calls                              []string
	active                             map[reminderKey]time.Duration
	scheduled, canceled                []reminderKey
	sent                               []protocol.OutboxEnvelope
	scheduleErr, cancelErr, publishErr error
	onSend, onCancel                   func()
}

func (s *deliverySpy) Schedule(_ context.Context, typ, id, name string, ttl time.Duration) error {
	s.calls = append(s.calls, "schedule")
	key := reminderKey{typ, id, name}
	s.scheduled = append(s.scheduled, key)
	if s.scheduleErr != nil {
		return s.scheduleErr
	}
	if s.active == nil {
		s.active = make(map[reminderKey]time.Duration)
	}
	s.active[key] = ttl
	return nil
}

func (s *deliverySpy) Cancel(_ context.Context, typ, id, name string) error {
	s.calls = append(s.calls, "cancel")
	key := reminderKey{typ, id, name}
	s.canceled = append(s.canceled, key)
	if s.onCancel != nil {
		s.onCancel()
	}
	if s.cancelErr != nil {
		return s.cancelErr
	}
	delete(s.active, key)
	return nil
}

func (s *deliverySpy) PublishOutbox(ctx context.Context, msg protocol.OutboxEnvelope) error {
	return s.send(ctx, "publish", msg)
}

func (s *deliverySpy) PublishWake(context.Context, protocol.WakeEnvelope) error {
	s.calls = append(s.calls, "wake")
	return errors.New("unexpected wake call")
}

func (s *deliverySpy) fallback(ctx context.Context, msg protocol.OutboxEnvelope) error {
	return s.send(ctx, "fallback", msg)
}

func (s *deliverySpy) send(_ context.Context, via string, msg protocol.OutboxEnvelope) error {
	s.calls = append(s.calls, via)
	s.sent = append(s.sent, msg)
	if s.onSend != nil {
		s.onSend()
	}
	return s.publishErr
}

func testScheduleBeforeDelivery(t *testing.T) {
	fault := errors.New("delivery dependency unavailable")
	for _, row := range []struct {
		name, reminder                    string
		ttl                               time.Duration
		scheduleErr, publishErr           error
		fallback, empty, missingTransport bool
		want                              []string
	}{
		{name: "publisher_first_choice", reminder: "custom-ack", ttl: 3 * time.Second, want: []string{"schedule", "publish"}},
		{name: "schedule_failure", scheduleErr: fault, want: []string{"schedule"}},
		{name: "publish_failure", publishErr: fault, want: []string{"schedule", "publish"}},
		{name: "fallback", fallback: true, ttl: -time.Second, want: []string{"schedule", "fallback"}},
		{name: "fallback_failure", fallback: true, publishErr: fault, want: []string{"schedule", "fallback"}},
		{name: "empty", empty: true},
		{name: "missing_transport", missingTransport: true, want: []string{"schedule"}},
	} {
		t.Run(row.name, func(t *testing.T) {
			t.Parallel()
			env := fixture(11, 12)
			requireOK(t, "head fixture", env.Outbox[0].Validate())
			if row.empty {
				env = fixture()
			}
			spy := &deliverySpy{scheduleErr: row.scheduleErr, publishErr: row.publishErr}
			cfg := config{ActorType: "gate", ActorID: "source", Reminders: spy, AckReminderName: row.reminder, AckRetryTTL: row.ttl}
			if !row.missingTransport {
				cfg.Fallback = spy.fallback
				if !row.fallback {
					cfg.Publisher = spy
				}
			}
			err := actorrt.NewRuntime(cfg).FlushHeadOutbox(t.Context(), env)
			t.Logf("delivery: calls=%v err=%v", spy.calls, err)
			if row.missingTransport {
				if err == nil {
					t.Error("delivery without a transport returned nil")
				}
			} else {
				wantErr := row.scheduleErr
				if wantErr == nil {
					wantErr = row.publishErr
				}
				requireError(t, "flush head", err, wantErr)
			}
			equal(t, "delivery order", spy.calls, row.want)
			equal(t, "cancel calls", len(spy.canceled), 0)
			if len(row.want) == 2 {
				equal(t, "head only", spy.sent, env.Outbox[:1])
			} else {
				equal(t, "messages sent", len(spy.sent), 0)
			}
			key := reminderKey{"gate", "source", row.reminder}
			ttl := row.ttl
			if key.name == "" {
				key.name = "nerv_outbox_ack_retry"
			}
			if ttl <= 0 {
				ttl = 5 * time.Second
			}
			if !row.empty {
				equal(t, "scheduled reminder identity", spy.scheduled, []reminderKey{key})
			}
			if !row.empty && row.scheduleErr == nil {
				equal(t, "active reminders", spy.active, map[reminderKey]time.Duration{key: ttl})
			} else {
				equal(t, "active reminder count", len(spy.active), 0)
			}
		})
	}
}

func testAckMatrix(t *testing.T) {
	// Four queue/sequence states crossed with all four protocol verdicts.
	verdicts := [...]struct {
		name                  string
		value                 protocol.AckVerdict
		advances, deadLetters bool
	}{
		{"ok", protocol.AckOK, true, false},
		{"retryable", protocol.AckRetryable, false, false},
		{"poison", protocol.AckPoisonPill, true, true},
		{"stale_epoch", protocol.AckStaleEpoch, true, false},
	}
	for _, row := range [...]struct {
		name   string
		seq    uint64
		queued []uint64
		head   bool
	}{
		{"empty", 7, nil, false},
		{"matching_head", 7, []uint64{7}, true},
		{"out_of_order", 8, []uint64{7, 8}, false},
		{"duplicate_old", 7, []uint64{8}, false},
	} {
		for _, verdict := range verdicts {
			t.Run(row.name+"/"+verdict.name, func(t *testing.T) {
				t.Parallel()
				start := fixture(row.queued...)
				if start.Outbox == nil {
					start.Outbox = []protocol.OutboxEnvelope{}
				}
				s := seededState(t, start)
				key := reminderKey{"gate", "source", "matrix-ack"}
				spy := &deliverySpy{active: map[reminderKey]time.Duration{key: time.Second}}
				var dead []protocol.OutboxEnvelope
				committedBeforeHook := false
				cfg := config{ActorType: key.actorType, ActorID: key.actorID, State: s, Reminders: spy, Publisher: spy, AckReminderName: key.name, AckRetryTTL: time.Second}
				cfg.OnDeadLetter = func(_ context.Context, msg protocol.OutboxEnvelope) {
					dead = append(dead, msg)
					var persisted envelope
					committedBeforeHook = json.Unmarshal(s.committed, &persisted) == nil && len(persisted.Outbox) == 0
					spy.calls = append(spy.calls, "dead-letter")
				}
				rt := actorrt.NewRuntime(cfg)
				moved, err := rt.AckOutbox(t.Context(), row.seq, verdict.value)
				t.Logf("ack: advanced=%t effects=%v err=%v", moved, spy.calls, err)
				advances := row.head && verdict.advances
				requireOK(t, "ack", err)
				equal(t, "advanced", moved, advances)
				want := start
				var wantCalls []string
				if advances {
					want.Outbox = want.Outbox[1:]
					equal(t, "ack write calls", s.calls, []string{"set", "save"})
					equal(t, "cancel identity", spy.canceled, []reminderKey{key})
					equal(t, "active reminder count after advance", len(spy.active), 0)
					if verdict.deadLetters {
						wantCalls = append(wantCalls, "dead-letter")
					}
					wantCalls = append(wantCalls, "cancel")
				} else {
					equal(t, "unadvanced write calls", len(s.calls), 0)
					if row.head {
						wantCalls = []string{"schedule"}
						equal(t, "retry reminder identity", spy.scheduled, []reminderKey{key})
					}
				}
				equal(t, "ack effects", spy.calls, wantCalls)
				if row.head && verdict.deadLetters {
					equal(t, "dead-letter payload", dead, start.Outbox)
					equal(t, "commit before dead-letter hook", committedBeforeHook, true)
				} else {
					equal(t, "dead-letter count", len(dead), 0)
				}
				assertCommitted(t, s, want)
				if advances {
					duplicate, dupErr := rt.AckOutbox(t.Context(), row.seq, verdict.value)
					requireOK(t, "replayed ack", dupErr)
					equal(t, "replay advanced", duplicate, false)
					equal(t, "replay write calls", s.calls, []string{"set", "save"})
					equal(t, "replay effects", spy.calls, wantCalls)
				}
			})
		}
	}
}

func testAckEffectsAndFailures(t *testing.T) {
	fault := errors.New("ack dependency failed")
	for _, row := range []struct {
		name                    string
		verdict                 protocol.AckVerdict
		follow, fails, advanced bool
		calls                   []string
	}{
		{"retry_schedule", protocol.AckRetryable, false, true, false, []string{"schedule"}},
		{"save_before_dead_letter", protocol.AckPoisonPill, false, true, false, nil},
		{"cancel_after_commit", protocol.AckOK, false, false, true, []string{"cancel"}},
		{"cancel_failure_after_commit", protocol.AckOK, false, true, true, []string{"cancel"}},
		{"continue_in_order", protocol.AckOK, true, false, true, []string{"schedule", "publish"}},
		{"continue_publish_failure", protocol.AckOK, true, true, true, []string{"schedule", "publish"}},
		{"invalid_verdict", protocol.AckVerdict(255), false, true, false, nil},
	} {
		t.Run(row.name, func(t *testing.T) {
			t.Parallel()
			env := fixture(7)
			if row.follow {
				env = fixture(7, 8, 9)
			}
			s := seededState(t, env)
			spy := &deliverySpy{}
			key := reminderKey{"gate", "source", "ack-effects"}
			var atCancel []byte
			if row.advanced && !row.follow {
				spy.active = map[reminderKey]time.Duration{key: time.Second}
				spy.onCancel = func() { atCancel = bytes.Clone(s.committed) }
			}
			if row.fails {
				switch row.name {
				case "retry_schedule":
					spy.scheduleErr = fault
				case "save_before_dead_letter":
					s.saveErr = fault
				case "cancel_failure_after_commit":
					spy.cancelErr = fault
				case "continue_publish_failure":
					spy.publishErr = fault
				}
			}
			beforeSend := false
			spy.onSend = func() {
				var persisted envelope
				beforeSend = json.Unmarshal(s.committed, &persisted) == nil && len(persisted.Outbox) == 2 && persisted.Outbox[0].Seq == 8
			}
			rt := actorrt.NewRuntime(config{
				ActorType: key.actorType, ActorID: key.actorID, AckReminderName: key.name,
				State: s, Publisher: spy, Reminders: spy,
				OnDeadLetter: func(context.Context, protocol.OutboxEnvelope) {
					spy.calls = append(spy.calls, "dead-letter")
				},
			})
			advanced, err := rt.AckOutbox(t.Context(), 7, row.verdict)
			t.Logf("ack: advanced=%t effects=%v err=%v", advanced, spy.calls, err)
			equal(t, "ack advanced", advanced, row.advanced)
			switch {
			case row.verdict == protocol.AckVerdict(255):
				if err == nil {
					t.Error("invalid verdict returned nil error")
				}
			case row.fails:
				requireError(t, "ack failure", err, fault)
			default:
				requireOK(t, "ack", err)
			}
			equal(t, "ack effects", spy.calls, row.calls)
			if row.advanced {
				env.Outbox = env.Outbox[1:]
			}
			assertCommitted(t, s, env)
			if row.advanced && !row.follow {
				equal(t, "canceled reminder", spy.canceled, []reminderKey{key})
				assertEnvelopeJSON(t, "committed envelope at Cancel", atCancel, env)
				_, reminderActive := spy.active[key]
				equal(t, "reminder still active", reminderActive, row.fails)
			}
			if row.follow {
				equal(t, "published only next head", spy.sent, env.Outbox[:1])
				equal(t, "committed before publication", beforeSend, true)
			}
			switch {
			case row.name == "save_before_dead_letter":
				equal(t, "failed ack rolled back", s.calls, []string{"set", "save", "flush"})
			case row.advanced:
				equal(t, "successful ack wrote exactly once", s.calls, []string{"set", "save"})
			default:
				equal(t, "no state writes", len(s.calls), 0)
			}
		})
	}
}

func testAckWithoutReminders(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	env := fixture(7)
	s := seededState(t, env)
	spy := &deliverySpy{}
	rt := actorrt.NewRuntime(config{ActorType: "gate", ActorID: "source", State: s, Publisher: spy})
	flushErr := rt.FlushHeadOutbox(ctx, env)
	sentByFlush := len(spy.sent)
	retried, retryErr := rt.AckOutbox(ctx, 7, protocol.AckRetryable)
	committedAfterRetry := bytes.Clone(s.committed)
	writesBeforeOK := len(s.calls)
	advanced, ackErr := rt.AckOutbox(ctx, 7, protocol.AckOK)
	t.Logf("flush: sent=%d err=%v; retry: advanced=%t committed bytes=%d writes=%d err=%v",
		sentByFlush, flushErr, retried, len(committedAfterRetry), writesBeforeOK, retryErr)
	t.Logf("AckOK: advanced=%t err=%v effects=%v", advanced, ackErr, spy.calls)
	requireOK(t, "flush without reminders", flushErr)
	equal(t, "messages sent by flush", sentByFlush, 1)
	requireOK(t, "retryable Ack without reminders", retryErr)
	equal(t, "retry advanced", retried, false)
	assertEnvelopeJSON(t, "committed envelope after retry", committedAfterRetry, env)
	equal(t, "writes before AckOK", writesBeforeOK, 0)
	requireOK(t, "AckOK without reminders", ackErr)
	equal(t, "AckOK advanced", advanced, true)
	equal(t, "published only head 7", spy.sent, env.Outbox)
	equal(t, "delivery effects", spy.calls, []string{"publish"})
	equal(t, "AckOK writes", s.calls, []string{"set", "save"})
	env.Outbox = nil
	assertCommitted(t, s, env)
}

func testPoisonAckWithoutDeadLetterHook(t *testing.T) {
	t.Parallel()
	env := fixture(7, 8)
	s := seededState(t, env)
	spy := &deliverySpy{}
	rt := actorrt.NewRuntime(config{ActorType: "gate", ActorID: "source", State: s, Publisher: spy, Reminders: spy})
	advanced, err := rt.AckOutbox(t.Context(), 7, protocol.AckPoisonPill)
	t.Logf("poison Ack: advanced=%t err=%v effects=%v", advanced, err, spy.calls)
	requireOK(t, "poison Ack without hook", err)
	equal(t, "poison Ack advanced", advanced, true)
	env.Outbox = env.Outbox[1:]
	assertCommitted(t, s, env)
	equal(t, "poison Ack writes", s.calls, []string{"set", "save"})
	equal(t, "delivery effects", spy.calls, []string{"schedule", "publish"})
	equal(t, "published only next head 8", spy.sent, env.Outbox)
}

func testEnqueue(t *testing.T) {
	t.Parallel()
	t.Run("invalid", func(t *testing.T) {
		t.Parallel()
		rt := actorrt.NewRuntime(config{})
		env := fixture(7)
		bad := message(8)
		bad.TargetMethod = ""
		if bad.Validate() == nil {
			t.Fatal("invalid fixture passed protocol validation")
		}
		badErr := rt.EnqueueOutbox(&env, bad)
		t.Logf("invalid enqueue: err=%v next sequence=%d", badErr, env.NextOutboxSeq)
		if badErr == nil {
			t.Error("invalid enqueue returned nil")
		}
		equal(t, "failed enqueue state", env, fixture(7))
	})
	for _, row := range []struct {
		name string
		seq  uint64
	}{{"unset_sequence", 0}, {"nonzero_sequence", 999}} {
		t.Run(row.name, func(t *testing.T) {
			t.Parallel()
			rt := actorrt.NewRuntime(config{})
			env := fixture(7)
			good := message(8)
			requireOK(t, "valid fixture before changing caller sequence", good.Validate())
			good.Seq = row.seq
			err := rt.EnqueueOutbox(&env, good)
			t.Logf("enqueue: err=%v next sequence=%d", err, env.NextOutboxSeq)
			requireOK(t, "enqueue valid message", err)
			good.Payload[0] = '!'
			equal(t, "queued envelope and owned payload", env, fixture(7, 8))
			equal(t, "caller's sequence", good.Seq, row.seq)
		})
	}
}

func testMemState(t *testing.T) {
	t.Run("StagedWritesAndTombstones", testMemStateLayers)
	t.Run("SaveFailureThenRuntimeFlush", testMemStateRuntimeRollback)
	t.Run("CanceledCallsAndGetFault", testMemStateCancellation)
}

func testMemStateLayers(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	var sm actorrt.MemStateManager
	const key = "same/雪"
	value := map[string][]int{"nested": {1}}
	missing, missingErr := sm.Contains(ctx, key)
	setErr := sm.Set(ctx, key, value)
	value["nested"][0] = 9
	var got map[string][]int
	getErr := sm.Get(ctx, key, &got)
	t.Logf("contains=(%t, %v), set=%v, get=%v", missing, missingErr, setErr, getErr)
	requireOK(t, "contains empty key", missingErr)
	equal(t, "empty key exists", missing, false)
	requireOK(t, "stage initial value", setErr)
	requireOK(t, "read staged value", getErr)
	if !reflect.DeepEqual(got, map[string][]int{"nested": {1}}) {
		t.Fatalf("staged value = %v, want nested:[1]", got)
	}
	got["nested"][0] = 8
	assertMemValue(t, &sm, key, 1)
	found, err := sm.Contains(ctx, key)
	requireOK(t, "contains staged value", err)
	equal(t, "contains staged value", found, true)
	requireOK(t, "commit initial value", sm.Save(ctx))
	requireOK(t, "stage update", sm.Set(ctx, key, value))
	assertMemValue(t, &sm, key, 9)
	fault := errors.New("failed update")
	sm.FailNextSave(fault)
	requireError(t, "fail save", sm.Save(ctx), fault)
	assertMemValue(t, &sm, key, 9) // Failed Save must leave dirty staged writes visible.
	requireOK(t, "flush staged update", sm.Flush(ctx))
	assertMemValue(t, &sm, key, 1)
	requireOK(t, "stage deletion", sm.Remove(ctx, key))
	found, err = sm.Contains(ctx, key)
	requireOK(t, "contains pending deletion", err)
	equal(t, "tombstone hides committed key", found, false)
	requireError(t, "read pending deletion", sm.Get(ctx, key, &got), actorrt.ErrStateNotFound)
	sm.FailNextSave(fault)
	requireError(t, "fail tombstone save", sm.Save(ctx), fault)
	requireError(t, "failed save retains staged delete", sm.Get(ctx, key, &got), actorrt.ErrStateNotFound)
	requireOK(t, "discard tombstone", sm.Flush(ctx))
	assertMemValue(t, &sm, key, 1)
	requireOK(t, "stage deletion again", sm.Remove(ctx, key))
	requireOK(t, "new Set supersedes delete", sm.Set(ctx, key, value))
	assertMemValue(t, &sm, key, 9)
	requireOK(t, "delete supersedes staged Set", sm.Remove(ctx, key))
	requireOK(t, "commit deletion", sm.Save(ctx))
	requireOK(t, "flush after deletion commit", sm.Flush(ctx))
	requireError(t, "read committed deletion", sm.Get(ctx, key, &got), actorrt.ErrStateNotFound)
}

func assertMemValue(t *testing.T, sm *actorrt.MemStateManager, key string, n int) {
	t.Helper()
	var got map[string][]int
	requireOK(t, "decode state", sm.Get(t.Context(), key, &got))
	equal(t, "visible state", got, map[string][]int{"nested": {n}})
}

func testMemStateRuntimeRollback(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	var sm actorrt.MemStateManager
	rt := actorrt.NewRuntime(config{State: &sm, SkipUnchangedSave: true})
	before, next := fixture(10), fixture(10, 11)
	setErr := sm.Set(ctx, actorrt.KeyActorEnvelope, before)
	initErr := sm.Save(ctx)
	_, _, loadErr := rt.Load(ctx)
	fault := errors.New("fail next atomic save")
	sm.FailNextSave(fault)
	saveErr := rt.SaveAtomic(ctx, next)
	t.Logf("seed set=%v save=%v; baseline load=%v; faulted save=%v", setErr, initErr, loadErr, saveErr)
	requireOK(t, "seed state", setErr)
	requireOK(t, "commit seed", initErr)
	requireOK(t, "read committed baseline", loadErr)
	requireError(t, "atomic save", saveErr, fault)
	equal(t, "flush count", sm.FlushCount(), 1)
	var visible envelope
	requireOK(t, "read after flush", sm.Get(ctx, actorrt.KeyActorEnvelope, &visible))
	equal(t, "visible committed state", visible, before)
	calls := sm.SaveCount()
	requireOK(t, "retry same change", rt.SaveAtomic(ctx, next))
	equal(t, "retry save count", sm.SaveCount(), calls+1)
	calls = sm.SaveCount()
	requireOK(t, "skip already committed change", rt.SaveAtomic(ctx, next))
	equal(t, "unchanged save count", sm.SaveCount(), calls)
}

func testMemStateCancellation(t *testing.T) {
	t.Parallel()
	var sm actorrt.MemStateManager
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	const key = "key"
	_, containsErr := sm.Contains(ctx, key)
	errs := []error{
		containsErr, sm.Get(ctx, key, new(string)), sm.Set(ctx, key, "canceled"),
		sm.Save(ctx), sm.Flush(ctx), sm.Remove(ctx, key),
	}
	t.Logf("canceled operations: %v", errs)
	for i, err := range errs {
		requireError(t, fmt.Sprintf("canceled operation %d", i), err, context.Canceled)
	}
	requireOK(t, "seed state", sm.Set(t.Context(), key, "ready"))
	fault := errors.New("transient get")
	sm.FailNextGet(fault)
	var value string
	requireError(t, "first get", sm.Get(t.Context(), key, &value), fault)
	requireOK(t, "second get", sm.Get(t.Context(), key, &value))
	equal(t, "second get value", value, "ready")
}

type harnessActor struct {
	id string
	rt *runtime
}

func testHarnessIsolation(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	harness := actorrt.NewMemHarness(func(actorID string, sm *actorrt.MemStateManager) *harnessActor {
		return &harnessActor{id: actorID, rt: actorrt.NewRuntime(config{ActorID: actorID, State: sm})}
	})
	ids := []string{"one/same", "two/same", "snow/雪", "other/雪"}
	type result struct {
		first, cached, restarted *harnessActor
		store, storeAfterRestart *actorrt.MemStateManager
		want, got                envelope
		saveErr, loadErr         error
		exists                   bool
	}
	results := make([]result, len(ids))
	var group sync.WaitGroup
	for i, id := range ids {
		group.Go(func() {
			first := harness.GetOrCreate(id)
			before := harness.State(id)
			env := fixture(7) // Same state key and sequence for every actor.
			env.Control, env.Outbox[0].SourceActorID = id, id
			saveErr := first.rt.SaveAtomic(ctx, env)
			results[i] = result{first: first, cached: harness.GetOrCreate(id), store: before, want: env, saveErr: saveErr}
		})
	}
	// All writes must precede any cold load, so a shared backing key cannot pass
	// by letting each actor read its value before another actor overwrites it.
	group.Wait()
	for i, id := range ids {
		group.Go(func() {
			harness.DropCache(id)
			r := &results[i]
			r.restarted = harness.GetOrCreate(id)
			r.storeAfterRestart = harness.State(id)
			r.got, r.exists, r.loadErr = r.restarted.rt.Load(ctx)
		})
	}
	group.Wait()
	stores := make(map[*actorrt.MemStateManager]string)
	for i, r := range results {
		requireOK(t, "save "+ids[i], r.saveErr)
		requireOK(t, "cold load "+ids[i], r.loadErr)
		equal(t, "actor identity", r.restarted.id, ids[i])
		equal(t, "cold load exists", r.exists, true)
		equal(t, "cold load state and outbox", r.got, r.want)
		if r.first != r.cached || r.first == r.restarted || r.store != r.storeAfterRestart {
			t.Errorf("actor %q cache/state manager identity changed incorrectly", ids[i])
		}
		if other, ok := stores[r.store]; ok {
			t.Errorf("actors %q and %q share one store", ids[i], other)
		}
		stores[r.store] = ids[i]
	}
	changed := results[0].want
	changed.Control = "updated " + ids[0]
	requireOK(t, "update "+ids[0], results[0].restarted.rt.SaveAtomic(ctx, changed))
	for i, want := range []envelope{changed, results[1].want} {
		id := ids[i]
		harness.DropCache(id)
		got, exists, err := harness.GetOrCreate(id).rt.Load(ctx)
		requireOK(t, "cold load after update: "+id, err)
		equal(t, "state exists after update: "+id, exists, true)
		equal(t, "state and outbox after update: "+id, got, want)
	}
}

func testColdRestartDiscardsStaging(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name   string
		mutate func(t *testing.T, sm *actorrt.MemStateManager)
	}{
		{
			name: "staged_update",
			mutate: func(t *testing.T, sm *actorrt.MemStateManager) {
				ctx := t.Context()
				updated := fixture(1)
				updated.Control = "staged-update"
				requireOK(t, "stage update", sm.Set(ctx, actorrt.KeyActorEnvelope, updated))
				fault := errors.New("update commit failed")
				sm.FailNextSave(fault)
				requireError(t, "failed update save", sm.Save(ctx), fault)
				var visible envelope
				requireOK(t, "staged update visible", sm.Get(ctx, actorrt.KeyActorEnvelope, &visible))
				equal(t, "staged update visible", visible.Control, updated.Control)
			},
		},
		{
			name: "staged_remove",
			mutate: func(t *testing.T, sm *actorrt.MemStateManager) {
				ctx := t.Context()
				requireOK(t, "stage remove", sm.Remove(ctx, actorrt.KeyActorEnvelope))
				fault := errors.New("remove commit failed")
				sm.FailNextSave(fault)
				requireError(t, "failed remove save", sm.Save(ctx), fault)
				exists, err := sm.Contains(ctx, actorrt.KeyActorEnvelope)
				requireOK(t, "tombstone visible contains", err)
				equal(t, "tombstone hides committed key", exists, false)
				var visible envelope
				requireError(t, "tombstone visible get", sm.Get(ctx, actorrt.KeyActorEnvelope, &visible), actorrt.ErrStateNotFound)
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ctx := t.Context()
			harness := actorrt.NewMemHarness(func(actorID string, sm *actorrt.MemStateManager) *harnessActor {
				return &harnessActor{id: actorID, rt: actorrt.NewRuntime(config{ActorID: actorID, State: sm})}
			})
			committed := fixture(1)
			first := harness.GetOrCreate("cold")
			requireOK(t, "commit initial envelope", first.rt.SaveAtomic(ctx, committed))
			sm := harness.State("cold")
			tc.mutate(t, sm)
			harness.DropCache("cold")
			second := harness.GetOrCreate("cold")
			if second == first {
				t.Fatal("DropCache must replace the actor instance")
			}
			if harness.State("cold") != sm {
				t.Fatal("DropCache must preserve the actor state manager")
			}
			recovered, exists, err := second.rt.Load(ctx)
			requireOK(t, "cold load after eviction", err)
			equal(t, "cold load exists", exists, true)
			equal(t, "cold load restores original state and outbox", recovered, committed)
		})
	}
}

func testSeqAppend(t *testing.T) {
	t.Parallel()
	backing := []int{1, 2, 99}
	input := backing[:2]
	if cap(input) <= len(input) {
		t.Fatal("fixture must expose spare capacity")
	}
	appended := actorrt.SeqAppend(input, 3)
	t.Logf("appended=%v, original backing=%v", appended, backing)
	if !reflect.DeepEqual(appended, []int{1, 2, 3}) {
		t.Fatalf("append result = %v, want [1 2 3]", appended)
	}
	equal(t, "sibling slice including spare cell", backing, []int{1, 2, 99})
	appended[0] = 42
	equal(t, "old prefix after result mutation", input, []int{1, 2})
}

func TestMemReminderScheduler(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	var reminders actorrt.MemReminderScheduler
	first := reminders.Schedule(ctx, "gate", "same", "ack", time.Second)
	t.Logf("initial reminder schedule: %v", first)
	requireOK(t, "first schedule", first)
	equal(t, "first schedule count", reminders.ScheduledCount, 1)
	fault := errors.New("reminder unavailable")
	reminders.FailNextSchedule(fault)
	requireError(t, "injected schedule", reminders.Schedule(ctx, "timeout", "same", "ack", time.Second), fault)
	requireOK(t, "schedule after failure", reminders.Schedule(ctx, "timeout", "same", "ack", time.Second))
	reminders.FailNextCancel(fault)
	requireError(t, "injected cancel", reminders.Cancel(ctx, "gate", "same", "ack"), fault)
	requireOK(t, "cancel after failure", reminders.Cancel(ctx, "gate", "same", "ack"))
	if reminders.CanceledCount < 1 {
		t.Error("successful cancel was not counted")
	}
}

func TestEnvelopeHelpers(t *testing.T) {
	t.Parallel()
	t.Run("Clones", testClones)
	t.Run("JSONFallback", testCloneDomainFallback)
	t.Run("Sets", testSets)
	t.Run("Sequences", testSequences)
	t.Run("Maps", testMaps)
}

type fastDomain struct {
	Data    []int
	NonJSON chan int
}

var _ actorrt.Cloner[fastDomain] = fastDomain{}

func (f fastDomain) Clone() fastDomain {
	return fastDomain{Data: append([]int(nil), f.Data...), NonJSON: f.NonJSON}
}

func testClones(t *testing.T) {
	t.Parallel()
	in := fixture(9).Domain
	viaJSON, cloneErr := actorrt.CloneViaJSON(in)
	fast := fastDomain{Data: []int{2, 3}, NonJSON: make(chan int)}
	viaFast, fastErr := actorrt.CloneDomain(fast)
	t.Logf("JSON clone=(%v, %v); typed clone=(%v, %v)", viaJSON, cloneErr, viaFast.Data, fastErr)
	requireOK(t, "clone via JSON", cloneErr)
	equal(t, "JSON clone value", viaJSON, in)
	for _, values := range viaJSON.Values {
		values[0] = 7
	}
	equal(t, "JSON clone input", in, fixture(9).Domain)
	requireOK(t, "clone via typed cloner", fastErr)
	equal(t, "typed clone value", viaFast, fast)
	if len(viaFast.Data) != 2 {
		t.Fatalf("typed clone length = %d, want 2", len(viaFast.Data))
	}
	viaFast.Data[0] = 9
	equal(t, "typed clone input", fast.Data, []int{2, 3})
}

func testCloneDomainFallback(t *testing.T) {
	t.Parallel()
	in := fixture().Domain
	got, err := actorrt.CloneDomain(in)
	_, badErr := actorrt.CloneViaJSON(make(chan int))
	t.Logf("plain clone=(%v, %v); unsupported clone error=%v", got, err, badErr)
	requireOK(t, "clone plain domain", err)
	equal(t, "cloned domain", got, in)
	for key := range got.Values {
		delete(got.Values, key)
	}
	equal(t, "clone did not remove original items", in, fixture().Domain)
	var unsupported *json.UnsupportedTypeError
	if !errors.As(badErr, &unsupported) {
		t.Errorf("unsupported clone error = %v", badErr)
	}
}

func mutateSliceResult[T comparable](t *testing.T, name string, got, want []T, index int, replacement T) {
	t.Helper()
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("%s = %v, want %v", name, got, want)
	}
	got[index] = replacement
}

func testSets(t *testing.T) {
	t.Parallel()
	in := []int{1, 3, 5}
	dedupInput := []int{1, 3, 5}
	deleteInput := []int{1, 3, 5}
	added, dedup := actorrt.SetAdd(in, 2), actorrt.SetAdd(dedupInput, 3)
	removed := actorrt.SetDel(deleteInput, 3)
	present, absent := actorrt.SetHas(in, 3), actorrt.SetHas(in, 4)
	first, empty := actorrt.SetPeek(in), actorrt.SetPeek([]int(nil))
	t.Logf("set results: add=%v dedup=%v del=%v membership=(%t,%t) peek=(%d,%d)", added, dedup, removed, present, absent, first, empty)
	wantInput := []int{1, 3, 5}
	mutateSliceResult(t, "added in order", added, []int{1, 2, 3, 5}, 0, 99)
	equal(t, "input after mutating add result", in, wantInput)
	mutateSliceResult(t, "deduplicated", dedup, []int{1, 3, 5}, 0, 99)
	equal(t, "input after mutating deduplicated result", dedupInput, wantInput)
	mutateSliceResult(t, "removed", removed, []int{1, 5}, 0, 99)
	equal(t, "input after mutating delete result", deleteInput, wantInput)
	equal(t, "present", present, true)
	equal(t, "absent", absent, false)
	equal(t, "ordered peek", first, 1)
	equal(t, "empty peek", empty, 0)
}

func testSequences(t *testing.T) {
	t.Parallel()
	in := []string{"a", "b", "a"}
	prependInput := []string{"a", "b", "a"}
	removeInput := []string{"a", "b", "a"}
	head, tail := actorrt.SeqHead(in), actorrt.SeqTail(in)
	present, absent := actorrt.SeqHas(in, "a"), actorrt.SeqHas(in, "x")
	prepended := actorrt.SeqPrepend("start", prependInput)
	removed := actorrt.SeqRemove(removeInput, "a")
	t.Logf("sequence results: head=%q tail=%v membership=(%t,%t) prepend=%v remove=%v", head, tail, present, absent, prepended, removed)
	equal(t, "head", head, "a")
	equal(t, "present", present, true)
	equal(t, "absent", absent, false)
	wantInput := []string{"a", "b", "a"}
	mutateSliceResult(t, "tail", tail, []string{"b", "a"}, 0, "changed")
	equal(t, "input after mutating tail", in, wantInput)
	mutateSliceResult(t, "prepend", prepended, []string{"start", "a", "b", "a"}, 1, "changed")
	equal(t, "input after mutating prepend result", prependInput, wantInput)
	mutateSliceResult(t, "remove first only", removed, []string{"b", "a"}, 0, "changed")
	equal(t, "input after mutating remove result", removeInput, wantInput)
	equal(t, "empty head", actorrt.SeqHead([]string(nil)), "")
	equal(t, "empty tail length", len(actorrt.SeqTail([]string(nil))), 0)
}

func testMaps(t *testing.T) {
	t.Parallel()
	in := map[string]int{"z": 3, "é": 7, "a": 1}
	keys := actorrt.SortedKeys(in)
	set := actorrt.MapSet(in, "a", 9)
	del := actorrt.MapDel(in, "z")
	present, absent := actorrt.MapGet(in, "é"), actorrt.MapGet(in, "missing")
	t.Logf("map results: keys=%v set=%v del=%v lookup=(%d,%d)", keys, set, del, present, absent)
	equal(t, "sorted keys", keys, []string{"a", "z", "é"})
	equal(t, "set result", set, map[string]int{"z": 3, "é": 7, "a": 9})
	equal(t, "delete result", del, map[string]int{"é": 7, "a": 1})
	equal(t, "get present", present, 7)
	equal(t, "get absent", absent, 0)
	equal(t, "set into nil map", actorrt.MapSet[string, int](nil, "first", 1), map[string]int{"first": 1})
	delete(set, "é")
	delete(del, "a")
	equal(t, "unchanged input", in, map[string]int{"z": 3, "é": 7, "a": 1})
}

func TestTransitionTraceAPI(t *testing.T) {
	actorrt.SetTraceWriter(io.Discard)
	t.Cleanup(func() { actorrt.SetTraceWriter(nil) })
	actorrt.EmitTransitionTrace(actorrt.TransitionTrace{ActorType: "gate", ActorID: "source", Action: "load"})
}
