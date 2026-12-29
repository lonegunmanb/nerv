package timeout_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/lonegunmanb/nerv/contracts/actors"
	"github.com/lonegunmanb/nerv/internal/actor/gen/timeout"
	"github.com/lonegunmanb/nerv/internal/actor/timeout/domain"
	"github.com/lonegunmanb/nerv/internal/actorrt"
	"github.com/lonegunmanb/nerv/internal/protocol"
	"github.com/lonegunmanb/nerv/internal/relay"
	"github.com/lonegunmanb/nerv/internal/runtime/local"
)

const (
	timeoutID    = "timeout-A"
	reflexID     = "reflex-B"
	initialDelay = 2 * time.Hour
	repeatEvery  = 12 * time.Hour
)

func TestTimeoutActor_Adversarial(t *testing.T) {
	// Probe 1: Oscillation and RepeatThenRevoke interleave Tick, sibling RPCs, wake and acknowledgment.
	// Probe 2: Oscillation overlaps generations at the new deadline; SQLite reuses the actor ID and domain key across types.
	// Probe 3: Reminder, publisher, save counters, committed key reads, and relay delivery are independent oracles.
	// Probe 4: FailedSave rolls back both keys before retry; RepeatThenRevoke replays a stale wake and Tick.
	// Probe 5: SQLiteColdRestart uses a real file, the actor constructor, and JSON RPCs with UTF-8 and quotes.
	t.Run("ArmDisarmArmRejectsGhostTick", testOscillation)
	t.Run("RepeatThenRevoke", testRepeatThenRevoke)
	t.Run("FailNextSaveRollsBackBothKeys", testTimeoutFailedSave)
	t.Run("SQLiteColdRestart", testTimeoutColdRestart)
}

func testOscillation(t *testing.T) {
	t.Parallel()
	transport := newTimeoutRelay(t)
	pub := &timeoutPublisher{bus: transport.bus}
	reminders := &timeoutReminders{}
	sm, actor := memTimeout(pub, reminders)
	transport.actor = actor
	start := timeoutStart()
	firstArm(t, sm, actor, armAt(start, 0))
	assertArmed(t, sm, 1, start)
	mustInvokeEffect(t, actor, "Disarm", actors.TimeoutDisarmReq{LogicalNow: start.Add(time.Hour)},
		actors.TimeoutResp{Kind: domain.EffectCancel, Generation: 1})
	env, state := readTimeout(t, sm)
	if env.Control != (actors.TimeoutControl{Phase: actors.TimeoutIdle}) || state.Phase != domain.PhaseIdle || state.Generation != 2 || state.ArmedAt != nil || state.NextFireAt != nil {
		t.Fatalf("Disarm did not clear the timer and advance generation: %+v %+v", env.Control, state)
	}
	reminders.assertDueCalls(t, scheduleDue(initialDelay), cancelDue())

	rearmed := start.Add(90 * time.Minute)
	mustInvoke(t, actor, "Arm", armAt(rearmed, 0))
	assertArmed(t, sm, 3, rearmed)
	reminders.assertDueCalls(t, scheduleDue(initialDelay), cancelDue(), scheduleDue(initialDelay))
	before, beforeState := readTimeout(t, sm)
	due := rearmed.Add(initialDelay)
	mustInvokeEffect(t, actor, "OnTick", tickAt(1, due, "stale"), actors.TimeoutResp{Kind: domain.EffectNone})
	after, afterState := readTimeout(t, sm)
	if !reflect.DeepEqual(after, before) || !reflect.DeepEqual(afterState, beforeState) || pub.sent != 0 {
		t.Fatalf("old generation acted at the new deadline: %+v %+v, publications=%d", after, afterState, pub.sent)
	}

	tick := tickAt(3, due, `fresh/"注文"`)
	saves := sm.SaveCount()
	mustInvokeEffect(t, actor, "OnTick", tick,
		actors.TimeoutResp{Kind: domain.EffectExpire, Generation: 3, FireCount: 1, Elapsed: initialDelay})
	mustTimeout(t, sm.Flush(t.Context())) // Read both committed keys before releasing delivery.
	env, state = readTimeout(t, sm)
	head := assertTimeoutHead(t, env, tick, 1)
	if sm.SaveCount() != saves+1 || env.Control != (actors.TimeoutControl{Phase: actors.TimeoutExpired, LastTickFired: true}) ||
		state.Phase != domain.PhaseExpired || state.Generation != 3 || state.FireCount != 1 || state.NextFireAt != nil {
		t.Fatalf("one-shot must commit both keys in one save: %+v %+v; saves=%d", env, state, sm.SaveCount()-saves)
	}
	transport.deliverAndAck(t, head)
	drained, afterState := readTimeout(t, sm)
	if len(drained.Outbox) != 0 || drained.NextOutboxSeq != head.Seq || drained.Control != env.Control || !reflect.DeepEqual(afterState, state) {
		t.Fatalf("relay ack modified more than the outbox head: %+v %+v", drained, afterState)
	}
	mustInvoke(t, actor, "OnTick", tick)
	duplicate, afterState := readTimeout(t, sm)
	if duplicate.Control.LastTickFired || len(duplicate.Outbox) != 0 || duplicate.NextOutboxSeq != head.Seq || pub.sent != 1 || !reflect.DeepEqual(afterState, state) {
		t.Fatalf("duplicate one-shot fired again: %+v %+v, publications=%d", duplicate, afterState, pub.sent)
	}
}

func testRepeatThenRevoke(t *testing.T) {
	t.Parallel()
	pub, reminders := &timeoutPublisher{}, &timeoutReminders{}
	sm, actor := memTimeout(pub, reminders)
	start := timeoutStart()
	firstArm(t, sm, actor, armAt(start, repeatEvery))
	firstDue := start.Add(initialDelay)
	completeRepeat(t, sm, actor, pub, tickAt(1, firstDue, "repeat-1"), 1)
	reminders.assertDueCalls(t, scheduleDue(initialDelay), scheduleDue(time.Second))
	completeRepeat(t, sm, actor, pub, tickAt(1, firstDue.Add(repeatEvery), "repeat-2"), 2)
	reminders.assertDueCalls(t, scheduleDue(initialDelay), scheduleDue(time.Second), scheduleDue(time.Second))
	queuedWake := pub.wakes[1]

	mustInvokeEffect(t, actor, "Revoke", actors.TimeoutRevokeReq{AuthzEpoch: 9},
		actors.TimeoutResp{Kind: domain.EffectCancel, Generation: 1})
	env, state := readTimeout(t, sm)
	if env.Control != (actors.TimeoutControl{Phase: actors.TimeoutRevoked}) || state.Phase != domain.PhaseRevoked ||
		state.Generation != 2 || state.AuthzEpoch != 9 || state.ArmedAt != nil || state.NextFireAt != nil || len(env.Outbox) != 0 {
		t.Fatalf("Revoke did not clear the timer and enter the terminal phase: %+v %+v", env, state)
	}
	mustBlock(t, actor, queuedWake.TargetMethod, queuedWake)
	late := firstDue.Add(3 * repeatEvery)
	mustInvoke(t, actor, "OnTick", tickAt(1, late, "late"))
	mustBlock(t, actor, "Arm", armAt(late, repeatEvery))
	after, afterState := readTimeout(t, sm)
	if !reflect.DeepEqual(after, env) || !reflect.DeepEqual(afterState, state) || pub.sent != 2 {
		t.Fatalf("revoked actor resumed work: %+v %+v, publications=%d", after, afterState, pub.sent)
	}
	reminders.assertDueCalls(t, scheduleDue(initialDelay), scheduleDue(time.Second), scheduleDue(time.Second), cancelDue())
}

func completeRepeat(t *testing.T, sm *actorrt.MemStateManager, actor *timeout.TimeoutActor, pub *timeoutPublisher, tick actors.TimeoutTickReq, seq uint64) {
	t.Helper()
	nextDue := tick.LogicalNow.Add(repeatEvery)
	mustInvokeEffect(t, actor, "OnTick", tick, actors.TimeoutResp{
		Kind: domain.EffectExpire, Generation: 1, FireCount: seq,
		Elapsed: tick.LogicalNow.Sub(timeoutStart()), FireAt: &nextDue,
	})
	mustTimeout(t, sm.Flush(t.Context()))
	env, state := readTimeout(t, sm)
	head := assertTimeoutHead(t, env, tick, seq)
	want := actors.TimeoutControl{Phase: actors.TimeoutExpired, TimerArmed: true, PendingReschedule: true, LastTickFired: true}
	if env.Control != want || state.FireCount != seq || state.NextFireAt == nil || !state.NextFireAt.Equal(nextDue) {
		t.Fatalf("repeat did not persist its next logical deadline: %+v %+v", env, state)
	}
	if uint64(len(pub.wakes)) != seq || uint64(pub.sent) != seq {
		t.Fatalf("repeat %d must emit and wake once: wakes=%+v publications=%d", seq, pub.wakes, pub.sent)
	}
	wake := pub.wakes[len(pub.wakes)-1]
	if wake.TargetActorType != "timeout" || wake.TargetActorID != timeoutID || wake.TargetMethod != "RearmRepeat" || wake.Reason != "repeat" {
		t.Fatalf("wrong self wake: %+v", wake)
	}
	ackTimeoutHead(t, actor, head.Seq)
	mustInvoke(t, actor, wake.TargetMethod, wake)
	mustTimeout(t, sm.Flush(t.Context()))
	rearmed, afterState := readTimeout(t, sm)
	want.PendingReschedule = false
	if rearmed.Control != want || !reflect.DeepEqual(state, afterState) || len(rearmed.Outbox) != 0 || rearmed.NextOutboxSeq != head.Seq {
		t.Fatalf("RearmRepeat changed more than the control timer: %+v %+v", rearmed, afterState)
	}
}

func testTimeoutFailedSave(t *testing.T) {
	t.Parallel()
	pub, reminders := &timeoutPublisher{}, &timeoutReminders{}
	sm, actor := memTimeout(pub, reminders)
	start := timeoutStart()
	firstArm(t, sm, actor, armAt(start, 0))
	assertArmed(t, sm, 1, start)
	before, beforeState := readTimeout(t, sm)
	saves, flushes := sm.SaveCount(), sm.FlushCount()
	fault := errors.New("injected timeout state save error")
	sm.FailNextSave(fault)
	tick := tickAt(1, start.Add(initialDelay), "retry-same-operation")
	_, err := invokeTimeout(t, actor, "OnTick", tick)
	if !errors.Is(err, fault) || sm.SaveCount() != saves+1 || sm.FlushCount() != flushes+1 {
		t.Fatalf("expected one failed save and one runtime rollback: %v, saves=%d, flushes=%d", err, sm.SaveCount()-saves, sm.FlushCount()-flushes)
	}
	// Do not flush here: a test-side flush would hide leaked staged state.
	after, afterState := readTimeout(t, sm)
	if !reflect.DeepEqual(after, before) || !reflect.DeepEqual(afterState, beforeState) || pub.sent != 0 || len(pub.wakes) != 0 {
		t.Fatalf("failed turn leaked state or effects: %+v %+v; publications=%d; wakes=%v", after, afterState, pub.sent, pub.wakes)
	}
	reminders.assertDueCalls(t, scheduleDue(initialDelay))
	mustInvoke(t, actor, "OnTick", tick)
	mustTimeout(t, sm.Flush(t.Context()))
	env, state := readTimeout(t, sm)
	assertTimeoutHead(t, env, tick, 1)
	if !env.Control.LastTickFired || state.Generation != 1 || state.FireCount != 1 || sm.SaveCount() != saves+2 || pub.sent != 1 {
		t.Fatalf("retry failed to commit once: %+v %+v; publications=%d", env, state, pub.sent)
	}
}

func testTimeoutColdRestart(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "timeout.sqlite")
	start := timeoutStart()
	tick := tickAt(1, start.Add(initialDelay), `sqlite/"注文"`)
	before, state := writeAndCloseTimeout(t, path, tick)
	store := openTimeoutStore(t, path)
	defer func() { mustTimeout(t, store.Close()) }()
	sm, err := store.StateManager("timeout", timeoutID)
	mustTimeout(t, err)
	env, recovered := readTimeout(t, sm)
	if !reflect.DeepEqual(env, before) || !reflect.DeepEqual(recovered, state) {
		t.Fatalf("cold reopen lost control, timestamps, generation or outbox: %+v %+v", env, recovered)
	}
	other, err := store.StateManager("reflex", timeoutID)
	mustTimeout(t, err)
	var sibling string
	mustTimeout(t, other.Get(t.Context(), timeout.KeyTimeoutDomainState, &sibling))
	if sibling != "sibling actor" {
		t.Fatalf("same raw ID and key collided across actor types: %q", sibling)
	}

	pub, reminders := &timeoutPublisher{}, &timeoutReminders{}
	actor := newTimeout(timeoutID, sm, pub, reminders)
	head := assertTimeoutHead(t, env, tick, 1)
	ackTimeoutHead(t, actor, head.Seq)
	mustInvoke(t, actor, "OnTick", tick) // A duplicate at the old deadline must not fire after restart.
	drained, after := readTimeout(t, sm)
	if drained.Control.LastTickFired || len(drained.Outbox) != 0 || drained.NextOutboxSeq != 1 || !reflect.DeepEqual(after, state) || pub.sent != 0 {
		t.Fatalf("duplicate produced work or modified the persisted timer after restart: %+v %+v", drained, after)
	}
	if recovered.NextFireAt == nil {
		t.Fatal("cold restart lost the repeat deadline")
	}
	fresh := tickAt(recovered.Generation, *recovered.NextFireAt, "sqlite/recovered")
	mustInvoke(t, actor, "OnTick", fresh)
	mustTimeout(t, sm.Flush(t.Context()))
	env, after = readTimeout(t, sm)
	assertTimeoutHead(t, env, fresh, 2)
	if pub.sent != 1 || after.FireCount != 2 || after.Generation != recovered.Generation ||
		after.NextFireAt == nil || !after.NextFireAt.Equal(fresh.LogicalNow.Add(repeatEvery)) {
		t.Fatalf("restored timer did not publish and advance once: %+v; publications=%d", after, pub.sent)
	}
}

func writeAndCloseTimeout(t *testing.T, path string, tick actors.TimeoutTickReq) (timeoutEnvelope, domain.TimeoutState) {
	t.Helper()
	store := openTimeoutStore(t, path)
	defer func() { mustTimeout(t, store.Close()) }()
	other, err := store.StateManager("reflex", timeoutID)
	mustTimeout(t, err)
	mustTimeout(t, other.Set(t.Context(), timeout.KeyTimeoutDomainState, "sibling actor"))
	mustTimeout(t, other.Save(t.Context()))
	sm, err := store.StateManager("timeout", timeoutID)
	mustTimeout(t, err)
	actor := newTimeout(timeoutID, sm, &timeoutPublisher{}, &timeoutReminders{})
	start := timeoutStart()
	firstArm(t, sm, actor, armAt(start, repeatEvery))
	mustInvoke(t, actor, "OnTick", tick)
	env, state := readTimeout(t, sm)
	assertTimeoutHead(t, env, tick, 1)
	if state.Generation != 1 || state.FireCount != 1 || state.ArmedAt == nil || !state.ArmedAt.Equal(start) ||
		state.NextFireAt == nil || !state.NextFireAt.Equal(tick.LogicalNow.Add(repeatEvery)) {
		t.Fatalf("invalid pre-restart baseline: %+v", state)
	}
	return env, state
}

type timeoutEnvelope = actorrt.PersistedEnvelope[actors.TimeoutControl, struct{}]

func newTimeout(id string, sm actorrt.StateManager, pub protocol.Publisher, reminders actorrt.ReminderScheduler) *timeout.TimeoutActor {
	return timeout.NewTimeoutActor(id, timeout.TimeoutActorConfig{
		State: sm, Publisher: pub, Reminders: reminders, Domain: timeout.TimeoutDomainAdapter{State: sm}, SkipUnchangedSave: false,
	})
}

func memTimeout(pub protocol.Publisher, reminders actorrt.ReminderScheduler) (*actorrt.MemStateManager, *timeout.TimeoutActor) {
	h := actorrt.NewMemHarness(func(id string, sm *actorrt.MemStateManager) *timeout.TimeoutActor {
		return newTimeout(id, sm, pub, reminders)
	})
	return h.State(timeoutID), h.GetOrCreate(timeoutID)
}

func openTimeoutStore(t *testing.T, path string) *local.SQLiteStore {
	t.Helper()
	store, err := local.OpenSQLiteStore(t.Context(), path)
	mustTimeout(t, err)
	return store
}

func firstArm(t *testing.T, sm actorrt.StateManager, actor *timeout.TimeoutActor, req actors.TimeoutArmReq) {
	t.Helper()
	for _, key := range []string{actorrt.KeyActorEnvelope, timeout.KeyTimeoutDomainState} {
		found, err := sm.Contains(t.Context(), key)
		if err != nil || found {
			t.Fatalf("expected fresh storage for %q: present=%t err=%v", key, found, err)
		}
	}
	payload, err := invokeTimeout(t, actor, "Arm", req)
	if errors.Is(err, timeout.ErrPendingImplementation) {
		// PENDING_IMPL: Arm must persist the first generation and register the business reminder.
		t.Skip("pending implementation in next worker")
	}
	mustTimeout(t, err)
	due := req.LogicalNow.Add(initialDelay)
	assertTimeoutEffect(t, "Arm", payload, actors.TimeoutResp{Kind: domain.EffectSchedule, Generation: 1, FireAt: &due})
}

func invokeTimeout(t *testing.T, actor *timeout.TimeoutActor, method string, req any) ([]byte, error) {
	t.Helper()
	payload, err := json.Marshal(req)
	mustTimeout(t, err)
	return actor.Invoke(t.Context(), method, payload)
}

func mustInvoke(t *testing.T, actor *timeout.TimeoutActor, method string, req any) []byte {
	t.Helper()
	payload, err := invokeTimeout(t, actor, method, req)
	if err != nil {
		t.Fatalf("%s: %v", method, err)
	}
	return payload
}

func mustInvokeEffect(t *testing.T, actor *timeout.TimeoutActor, method string, req any, want actors.TimeoutResp) {
	t.Helper()
	assertTimeoutEffect(t, method, mustInvoke(t, actor, method, req), want)
}

func assertTimeoutEffect(t *testing.T, method string, payload []byte, want actors.TimeoutResp) {
	t.Helper()
	var got actors.TimeoutResp
	if err := json.Unmarshal(payload, &got); err != nil {
		t.Fatalf("%s: decode TimeoutResp: %v", method, err)
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("%s: TimeoutResp = %s, want %+v", method, payload, want)
	}
}

func mustBlock(t *testing.T, actor *timeout.TimeoutActor, method string, req any) {
	t.Helper()
	if _, err := invokeTimeout(t, actor, method, req); !errors.Is(err, actorrt.ErrPreconditionFailed) {
		t.Fatalf("%s in revoked phase: got %v, want ErrPreconditionFailed", method, err)
	}
}

func mustTimeout(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func timeoutStart() time.Time { return time.Date(2026, time.January, 2, 3, 4, 5, 0, time.UTC) }

func armAt(now time.Time, repeat time.Duration) actors.TimeoutArmReq {
	return actors.TimeoutArmReq{LogicalNow: now, After: initialDelay, RepeatEvery: repeat}
}

func tickAt(gen uint64, now time.Time, op string) actors.TimeoutTickReq {
	return actors.TimeoutTickReq{TickGen: gen, LogicalNow: now, DownstreamID: reflexID, OperationID: op}
}

func readTimeout(t *testing.T, sm actorrt.StateManager) (timeoutEnvelope, domain.TimeoutState) {
	t.Helper()
	var env timeoutEnvelope
	var state domain.TimeoutState
	mustTimeout(t, sm.Get(t.Context(), actorrt.KeyActorEnvelope, &env))
	mustTimeout(t, sm.Get(t.Context(), timeout.KeyTimeoutDomainState, &state))
	return env, state
}

func assertArmed(t *testing.T, sm actorrt.StateManager, gen uint64, start time.Time) {
	t.Helper()
	mustTimeout(t, sm.Flush(t.Context()))
	env, state := readTimeout(t, sm)
	if env.Control != (actors.TimeoutControl{Phase: actors.TimeoutArmed, TimerArmed: true}) || len(env.Outbox) != 0 ||
		state.Phase != domain.PhaseArmed || state.Generation != gen || state.ArmedAt == nil || !state.ArmedAt.Equal(start) ||
		state.NextFireAt == nil || !state.NextFireAt.Equal(start.Add(initialDelay)) {
		t.Fatalf("Arm did not commit both keys: %+v %+v", env, state)
	}
}

func assertTimeoutHead(t *testing.T, env timeoutEnvelope, req actors.TimeoutTickReq, seq uint64) protocol.OutboxEnvelope {
	t.Helper()
	if len(env.Outbox) != 1 || env.NextOutboxSeq != seq {
		t.Fatalf("expected one committed expiration at seq %d, got %+v", seq, env)
	}
	head := env.Outbox[0]
	mustTimeout(t, head.Validate())
	if head.Seq != seq || head.Boundary != protocol.BoundaryTimeoutToReflex || head.SourceActorType != "timeout" || head.SourceActorID != timeoutID ||
		head.TargetActorType != "reflex" || head.TargetActorID != req.DownstreamID || head.TargetMethod != "EvaluateAndDispatch" || head.OperationID != req.OperationID {
		t.Fatalf("wrong expiration route: %+v", head)
	}
	assertOperationPayload(t, head.Payload, req.OperationID)
	return head
}

func assertOperationPayload(t *testing.T, payload []byte, want string) {
	t.Helper()
	var body map[string]string
	mustTimeout(t, json.Unmarshal(payload, &body))
	if body["operation_id"] != want {
		t.Fatalf("operation_id=%q, want %q", body["operation_id"], want)
	}
}

func ackTimeoutHead(t *testing.T, actor *timeout.TimeoutActor, seq uint64) {
	t.Helper()
	payload, err := invokeTimeout(t, actor, relay.AckOutboxMethod, relay.AckOutboxRequest{Seq: seq, Verdict: protocol.AckOK})
	assertTimeoutAck(t, payload, err)
}

func assertTimeoutAck(t *testing.T, payload []byte, err error) {
	t.Helper()
	mustTimeout(t, err)
	var removed bool
	mustTimeout(t, json.Unmarshal(payload, &removed))
	if !removed {
		t.Fatalf("ack did not remove the committed head: %s", payload)
	}
}

type timeoutPublisher struct {
	bus   *relay.InMemoryBus
	sent  int
	wakes []protocol.WakeEnvelope
}

func (p *timeoutPublisher) PublishOutbox(ctx context.Context, env protocol.OutboxEnvelope) error {
	p.sent++
	if p.bus != nil {
		return p.bus.PublishOutbox(ctx, env)
	}
	return nil
}

func (p *timeoutPublisher) PublishWake(_ context.Context, env protocol.WakeEnvelope) error {
	p.wakes = append(p.wakes, env)
	return env.Validate()
}

type reminderCall struct {
	typ, id, name string
	cancel        bool
	ttl           time.Duration
}

func scheduleDue(ttl time.Duration) reminderCall {
	return reminderCall{typ: "timeout", id: timeoutID, name: "timeout_due", ttl: ttl}
}
func cancelDue() reminderCall {
	return reminderCall{typ: "timeout", id: timeoutID, name: "timeout_due", cancel: true}
}

type timeoutReminders struct{ calls []reminderCall }

func (r *timeoutReminders) Schedule(_ context.Context, typ, id, name string, ttl time.Duration) error {
	r.calls = append(r.calls, reminderCall{typ: typ, id: id, name: name, ttl: ttl})
	return nil
}

func (r *timeoutReminders) Cancel(_ context.Context, typ, id, name string) error {
	r.calls = append(r.calls, reminderCall{typ: typ, id: id, name: name, cancel: true})
	return nil
}

func (r *timeoutReminders) assertDueCalls(t *testing.T, want ...reminderCall) {
	t.Helper()
	// The runtime also maintains a separate retry reminder for pending outbox work.
	var calls []reminderCall
	for _, call := range r.calls {
		if call.name != actorrt.DefaultAckReminderName {
			calls = append(calls, call)
		}
	}
	if !slices.Equal(calls, want) {
		t.Fatalf("business reminder calls = %+v, want %+v", calls, want)
	}
}

type timeoutRelay struct {
	actor    *timeout.TimeoutActor
	bus      *relay.InMemoryBus
	delivery chan []byte
	release  chan struct{}
	ack      chan timeoutAck
}

type timeoutAck struct {
	request, response []byte
	err               error
}

func newTimeoutRelay(t *testing.T) *timeoutRelay {
	t.Helper()
	r := &timeoutRelay{delivery: make(chan []byte, 1), release: make(chan struct{}), ack: make(chan timeoutAck, 1)}
	invoker, _ := relay.NewTurnLockedInvoker(r)
	r.bus = relay.NewInMemoryBus(invoker, relay.BusOptions{})
	t.Cleanup(r.bus.Close)
	return r
}

func (r *timeoutRelay) InvokeActor(ctx context.Context, typ, id, method string, payload []byte) ([]byte, error) {
	switch {
	case typ == "reflex" && id == reflexID && method == "EvaluateAndDispatch":
		select {
		case r.delivery <- payload:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
		select {
		case <-r.release:
			return nil, nil
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	case typ == "timeout" && id == timeoutID && method == relay.AckOutboxMethod:
		response, err := r.actor.Invoke(ctx, method, payload)
		select {
		case r.ack <- timeoutAck{request: payload, response: response, err: err}:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
		return response, err
	default:
		return nil, fmt.Errorf("unexpected relay route %s/%s.%s", typ, id, method)
	}
}

func (r *timeoutRelay) deliverAndAck(t *testing.T, head protocol.OutboxEnvelope) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	select {
	case payload := <-r.delivery:
		assertOperationPayload(t, payload, head.OperationID)
	case <-ctx.Done():
		t.Fatal("relay did not deliver the committed head")
	}
	close(r.release)
	select {
	case ack := <-r.ack:
		var req relay.AckOutboxRequest
		mustTimeout(t, json.Unmarshal(ack.request, &req))
		if req.Seq != head.Seq || req.Verdict != protocol.AckOK {
			t.Fatalf("wrong relay acknowledgment: %+v", req)
		}
		assertTimeoutAck(t, ack.response, ack.err)
	case <-ctx.Done():
		t.Fatal("relay did not acknowledge the committed head")
	}
}
