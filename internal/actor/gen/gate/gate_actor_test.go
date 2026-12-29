package gate_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/lonegunmanb/nerv/contracts/actors"
	"github.com/lonegunmanb/nerv/internal/actor/gate/domain"
	"github.com/lonegunmanb/nerv/internal/actor/gen/gate"
	"github.com/lonegunmanb/nerv/internal/actorrt"
	"github.com/lonegunmanb/nerv/internal/protocol"
	"github.com/lonegunmanb/nerv/internal/relay"
	"github.com/lonegunmanb/nerv/internal/runtime/local"
)

const (
	gateID        = "orders/注文"
	reflexID      = "dispatch/注文-42"
	idleFor       = 30 * 24 * time.Hour
	resolutionLag = 48 * time.Hour
)

func TestGateActor_Adversarial(t *testing.T) {
	// Probe 1: AtomicOutboxAndRelay exercises ApplyEvent and the relay AckOutbox turn on the same envelope.
	// Probe 2: ConflictBlocksEmitAndGC uses the same revision across slots; SQLiteColdRestart reuses the same ID and key across actor types.
	// Probe 3: AtomicOutboxAndRelay counts saves and reads both committed keys; ResolvedGC checks the tombstone after a cache drop.
	// Probe 4: The ApplyEvent, domain-read and TryGC fault cases check both keys, publication and retry.
	// Probe 5: SQLiteColdRestart uses file-backed SQLite and the JSON Invoke boundary with UTF-8 identifiers.
	t.Run("AtomicOutboxAndRelay", testAtomicOutboxAndRelay)
	t.Run("FailNextSaveRollsBackBothKeys", testFailedSave)
	t.Run("ConflictBlocksEmitAndGC", testConflict)
	t.Run("ConflictPreservesPendingHead", testConflictWithPendingHead)
	t.Run("SecondRisingWhileOutboxPending", testSecondRisingWhileOutboxPending)
	t.Run("RejectedRouteRetry", testRejectedRouteRetry)
	t.Run("ReopenClearsResolution", testReopen)
	t.Run("DomainReadFailureLeavesBothKeysUntouched", testDomainReadFailure)
	t.Run("ResolvedGC", testResolvedGC)
	t.Run("SQLiteColdRestart", testColdRestart)
}

func TestGateSpecContractReachable(t *testing.T) {
	t.Parallel()
	var gate actors.Gate
	if !gate.Inv_ConflictBlocksEmit() || !gate.Inv_ActiveNeverGCed() || !gate.Live_OutboxDrains() {
		t.Fatal("zero-value Gate spec properties must hold")
	}
	requireSpecPanic(t, func() { _, _ = gate.ApplyEvent(actors.GateApplyReq{}) })
	requireSpecPanic(t, func() { _, _ = gate.TryGC(actors.GateGCReq{}) })
}

func requireSpecPanic(t *testing.T, fn func()) {
	t.Helper()
	defer func() {
		if recover() == nil {
			t.Fatal("expected zero-value Gate spec with nil domain to panic")
		}
	}()
	fn()
}

type actorInvoker func(context.Context, string, string, string, []byte) ([]byte, error)

func (f actorInvoker) InvokeActor(ctx context.Context, typ, id, method string, payload []byte) ([]byte, error) {
	return f(ctx, typ, id, method, payload)
}

type delivery struct {
	id, method string
	payload    []byte
}

type relayAck struct {
	request  relay.AckOutboxRequest
	response []byte
	err      error
}

func testAtomicOutboxAndRelay(t *testing.T) {
	t.Parallel()
	delivered := make(chan delivery, 1)
	release := make(chan struct{})
	acked := make(chan relayAck, 1)
	var actor *gate.GateActor
	invoker, enter := relay.NewTurnLockedInvoker(actorInvoker(func(ctx context.Context, typ, id, method string, data []byte) ([]byte, error) {
		switch {
		case typ == "reflex":
			select {
			case delivered <- delivery{id, method, data}:
			case <-ctx.Done():
				return nil, ctx.Err()
			}
			select {
			case <-release:
				return nil, nil
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		case typ == "gate" && id == gateID && method == relay.AckOutboxMethod:
			var req relay.AckOutboxRequest
			if err := json.Unmarshal(data, &req); err != nil {
				return nil, err
			}
			got, err := actor.Invoke(ctx, method, data)
			select {
			case acked <- relayAck{req, got, err}:
			case <-ctx.Done():
			}
			return got, err
		default:
			return nil, fmt.Errorf("unexpected relay route %s/%s.%s", typ, id, method)
		}
	}))
	bus := relay.NewInMemoryBus(invoker, relay.BusOptions{})
	t.Cleanup(bus.Close)
	h := memGate(bus, nil)
	actor = h.GetOrCreate(gateID)
	sm := h.State(gateID)
	requireEmptyGate(t, sm)
	ctx, done := enter(t.Context(), "gate", gateID)
	defer done()

	firstApply(t, ctx, actor, gateEvent("newer", revision("decision", 2, `"ready"`)))
	applyEvent(t, ctx, actor, gateEvent("older", revision("decision", 1, `"pending"`), revision("audit", 1, `true`)))
	// Flush removes staged data; the no-change branch must also have committed its domain update.
	requireGateSuccess(t, sm.Flush(ctx))
	beforeEnv, beforeDom := readGate(t, sm)
	if len(beforeEnv.Outbox) != 0 || beforeDom.Slots["decision"].Rev != 2 || string(beforeDom.Slots["audit"].ValueJSON) != "true" {
		t.Fatalf("late observation lost newer decision or uncommitted audit: envelope=%+v domain=%+v", beforeEnv, beforeDom)
	}
	startSaves := sm.SaveCount()
	req := gateEvent(`op/"é"`, revision("evidence", 1, `true`))
	req.DownstreamID = reflexID
	got := applyEvent(t, ctx, actor, req)
	if !slices.Equal(got.Rising, []string{"ready"}) {
		t.Fatalf("rising = %v, want [ready]", got.Rising)
	}
	requireGateSuccess(t, sm.Flush(ctx))
	env, state := readGate(t, sm)
	head := requireGateHead(t, env, req)
	if sm.SaveCount() != startSaves+1 || env.Control != (actors.GateControl{Phase: actors.GateActive, LastActionEmitted: true, PendingBurst: 1}) ||
		state.Pins["ready"] != domain.TriTrue || string(state.Slots["evidence"].ValueJSON) != "true" || state.Slots["decision"].Rev != 2 {
		t.Fatalf("expected control, facts and outbox committed by one save; saves=%d, control=%+v, domain=%+v", sm.SaveCount()-startSaves, env.Control, state)
	}
	assertRelayDeliveryAndAck(t, delivered, release, acked, head)
	drained, after := readGate(t, sm)
	if len(drained.Outbox) != 0 || drained.NextOutboxSeq != head.Seq || drained.Control != env.Control || !reflect.DeepEqual(after, state) {
		t.Fatalf("AckOutbox did not drain just the head: envelope=%+v domain=%+v", drained, after)
	}
}

func assertRelayDeliveryAndAck(t *testing.T, delivered <-chan delivery, release chan<- struct{}, acked <-chan relayAck, head protocol.OutboxEnvelope) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	select {
	case d := <-delivered:
		var payload map[string]string
		if err := json.Unmarshal(d.payload, &payload); err != nil || payload["operation_id"] != head.OperationID || d.id != reflexID || d.method != "EvaluateAndDispatch" {
			t.Fatalf("relay destination or JSON payload mismatch: delivery=%+v payload=%v err=%v", d, payload, err)
		}
	case <-ctx.Done():
		t.Fatal("relay did not deliver committed outbox head")
	}
	close(release)
	select {
	case ack := <-acked:
		var removed bool
		if err := json.Unmarshal(ack.response, &removed); err != nil || ack.err != nil || !removed || ack.request.Seq != head.Seq || ack.request.Verdict != protocol.AckOK {
			t.Fatalf("relay AckOutbox mismatch: request=%+v response=%q actor error=%v JSON error=%v", ack.request, ack.response, ack.err, err)
		}
	case <-ctx.Done():
		t.Fatal("relay did not acknowledge the outbox head")
	}
}

func testFailedSave(t *testing.T) {
	t.Parallel()
	var published int
	h := memGate(nil, func(context.Context, protocol.OutboxEnvelope) error { published++; return nil })
	sm := h.State(gateID)
	requireEmptyGate(t, sm)
	actor := h.GetOrCreate(gateID)
	firstApply(t, t.Context(), actor, gateEvent("initial", revision("evidence", 1, `true`), revision("decision", 1, `"pending"`)))
	beforeEnv, beforeDom := readGate(t, sm)
	if beforeEnv.Control.Phase != actors.GateActive || len(beforeEnv.Outbox) != 0 || beforeDom.Pins["ready"] != domain.TriFalse {
		t.Fatalf("invalid rollback baseline: %+v %+v", beforeEnv, beforeDom)
	}
	saves, flushes := sm.SaveCount(), sm.FlushCount()
	fault := errors.New("injected GateActor State.Save failure")
	sm.FailNextSave(fault)
	req := gateEvent("failed-then-retried", revision("decision", 2, `"ready"`))
	_, err := actor.ApplyEvent(t.Context(), req)
	if !errors.Is(err, fault) || sm.SaveCount() != saves+1 || sm.FlushCount() != flushes+1 || published != 0 {
		t.Fatalf("failed turn: err=%v saves=%d flushes=%d publications=%d", err, sm.SaveCount()-saves, sm.FlushCount()-flushes, published)
	}
	afterEnv, afterDom := readGate(t, sm)
	if !reflect.DeepEqual(afterEnv, beforeEnv) || !reflect.DeepEqual(afterDom, beforeDom) {
		t.Fatalf("dirty state after rollback: before=%+v %+v; after=%+v %+v", beforeEnv, beforeDom, afterEnv, afterDom)
	}
	got := applyEvent(t, t.Context(), actor, req)
	env, state := readGate(t, sm)
	head := requireGateHead(t, env, req)
	if !slices.Equal(got.Rising, []string{"ready"}) || head.Seq != 1 || published != 1 || state.Pins["ready"] != domain.TriTrue || state.Slots["decision"].Rev != 2 {
		t.Fatalf("retry did not commit exactly one rising edge: response=%+v head=%+v domain=%+v publications=%d", got, head, state, published)
	}
	ackHead(t, actor, head)
	drained, _ := readGate(t, sm)
	if len(drained.Outbox) != 0 || drained.Control != (actors.GateControl{Phase: actors.GateActive, LastActionEmitted: true, PendingBurst: 1}) {
		t.Fatalf("expected emission history after acknowledgment and before replay: %+v", drained)
	}
	duplicate := applyEvent(t, t.Context(), actor, req)
	requireGateSuccess(t, sm.Flush(t.Context()))
	final, _ := readGate(t, sm)
	if len(duplicate.Rising) != 0 || final.Control != (actors.GateControl{Phase: actors.GateActive}) ||
		published != 1 || len(final.Outbox) != 0 || final.NextOutboxSeq != head.Seq {
		t.Fatalf("duplicate did not clear the emission flag without enqueuing: response=%+v envelope=%+v publications=%d", duplicate, final, published)
	}
}

type gateDomainReadFault struct {
	*actorrt.MemStateManager
	next error
}

func (s *gateDomainReadFault) Get(ctx context.Context, key string, out any) error {
	if key == gate.KeyGateDomainState && s.next != nil {
		err := s.next
		s.next = nil
		return err
	}
	return s.MemStateManager.Get(ctx, key, out)
}

type gatePublicationCounter struct {
	outbox, wake int
}

func (p *gatePublicationCounter) PublishOutbox(context.Context, protocol.OutboxEnvelope) error {
	p.outbox++
	return nil
}

func (p *gatePublicationCounter) PublishWake(context.Context, protocol.WakeEnvelope) error {
	p.wake++
	return nil
}

func testDomainReadFailure(t *testing.T) {
	t.Parallel()
	sm := &gateDomainReadFault{MemStateManager: &actorrt.MemStateManager{}}
	pub := &gatePublicationCounter{}
	actor := newGate(gateID, sm, pub, nil)
	requireEmptyGate(t, sm)
	initial := gateEvent("ready-before-read-fault", revision("evidence", 1, `true`), revision("decision", 7, `"ready"`))
	firstApply(t, t.Context(), actor, initial)
	env, _ := readGate(t, sm)
	head := requireGateHead(t, env, initial)
	ackHead(t, actor, head)
	before, facts := readGate(t, sm)
	if len(before.Outbox) != 0 || len(facts.Slots) != 2 || facts.Pins["ready"] != domain.TriTrue || *pub != (gatePublicationCounter{outbox: 1}) {
		t.Fatalf("expected a ready gate with an acknowledged head: %+v %+v publications=%+v", before, facts, pub)
	}

	saves := sm.SaveCount()
	fault := errors.New("injected Gate domain Get failure")
	sm.next = fault
	req := gateEvent("audit-after-read-fault", revision("audit", 2, `true`))
	_, err := actor.ApplyEvent(t.Context(), req)
	if !errors.Is(err, fault) || sm.SaveCount() != saves || *pub != (gatePublicationCounter{outbox: 1}) {
		t.Fatalf("failed domain read: err=%v saves=%d publications=%+v; want storage error and no save or publication", err, sm.SaveCount()-saves, pub)
	}
	after, afterFacts := readGate(t, sm)
	if !reflect.DeepEqual(after, before) || !reflect.DeepEqual(afterFacts, facts) {
		t.Fatalf("failed domain read changed stored keys: before=%+v %+v; after=%+v %+v", before, facts, after, afterFacts)
	}

	resp := applyEvent(t, t.Context(), actor, req)
	requireGateSuccess(t, sm.Flush(t.Context()))
	retried, retriedFacts := readGate(t, sm)
	audit := retriedFacts.Slots["audit"]
	delete(retriedFacts.Slots, "audit")
	if len(resp.Rising) != 0 || len(retried.Outbox) != 0 || retried.NextOutboxSeq != head.Seq ||
		retried.Control != (actors.GateControl{Phase: actors.GateActive}) || !reflect.DeepEqual(retriedFacts, facts) ||
		audit.Rev != 2 || string(audit.ValueJSON) != "true" || sm.SaveCount() != saves+1 || *pub != (gatePublicationCounter{outbox: 1}) {
		t.Fatalf("retry did not commit old facts and new audit without emitting: response=%+v envelope=%+v prior facts=%+v audit=%+v publications=%+v", resp, retried, retriedFacts, audit, pub)
	}
}

func testConflict(t *testing.T) {
	t.Parallel()
	var published int
	h := memGate(nil, func(context.Context, protocol.OutboxEnvelope) error { published++; return nil })
	sm, actor := h.State(gateID), h.GetOrCreate(gateID)
	requireEmptyGate(t, sm)
	firstApply(t, t.Context(), actor, gateEvent("seed", revision("evidence", 7, `true`), revision("decision", 7, `"pending"`)))
	active, domainBefore := readGate(t, sm)
	if active.Control.Phase != actors.GateActive || domainBefore.Conflict || len(domainBefore.Slots) != 2 {
		t.Fatalf("independent slots sharing a revision did not stay active: %+v %+v", active, domainBefore)
	}
	gc := actors.GateGCReq{LogicalNow: gateTime().Add(100 * idleFor), IdleFor: idleFor}
	requireBlockedGC(t, actor, sm, gc)
	resp := applyEvent(t, t.Context(), actor, gateEvent("same-revision-conflict", revision("decision", 7, `"ready"`)))
	env, state := readGate(t, sm)
	if !resp.Conflict || len(resp.Rising) != 0 || env.Control != (actors.GateControl{Phase: actors.GateConflict}) ||
		len(env.Outbox) != 0 || env.NextOutboxSeq != 0 || published != 0 || !state.Conflict || !state.Slots["decision"].Conflict ||
		state.Slots["evidence"].Conflict || state.Pins["ready"] != domain.TriUnknown {
		t.Fatalf("same-revision conflict did not block emission: response=%+v envelope=%+v domain=%+v publications=%d", resp, env, state, published)
	}
	h.DropCache(gateID)
	requireBlockedGC(t, h.GetOrCreate(gateID), sm, gc)
}

func testConflictWithPendingHead(t *testing.T) {
	t.Parallel()
	var sent []protocol.OutboxEnvelope
	h := memGate(nil, func(_ context.Context, head protocol.OutboxEnvelope) error {
		sent = append(sent, head)
		return nil
	})
	sm, actor := h.State(gateID), h.GetOrCreate(gateID)
	requireEmptyGate(t, sm)
	req := gateEvent("ready-before-conflict", revision("evidence", 7, `true`), revision("decision", 7, `"ready"`))
	got, err := actor.ApplyEvent(t.Context(), req)
	requireFirstApply(t, err)
	env, _ := readGate(t, sm)
	head := requireGateHead(t, env, req)
	if !slices.Equal(got.Rising, []string{"ready"}) || env.Control != (actors.GateControl{Phase: actors.GateActive, LastActionEmitted: true, PendingBurst: 1}) ||
		len(sent) != 1 || !reflect.DeepEqual(sent[0], head) {
		t.Fatalf("expected a committed rising event before conflict: response=%+v envelope=%+v publications=%+v", got, env, sent)
	}

	resp := applyEvent(t, t.Context(), actor, gateEvent("same-revision-conflict", revision("decision", 7, `"pending"`)))
	after, facts := readGate(t, sm)
	if !resp.Conflict || len(resp.Rising) != 0 || after.Control != (actors.GateControl{Phase: actors.GateConflict, PendingBurst: 1}) ||
		after.NextOutboxSeq != env.NextOutboxSeq || !reflect.DeepEqual(after.Outbox, env.Outbox) ||
		!facts.Conflict || facts.Slots["decision"].Rev != 7 || !facts.Slots["decision"].Conflict || facts.Slots["evidence"].Conflict {
		t.Fatalf("conflict changed the pending head or retained stale control: response=%+v envelope=%+v domain=%+v", resp, after, facts)
	}
	// The runtime may retry delivery of the existing head on a later turn.
	for _, publication := range sent[1:] {
		if !reflect.DeepEqual(publication, head) {
			t.Fatalf("conflict published a new message: %+v; expected only retries of %+v", publication, head)
		}
	}
}

func testSecondRisingWhileOutboxPending(t *testing.T) {
	t.Parallel()
	h := memGate(nil, retainOutbox)
	sm, actor := h.State(gateID), h.GetOrCreate(gateID)
	requireEmptyGate(t, sm)
	first := gateEvent("rise-1", revision("evidence", 1, `true`), revision("decision", 1, `"ready"`))
	firstApply(t, t.Context(), actor, first)

	drop := gateEvent("fall", revision("evidence", 2, `false`))
	applyEvent(t, t.Context(), actor, drop)

	second := gateEvent("rise-2", revision("evidence", 3, `true`))
	got := applyEvent(t, t.Context(), actor, second)
	env, facts := readGate(t, sm)
	if !slices.Equal(got.Rising, []string{"ready"}) || len(env.Outbox) != 2 ||
		env.Outbox[0].OperationID != "rise-1" || env.Outbox[1].OperationID != "rise-2" ||
		facts.Slots["evidence"].Rev != 3 || facts.Pins["ready"] != domain.TriTrue {
		t.Fatalf("second rising with pending head did not commit FIFO notifications: response=%+v envelope=%+v domain=%+v", got, env, facts)
	}

	dropAgain := gateEvent("fall-2", revision("evidence", 4, `false`))
	applyEvent(t, t.Context(), actor, dropAgain)
	before, beforeFacts := readGate(t, sm)
	third := gateEvent("rise-3", revision("evidence", 5, `true`))
	_, err := actor.ApplyEvent(t.Context(), third)
	if !errors.Is(err, actorrt.ErrPreconditionFailed) {
		t.Fatalf("third rising with full burst returned %v, want ErrPreconditionFailed", err)
	}
	after, afterFacts := readGate(t, sm)
	if !reflect.DeepEqual(after, before) || !reflect.DeepEqual(afterFacts, beforeFacts) || afterFacts.Pins["ready"] != domain.TriFalse {
		t.Fatalf("rejected third rising leaked staged state: before=%+v %+v; after=%+v %+v", before, beforeFacts, after, afterFacts)
	}

	ackHead(t, actor, env.Outbox[0])
	ackHead(t, actor, env.Outbox[1])
	drained, _ := readGate(t, sm)
	if len(drained.Outbox) != 0 {
		t.Fatalf("ACKs did not drain the two-item burst: %+v", drained)
	}
	got = applyEvent(t, t.Context(), actor, third)
	retried, retriedFacts := readGate(t, sm)
	if !slices.Equal(got.Rising, []string{"ready"}) || len(retried.Outbox) != 1 ||
		retried.Outbox[0].OperationID != "rise-3" || retriedFacts.Pins["ready"] != domain.TriTrue || retriedFacts.Slots["evidence"].Rev != 5 {
		t.Fatalf("retry after drain did not commit the rising edge: response=%+v envelope=%+v domain=%+v", got, retried, retriedFacts)
	}
}

func testRejectedRouteRetry(t *testing.T) {
	t.Parallel()
	var published int
	h := memGate(nil, func(context.Context, protocol.OutboxEnvelope) error { published++; return nil })
	sm, actor := h.State(gateID), h.GetOrCreate(gateID)
	requireEmptyGate(t, sm)

	baseline := gateEvent("baseline", revision("evidence", 1, `true`), revision("decision", 1, `"pending"`))
	firstApply(t, t.Context(), actor, baseline)
	beforeEnv, beforeFacts := readGate(t, sm)
	if len(beforeEnv.Outbox) != 0 || published != 0 || beforeFacts.Slots["decision"].Rev != 1 {
		t.Fatalf("unexpected baseline before route rejection: envelope=%+v domain=%+v published=%d", beforeEnv, beforeFacts, published)
	}
	saves, flushes := sm.SaveCount(), sm.FlushCount()

	req := gateEvent("ready", revision("decision", 2, `"ready"`))
	req.DownstreamID = " "
	_, err := actor.ApplyEvent(t.Context(), req)
	if err == nil || !strings.Contains(err.Error(), "target_actor_id") {
		t.Fatalf("blank route: got %v, want target_actor_id validation error", err)
	}
	afterEnv, afterFacts := readGate(t, sm)
	if !reflect.DeepEqual(afterEnv, beforeEnv) || !reflect.DeepEqual(afterFacts, beforeFacts) ||
		published != 0 || sm.SaveCount() != saves || sm.FlushCount() != flushes {
		t.Fatalf("rejected route leaked state or published: before=%+v %+v; after=%+v %+v; published=%d saves=%d flushes=%d",
			beforeEnv, beforeFacts, afterEnv, afterFacts, published, sm.SaveCount()-saves, sm.FlushCount()-flushes)
	}

	req.DownstreamID = reflexID
	got := applyEvent(t, t.Context(), actor, req)
	requireGateSuccess(t, sm.Flush(t.Context()))
	env, facts := readGate(t, sm)
	if !slices.Equal(got.Rising, []string{"ready"}) || len(env.Outbox) != 1 ||
		env.Outbox[0].OperationID != "ready" || facts.Slots["decision"].Rev != 2 || published != 1 {
		t.Fatalf("corrected retry lost the edge: response=%+v envelope=%+v domain=%+v published=%d", got, env, facts, published)
	}
}

func testReopen(t *testing.T) {
	t.Parallel()
	h := memGate(nil, retainOutbox)
	sm, actor := h.State(gateID), h.GetOrCreate(gateID)
	requireEmptyGate(t, sm)
	req := gateEvent("ready-before-reopening", revision("evidence", 1, `true`), revision("decision", 1, `"ready"`))
	firstApply(t, t.Context(), actor, req)
	resolved := gateResolution()
	applyEvent(t, t.Context(), actor, resolved)
	env, facts := readGate(t, sm)
	if env.Control != (actors.GateControl{Phase: actors.GateResolved, EverResolved: true, PendingBurst: 1}) ||
		facts.ResolvedAt == nil || !facts.ResolvedAt.Equal(resolved.LogicalNow) || facts.Pins["ready"] != domain.TriTrue {
		t.Fatalf("expected a resolved gate before reopening: %+v %+v", env, facts)
	}
	ackHead(t, actor, requireGateHead(t, env, req))

	reopen := gateEvent("reopen", revision("closed", 2, `false`))
	reopen.LogicalNow = resolved.LogicalNow.Add(time.Hour)
	resp := applyEvent(t, t.Context(), actor, reopen)
	requireGateSuccess(t, sm.Flush(t.Context()))
	after, state := readGate(t, sm)
	if len(resp.Rising) != 0 || after.Control != (actors.GateControl{Phase: actors.GateActive}) ||
		after.NextOutboxSeq != env.NextOutboxSeq || len(after.Outbox) != 0 || state.ResolvedAt != nil ||
		state.Pins["ready"] != domain.TriTrue || state.Slots["closed"].Rev != 2 || string(state.Slots["closed"].ValueJSON) != "false" {
		t.Fatalf("newer non-rising observation did not reopen the gate: response=%+v envelope=%+v domain=%+v", resp, after, state)
	}
}

func testResolvedGC(t *testing.T) {
	t.Parallel()
	h := memGate(nil, retainOutbox)
	sm, actor := h.State(gateID), h.GetOrCreate(gateID)
	requireEmptyGate(t, sm)
	req := gateEvent("pending-outbox", revision("evidence", 1, `true`), revision("decision", 1, `"ready"`))
	firstApply(t, t.Context(), actor, req)
	resolved := gateResolution()
	applyEvent(t, t.Context(), actor, resolved)
	env, state := readGate(t, sm)
	head := requireGateHead(t, env, req)
	if env.Control != (actors.GateControl{Phase: actors.GateResolved, EverResolved: true, PendingBurst: 1}) ||
		state.ResolvedAt == nil || !state.ResolvedAt.Equal(resolved.LogicalNow) {
		t.Fatalf("expected resolved gate with pending outbox: %+v %+v", env, state)
	}
	atDeadline := actors.GateGCReq{LogicalNow: resolved.LogicalNow.Add(idleFor), IdleFor: idleFor}
	requireBlockedGC(t, actor, sm, atDeadline)
	ackHead(t, actor, head)
	requireGCBeforeDeadline(t, actor, sm, req.LogicalNow, atDeadline)
	tombstone := requireGCAtomicRetry(t, actor, sm, atDeadline)
	h.DropCache(gateID)
	saves := sm.SaveCount()
	_, err := invokeApply(t, h.GetOrCreate(gateID), req)
	if !errors.Is(err, actorrt.ErrPreconditionFailed) {
		t.Fatalf("late ApplyEvent returned %v, want ErrPreconditionFailed", err)
	}
	if after := requireTombstone(t, sm); sm.SaveCount() != saves || !reflect.DeepEqual(after, tombstone) {
		t.Fatalf("late ApplyEvent changed the tombstone: before=%+v after=%+v", tombstone, after)
	}
}

func requireGCBeforeDeadline(t *testing.T, actor *gate.GateActor, sm actorrt.StateManager, activatedAt time.Time, deadline actors.GateGCReq) {
	t.Helper()
	before, facts := readGate(t, sm)
	for _, now := range []time.Time{activatedAt.Add(deadline.IdleFor), deadline.LogicalNow.Add(-time.Nanosecond)} {
		result, err := actor.TryGC(t.Context(), actors.GateGCReq{LogicalNow: now, IdleFor: deadline.IdleFor})
		requireGateSuccess(t, err)
		if result.Collected {
			t.Fatalf("GC collected at %s before the resolution deadline %s", now, deadline.LogicalNow)
		}
		after, afterFacts := readGate(t, sm)
		if !reflect.DeepEqual(after, before) || !reflect.DeepEqual(afterFacts, facts) {
			t.Fatalf("GC changed persisted state at %s before the deadline %s: %+v %+v", now, deadline.LogicalNow, after, afterFacts)
		}
	}
}

func requireGCAtomicRetry(t *testing.T, actor *gate.GateActor, sm *actorrt.MemStateManager, deadline actors.GateGCReq) gateEnvelope {
	t.Helper()
	before, facts := readGate(t, sm)
	saves, flushes := sm.SaveCount(), sm.FlushCount()
	fault := errors.New("injected TryGC State.Save failure")
	sm.FailNextSave(fault)
	_, err := actor.TryGC(t.Context(), deadline)
	if !errors.Is(err, fault) || sm.SaveCount() != saves+1 || sm.FlushCount() != flushes+1 {
		t.Fatalf("failed GC: err=%v saves=%d flushes=%d, want storage fault and one save and rollback", err, sm.SaveCount()-saves, sm.FlushCount()-flushes)
	}
	after, afterFacts := readGate(t, sm)
	if !reflect.DeepEqual(after, before) || !reflect.DeepEqual(afterFacts, facts) {
		t.Fatalf("failed GC changed envelope or domain: before=%+v %+v; after=%+v %+v", before, facts, after, afterFacts)
	}

	result, err := actor.TryGC(t.Context(), deadline)
	requireGateSuccess(t, err)
	if !result.Collected || sm.SaveCount() != saves+2 {
		t.Fatalf("GC retry at %s: collected=%t saves=%d, want collection and one save", deadline.LogicalNow, result.Collected, sm.SaveCount()-saves-1)
	}
	requireGateSuccess(t, sm.Flush(t.Context()))
	tombstone := requireTombstone(t, sm)
	if tombstone.NextOutboxSeq != before.NextOutboxSeq {
		t.Fatalf("GC changed outbox sequence: got %d, want %d", tombstone.NextOutboxSeq, before.NextOutboxSeq)
	}
	return tombstone
}

func testColdRestart(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "gate.sqlite")
	req := gateEvent(`sqlite/"注文"`, revision("evidence", 1, `true`), revision("decision", 4, `"ready"`))
	before, facts := writeAndCloseGate(t, path, req)

	store := openGateStore(t, path)
	defer closeGateStore(t, store)
	sm, err := store.StateManager("gate", gateID)
	requireGateSuccess(t, err)
	env, state := readGate(t, sm)
	if !reflect.DeepEqual(env, before) || !reflect.DeepEqual(state, facts) {
		t.Fatalf("SQLite lost data across restart: before=%+v %+v; after=%+v %+v", before, facts, env, state)
	}
	sibling, err := store.StateManager("reflex", gateID)
	requireGateSuccess(t, err)
	var other string
	requireGateSuccess(t, sibling.Get(t.Context(), gate.KeyGateDomainState, &other))
	if other != "other actor" {
		t.Fatalf("same ID and state key in the reflex namespace were overwritten: %q", other)
	}

	actor := newGate(gateID, sm, nil, retainOutbox)
	deadline := actors.GateGCReq{LogicalNow: gateResolution().LogicalNow.Add(idleFor), IdleFor: idleFor}
	requireBlockedGC(t, actor, sm, deadline)
	ackHead(t, actor, requireGateHead(t, env, req))
	replay := req
	replay.LogicalNow = gateResolution().LogicalNow
	got, err := invokeApply(t, actor, replay)
	requireGateSuccess(t, err)
	drained, after := readGate(t, sm)
	if len(got.Rising) != 0 || len(drained.Outbox) != 0 || drained.Control != (actors.GateControl{Phase: actors.GateResolved, EverResolved: true}) ||
		drained.NextOutboxSeq != env.NextOutboxSeq || !reflect.DeepEqual(after, state) {
		t.Fatalf("restart lost facts or re-emitted after ack and duplicate: response=%+v envelope=%+v domain=%+v", got, drained, after)
	}
	requireGCBeforeDeadline(t, actor, sm, req.LogicalNow, deadline)
	collected, err := actor.TryGC(t.Context(), deadline)
	requireGateSuccess(t, err)
	if !collected.Collected {
		t.Fatalf("GC deferred at the persisted resolution deadline %s after restart", deadline.LogicalNow)
	}
	requireGateSuccess(t, sm.Flush(t.Context()))
	requireTombstone(t, sm)
}

func writeAndCloseGate(t *testing.T, path string, req actors.GateApplyReq) (gateEnvelope, domain.GateState) {
	t.Helper()
	store := openGateStore(t, path)
	defer closeGateStore(t, store)
	other, err := store.StateManager("reflex", gateID)
	requireGateSuccess(t, err)
	requireGateSuccess(t, other.Set(t.Context(), gate.KeyGateDomainState, "other actor"))
	requireGateSuccess(t, other.Save(t.Context()))
	sm, err := store.StateManager("gate", gateID)
	requireGateSuccess(t, err)
	requireEmptyGate(t, sm)
	actor := newGate(gateID, sm, nil, retainOutbox)
	got, err := invokeApply(t, actor, req)
	requireFirstApply(t, err)
	if !slices.Equal(got.Rising, []string{"ready"}) {
		t.Fatalf("JSON ApplyEvent response rising = %v, want [ready]", got.Rising)
	}
	resolved := gateResolution()
	applyEvent(t, t.Context(), actor, resolved)
	env, state := readGate(t, sm)
	requireGateHead(t, env, req)
	if env.Control != (actors.GateControl{Phase: actors.GateResolved, EverResolved: true, PendingBurst: 1}) ||
		state.ResolvedAt == nil || !state.ResolvedAt.Equal(resolved.LogicalNow) || state.Pins["ready"] != domain.TriTrue ||
		state.Slots["decision"].Rev != 4 || string(state.Slots["closed"].ValueJSON) != "true" {
		t.Fatalf("SQLite baseline is missing control, slots, pins or resolution timestamp: %+v %+v", env, state)
	}
	return env, state
}

func openGateStore(t *testing.T, path string) *local.SQLiteStore {
	t.Helper()
	store, err := local.OpenSQLiteStore(t.Context(), path)
	requireGateSuccess(t, err)
	return store
}

func closeGateStore(t *testing.T, store *local.SQLiteStore) {
	t.Helper()
	requireGateSuccess(t, store.Close())
}

type gateEnvelope = actorrt.PersistedEnvelope[actors.GateControl, struct{}]

func memGate(pub protocol.Publisher, fallback actorrt.FallbackHandler) *actorrt.MemHarness[*gate.GateActor] {
	return actorrt.NewMemHarness(func(id string, state *actorrt.MemStateManager) *gate.GateActor {
		return newGate(id, state, pub, fallback)
	})
}

func newGate(id string, state actorrt.StateManager, pub protocol.Publisher, fallback actorrt.FallbackHandler) *gate.GateActor {
	return gate.NewGateActor(id, gate.GateActorConfig{
		State: state, Publisher: pub, Fallback: fallback, Reminders: &actorrt.MemReminderScheduler{},
		Domain: gate.GateDomainAdapter{State: state, Derived: deriveGatePins}, SkipUnchangedSave: false,
	})
}

func retainOutbox(context.Context, protocol.OutboxEnvelope) error { return nil }

func gateTime() time.Time { return time.Date(2026, time.January, 2, 3, 4, 5, 0, time.UTC) }

func gateEvent(op string, obs ...domain.SlotObservation) actors.GateApplyReq {
	return actors.GateApplyReq{Observations: obs, LogicalNow: gateTime(), DownstreamID: gateID, OperationID: op}
}

func gateResolution() actors.GateApplyReq {
	req := gateEvent("resolve", revision("closed", 1, `true`))
	req.LogicalNow = gateTime().Add(resolutionLag)
	return req
}

func revision(slot string, rev uint64, value string) domain.SlotObservation {
	return domain.SlotObservation{Slot: slot, Op: domain.OpLatestByRevision, Rev: rev, ValueJSON: []byte(value)}
}

func deriveGatePins(slots map[string]domain.SlotState) domain.DerivedResult {
	ready, closed := domain.TriFalse, domain.TriFalse
	if string(slots["evidence"].ValueJSON) == "true" && string(slots["decision"].ValueJSON) == `"ready"` {
		ready = domain.TriTrue
	}
	if string(slots["closed"].ValueJSON) == "true" {
		closed = domain.TriTrue
	}
	return domain.DerivedResult{Pins: map[string]domain.TriBool{"ready": ready}, GCWhen: closed}
}

func firstApply(t *testing.T, ctx context.Context, actor *gate.GateActor, req actors.GateApplyReq) {
	t.Helper()
	_, err := actor.ApplyEvent(ctx, req)
	requireFirstApply(t, err)
}

func applyEvent(t *testing.T, ctx context.Context, actor *gate.GateActor, req actors.GateApplyReq) actors.GateApplyResp {
	t.Helper()
	got, err := actor.ApplyEvent(ctx, req)
	requireGateSuccess(t, err)
	return got
}

func invokeApply(t *testing.T, actor *gate.GateActor, req actors.GateApplyReq) (actors.GateApplyResp, error) {
	t.Helper()
	payload, err := json.Marshal(req)
	if err != nil {
		t.Fatalf("marshal ApplyEvent request: %v", err)
	}
	var got actors.GateApplyResp
	raw, err := actor.Invoke(t.Context(), "ApplyEvent", payload)
	if err != nil {
		return got, err
	}
	if err := json.Unmarshal(raw, &got); err != nil {
		t.Fatalf("decode ApplyEvent response %q: %v", raw, err)
	}
	return got, nil
}

func requireFirstApply(t *testing.T, err error) {
	t.Helper()
	requireGateSuccess(t, err)
}

func requireGateSuccess(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func requireEmptyGate(t *testing.T, state actorrt.StateManager) {
	t.Helper()
	for _, key := range []string{actorrt.KeyActorEnvelope, gate.KeyGateDomainState} {
		var raw json.RawMessage
		if err := state.Get(t.Context(), key, &raw); !errors.Is(err, actorrt.ErrStateNotFound) {
			t.Fatalf("fixture key %q should be absent; value=%s err=%v", key, raw, err)
		}
	}
}

func readGate(t *testing.T, state actorrt.StateManager) (gateEnvelope, domain.GateState) {
	t.Helper()
	var env gateEnvelope
	var facts domain.GateState
	requireGateSuccess(t, state.Get(t.Context(), actorrt.KeyActorEnvelope, &env))
	requireGateSuccess(t, state.Get(t.Context(), gate.KeyGateDomainState, &facts))
	return env, facts
}

func requireGateHead(t *testing.T, env gateEnvelope, req actors.GateApplyReq) protocol.OutboxEnvelope {
	t.Helper()
	if len(env.Outbox) != 1 {
		t.Fatalf("outbox = %+v, want exactly one message", env.Outbox)
	}
	head := env.Outbox[0]
	if err := head.Validate(); err != nil || head.OperationID != req.OperationID || head.Seq != env.NextOutboxSeq ||
		head.SourceActorType != "gate" || head.SourceActorID != gateID || head.Boundary != protocol.BoundaryGateToReflex ||
		head.TargetActorType != "reflex" || head.TargetActorID != req.DownstreamID || head.TargetMethod != "EvaluateAndDispatch" {
		t.Fatalf("incorrect persisted outbox head: %+v (validation: %v)", head, err)
	}
	return head
}

func requireBlockedGC(t *testing.T, actor *gate.GateActor, sm actorrt.StateManager, req actors.GateGCReq) {
	t.Helper()
	before, facts := readGate(t, sm)
	_, err := actor.TryGC(t.Context(), req)
	if !errors.Is(err, actorrt.ErrPreconditionFailed) {
		t.Fatalf("TryGC with phase=%s and %d pending messages: %v, want ErrPreconditionFailed", before.Control.Phase, len(before.Outbox), err)
	}
	after, afterFacts := readGate(t, sm)
	if !reflect.DeepEqual(after, before) || !reflect.DeepEqual(afterFacts, facts) {
		t.Fatalf("blocked TryGC changed persisted state: %+v %+v", after, afterFacts)
	}
}

func ackHead(t *testing.T, actor *gate.GateActor, head protocol.OutboxEnvelope) {
	t.Helper()
	advanced, err := actor.AckOutbox(t.Context(), relay.AckOutboxRequest{Seq: head.Seq, Verdict: protocol.AckOK})
	requireGateSuccess(t, err)
	if !advanced {
		t.Fatalf("AckOutbox did not remove message %d", head.Seq)
	}
}

func requireTombstone(t *testing.T, sm actorrt.StateManager) gateEnvelope {
	t.Helper()
	var env gateEnvelope
	requireGateSuccess(t, sm.Get(t.Context(), actorrt.KeyActorEnvelope, &env))
	if env.Control != (actors.GateControl{Phase: actors.GateGCed, EverResolved: true}) || len(env.Outbox) != 0 {
		t.Fatalf("expected GC tombstone with empty outbox: %+v", env)
	}
	var state domain.GateState
	if err := sm.Get(t.Context(), gate.KeyGateDomainState, &state); !errors.Is(err, actorrt.ErrStateNotFound) {
		t.Fatalf("GC tombstone retained domain state %+v: %v", state, err)
	}
	return env
}
