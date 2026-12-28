package relay_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"runtime"
	"strconv"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/lonegunmanb/nerv/internal/protocol"
	"github.com/lonegunmanb/nerv/internal/relay"
)

const ackMethod = "AckOutbox"

type callerKey struct{}

type rpcCall struct {
	actorType, id, method string
	payload               []byte
	err                   error
	caller                any
	deadline              time.Time
}

type rpcSpy struct {
	mu      sync.Mutex
	calls   []rpcCall
	respond func(context.Context, rpcCall) error
}

func (s *rpcSpy) InvokeActor(ctx context.Context, actorType, id, method string, payload []byte) ([]byte, error) {
	deadline, _ := ctx.Deadline()
	call := rpcCall{actorType, id, method, bytes.Clone(payload), ctx.Err(), ctx.Value(callerKey{}), deadline}
	s.mu.Lock()
	s.calls = append(s.calls, call)
	s.mu.Unlock()
	if s.respond != nil {
		return nil, s.respond(ctx, call)
	}
	return nil, nil
}

func (s *rpcSpy) snapshot() []rpcCall {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]rpcCall(nil), s.calls...)
}

func outbox(t *testing.T, seq uint64, actorType, id string) protocol.OutboxEnvelope {
	t.Helper()
	env := protocol.OutboxEnvelope{Seq: seq, Boundary: protocol.BoundaryGateToReflex, SourceActorType: "A", SourceActorID: "1",
		TargetActorType: actorType, TargetActorID: id, TargetMethod: "Apply", OperationID: fmt.Sprintf("op-%d", seq), AuthzEpoch: 7,
		Payload: []byte(fmt.Sprintf(`{"seq":%d}`, seq))}
	if err := env.Validate(); err != nil {
		t.Fatalf("valid outbox fixture: %v", err)
	}
	return env
}

func wake(t *testing.T, actorType, id, method string) protocol.WakeEnvelope {
	t.Helper()
	env := protocol.WakeEnvelope{TargetActorType: actorType, TargetActorID: id, TargetMethod: method, Reason: "periodic", AuthzEpoch: 7}
	if err := env.Validate(); err != nil {
		t.Fatalf("valid wake fixture: %v", err)
	}
	return env
}

func requireCount(t *testing.T, calls []rpcCall, want int) {
	t.Helper()
	if len(calls) != want {
		t.Fatalf("got %d RPCs, want %d: %+v", len(calls), want, calls)
	}
}

func requireDestination(t *testing.T, call rpcCall, actorType, id, method string) {
	t.Helper()
	if call.actorType != actorType || call.id != id || call.method != method {
		t.Fatalf("RPC destination = (%q, %q, %q), want (%q, %q, %q)", call.actorType, call.id, call.method, actorType, id, method)
	}
}

func requireStep(t *testing.T, call rpcCall, env protocol.OutboxEnvelope) {
	t.Helper()
	requireDestination(t, call, env.TargetActorType, env.TargetActorID, env.TargetMethod)
	if !bytes.Equal(call.payload, env.Payload) {
		t.Fatalf("target payload = %s, want %s", call.payload, env.Payload)
	}
}

func requireAck(t *testing.T, call rpcCall, env protocol.OutboxEnvelope, verdict protocol.AckVerdict) {
	t.Helper()
	requireDestination(t, call, env.SourceActorType, env.SourceActorID, ackMethod)
	var fields map[string]json.RawMessage
	err := json.Unmarshal(call.payload, &fields)
	if err != nil || len(fields) != 2 || string(fields["seq"]) != strconv.FormatUint(env.Seq, 10) ||
		string(fields["verdict"]) != strconv.Itoa(int(verdict)) {
		t.Fatalf("ack JSON = %s (%v), want {seq:%d, verdict:%d}", call.payload, err, env.Seq, verdict)
	}
}

func requireWake(t *testing.T, call rpcCall, env protocol.WakeEnvelope) {
	t.Helper()
	requireDestination(t, call, env.TargetActorType, env.TargetActorID, env.TargetMethod)
	var got protocol.WakeEnvelope
	if err := json.Unmarshal(call.payload, &got); err != nil || got != env {
		t.Fatalf("wake JSON %s decoded as %+v (%v), want %+v", call.payload, got, err, env)
	}
}

func TestRelay_WireContract(t *testing.T) {
	t.Parallel()
	if relay.AckOutboxMethod != ackMethod || relay.DefaultStepRPCTimeout != 30*time.Second ||
		relay.DefaultAckRPCTimeout != 5*time.Second || relay.DefaultWakeDelay != 10*time.Millisecond || relay.DefaultQueueCapacity != 64 {
		t.Fatal("Slice 004 public defaults changed")
	}
	env := outbox(t, 9007199254740993, "B", "1")
	payload, err := json.Marshal(relay.AckOutboxRequest{Seq: env.Seq, Verdict: protocol.AckOK})
	if err != nil {
		t.Fatal(err)
	}
	requireAck(t, rpcCall{actorType: env.SourceActorType, id: env.SourceActorID, method: ackMethod, payload: payload}, env, protocol.AckOK)
}

func TestRelay_TurnReentry(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, target  string
		wantBaseCalls int
	}{{"A_to_A", "A", 0}, {"A_to_B_to_A", "B", 1}} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			var locked relay.ActorInvoker
			var enter relay.EnterTurnFunc
			spy := &rpcSpy{respond: func(ctx context.Context, call rpcCall) error {
				if call.actorType != "B" {
					return nil
				}
				_, err := locked.InvokeActor(ctx, "A", "1", "Reenter", nil)
				return err
			}}
			locked, enter = relay.NewTurnLockedInvoker(spy)
			ctx, leave := enter(t.Context(), "A", "1")
			defer leave()
			_, err := locked.InvokeActor(ctx, tc.target, "1", "Apply", []byte(`{}`))
			// reject reentry without invoking the held actor.
			if !errors.Is(err, relay.ErrReentrantTurnDeadlock) {
				t.Fatalf("reentry error = %v, want ErrReentrantTurnDeadlock", err)
			}
			calls := spy.snapshot()
			requireCount(t, calls, tc.wantBaseCalls)
			if tc.wantBaseCalls == 1 {
				requireDestination(t, calls[0], "B", "1", "Apply")
			}
		})
	}
}

func TestRelay_OutboxVerdicts(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name    string
		stepErr error
		verdict protocol.AckVerdict
	}{
		{"success", nil, protocol.AckOK},
		{"poison", fmt.Errorf("dispatch: %w", protocol.ErrPoisonPill), protocol.AckPoisonPill},
		{"stale_epoch", fmt.Errorf("dispatch: %w", protocol.ErrStaleEpoch), protocol.AckStaleEpoch},
		{"transient", errors.New("dispatch unavailable"), protocol.AckRetryable},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				env := outbox(t, 42, "B", "target")
				spy := &rpcSpy{respond: func(_ context.Context, call rpcCall) error {
					if call.method == ackMethod {
						return nil
					}
					return tc.stepErr
				}}
				start := time.Now()
				got, err := relay.NewRelayBus(spy, relay.BusOptions{}).HandleOutbox(t.Context(), env)
				// classify the target error and send an exact JSON ack using default RPC timeouts.
				if err != nil || got != tc.verdict {
					t.Fatalf("HandleOutbox = (%v, %v), want (%v, nil)", got, err, tc.verdict)
				}
				calls := spy.snapshot()
				requireCount(t, calls, 2)
				requireStep(t, calls[0], env)
				requireAck(t, calls[1], env, tc.verdict)
				if !calls[0].deadline.Equal(start.Add(30*time.Second)) || !calls[1].deadline.Equal(start.Add(5*time.Second)) {
					t.Fatalf("RPC deadlines = %s, %s; start = %s", calls[0].deadline, calls[1].deadline, start)
				}
			})
		})
	}
}

func TestRelay_NilInvoker(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	msg, signal := outbox(t, 1, "B", "1"), wake(t, "B", "1", "Wake")
	locked, _ := relay.NewTurnLockedInvoker(nil)
	_, invokeErr := locked.InvokeActor(ctx, "B", "1", "Apply", nil)
	verdict, handleErr := relay.NewRelayBus(nil, relay.BusOptions{}).HandleOutbox(ctx, msg)
	bus := relay.NewInMemoryBus(nil, relay.BusOptions{})
	defer bus.Close()
	outboxErr, wakeErr := bus.PublishOutbox(ctx, msg), bus.PublishWake(ctx, signal)
	// each invocation entrypoint rejects a nil invoker.
	for i, err := range []error{invokeErr, handleErr, outboxErr, wakeErr} {
		if !errors.Is(err, relay.ErrNilInvoker) {
			t.Errorf("entrypoint %d: error = %v, want ErrNilInvoker", i, err)
		}
	}
	if verdict != protocol.AckPoisonPill {
		t.Errorf("nil invoker verdict = %v, want poison pill", verdict)
	}
}

func TestRelay_PerKeyFIFO(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()
		head := outbox(t, 1, "B", "shared")
		other := outbox(t, 77, "C", head.TargetActorID)
		gate := make(chan struct{})
		spy := &rpcSpy{respond: func(ctx context.Context, call rpcCall) error {
			var req relay.AckOutboxRequest
			if call.method == ackMethod && json.Unmarshal(call.payload, &req) == nil && req.Seq == 1 {
				return waitForGate(ctx, gate)
			}
			return nil
		}}
		bus := relay.NewInMemoryBus(spy, relay.BusOptions{})
		defer bus.Close()
		firstErr := bus.PublishOutbox(ctx, head)
		synctest.Wait()
		var tail []protocol.OutboxEnvelope
		sendErrors := []error{firstErr}
		for seq := uint64(2); seq <= 10; seq++ {
			msg := outbox(t, seq, head.TargetActorType, head.TargetActorID)
			if seq%2 == 0 {
				msg.TargetMethod = "ApplySibling"
			}
			tail = append(tail, msg)
			sendErrors = append(sendErrors, bus.PublishOutbox(ctx, msg))
		}
		otherErr := bus.PublishOutbox(ctx, other)
		synctest.Wait()
		blocked := spy.snapshot()
		close(gate)
		synctest.Wait()
		calls := spy.snapshot()
		// serialize target and ack as a pair per actor, regardless of method.
		requireNoErrors(t, append(sendErrors, otherErr)...)
		requireCount(t, blocked, 4)
		requireStep(t, blocked[0], head)
		requireAck(t, blocked[1], head, protocol.AckOK)
		requireStep(t, blocked[2], other)
		requireAck(t, blocked[3], other, protocol.AckOK)
		requireCount(t, calls, 4+2*len(tail))
		for i, msg := range tail {
			requireStep(t, calls[4+i*2], msg)
			requireAck(t, calls[5+i*2], msg, protocol.AckOK)
		}
	})
}

func waitForGate(ctx context.Context, gate <-chan struct{}) error {
	select {
	case <-gate:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func requireNoErrors(t *testing.T, errs ...error) {
	t.Helper()
	for i, err := range errs {
		if err != nil {
			t.Fatalf("operation %d: unexpected error %v", i, err)
		}
	}
}

func testWakeSingleFlight(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()
		first := wake(t, "B", "1", "Wake")
		gate := make(chan struct{})
		spy := &rpcSpy{respond: func(ctx context.Context, _ rpcCall) error { return waitForGate(ctx, gate) }}
		w := relay.NewWakeCoalescer(spy, relay.BusOptions{DisableWakeWait: true, WakeDelay: time.Hour})
		defer w.Close()
		firstErr := w.Trigger(ctx, first)
		synctest.Wait()
		var wg sync.WaitGroup
		var burstErrors [50]error
		start := make(chan struct{})
		for i := range burstErrors {
			wg.Go(func() {
				<-start
				msg := first
				msg.Reason = fmt.Sprintf("burst-%d", i)
				burstErrors[i] = w.Trigger(ctx, msg)
			})
		}
		close(start)
		wg.Wait()
		latest := first
		latest.Reason, latest.AuthzEpoch = "latest", 8
		latestErr := w.Trigger(ctx, latest)
		synctest.Wait()
		blocked := spy.snapshot()
		close(gate)
		synctest.Wait()
		drained := spy.snapshot()
		// Inspect the map after natural worker completion, before Close can clear state.
		states := reflect.ValueOf(w).Elem().FieldByName("states")
		idleKeys := -1
		if states.Kind() == reflect.Map {
			idleKeys = states.Len()
		}
		fresh := first
		fresh.Reason = "new turn"
		freshErr := w.Trigger(ctx, fresh)
		synctest.Wait()
		// one in-flight RPC, one latest pending RPC, then the key becomes idle again.
		requireNoErrors(t, append(burstErrors[:], firstErr, latestErr, freshErr)...)
		requireCount(t, blocked, 1)
		requireCount(t, drained, 2)
		requireWake(t, drained[0], first)
		requireWake(t, drained[1], latest)
		if idleKeys != 0 {
			t.Errorf("active wake keys after drain = %d, want 0 (-1 means states map missing)", idleKeys)
		}
		calls := spy.snapshot()
		requireCount(t, calls, 3)
		requireWake(t, calls[2], fresh)
	})
}

func TestRelay_WakeDelay(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		spy := &rpcSpy{}
		w := relay.NewWakeCoalescer(spy, relay.BusOptions{})
		defer w.Close()
		msg := wake(t, "B", "1", "Wake")
		start := time.Now()
		err := w.Trigger(t.Context(), msg)
		synctest.Wait()
		before := spy.snapshot()
		// Advance the bubble's virtual clock to the default wake deadline.
		<-time.After(10 * time.Millisecond)
		synctest.Wait()
		// the default wake timer gates invocation and sets the step deadline.
		requireNoErrors(t, err)
		requireCount(t, before, 0)
		calls := spy.snapshot()
		requireCount(t, calls, 1)
		requireWake(t, calls[0], msg)
		if want := start.Add(10*time.Millisecond + 30*time.Second); !calls[0].deadline.Equal(want) {
			t.Errorf("wake deadline = %s, want %s", calls[0].deadline, want)
		}
	})
}

func TestRelay_Adversarial(t *testing.T) {
	// Probe 1: turn_context_and_shutdown — interleave held turns, both publish methods, workers, and Close.
	// Probe 2: key_and_quota_isolation — collide delimiter-joined keys and fill one actor's queue.
	// Probe 3: wake_oracle_and_reuse — count RPCs at the sink, inspect idle keys, and trigger again.
	// Probe 4: cancellation_and_ownership — cancel during dispatch, fail ack, and mutate queued input.
	// Probe 5: publisher_wire_boundary — drive the Publisher constructor with escaped IDs, large seq, and invalid envelopes.
	t.Parallel()
	t.Run("turn_context_and_shutdown", func(t *testing.T) {
		t.Parallel()
		t.Run("turn_context", testAsyncTurnContext)
		t.Run("self_wake_turn_context", testSelfWakeTurnContext)
		t.Run("close_waits_for_workers", testCloseWaitsForWorkers)
		t.Run("close_releases_outbox", testCloseReleasesOutbox)
		t.Run("concurrent_close_joins_workers", testConcurrentCloseJoinsWorkers)
		t.Run("close_interrupts_wake_delay", testCloseInterruptsWakeDelay)
		t.Run("concurrent_publish_and_close", testConcurrentClose)
	})
	t.Run("key_and_quota_isolation", func(t *testing.T) {
		t.Parallel()
		t.Run("turn_keys", testTurnKeys)
		t.Run("outbox_keys_and_quota", testOutboxKeysAndQuota)
		t.Run("wake_keys", testWakeKeys)
	})
	t.Run("wake_oracle_and_reuse", testWakeSingleFlight)
	t.Run("cancellation_and_ownership", func(t *testing.T) {
		t.Parallel()
		t.Run("ack_survives_cancel", testAckSurvivesCancel)
		t.Run("ack_budget_after_step_timeout", testAckBudgetAfterStepTimeout)
		t.Run("enqueue_copies_payload", testEnqueueCopiesPayload)
	})
	t.Run("publisher_wire_boundary", testPublisherWireBoundary)
}

func testAsyncTurnContext(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct{ name, target string }{{"cross_actor", "B"}, {"actor_to_self", "A"}} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				env := outbox(t, 30, tc.target, "1")
				if tc.target == "A" {
					env.Boundary = protocol.BoundaryActorToSelf
				}
				spy := &rpcSpy{}
				locked, enter := relay.NewTurnLockedInvoker(spy)
				ctx := context.WithValue(t.Context(), callerKey{}, "actor turn")
				turnCtx, leave := enter(ctx, env.SourceActorType, env.SourceActorID)
				defer leave()
				bus := relay.NewInMemoryBus(locked, relay.BusOptions{})
				defer bus.Close()
				verdict, syncErr := relay.NewRelayBus(locked, relay.BusOptions{}).HandleOutbox(turnCtx, env)
				syncCalls := spy.snapshot()
				asyncErr := bus.PublishOutbox(turnCtx, env)
				synctest.Wait()
				calls := spy.snapshot()
				// direct RPCs retain the held turn; queued target and ack RPCs do not.
				if !errors.Is(syncErr, relay.ErrReentrantTurnDeadlock) {
					t.Fatalf("synchronous relay error = %v, want ErrReentrantTurnDeadlock", syncErr)
				}
				if tc.target == "A" {
					requireCount(t, syncCalls, 0)
					if verdict != protocol.AckRetryable {
						t.Errorf("direct self dispatch verdict = %v, want retryable", verdict)
					}
				} else {
					requireCount(t, syncCalls, 1) // Target runs; callback to A is blocked.
					requireStep(t, syncCalls[0], env)
				}
				requireNoErrors(t, asyncErr)
				requireCount(t, calls, len(syncCalls)+2)
				step, ack := calls[len(syncCalls)], calls[len(syncCalls)+1]
				requireStep(t, step, env)
				requireAck(t, ack, env, protocol.AckOK)
				if step.caller != nil || ack.caller != nil {
					t.Error("queued relay RPCs inherited caller context values")
				}
			})
		})
	}
}

func testSelfWakeTurnContext(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		signal := wake(t, "A", "1", "Wake")
		wantPayload, err := json.Marshal(signal)
		requireNoErrors(t, err)
		spy := &rpcSpy{}
		locked, enter := relay.NewTurnLockedInvoker(spy)
		ctx := context.WithValue(t.Context(), callerKey{}, "actor turn")
		turnCtx, leave := enter(ctx, signal.TargetActorType, signal.TargetActorID)
		defer leave()
		bus := relay.NewInMemoryBus(locked, relay.BusOptions{DisableWakeWait: true})
		defer bus.Close()

		publishErr := bus.PublishWake(turnCtx, signal)
		synctest.Wait()
		// an async self-wake can reach the held actor from a clean, live context.
		requireNoErrors(t, publishErr)
		calls := spy.snapshot()
		requireCount(t, calls, 1)
		call := calls[0]
		requireDestination(t, call, signal.TargetActorType, signal.TargetActorID, signal.TargetMethod)
		if !bytes.Equal(call.payload, wantPayload) {
			t.Errorf("wake payload = %s, want %s", call.payload, wantPayload)
		}
		if call.err != nil || call.caller != nil {
			t.Errorf("wake context at entry: error=%v, caller=%v; want live context without caller value", call.err, call.caller)
		}
	})
}

func testTurnKeys(t *testing.T) {
	t.Parallel()
	var locked relay.ActorInvoker
	spy := &rpcSpy{respond: func(ctx context.Context, call rpcCall) error {
		if call.method != "Apply" {
			return nil
		}
		_, err := locked.InvokeActor(ctx, call.actorType, call.id, "Reenter", nil)
		return err
	}}
	var enter relay.EnterTurnFunc
	locked, enter = relay.NewTurnLockedInvoker(spy)
	ctx, leave := enter(t.Context(), "a/b", "c")
	defer leave()
	_, distinctErr := locked.InvokeActor(ctx, "a", "b/c", "DifferentKey", nil)
	_, originalErr := locked.InvokeActor(ctx, "a/b", "c", "StillHeld", nil)
	_, reenterErr := locked.InvokeActor(ctx, "a", "b/c", "Apply", nil)
	_, siblingErr := locked.InvokeActor(ctx, "a", "b/c", "SiblingBranch", nil)
	// delimiter collision does not alias keys or mutate the parent chain.
	requireNoErrors(t, distinctErr, siblingErr)
	if !errors.Is(originalErr, relay.ErrReentrantTurnDeadlock) || !errors.Is(reenterErr, relay.ErrReentrantTurnDeadlock) {
		t.Fatalf("original/reentry errors = %v, %v; want ErrReentrantTurnDeadlock for both", originalErr, reenterErr)
	}
	calls := spy.snapshot()
	requireCount(t, calls, 3)
	for i, method := range []string{"DifferentKey", "Apply", "SiblingBranch"} {
		requireDestination(t, calls[i], "a", "b/c", method)
	}
}

func testOutboxKeysAndQuota(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()
		head, queued := outbox(t, 1, "a/b", "c"), outbox(t, 2, "a/b", "c")
		peer := outbox(t, 4, "a", "b/c")
		overflow := outbox(t, 3, head.TargetActorType, head.TargetActorID)
		gate := make(chan struct{})
		spy := &rpcSpy{respond: func(ctx context.Context, call rpcCall) error {
			if call.actorType == head.TargetActorType && call.method == head.TargetMethod {
				return waitForGate(ctx, gate)
			}
			return nil
		}}
		bus := relay.NewInMemoryBus(spy, relay.BusOptions{QueueCapacity: 1})
		defer bus.Close()
		headErr := bus.PublishOutbox(ctx, head)
		synctest.Wait()
		queuedErr := bus.PublishOutbox(ctx, queued)
		peerErr := bus.PublishOutbox(ctx, peer)
		var fullErr error
		fullDone := make(chan struct{})
		go func() {
			fullErr = bus.PublishOutbox(ctx, overflow)
			close(fullDone)
		}()
		synctest.Wait()
		nonBlocking := isClosed(fullDone)
		blocked := spy.snapshot()
		close(gate)
		synctest.Wait()
		calls := spy.snapshot()
		// only the saturated key rejects work and overflow never reaches the sink.
		requireNoErrors(t, headErr, queuedErr, peerErr)
		if !nonBlocking || !errors.Is(fullErr, relay.ErrQueueFull) {
			t.Fatalf("saturated publish: returned while full=%v, error=%v, want ErrQueueFull", nonBlocking, fullErr)
		}
		requireCount(t, blocked, 3)
		requireStep(t, blocked[0], head)
		requireStep(t, blocked[1], peer)
		requireAck(t, blocked[2], peer, protocol.AckOK)
		requireCount(t, calls, 6)
		requireAck(t, calls[3], head, protocol.AckOK)
		requireStep(t, calls[4], queued)
		requireAck(t, calls[5], queued, protocol.AckOK)
	})
}

func testWakeKeys(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		first := wake(t, "a/b", "c", "wake/m")
		siblings := []protocol.WakeEnvelope{wake(t, "a", "b/c", "wake/m"), wake(t, "a/b", "c/wake", "m"), wake(t, "a/b", "c", "other")}
		gate := make(chan struct{})
		spy := &rpcSpy{respond: func(ctx context.Context, call rpcCall) error {
			if call.actorType == first.TargetActorType && call.id == first.TargetActorID && call.method == first.TargetMethod {
				return waitForGate(ctx, gate)
			}
			return nil
		}}
		w := relay.NewWakeCoalescer(spy, relay.BusOptions{DisableWakeWait: true})
		defer w.Close()
		errs := []error{w.Trigger(t.Context(), first)}
		synctest.Wait()
		for _, msg := range siblings {
			errs = append(errs, w.Trigger(t.Context(), msg))
			synctest.Wait()
		}
		blocked := spy.snapshot()
		close(gate)
		synctest.Wait()
		// all three tuple fields contribute to the wake key without delimiter collisions.
		requireNoErrors(t, errs...)
		requireCount(t, blocked, 1+len(siblings))
		requireWake(t, blocked[0], first)
		for i, msg := range siblings {
			requireWake(t, blocked[i+1], msg)
		}
		requireCount(t, spy.snapshot(), len(blocked))
	})
}

func testAckSurvivesCancel(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		env := outbox(t, 19, "B", "1")
		ctx, cancel := context.WithTimeout(context.WithValue(t.Context(), callerKey{}, "ack trace"), time.Second)
		defer cancel()
		ackFailure := errors.New("ack write failed")
		spy := &rpcSpy{respond: func(rpcCtx context.Context, call rpcCall) error {
			if call.method == ackMethod {
				if err := rpcCtx.Err(); err != nil {
					return err
				}
				return ackFailure
			}
			cancel()
			return rpcCtx.Err()
		}}
		start := time.Now()
		bus := relay.NewRelayBus(spy, relay.BusOptions{StepRPCTimeout: 200 * time.Millisecond, AckRPCTimeout: 2 * time.Second})
		verdict, err := bus.HandleOutbox(ctx, env)
		// cancellation reaches the target, but the live ack retains values and returns its own failure.
		if !errors.Is(ctx.Err(), context.Canceled) || verdict != protocol.AckRetryable || !errors.Is(err, ackFailure) {
			t.Fatalf("HandleOutbox = (%v, %v), caller error = %v; want (retryable, ack write failed), caller canceled", verdict, err, ctx.Err())
		}
		calls := spy.snapshot()
		requireCount(t, calls, 2)
		requireStep(t, calls[0], env)
		requireAck(t, calls[1], env, protocol.AckRetryable)
		if calls[0].err != nil || calls[1].err != nil || calls[1].caller != "ack trace" ||
			!calls[0].deadline.Equal(start.Add(200*time.Millisecond)) || !calls[1].deadline.Equal(start.Add(2*time.Second)) {
			t.Fatalf("RPC context snapshots = %+v; expected live calls, separate deadlines, and a retained ack trace", calls)
		}
	})
}

func testAckBudgetAfterStepTimeout(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		const stepBudget, ackBudget = 2 * time.Second, time.Second
		env := outbox(t, 20, "B", "1")
		var stepFinished, ackStarted time.Time
		var stepErr error
		spy := &rpcSpy{respond: func(ctx context.Context, call rpcCall) error {
			if call.method == ackMethod {
				ackStarted = time.Now()
				<-ctx.Done()
				return ctx.Err()
			}
			<-ctx.Done()
			stepFinished, stepErr = time.Now(), ctx.Err()
			return stepErr
		}}
		bus := relay.NewRelayBus(spy, relay.BusOptions{StepRPCTimeout: stepBudget, AckRPCTimeout: ackBudget})
		start := time.Now()
		verdict, err := bus.HandleOutbox(t.Context(), env)
		returned := time.Now()
		// the target expires first; the source then gets a full, independent ack timeout.
		if verdict != protocol.AckRetryable || !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("HandleOutbox = (%v, %v), want (AckRetryable, DeadlineExceeded)", verdict, err)
		}
		calls := spy.snapshot()
		requireCount(t, calls, 2)
		requireStep(t, calls[0], env)
		requireAck(t, calls[1], env, protocol.AckRetryable)
		stepDeadline, ackDeadline := start.Add(stepBudget), start.Add(stepBudget+ackBudget)
		if !errors.Is(stepErr, context.DeadlineExceeded) || !stepFinished.Equal(stepDeadline) {
			t.Errorf("target finished at +%s with %v, want DeadlineExceeded at +%s", stepFinished.Sub(start), stepErr, stepBudget)
		}
		if !ackStarted.Equal(stepDeadline) || calls[1].err != nil || !calls[1].deadline.Equal(ackDeadline) {
			t.Errorf("ack entered at +%s, error=%v, deadline=+%s; want live context at +%s with deadline +%s",
				ackStarted.Sub(start), calls[1].err, calls[1].deadline.Sub(start), stepBudget, stepBudget+ackBudget)
		}
		if !returned.Equal(ackDeadline) {
			t.Errorf("HandleOutbox returned at +%s, want +%s", returned.Sub(start), stepBudget+ackBudget)
		}
	})
}

func testEnqueueCopiesPayload(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		head, queued := outbox(t, 1, "B", "1"), outbox(t, 2, "B", "1")
		want := queued
		want.Payload = bytes.Clone(queued.Payload)
		gate := make(chan struct{})
		spy := &rpcSpy{respond: func(ctx context.Context, call rpcCall) error {
			if bytes.Equal(call.payload, head.Payload) {
				return waitForGate(ctx, gate)
			}
			return nil
		}}
		bus := relay.NewInMemoryBus(spy, relay.BusOptions{})
		defer bus.Close()
		headErr := bus.PublishOutbox(t.Context(), head)
		synctest.Wait()
		ctx, cancel := context.WithCancel(context.WithValue(t.Context(), callerKey{}, "publisher only"))
		defer cancel()
		queuedErr := bus.PublishOutbox(ctx, queued)
		synctest.Wait()
		blocked := spy.snapshot()
		clear(queued.Payload)
		cancel()
		close(gate)
		synctest.Wait()
		// queued data is copied at admission and independent of subsequent caller cancellation.
		requireNoErrors(t, headErr, queuedErr)
		requireCount(t, blocked, 1)
		calls := spy.snapshot()
		requireCount(t, calls, 4)
		requireStep(t, calls[2], want)
		requireAck(t, calls[3], want, protocol.AckOK)
		if calls[2].err != nil || calls[2].caller != nil {
			t.Errorf("queued RPC inherited publisher context: %+v", calls[2])
		}
	})
}

func testPublisherWireBoundary(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()
		msg := outbox(t, 9007199254740993, `B/雪`, `../folder|"id"`)
		msg.SourceActorID = `source/\"Ω"`
		msg.Payload = []byte(`{"value":null,"label":"café"}`)
		signal := wake(t, msg.TargetActorType, msg.TargetActorID, "Wake/雪")
		signal.Reason = "line 1\nline 2: \"quoted\""
		spy := &rpcSpy{}
		bus := relay.NewInMemoryBus(spy, relay.BusOptions{})
		defer bus.Close()
		var publisher protocol.Publisher = bus
		badOutbox := msg
		badOutbox.Seq = 0
		badWake := signal
		badWake.AuthzEpoch = 0
		if badOutbox.Validate() == nil || badWake.Validate() == nil {
			t.Fatal("invalid protocol fixtures unexpectedly passed validation")
		}
		verdict, invalidRelayErr := relay.NewRelayBus(spy, relay.BusOptions{}).HandleOutbox(ctx, badOutbox)
		invalidOutboxErr := publisher.PublishOutbox(ctx, badOutbox)
		invalidWakeErr := publisher.PublishWake(ctx, badWake)
		canceled, cancel := context.WithCancel(ctx)
		cancel()
		canceledOutboxErr := publisher.PublishOutbox(canceled, msg)
		canceledWakeErr := publisher.PublishWake(canceled, signal)
		<-time.After(10 * time.Millisecond)
		synctest.Wait()
		rejectedCalls := spy.snapshot()
		outboxErr := publisher.PublishOutbox(ctx, msg)
		synctest.Wait()
		wakeErr := publisher.PublishWake(ctx, signal)
		<-time.After(10 * time.Millisecond)
		synctest.Wait()
		// bad inputs never cross the seam, and valid RPC bytes preserve values exactly.
		if invalidRelayErr == nil || verdict != protocol.AckPoisonPill || invalidOutboxErr == nil || invalidWakeErr == nil {
			t.Fatalf("invalid inputs: direct=(%v, %v), outbox=%v, wake=%v; want validation failures", verdict, invalidRelayErr, invalidOutboxErr, invalidWakeErr)
		}
		if !errors.Is(canceledOutboxErr, context.Canceled) || !errors.Is(canceledWakeErr, context.Canceled) {
			t.Fatalf("canceled publishes = %v, %v; want context.Canceled", canceledOutboxErr, canceledWakeErr)
		}
		requireCount(t, rejectedCalls, 0)
		requireNoErrors(t, outboxErr, wakeErr)
		calls := spy.snapshot()
		requireCount(t, calls, 3)
		requireStep(t, calls[0], msg)
		requireAck(t, calls[1], msg, protocol.AckOK)
		requireWake(t, calls[2], signal)
	})
}

func testCloseWaitsForWorkers(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()
		msg := outbox(t, 1, "B", "1")
		queued := outbox(t, 2, "B", "1")
		signal := wake(t, "B", "1", "Wake")
		release := make(chan struct{})
		canceled := make(chan string, 8)
		spy := &rpcSpy{respond: func(ctx context.Context, call rpcCall) error {
			if call.method == ackMethod || bytes.Equal(call.payload, queued.Payload) {
				return nil
			}
			select {
			case <-ctx.Done():
				canceled <- call.method
				<-release
				return ctx.Err()
			case <-release:
				return ctx.Err()
			}
		}}
		bus := relay.NewInMemoryBus(spy, relay.BusOptions{QueueCapacity: 1, DisableWakeWait: true})
		defer bus.Close()
		headErr := bus.PublishOutbox(ctx, msg)
		wakeErr := bus.PublishWake(ctx, signal)
		synctest.Wait()
		started := spy.snapshot()
		queuedErr := bus.PublishOutbox(ctx, queued)
		pendingErr := bus.PublishWake(ctx, signal)
		done := make(chan struct{})
		go func() {
			bus.Close()
			close(done)
		}()
		synctest.Wait()
		returnedEarly := isClosed(done)
		sawCancel := map[string]int{}
		for len(canceled) != 0 {
			sawCancel[<-canceled]++
		}
		close(release)
		synctest.Wait()
		returned := isClosed(done)
		rejectedOutbox := bus.PublishOutbox(ctx, msg)
		rejectedWake := bus.PublishWake(ctx, signal)
		synctest.Wait()
		// shutdown preempts a full queue, cancels and joins active workers, and rejects new work.
		requireNoErrors(t, headErr, wakeErr, queuedErr, pendingErr)
		requireCount(t, started, 2)
		if returnedEarly || !returned || sawCancel[msg.TargetMethod] != 1 || sawCancel[signal.TargetMethod] != 1 {
			t.Fatalf("Close: early=%v completed=%v cancellations=%v; want both canceled and joined", returnedEarly, returned, sawCancel)
		}
		if !errors.Is(rejectedOutbox, relay.ErrBusClosed) || !errors.Is(rejectedWake, relay.ErrBusClosed) {
			t.Fatalf("publish after Close = (%v, %v), want ErrBusClosed for both", rejectedOutbox, rejectedWake)
		}
		calls := spy.snapshot()
		requireCount(t, calls, 3)
		requireAck(t, calls[2], msg, protocol.AckRetryable)
	})
}

func testCloseReleasesOutbox(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()
		const queueCapacity = 3
		head := outbox(t, 1, "B", "1")
		queued := make([]protocol.OutboxEnvelope, 0, queueCapacity)
		for seq := uint64(2); seq <= 4; seq++ {
			env := outbox(t, seq, "B", "1")
			env.SourceActorID = fmt.Sprintf("source-%d", seq)
			queued = append(queued, env)
		}

		release := make(chan struct{})
		targetCanceled := make(chan struct{}, queueCapacity+1)
		ackCompleted := make(chan struct{}, queueCapacity+1)
		spy := &rpcSpy{respond: func(ctx context.Context, call rpcCall) error {
			if call.method == ackMethod {
				ackCompleted <- struct{}{}
				return nil
			}
			<-ctx.Done()
			targetCanceled <- struct{}{}
			<-release
			return ctx.Err()
		}}
		bus := relay.NewInMemoryBus(spy, relay.BusOptions{QueueCapacity: queueCapacity, DisableWakeWait: true})
		defer bus.Close()

		requireNoErrors(t, bus.PublishOutbox(ctx, head))
		synctest.Wait()
		for _, env := range queued {
			requireNoErrors(t, bus.PublishOutbox(ctx, env))
		}

		closeDone := make(chan struct{})
		go func() {
			bus.Close()
			close(closeDone)
		}()
		synctest.Wait()
		if isClosed(closeDone) {
			t.Fatal("Close returned before joining the in-flight outbox worker")
		}
		close(release)
		synctest.Wait()
		if !isClosed(closeDone) {
			t.Fatal("Close did not return after the outbox worker exited")
		}

		select {
		case <-targetCanceled:
		default:
			t.Error("parked outbox target was not canceled by Close")
		}
		select {
		case <-ackCompleted:
		default:
			t.Error("parked outbox ack did not complete before Close returned")
		}

		calls := spy.snapshot()
		requireCount(t, calls, 2)
		requireStep(t, calls[0], head)
		requireAck(t, calls[1], head, protocol.AckRetryable)
		requireNoOutboxQueues(t, bus)

		rejected := bus.PublishOutbox(ctx, outbox(t, 5, "B", "1"))
		if !errors.Is(rejected, relay.ErrBusClosed) {
			t.Fatalf("PublishOutbox after Close = %v, want ErrBusClosed", rejected)
		}
		requireNoOutboxQueues(t, bus)
	})
}

func requireNoOutboxQueues(t *testing.T, bus *relay.InMemoryBus) {
	t.Helper()
	queues := reflect.ValueOf(bus).Elem().FieldByName("queues")
	if !queues.IsValid() || queues.Kind() != reflect.Map {
		t.Fatal("InMemoryBus.queues is not a map")
	}
	if queues.Len() != 0 {
		t.Fatalf("closed bus retains %d outbox queues", queues.Len())
	}
}

func isClosed(done <-chan struct{}) bool {
	select {
	case <-done:
		return true
	default:
		return false
	}
}

func testConcurrentCloseJoinsWorkers(t *testing.T) {
	t.Parallel()
	for _, name := range []string{"in_memory_bus", "wake_coalescer"} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				ctx := t.Context()
				release := make(chan struct{})
				canceled := make(chan error, 1)
				spy := &rpcSpy{respond: func(ctx context.Context, call rpcCall) error {
					if call.method == ackMethod {
						return nil
					}
					select {
					case <-ctx.Done():
						canceled <- ctx.Err()
						<-release
					case <-release:
					}
					return ctx.Err()
				}}
				var publish func() error
				var closeBus func()
				if name == "in_memory_bus" {
					bus := relay.NewInMemoryBus(spy, relay.BusOptions{})
					msg := outbox(t, 1, "B", "1")
					publish = func() error { return bus.PublishOutbox(ctx, msg) }
					closeBus = bus.Close
				} else {
					w := relay.NewWakeCoalescer(spy, relay.BusOptions{DisableWakeWait: true})
					msg := wake(t, "B", "1", "Wake")
					publish = func() error { return w.Trigger(ctx, msg) }
					closeBus = w.Close
				}

				admitErr := publish()
				synctest.Wait()
				active := spy.snapshot()
				first := make(chan struct{})
				go func() {
					closeBus()
					close(first)
				}()
				synctest.Wait()
				var cancelErr error
				select {
				case cancelErr = <-canceled:
				default:
				}
				second, secondEarly := observeSecondClose(closeBus)
				firstEarly := isClosed(first)
				close(release)
				synctest.Wait()
				firstDone, secondDone := isClosed(first), isClosed(second)
				rejected := publish()

				// both Close callers wait for the same in-flight RPC to finish cleanup.
				requireNoErrors(t, admitErr)
				requireCount(t, active, 1)
				if active[0].err != nil || !errors.Is(cancelErr, context.Canceled) {
					t.Fatalf("RPC context: entry error=%v, error after first Close=%v; want live RPC canceled by Close", active[0].err, cancelErr)
				}
				if firstEarly || secondEarly || !firstDone || !secondDone {
					t.Errorf("Close returns: before release=(%t, %t), after release=(%t, %t); want both blocked then both done",
						firstEarly, secondEarly, firstDone, secondDone)
				}
				requireCloseRace(t, nil, rejected)
			})
		})
	}
}

func TestRelay_CloseObserver(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name      string
		wantEarly bool
	}{
		{name: "durable_worker_join"},
		{name: "early_second_return", wantEarly: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				var once sync.Once
				var workers sync.WaitGroup
				stop, canceled, release := make(chan struct{}), make(chan struct{}), make(chan struct{})
				workers.Go(func() {
					<-stop
					close(canceled)
					<-release
				})
				cancel := func() { close(stop) }
				closeBus := func() {
					once.Do(cancel)
					workers.Wait()
				}
				first := make(chan struct{})
				go func() {
					closeBus()
					close(first)
				}()
				<-canceled
				synctest.Wait()

				secondClose := closeBus
				if tc.wantEarly {
					secondClose = func() { once.Do(cancel) }
				}
				second, early := observeSecondClose(secondClose)
				firstEarly, secondDone := isClosed(first), isClosed(second)
				close(release)
				synctest.Wait()

				if firstEarly || early != tc.wantEarly || secondDone != tc.wantEarly {
					t.Errorf("before cleanup: first returned=%t, second returned=%t, reported early=%t; want false, %t, %t",
						firstEarly, secondDone, early, tc.wantEarly, tc.wantEarly)
				}
				if !isClosed(first) || !isClosed(second) {
					t.Error("both Close callers must have returned after cleanup")
				}
			})
		})
	}
}

// observeSecondClose waits for the second caller to return or park. A caller
// waiting for sync.Once holds up synctest.Wait because a mutex wait is not
// durably blocked. Observe this goroutine directly while the cleanup gate is held.
func observeSecondClose(closeBus func()) (<-chan struct{}, bool) {
	done := make(chan struct{})
	headerCh := make(chan []byte, 1)
	go func() {
		var stack [128]byte
		header, _, _ := bytes.Cut(stack[:runtime.Stack(stack[:], false)], []byte("["))
		headerCh <- append([]byte{10}, header...)
		closeBus()
		close(done)
	}()
	header := <-headerCh
	stack := make([]byte, 16<<10)
	for !isClosed(done) {
		n := runtime.Stack(stack, true)
		if n == len(stack) {
			stack = make([]byte, 2*n)
			continue
		}
		if _, tail, ok := bytes.Cut(stack[:n], header); ok {
			state, _, _ := bytes.Cut(tail, []byte("]"))
			state, _, _ = bytes.Cut(state, []byte(","))
			switch string(state) {
			case "[sync.Mutex.Lock", "[sync.WaitGroup.Wait", "[sync.WaitGroup.Wait (durable)",
				"[sync.Cond.Wait", "[chan receive", "[select":
				return done, false
			}
		}
		runtime.Gosched()
	}
	return done, true
}

func testCloseInterruptsWakeDelay(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		const delay = time.Hour
		finished := make(chan struct{}, 1)
		spy := &rpcSpy{respond: func(ctx context.Context, _ rpcCall) error {
			// If shutdown releases the timer into an RPC, give that attempt finite cleanup time.
			<-time.After(time.Millisecond)
			select {
			case finished <- struct{}{}:
			default:
			}
			return ctx.Err()
		}}
		w := relay.NewWakeCoalescer(spy, relay.BusOptions{WakeDelay: delay})
		defer w.Close()
		signal := wake(t, "B", "1", "Wake")
		start := time.Now()
		admitErr := w.Trigger(t.Context(), signal)
		synctest.Wait()
		requireCount(t, spy.snapshot(), 0)
		w.Close()
		elapsed := time.Since(start)
		completed := len(finished)
		atClose := spy.snapshot()
		rejected := w.Trigger(t.Context(), signal)
		<-time.After(delay + time.Second)
		synctest.Wait()
		// Close interrupts the timer, joins any pre-return attempt, and prevents later RPCs.
		requireNoErrors(t, admitErr)
		if elapsed >= delay {
			t.Errorf("Close returned after +%s, want before the original wake delay of %s", elapsed, delay)
		}
		if len(atClose) > 1 || len(atClose) != completed {
			t.Fatalf("at Close return: %d wake attempts, %d finished; want at most one attempt and no active RPC", len(atClose), completed)
		}
		if len(atClose) == 1 {
			requireWake(t, atClose[0], signal)
		}
		if !errors.Is(rejected, relay.ErrBusClosed) {
			t.Errorf("Trigger after Close = %v, want ErrBusClosed", rejected)
		}
		requireCount(t, spy.snapshot(), len(atClose))
	})
}

func testConcurrentClose(t *testing.T) {
	t.Parallel()
	t.Run("in_memory_bus", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			ctx := t.Context()
			bus := relay.NewInMemoryBus(&rpcSpy{}, relay.BusOptions{DisableWakeWait: true})
			defer bus.Close()
			msg, signal := outbox(t, 1, "B", "1"), wake(t, "B", "1", "Wake")
			publish := func(i int) error {
				if i%2 == 0 {
					next := msg
					next.TargetActorID = strconv.Itoa(i)
					return bus.PublishOutbox(ctx, next)
				}
				next := signal
				next.TargetActorID = strconv.Itoa(i)
				return bus.PublishWake(ctx, next)
			}
			errs := raceClose(bus.Close, publish)
			outboxErr, wakeErr := bus.PublishOutbox(ctx, msg), bus.PublishWake(ctx, signal)
			// cold worker registration races with repeated Close without panic or deadlock.
			requireCloseRace(t, errs, outboxErr, wakeErr)
		})
	})
	t.Run("wake_coalescer", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			ctx := t.Context()
			spy := &rpcSpy{}
			w := relay.NewWakeCoalescer(spy, relay.BusOptions{WakeDelay: time.Hour})
			defer w.Close()
			signal := wake(t, "B", "1", "Wake")
			firstErr := w.Trigger(ctx, signal)
			synctest.Wait()
			errs := raceClose(w.Close, func(i int) error {
				next := signal
				next.TargetActorID = strconv.Itoa(i)
				return w.Trigger(ctx, next)
			})
			closedErr := w.Trigger(ctx, signal)
			synctest.Wait()
			// wake registration races with Close and all later triggers are rejected.
			requireNoErrors(t, firstErr)
			requireCloseRace(t, errs, closedErr)
		})
	})
}

func raceClose(closeBus func(), publish func(int) error) []error {
	var wg sync.WaitGroup
	start := make(chan struct{})
	errs := make([]error, 32)
	for i := range errs {
		wg.Go(func() {
			<-start
			errs[i] = publish(i)
		})
	}
	for range 8 {
		wg.Go(func() {
			<-start
			closeBus()
		})
	}
	close(start)
	wg.Wait()
	return errs
}

func requireCloseRace(t *testing.T, during []error, after ...error) {
	t.Helper()
	for i, err := range during {
		if err != nil && !errors.Is(err, relay.ErrBusClosed) {
			t.Errorf("racing publish %d: error = %v, want nil or ErrBusClosed", i, err)
		}
	}
	for i, err := range after {
		if !errors.Is(err, relay.ErrBusClosed) {
			t.Errorf("post-close publish %d: error = %v, want ErrBusClosed", i, err)
		}
	}
}
