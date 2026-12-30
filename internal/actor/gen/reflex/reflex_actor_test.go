package reflex_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"reflect"
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/lonegunmanb/nerv/contracts/actors"
	"github.com/lonegunmanb/nerv/internal/actor/gen/reflex"
	"github.com/lonegunmanb/nerv/internal/actor/reflex/domain"
	"github.com/lonegunmanb/nerv/internal/actorrt"
	"github.com/lonegunmanb/nerv/internal/protocol"
	"github.com/lonegunmanb/nerv/internal/relay"
	"github.com/lonegunmanb/nerv/internal/runtime/local"
	"github.com/lonegunmanb/nerv/internal/spi"
)

const (
	reflexID                                 = "reflex-A"
	epoch                                    = 7
	successBoundary protocol.HandoffBoundary = "reflex_to_downstream"
)

func TestReflexActor_Adversarial(t *testing.T) {
	// Probe 1: Require, InFlight and RevokedReconcile interleave dispatch, revoke, wake, reminder and AckOutbox.
	// Probe 2: Redelivery repeats the same operation before and after abort; SQLite reuses the actor ID and domain key across actor types.
	// Probe 3: ReceiptMappings checks runner calls, reminders, and persisted state independently of the returned receipt.
	// Probe 4: FailedSave and FailedSuccessSave check both keys after failed revoke and success commits, before any manual flush.
	// Probe 5: SQLiteColdRestart crosses file-backed state and Invoke JSON with escaped UTF-8 IDs and malformed input.
	t.Run("Require", testRequire)
	t.Run("RedeliveryAckOK", testRedelivery)
	t.Run("InFlight", testInFlight)
	t.Run("RevokedReconcile", testRevokedReconcile)
	t.Run("ModesAndLocalSafety", testModesAndLocalSafety)
	t.Run("ReceiptMappings", func(t *testing.T) {
		t.Run("Execute", testExecuteReceiptMappings)
		t.Run("Reconcile", testReconcileReceiptMappings)
	})
	t.Run("FailedSave", testFailedSave)
	t.Run("FailedSuccessSave", testFailedSuccessSave)
	t.Run("SQLiteColdRestart", testColdRestart)
}

func testRequire(t *testing.T) {
	for _, tc := range []struct {
		name, reason string
		change       func(*domain.RequireSnapshot)
	}{
		{"stale epoch", "authz_revoked_or_stale", func(r *domain.RequireSnapshot) { r.ActiveAuthzEpoch++ }},
		{"revoked rule", "authz_revoked_or_stale", func(r *domain.RequireSnapshot) { r.RuleRevoked = true }},
		{"false condition", "condition_false", func(r *domain.RequireSnapshot) { r.ConditionMet = false }},
		{"changed digest", "dependency_changed", func(r *domain.RequireSnapshot) { r.CurrentDigests["artifact"] = "old" }},
		{"missing digest", "dependency_changed", func(r *domain.RequireSnapshot) { delete(r.CurrentDigests, "artifact") }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			io, runner := &reflexIO{}, &runnerSpy{}
			_, sm, actor := memReflex(t, io, runner)
			req := dispatchRequest(spi.IdempotencyIdempotent)
			tc.change(&req.Require)
			got, err := actor.EvaluateAndDispatch(t.Context(), req)
			pendingAdapter(t, err)
			assertRejected(t, sm, actor, io, runner, got, tc.reason)
		})
	}
	t.Run("revoke before dispatch", func(t *testing.T) {
		io, runner := &reflexIO{}, &runnerSpy{}
		_, sm, actor := memReflex(t, io, runner)
		got, err := actor.OnRevoke(t.Context(), actors.ReflexRevokeReq{AuthzEpoch: epoch + 1})
		pendingAdapter(t, err)
		if !got.Revoked {
			t.Fatalf("revocation response = %+v", got)
		}
		assertPhase(t, sm, actors.ReflexIdle, true)
		decision, err := actor.EvaluateAndDispatch(t.Context(), dispatchRequest(spi.IdempotencyReconcilable))
		mustReflex(t, err)
		assertRejected(t, sm, actor, io, runner, decision, "authz_revoked_or_stale")
		assertPhase(t, sm, actors.ReflexAborted, true)
	})
}

func assertRejected(t *testing.T, sm actorrt.StateManager, actor *reflex.ReflexActor, io *reflexIO, runner *runnerSpy, got domain.ReflexDecision, reason string) {
	t.Helper()
	if got != (domain.ReflexDecision{Kind: domain.DecisionAbort, Reason: reason}) {
		t.Fatalf("dispatch = %+v; want ABORT (%s)", got, reason)
	}
	env, state := readReflex(t, sm)
	if env.Control.Phase != actors.ReflexAborted || state.State.Phase != domain.PhaseAborted || state.State.Attempt != 0 {
		t.Fatalf("rejected operation was not durably aborted before executing: %+v %+v", env, state)
	}
	mustBlockStep(t, actor.RunStep(t.Context()))
	runner.assertCalls(t, 0, 0)
	io.assertBusinessEffects(t, 0, 0)
}

func testRedelivery(t *testing.T) {
	io := &reflexIO{}
	runner := &runnerSpy{execute: []runnerResult{{status: spi.ActionStatusConflict}}}
	_, sm, actor := memReflex(t, io, runner)
	req := dispatchRequest(spi.IdempotencyReconcilable)
	mustReflex(t, req.ActionSpec.Validate())
	var decision domain.ReflexDecision
	var dispatchErr error
	var acks []relay.AckOutboxRequest
	invoker := invokeFunc(func(ctx context.Context, typ, id, method string, raw []byte) ([]byte, error) {
		switch {
		case typ == "reflex" && id == reflexID && method == "EvaluateAndDispatch":
			var resp []byte
			resp, dispatchErr = actor.Invoke(ctx, method, raw)
			if dispatchErr != nil {
				return nil, dispatchErr
			}
			decision = domain.ReflexDecision{}
			return resp, json.Unmarshal(resp, &decision)
		case typ == "gate" && id == "upstream" && method == relay.AckOutboxMethod:
			var ack relay.AckOutboxRequest
			if err := json.Unmarshal(raw, &ack); err != nil {
				return nil, err
			}
			acks = append(acks, ack)
			return []byte("true"), nil
		default:
			return nil, fmt.Errorf("unexpected relay route %s/%s.%s", typ, id, method)
		}
	})
	bus := relay.NewRelayBus(invoker, relay.BusOptions{})
	item := protocol.OutboxEnvelope{
		Seq: 1, Boundary: protocol.BoundaryGateToReflex, SourceActorType: "gate", SourceActorID: "upstream",
		TargetActorType: "reflex", TargetActorID: reflexID, TargetMethod: "EvaluateAndDispatch",
		OperationID: req.ActionSpec.Causal.OperationID, AuthzEpoch: epoch, Payload: jsonBytes(t, req),
	}
	verdict, err := bus.HandleOutbox(t.Context(), item)
	mustReflex(t, err)
	pendingAdapter(t, dispatchErr)
	if verdict != protocol.AckOK || decision.Kind != domain.DecisionExecute {
		t.Fatalf("first delivery = %v / %+v", verdict, decision)
	}
	before, state := assertPhase(t, sm, actors.ReflexDispatched, false)
	verdict, err = bus.HandleOutbox(t.Context(), item)
	mustReflex(t, err)
	mustReflex(t, dispatchErr)
	ack := relay.AckOutboxRequest{Seq: item.Seq, Verdict: protocol.AckOK}
	if verdict != protocol.AckOK || decision.Kind != domain.DecisionNoOp || !slices.Equal(acks, []relay.AckOutboxRequest{ack, ack}) {
		t.Fatalf("redelivery = %v / %+v, acknowledgments = %+v", verdict, decision, acks)
	}
	after, gotState := assertPhase(t, sm, actors.ReflexDispatched, false)
	if state.State.Attempt != 1 || !reflect.DeepEqual(before, after) || !reflect.DeepEqual(state, gotState) {
		t.Fatalf("redelivery mutated state: before=%+v %+v; after=%+v %+v", before, state, after, gotState)
	}
	runner.assertCalls(t, 0, 0)
	io.assertBusinessEffects(t, 1, 0)

	_, err = actor.Invoke(t.Context(), io.dispatchWake(t).TargetMethod, nil)
	mustReflex(t, err)
	before, state = assertPhase(t, sm, actors.ReflexAborted, false)
	assertNoReflexOutbox(t, io, before)
	runner.assertCalls(t, 1, 0)

	verdict, err = bus.HandleOutbox(t.Context(), item)
	mustReflex(t, err)
	mustReflex(t, dispatchErr)
	if verdict != protocol.AckOK || decision.Kind != domain.DecisionNoOp || !slices.Equal(acks, []relay.AckOutboxRequest{ack, ack, ack}) {
		t.Fatalf("redelivery after ABORTED = %v / %+v, acknowledgments = %+v", verdict, decision, acks)
	}
	after, gotState = assertPhase(t, sm, actors.ReflexAborted, false)
	if !reflect.DeepEqual(before, after) || !reflect.DeepEqual(state, gotState) {
		t.Fatalf("terminal redelivery mutated state: before=%+v %+v; after=%+v %+v", before, state, after, gotState)
	}
	runner.assertCalls(t, 1, 0)
	runner.assertExecuteRequests(t, req.ActionSpec)
	io.assertBusinessEffects(t, 1, 0)
	io.assertPublicationCount(t, 0)
}

func testInFlight(t *testing.T) {
	reflexSynctest(t, func(t *testing.T) {
		io := &reflexIO{}
		req := dispatchRequest(spi.IdempotencyIdempotent)
		runner := &runnerSpy{execute: []runnerResult{{status: spi.ActionStatusSucceeded, ref: "remote/in-flight"}}}
		_, sm, actor := memReflex(t, io, runner)
		afterDispatch(t, actor, req)

		delivered := make(chan []byte, 1)
		allowAck := make(chan struct{})
		acked := make(chan ackObservation, 1)
		bus := relay.NewInMemoryBus(invokeFunc(func(ctx context.Context, typ, id, method string, raw []byte) ([]byte, error) {
			switch {
			case typ == "gate" && id == "downstream" && method == "ApplyEvent":
				select {
				case delivered <- raw:
				case <-ctx.Done():
					return nil, ctx.Err()
				}
				select {
				case <-allowAck:
					return nil, nil
				case <-ctx.Done():
					return nil, ctx.Err()
				}
			case typ == "reflex" && id == reflexID && method == relay.AckOutboxMethod:
				resp, err := actor.Invoke(ctx, method, raw)
				select {
				case acked <- ackObservation{raw, resp, err}:
					return resp, err
				case <-ctx.Done():
					return nil, ctx.Err()
				}
			default:
				return nil, fmt.Errorf("unexpected relay route %s/%s.%s", typ, id, method)
			}
		}), relay.BusOptions{})
		defer bus.Close()
		io.bus = bus
		finish := revokeDuringExecute(t, actor, sm, io, runner)
		saves := sm.SaveCount()
		mustReflex(t, finish())
		mustReflex(t, sm.Flush(t.Context())) // Require committed state, independently of the staged view.
		env, state := assertPhase(t, sm, actors.ReflexSucceeded, true)
		head := assertSuccessHead(t, env)
		if sm.SaveCount()-saves != 1 || state.State.RemoteRef != "remote/in-flight" || state.State.Attempt != 1 {
			t.Fatalf("success must absorb receipt and enqueue in one commit: saves=%d state=%+v", sm.SaveCount()-saves, state)
		}
		synctest.Wait()
		assertSuccessPayload(t, ready(t, delivered, "success relay delivery"))
		close(allowAck)
		synctest.Wait()
		obs := ready(t, acked, "success relay acknowledgment")
		var ack relay.AckOutboxRequest
		var removed bool
		mustReflex(t, obs.err)
		mustReflex(t, json.Unmarshal(obs.req, &ack))
		mustReflex(t, json.Unmarshal(obs.resp, &removed))
		if !removed || ack.Seq != head.Seq || ack.Verdict != protocol.AckOK {
			t.Fatalf("relay ack = %+v removed=%t", ack, removed)
		}
		drained, after := assertPhase(t, sm, actors.ReflexSucceeded, true)
		if len(drained.Outbox) != 0 || drained.NextOutboxSeq != head.Seq || !reflect.DeepEqual(after, state) {
			t.Fatalf("ack removed more than the head: %+v %+v", drained, after)
		}
		mustBlockStep(t, actor.DispatchReminder(t.Context(), actors.ReflexRetryReminder))
		runner.assertCalls(t, 1, 0)
		io.assertBusinessEffects(t, 1, 0)
		io.assertPublicationCount(t, 1)
	})
}

// Return a function that releases the receipt and joins the wake, keeping the commit observable.
func revokeDuringExecute(t *testing.T, actor *reflex.ReflexActor, sm actorrt.StateManager, io *reflexIO, runner *runnerSpy) func() error {
	t.Helper()
	started, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	unblock := func() { once.Do(func() { close(release) }) }
	t.Cleanup(unblock)
	runner.started, runner.release = started, release
	done := make(chan error, 1)
	wake := io.dispatchWake(t)
	go func() { _, err := actor.Invoke(t.Context(), wake.TargetMethod, nil); done <- err }()
	synctest.Wait()
	ready(t, started, "Runner.Execute entry")
	runner.assertCalls(t, 1, 0)
	// The retry entry must reject the competing step before waiting for any turn lock.
	duplicate := make(chan error, 1)
	go func() { duplicate <- actor.DispatchReminder(t.Context(), actors.ReflexRetryReminder) }()
	synctest.Wait()
	mustBlockStep(t, ready(t, duplicate, "SingleFlight rejection while Execute is blocked"))
	revoked := make(chan error, 1)
	go func() {
		_, err := actor.OnRevoke(t.Context(), actors.ReflexRevokeReq{AuthzEpoch: epoch + 1})
		revoked <- err
	}()
	synctest.Wait()
	mustReflex(t, ready(t, revoked, "OnRevoke completion while Execute is blocked"))
	env, state := assertPhase(t, sm, actors.ReflexDispatched, true)
	if len(env.Outbox) != 0 || state.State.MinAuthzEpoch != epoch+1 {
		t.Fatalf("revoke clobbered the in-flight operation: %+v %+v", env, state)
	}
	return func() error {
		unblock()
		synctest.Wait()
		return ready(t, done, "wake completion after receipt release")
	}
}

func testRevokedReconcile(t *testing.T) {
	for _, mode := range []spi.IdempotencyClass{spi.IdempotencyIdempotent, spi.IdempotencyReconcilable} {
		for _, status := range []spi.ActionStatus{spi.ActionStatusFailed, spi.ActionStatusSucceeded} {
			t.Run(string(mode)+"/"+string(status), func(t *testing.T) {
				reflexSynctest(t, func(t *testing.T) {
					io := &reflexIO{}
					runner := &runnerSpy{
						execute:   []runnerResult{{err: errors.New("execute response lost")}},
						reconcile: []runnerResult{{status: spi.ActionStatusPending}, {status: status, ref: "remote/confirmed"}},
					}
					_, sm, actor := memReflex(t, io, runner)
					req := dispatchRequest(mode)
					afterDispatch(t, actor, req)
					mustReflex(t, revokeDuringExecute(t, actor, sm, io, runner)())
					assertPhase(t, sm, actors.ReflexReconciling, true)
					io.assertBusinessEffects(t, 1, 1)
					runner.assertCalls(t, 1, 0)
					mustReflex(t, actor.DispatchReminder(t.Context(), actors.ReflexRetryReminder))
					assertPhase(t, sm, actors.ReflexReconciling, true)
					io.assertBusinessEffects(t, 1, 2)
					runner.assertCalls(t, 1, 1)
					io.assertPublicationCount(t, 0)
					mustReflex(t, actor.DispatchReminder(t.Context(), actors.ReflexRetryReminder))
					if status == spi.ActionStatusSucceeded {
						env, state := assertPhase(t, sm, actors.ReflexSucceeded, true)
						assertSuccessHead(t, env)
						if state.State.RemoteRef != "remote/confirmed" {
							t.Fatalf("confirmed ref lost: %+v", state)
						}
						io.assertPublicationCount(t, 1)
					} else {
						assertPhase(t, sm, actors.ReflexAborted, true)
						io.assertPublicationCount(t, 0)
					}
					mustBlockStep(t, actor.DispatchReminder(t.Context(), actors.ReflexRetryReminder))
					runner.assertCalls(t, 1, 2)
					runner.assertReconcileIDs(t, req.ActionSpec.Causal.OperationID)
					io.assertBusinessEffects(t, 1, 2)
				})
			})
		}
	}
}

func testModesAndLocalSafety(t *testing.T) {
	lost := runnerResult{err: errors.New("execute response lost")}
	ok := runnerResult{status: spi.ActionStatusSucceeded, ref: "remote/success"}
	for _, tc := range []struct {
		name               string
		mode               spi.IdempotencyClass
		execution          spi.ExecutionClass
		execute, reconcile []runnerResult
		phases             []actors.ReflexPhase
		lastError          string
		attempt            uint64
	}{
		{"idempotent retry", spi.IdempotencyIdempotent, spi.ExecutionPureNetworkIO,
			[]runnerResult{lost, ok}, nil, []actors.ReflexPhase{actors.ReflexDispatched, actors.ReflexSucceeded}, "", 2},
		{"reconcile before retry", spi.IdempotencyReconcilable, spi.ExecutionPureNetworkIO,
			[]runnerResult{lost, ok}, []runnerResult{{status: spi.ActionStatusFailed}},
			[]actors.ReflexPhase{actors.ReflexReconciling, actors.ReflexDispatched, actors.ReflexSucceeded}, "", 2},
		{"409 conflict", spi.IdempotencyReconcilable, spi.ExecutionPureNetworkIO,
			[]runnerResult{{status: spi.ActionStatusConflict, message: "409 Conflict"}}, nil,
			[]actors.ReflexPhase{actors.ReflexAborted}, "409 Conflict", 1},
		{"non replayable unknown", spi.IdempotencyNonReplayable, spi.ExecutionPureNetworkIO,
			[]runnerResult{lost}, nil, []actors.ReflexPhase{actors.ReflexUnknown}, lost.err.Error(), 1},
		{"complex offload fails closed", spi.IdempotencyIdempotent, spi.ExecutionComplexOffload,
			nil, nil, []actors.ReflexPhase{actors.ReflexManualReview}, spi.ErrNibRequired.Error(), 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			io := &reflexIO{}
			runner := &runnerSpy{execute: tc.execute, reconcile: tc.reconcile}
			_, sm, actor := memReflex(t, io, runner)
			req := dispatchRequest(tc.mode)
			req.ActionSpec.Execution = tc.execution
			afterDispatch(t, actor, req)
			var env reflexEnvelope
			var state reflex.PersistedReflexDomain
			for i, phase := range tc.phases {
				if i == 0 {
					_, err := actor.Invoke(t.Context(), io.dispatchWake(t).TargetMethod, nil)
					mustReflex(t, err)
				} else {
					mustReflex(t, actor.DispatchReminder(t.Context(), actors.ReflexRetryReminder))
				}
				env, state = assertPhase(t, sm, phase, false)
				wantRetries := min(i+1, len(tc.phases)-1)
				io.assertBusinessEffects(t, 1, wantRetries)
				if phase != actors.ReflexSucceeded {
					io.assertPublicationCount(t, 0)
					if len(env.Outbox) != 0 {
						t.Fatalf("non-success enqueued outbox: %+v", env.Outbox)
					}
				}
			}
			if env.Control.Mode != actors.ReflexIdempotencyMode(tc.mode) || state.State.Mode != domain.IdempotencyMode(tc.mode) ||
				state.State.Attempt != tc.attempt || (tc.lastError != "" && state.State.LastError != tc.lastError) {
				t.Fatalf("unexpected mode result: control=%+v state=%+v", env.Control, state)
			}
			if env.Control.Phase == actors.ReflexSucceeded {
				assertSuccessHead(t, env)
				io.assertPublicationCount(t, 1)
			}
			mustBlockStep(t, actor.DispatchReminder(t.Context(), actors.ReflexRetryReminder))
			runner.assertCalls(t, len(tc.execute), len(tc.reconcile))
			runner.assertExecuteRequests(t, req.ActionSpec)
			runner.assertReconcileIDs(t, req.ActionSpec.Causal.OperationID)
		})
	}
}

func testExecuteReceiptMappings(t *testing.T) {
	for _, tc := range []struct {
		status spi.ActionStatus
		want   actors.ReflexPhase
	}{
		{spi.ActionStatusPending, actors.ReflexUnknown},
		{spi.ActionStatusUnknown, actors.ReflexUnknown},
		{"unrecognized", actors.ReflexUnknown},
		{spi.ActionStatusFailed, actors.ReflexManualReview},
	} {
		t.Run(string(tc.status), func(t *testing.T) {
			io := &reflexIO{}
			runner := &runnerSpy{execute: []runnerResult{{status: tc.status}}}
			_, sm, actor := memReflex(t, io, runner)
			req := dispatchRequest(spi.IdempotencyNonReplayable)
			afterDispatch(t, actor, req)
			assertPhase(t, sm, actors.ReflexDispatched, false)
			_, err := actor.Invoke(t.Context(), io.dispatchWake(t).TargetMethod, nil)
			mustReflex(t, err)
			env, state := assertPhase(t, sm, tc.want, false)
			if state.State.Attempt != 1 {
				t.Fatalf("non-replayable attempt = %d, want 1", state.State.Attempt)
			}
			assertNoReflexOutbox(t, io, env)
			mustBlockStep(t, actor.DispatchReminder(t.Context(), actors.ReflexRetryReminder))
			runner.assertCalls(t, 1, 0)
			runner.assertExecuteRequests(t, req.ActionSpec)
			io.assertBusinessEffects(t, 1, 0)
		})
	}
}

func testReconcileReceiptMappings(t *testing.T) {
	for _, tc := range []struct {
		name      string
		receipt   runnerResult
		want      actors.ReflexPhase
		attempt   uint64
		reminders int
	}{
		{"transport error", runnerResult{err: errors.New("lookup transport error")}, actors.ReflexReconciling, 1, 2},
		{"conflict", runnerResult{status: spi.ActionStatusConflict}, actors.ReflexDispatched, 2, 2},
		{"unknown", runnerResult{status: spi.ActionStatusUnknown}, actors.ReflexManualReview, 1, 1},
		{"unrecognized", runnerResult{status: "unrecognized"}, actors.ReflexManualReview, 1, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			io := &reflexIO{}
			runner := &runnerSpy{
				execute:   []runnerResult{{err: errors.New("execute response lost")}, {status: spi.ActionStatusConflict}},
				reconcile: []runnerResult{tc.receipt},
			}
			_, sm, actor := memReflex(t, io, runner)
			req := dispatchRequest(spi.IdempotencyReconcilable)
			afterDispatch(t, actor, req)
			_, err := actor.Invoke(t.Context(), io.dispatchWake(t).TargetMethod, nil)
			mustReflex(t, err)
			assertPhase(t, sm, actors.ReflexReconciling, false)
			io.assertBusinessEffects(t, 1, 1)
			runner.assertCalls(t, 1, 0)

			mustReflex(t, actor.DispatchReminder(t.Context(), actors.ReflexRetryReminder))
			env, state := assertPhase(t, sm, tc.want, false)
			if state.State.Attempt != tc.attempt {
				t.Fatalf("reconcile attempt = %d, want %d", state.State.Attempt, tc.attempt)
			}
			runner.assertCalls(t, 1, 1)
			runner.assertReconcileIDs(t, req.ActionSpec.Causal.OperationID)
			io.assertBusinessEffects(t, 1, tc.reminders)
			assertNoReflexOutbox(t, io, env)

			if tc.receipt.status == spi.ActionStatusConflict {
				// ConfirmedNotExecuted permits a new Execute only when the scheduled reminder fires.
				mustReflex(t, actor.DispatchReminder(t.Context(), actors.ReflexRetryReminder))
				env, _ := assertPhase(t, sm, actors.ReflexAborted, false)
				assertNoReflexOutbox(t, io, env)
				runner.assertCalls(t, 2, 1)
				runner.assertExecuteRequests(t, req.ActionSpec)
				io.assertBusinessEffects(t, 1, tc.reminders)
			}
			if tc.want == actors.ReflexManualReview {
				mustBlockStep(t, actor.DispatchReminder(t.Context(), actors.ReflexRetryReminder))
				runner.assertCalls(t, 1, 1)
				io.assertBusinessEffects(t, 1, tc.reminders)
			}
		})
	}
}

func assertNoReflexOutbox(t *testing.T, io *reflexIO, env reflexEnvelope) {
	t.Helper()
	if len(env.Outbox) != 0 || env.NextOutboxSeq != 0 {
		t.Fatalf("unexpected outbox or sequence change: %+v", env)
	}
	io.assertPublicationCount(t, 0)
}

func testFailedSave(t *testing.T) {
	io, runner := &reflexIO{}, &runnerSpy{}
	h, sm, actor := memReflex(t, io, runner)
	afterDispatch(t, actor, dispatchRequest(spi.IdempotencyIdempotent))
	before, state := assertPhase(t, sm, actors.ReflexDispatched, false)
	saves, flushes := sm.SaveCount(), sm.FlushCount()
	fault := errors.New("injected Reflex Save failure")
	sm.FailNextSave(fault)
	revoke := actors.ReflexRevokeReq{AuthzEpoch: epoch + 1}
	if _, err := actor.OnRevoke(t.Context(), revoke); !errors.Is(err, fault) {
		t.Fatalf("OnRevoke = %v, want injected Save failure", err)
	}
	if sm.SaveCount() != saves+1 || sm.FlushCount() != flushes+1 {
		t.Fatalf("failed turn did not attempt one atomic save and flush staged keys: saves=%d flushes=%d", sm.SaveCount()-saves, sm.FlushCount()-flushes)
	}
	// Read without discarding staged writes first, so a leak fails before a cold read can hide it.
	after, gotState := readReflex(t, sm)
	if !reflect.DeepEqual(before, after) || !reflect.DeepEqual(state, gotState) {
		t.Fatalf("rollback leaked changes: before=%+v %+v after=%+v %+v", before, state, after, gotState)
	}
	io.assertBusinessEffects(t, 1, 0)
	io.assertPublicationCount(t, 0)
	h.DropCache(reflexID)
	actor = h.GetOrCreate(reflexID)
	assertPhase(t, sm, actors.ReflexDispatched, false)
	got, err := actor.OnRevoke(t.Context(), revoke)
	mustReflex(t, err)
	if !got.Revoked {
		t.Fatalf("retry response = %+v", got)
	}
	_, gotState = assertPhase(t, sm, actors.ReflexDispatched, true)
	if gotState.State.MinAuthzEpoch != epoch+1 || gotState.State.Attempt != 1 {
		t.Fatalf("retry changed operation: %+v", gotState)
	}
	_, err = actor.Invoke(t.Context(), io.dispatchWake(t).TargetMethod, nil)
	mustBlockStep(t, err)
	runner.assertCalls(t, 0, 0)
}

func testFailedSuccessSave(t *testing.T) {
	reflexSynctest(t, func(t *testing.T) {
		started, release := make(chan struct{}), make(chan struct{})
		unblock := sync.OnceFunc(func() { close(release) })
		defer unblock()
		io := &reflexIO{}
		runner := &runnerSpy{
			execute: []runnerResult{{status: spi.ActionStatusSucceeded, ref: "remote/failed-commit"}},
			started: started, release: release,
		}
		_, sm, actor := memReflex(t, io, runner)
		req := dispatchRequest(spi.IdempotencyIdempotent)
		afterDispatch(t, actor, req)
		io.dispatchWake(t)
		done := make(chan error, 1)
		go func() { done <- actor.RunStep(t.Context()) }()
		synctest.Wait()
		ready(t, started, "Runner.Execute entry before Stage 1")
		runner.assertCalls(t, 1, 0)
		before, state := assertPhase(t, sm, actors.ReflexDispatched, false)
		assertNoReflexOutbox(t, io, before)
		saves, flushes := sm.SaveCount(), sm.FlushCount()

		fault := errors.New("injected Stage 1 success save failure")
		sm.FailNextSave(fault)
		unblock()
		synctest.Wait()
		if err := ready(t, done, "RunStep completion after success receipt"); !errors.Is(err, fault) {
			t.Fatalf("RunStep = %v, want injected Stage 1 save failure", err)
		}
		// Get sees staged values, so check both keys before a manual Flush could hide a leak.
		after, gotState := readReflex(t, sm)
		if !reflect.DeepEqual(before, after) || !reflect.DeepEqual(state, gotState) {
			t.Fatalf("failed success commit changed state: before=%+v %+v; after=%+v %+v", before, state, after, gotState)
		}
		if sm.SaveCount() != saves+1 || sm.FlushCount() != flushes+1 {
			t.Fatalf("Stage 1 did not attempt one save and roll it back: saves=%d flushes=%d", sm.SaveCount()-saves, sm.FlushCount()-flushes)
		}
		assertNoReflexOutbox(t, io, after)
		io.assertBusinessEffects(t, 1, 0)
		runner.assertCalls(t, 1, 0)
		runner.assertExecuteRequests(t, req.ActionSpec)
	})
}

func testColdRestart(t *testing.T) {
	path := filepath.Join(t.TempDir(), "reflex.sqlite")
	io := &reflexIO{}
	runner := &runnerSpy{execute: []runnerResult{{err: errors.New("execute response lost")}, {status: spi.ActionStatusSucceeded, ref: `remote/取引/"é"`}}}
	store := openReflexStore(t, path)
	sm, err := store.StateManager("reflex", reflexID)
	mustReflex(t, err)
	other, err := store.StateManager("gate", reflexID)
	mustReflex(t, err)
	mustReflex(t, other.Set(t.Context(), reflex.KeyReflexDomainState, "other actor type"))
	mustReflex(t, other.Save(t.Context()))
	actor := newReflex(sm, io, runner)
	assertEmptyReflex(t, sm)
	req := dispatchRequest(spi.IdempotencyIdempotent)
	var syntax *json.SyntaxError
	if _, err := actor.Invoke(t.Context(), "EvaluateAndDispatch", []byte(`{"require":`)); !errors.As(err, &syntax) {
		t.Fatalf("malformed dispatch error = %v, want JSON syntax error", err)
	}
	assertEmptyReflex(t, sm)
	raw := jsonBytes(t, req)
	resp, err := actor.Invoke(t.Context(), "EvaluateAndDispatch", raw)
	pendingAdapter(t, err)
	var decision domain.ReflexDecision
	mustReflex(t, json.Unmarshal(resp, &decision))
	if decision.Kind != domain.DecisionExecute {
		t.Fatalf("JSON dispatch = %+v", decision)
	}
	_, err = actor.Invoke(t.Context(), io.dispatchWake(t).TargetMethod, nil)
	mustReflex(t, err)
	io.assertBusinessEffects(t, 1, 1)
	mustReflex(t, actor.DispatchReminder(t.Context(), actors.ReflexRetryReminder))
	before, facts := assertPhase(t, sm, actors.ReflexSucceeded, false)
	head := assertSuccessHead(t, before)
	if facts.State.Attempt != 2 || facts.State.OperationID != req.ActionSpec.Causal.OperationID ||
		facts.State.RemoteRef != runner.execute[1].ref || !reflect.DeepEqual(facts.ActionSpec, req.ActionSpec) {
		t.Fatalf("invalid SQLite baseline: %+v", facts)
	}
	mustReflex(t, store.Close())

	reopened := openReflexStore(t, path)
	sm, err = reopened.StateManager("reflex", reflexID)
	mustReflex(t, err)
	actor = newReflex(sm, io, runner)
	after, gotFacts := assertPhase(t, sm, actors.ReflexSucceeded, false)
	if !reflect.DeepEqual(before, after) || !reflect.DeepEqual(facts, gotFacts) {
		t.Fatalf("cold restart changed persistence: before=%+v %+v after=%+v %+v", before, facts, after, gotFacts)
	}
	other, err = reopened.StateManager("gate", reflexID)
	mustReflex(t, err)
	var neighbor string
	mustReflex(t, other.Get(t.Context(), reflex.KeyReflexDomainState, &neighbor))
	if neighbor != "other actor type" {
		t.Fatalf("wrong actor type data: %q", neighbor)
	}
	resp, err = actor.Invoke(t.Context(), "OnRevoke", []byte(`{"authz_epoch":8}`))
	mustReflex(t, err)
	var revoked actors.ReflexRevokeResp
	mustReflex(t, json.Unmarshal(resp, &revoked))
	if !revoked.Revoked {
		t.Fatalf("cold revoke = %+v", revoked)
	}
	after, gotFacts = assertPhase(t, sm, actors.ReflexSucceeded, true)
	if !reflect.DeepEqual(after.Outbox, before.Outbox) || gotFacts.State.Attempt != 2 || gotFacts.State.RemoteRef != facts.State.RemoteRef {
		t.Fatalf("post-restart revoke clobbered successful operation or its outbox: %+v %+v", after, gotFacts)
	}
	resp, err = actor.Invoke(t.Context(), relay.AckOutboxMethod, jsonBytes(t, relay.AckOutboxRequest{Seq: head.Seq, Verdict: protocol.AckOK}))
	mustReflex(t, err)
	var removed bool
	mustReflex(t, json.Unmarshal(resp, &removed))
	drained, final := assertPhase(t, sm, actors.ReflexSucceeded, true)
	if !removed || len(drained.Outbox) != 0 || drained.NextOutboxSeq != head.Seq || !reflect.DeepEqual(gotFacts, final) {
		t.Fatalf("post-restart AckOutbox failed: removed=%t envelope=%+v facts=%+v", removed, drained, final)
	}
	runner.assertCalls(t, 2, 0)
	runner.assertExecuteRequests(t, req.ActionSpec)
}

// The zero-value DSL contract has no adapters; only the generated actor runs turns.
func TestReflexSpecContractReachable(t *testing.T) {
	t.Parallel()
	var spec actors.Reflex
	if !spec.Inv_RevokedNeverStartsNewExecute() || !spec.Inv_NonReplayableNeverReconciles() ||
		!spec.Inv_UnknownOnlyForNonReplayable() || !spec.Live_OutboxDrains() {
		t.Fatal("zero-value Reflex spec properties must hold")
	}
	for _, entry := range []struct {
		name string
		call func()
	}{
		{"EvaluateAndDispatch", func() { _, _ = spec.EvaluateAndDispatch(actors.ReflexDispatchReq{}) }},
		{"RunStep", func() { _ = spec.RunStep() }},
		{"OnRevoke", func() { _, _ = spec.OnRevoke(actors.ReflexRevokeReq{}) }},
	} {
		t.Run(entry.name, func(t *testing.T) {
			defer func() {
				if recover() == nil {
					t.Fatal("unwired DSL spec accepted a runtime call")
				}
			}()
			entry.call()
		})
	}
}

// The generated Stage 0 guard is already executable without calling the stub domain.
func TestReflexActor_Stage0RejectsRevokedDispatch(t *testing.T) {
	t.Parallel()
	io, runner := &reflexIO{}, &runnerSpy{}
	_, sm, actor := memReflex(t, io, runner)
	mustBlockStep(t, actor.RunStep(t.Context()))
	env := reflexEnvelope{Control: actors.ReflexControl{Phase: actors.ReflexDispatched, Mode: actors.ReflexModeIdempotent, Revoked: true}}
	mustReflex(t, sm.Set(t.Context(), actorrt.KeyActorEnvelope, env))
	mustReflex(t, sm.Save(t.Context()))
	_, err := actor.Invoke(t.Context(), "RunStep", nil)
	mustBlockStep(t, err)
	mustBlockStep(t, actor.DispatchReminder(t.Context(), actors.ReflexRetryReminder))
	if sm.SaveCount() != 1 {
		t.Fatalf("blocked steps touched persistence: saves=%d", sm.SaveCount())
	}
	runner.assertCalls(t, 0, 0)
	io.assertBusinessEffects(t, 0, 0)
}

func memReflex(t *testing.T, io *reflexIO, runner *runnerSpy) (*actorrt.MemHarness[*reflex.ReflexActor], *actorrt.MemStateManager, *reflex.ReflexActor) {
	t.Helper()
	h := actorrt.NewMemHarness(func(_ string, sm *actorrt.MemStateManager) *reflex.ReflexActor { return newReflex(sm, io, runner) })
	sm := h.State(reflexID)
	assertEmptyReflex(t, sm)
	return h, sm, h.GetOrCreate(reflexID)
}

func newReflex(sm actorrt.StateManager, io *reflexIO, runner *runnerSpy) *reflex.ReflexActor {
	fx := &reflex.ReflexEffectsAdapter{State: sm, Runner: runner}
	return reflex.NewReflexActor(reflexID, reflex.ReflexActorConfig{
		State: sm, Publisher: io, Reminders: io, SkipUnchangedSave: false,
		Domain:  reflex.ReflexDomainAdapter{State: sm, LogicalNow: func() time.Time { return time.Date(2026, time.January, 1, 0, 0, 0, 0, time.UTC) }},
		Effects: fx.ActorEffects(),
	})
}

func dispatchRequest(mode spi.IdempotencyClass) actors.ReflexDispatchReq {
	return actors.ReflexDispatchReq{
		ActionSpec: spi.ActionRequest{
			Causal:   protocol.CausalEnvelope{ResourceKey: "resource/雪", EventID: "event-1", OperationID: `operation/"é"`, PlanRevision: "plan-1", SnapshotRevision: 3, AuthzEpoch: epoch},
			Provider: "test-http", ActionType: "put", Idempotency: mode, Execution: spi.ExecutionPureNetworkIO,
			Timeout: 3 * time.Second, PayloadJSON: []byte(`{"label":"é"}`),
		},
		Require: domain.RequireSnapshot{ActiveAuthzEpoch: epoch, ConditionMet: true, ExpectedDigests: map[string]string{"artifact": "a"}, CurrentDigests: map[string]string{"artifact": "a"}},
	}
}

func afterDispatch(t *testing.T, actor *reflex.ReflexActor, req actors.ReflexDispatchReq) {
	t.Helper()
	mustReflex(t, req.ActionSpec.Validate())
	got, err := actor.EvaluateAndDispatch(t.Context(), req)
	pendingAdapter(t, err)
	if got.Kind != domain.DecisionExecute {
		t.Fatalf("dispatch = %+v; want EXECUTE", got)
	}
}

// synctest reports a skip on its hidden subtest; also expose it on the named test.
func reflexSynctest(t *testing.T, run func(*testing.T)) {
	t.Helper()
	var skipped bool
	synctest.Test(t, func(inner *testing.T) {
		defer func() { skipped = inner.Skipped() }()
		run(inner)
	})
	if skipped && !t.Failed() {
		t.Skip("pending implementation in next worker")
	}
}

func pendingAdapter(t *testing.T, err error) {
	t.Helper()
	if errors.Is(err, reflex.ErrPendingImplementation) {
		// PENDING_IMPL: the real adapter must persist the domain outcome and run the matching control branch.
		t.Skip("pending implementation in next worker")
	}
	mustReflex(t, err)
}

type reflexEnvelope = actorrt.PersistedEnvelope[actors.ReflexControl, struct{}]

func assertEmptyReflex(t *testing.T, sm actorrt.StateManager) {
	t.Helper()
	for _, key := range []string{actorrt.KeyActorEnvelope, reflex.KeyReflexDomainState} {
		ok, err := sm.Contains(t.Context(), key)
		mustReflex(t, err)
		if ok {
			t.Fatalf("fresh Reflex state already contains %s", key)
		}
	}
}

func readReflex(t *testing.T, sm actorrt.StateManager) (reflexEnvelope, reflex.PersistedReflexDomain) {
	t.Helper()
	var env reflexEnvelope
	var state reflex.PersistedReflexDomain
	mustReflex(t, sm.Get(t.Context(), actorrt.KeyActorEnvelope, &env))
	mustReflex(t, sm.Get(t.Context(), reflex.KeyReflexDomainState, &state))
	return env, state
}

func assertPhase(t *testing.T, sm actorrt.StateManager, want actors.ReflexPhase, revoked bool) (reflexEnvelope, reflex.PersistedReflexDomain) {
	t.Helper()
	env, state := readReflex(t, sm)
	if env.Control.Phase != want || state.State.Phase != domain.ReflexPhase(want) || env.Control.Revoked != revoked ||
		state.State.Revoked != revoked || env.Control.StartedExecuteWhileRevoked {
		t.Fatalf("want both phases %s and revoked=%t; control=%+v domain=%+v", want, revoked, env.Control, state.State)
	}
	return env, state
}

func assertSuccessHead(t *testing.T, env reflexEnvelope) protocol.OutboxEnvelope {
	t.Helper()
	if len(env.Outbox) != 1 || env.NextOutboxSeq != 1 {
		t.Fatalf("want one success outbox head: %+v", env)
	}
	head := env.Outbox[0]
	if head.Seq != 1 || head.Boundary != successBoundary || head.SourceActorType != "reflex" || head.SourceActorID != reflexID ||
		head.TargetActorType != "gate" || head.TargetActorID != "downstream" || head.TargetMethod != "ApplyEvent" {
		t.Fatalf("wrong success route: %+v", head)
	}
	assertSuccessPayload(t, head.Payload)
	return head
}

func assertSuccessPayload(t *testing.T, payload []byte) {
	t.Helper()
	var event struct {
		Kind string `json:"event_kind"`
	}
	mustReflex(t, json.Unmarshal(payload, &event))
	if event.Kind != "reflex.succeeded" {
		t.Fatalf("unexpected success payload: %s", payload)
	}
}

func openReflexStore(t *testing.T, path string) *local.SQLiteStore {
	t.Helper()
	store, err := local.OpenSQLiteStore(t.Context(), path)
	mustReflex(t, err)
	t.Cleanup(func() { mustReflex(t, store.Close()) })
	return store
}

func jsonBytes(t *testing.T, v any) []byte {
	t.Helper()
	raw, err := json.Marshal(v)
	mustReflex(t, err)
	return raw
}

func mustReflex(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func mustBlockStep(t *testing.T, err error) {
	t.Helper()
	if !errors.Is(err, actorrt.ErrPreconditionFailed) {
		t.Fatalf("RunStep error = %v, want ErrPreconditionFailed", err)
	}
}

func ready[T any](t *testing.T, ch <-chan T, operation string) T {
	t.Helper()
	select {
	case got := <-ch:
		return got
	default:
		t.Fatalf("did not observe %s", operation)
		var zero T
		return zero
	}
}

type invokeFunc func(context.Context, string, string, string, []byte) ([]byte, error)

func (f invokeFunc) InvokeActor(ctx context.Context, typ, id, method string, data []byte) ([]byte, error) {
	return f(ctx, typ, id, method, data)
}

type ackObservation struct {
	req, resp []byte
	err       error
}

type runnerResult struct {
	status       spi.ActionStatus
	ref, message string
	err          error
}

func (r runnerResult) receipt(id string) (spi.ActionReceipt, error) {
	return spi.ActionReceipt{OperationID: id, Status: r.status, RemoteRef: r.ref, ErrorMessage: r.message}, r.err
}

type runnerSpy struct {
	mu                 sync.Mutex
	execute, reconcile []runnerResult
	execCalls          []spi.ActionRequest
	reconcileCalls     [][2]string
	started            chan<- struct{}
	release            <-chan struct{}
}

func (*runnerSpy) Kind() string { return "test-http" }

func (r *runnerSpy) Execute(ctx context.Context, req spi.ActionRequest) (spi.ActionReceipt, error) {
	r.mu.Lock()
	i := len(r.execCalls)
	r.execCalls = append(r.execCalls, req)
	r.mu.Unlock()
	if i == 0 && r.started != nil {
		close(r.started)
		select {
		case <-r.release:
		case <-ctx.Done():
			return spi.ActionReceipt{}, ctx.Err()
		}
	}
	if i >= len(r.execute) {
		return spi.ActionReceipt{}, errors.New("unexpected Execute call")
	}
	return r.execute[i].receipt(req.Causal.OperationID)
}

func (r *runnerSpy) Reconcile(_ context.Context, id, ref string) (spi.ActionReceipt, error) {
	r.mu.Lock()
	i := len(r.reconcileCalls)
	r.reconcileCalls = append(r.reconcileCalls, [2]string{id, ref})
	r.mu.Unlock()
	if i >= len(r.reconcile) {
		return spi.ActionReceipt{}, errors.New("unexpected Reconcile call")
	}
	return r.reconcile[i].receipt(id)
}

func (r *runnerSpy) assertCalls(t *testing.T, execute, reconcile int) {
	t.Helper()
	r.mu.Lock()
	defer r.mu.Unlock()
	if len(r.execCalls) != execute || len(r.reconcileCalls) != reconcile {
		t.Fatalf("runner calls Execute=%d Reconcile=%d, want %d and %d", len(r.execCalls), len(r.reconcileCalls), execute, reconcile)
	}
}

func (r *runnerSpy) assertExecuteRequests(t *testing.T, want spi.ActionRequest) {
	t.Helper()
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, req := range r.execCalls {
		if !reflect.DeepEqual(req, want) {
			t.Fatalf("Execute request = %+v; want %+v", req, want)
		}
	}
}

func (r *runnerSpy) assertReconcileIDs(t *testing.T, op string) {
	t.Helper()
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, call := range r.reconcileCalls {
		if call != [2]string{op, ""} {
			t.Fatalf("Reconcile(operation, ref) = %q; want [%q, empty ref]", call, op)
		}
	}
}

type reminderCall struct {
	typ, id, name string
	ttl           time.Duration
}

type reflexIO struct {
	mu           sync.Mutex
	bus          *relay.InMemoryBus
	wakes        []protocol.WakeEnvelope
	reminders    []reminderCall
	publications int
}

func (io *reflexIO) PublishOutbox(ctx context.Context, msg protocol.OutboxEnvelope) error {
	io.mu.Lock()
	io.publications++
	io.mu.Unlock()
	if io.bus != nil {
		return io.bus.PublishOutbox(ctx, msg)
	}
	return msg.Validate()
}

func (io *reflexIO) PublishWake(_ context.Context, wake protocol.WakeEnvelope) error {
	io.mu.Lock()
	defer io.mu.Unlock()
	io.wakes = append(io.wakes, wake)
	return wake.Validate()
}

func (io *reflexIO) Schedule(_ context.Context, typ, id, name string, ttl time.Duration) error {
	io.mu.Lock()
	defer io.mu.Unlock()
	if name != actorrt.DefaultAckReminderName {
		io.reminders = append(io.reminders, reminderCall{typ, id, name, ttl})
	}
	return nil
}

func (*reflexIO) Cancel(context.Context, string, string, string) error { return nil }

func (io *reflexIO) dispatchWake(t *testing.T) protocol.WakeEnvelope {
	t.Helper()
	io.mu.Lock()
	defer io.mu.Unlock()
	if len(io.wakes) != 1 {
		t.Fatalf("want exactly one dispatch wake; got %+v", io.wakes)
	}
	w := io.wakes[0]
	if w.TargetActorType != "reflex" || w.TargetActorID != reflexID || w.TargetMethod != "RunStep" || w.Reason != "dispatch" {
		t.Fatalf("bad dispatch wake: %+v", w)
	}
	return w
}

func (io *reflexIO) assertBusinessEffects(t *testing.T, wakes, retries int) {
	t.Helper()
	io.mu.Lock()
	defer io.mu.Unlock()
	if len(io.wakes) != wakes || len(io.reminders) != retries {
		t.Fatalf("business wakes=%+v reminders=%+v, want %d wakes and %d retry reminders", io.wakes, io.reminders, wakes, retries)
	}
	want := reminderCall{"reflex", reflexID, actors.ReflexRetryReminder, actors.DefaultReflexRetryTTL}
	for _, got := range io.reminders {
		if got != want {
			t.Fatalf("reminder = %+v; want %+v", got, want)
		}
	}
}

func (io *reflexIO) assertPublicationCount(t *testing.T, want int) {
	t.Helper()
	io.mu.Lock()
	defer io.mu.Unlock()
	if io.publications != want {
		t.Fatalf("outbox publications = %d, want %d", io.publications, want)
	}
}
