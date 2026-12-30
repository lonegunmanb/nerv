package reflex_test

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/lonegunmanb/nerv/contracts/actors"
	"github.com/lonegunmanb/nerv/internal/actor/gen/reflex"
	"github.com/lonegunmanb/nerv/internal/actorrt"
	"github.com/lonegunmanb/nerv/internal/protocol"
	"github.com/lonegunmanb/nerv/internal/relay"
	"github.com/lonegunmanb/nerv/internal/spi"
)

type qcWakePublisher struct {
	reflexIO
	mu        sync.Mutex
	attempts  []protocol.WakeEnvelope
	failed    bool
	coalescer *relay.WakeCoalescer
}

func (p *qcWakePublisher) PublishWake(ctx context.Context, wake protocol.WakeEnvelope) error {
	p.mu.Lock()
	p.attempts = append(p.attempts, wake)
	shouldFail := !p.failed
	if shouldFail {
		p.failed = true
	}
	p.mu.Unlock()
	if shouldFail {
		return context.DeadlineExceeded
	}
	return p.coalescer.Trigger(ctx, wake)
}

func TestQCDispatchRecoversFromFailedWake(t *testing.T) {
	sm := &actorrt.MemStateManager{}
	runDone := make(chan error, 1)
	var actor *reflex.ReflexActor
	invoker := invokeFunc(func(ctx context.Context, typ, id, method string, raw []byte) ([]byte, error) {
		switch {
		case typ == "reflex" && id == reflexID && method == "EvaluateAndDispatch":
			return actor.Invoke(ctx, method, raw)
		case typ == "reflex" && id == reflexID && method == "RunStep":
			_, err := actor.Invoke(ctx, method, raw)
			select {
			case runDone <- err:
			default:
			}
			return nil, err
		case typ == "gate" && id == "upstream" && method == relay.AckOutboxMethod:
			return []byte("true"), nil
		default:
			return nil, fmt.Errorf("unexpected relay route %s/%s.%s", typ, id, method)
		}
	})
	coalescer := relay.NewWakeCoalescer(invoker, relay.BusOptions{DisableWakeWait: true})
	defer coalescer.Close()
	pub := &qcWakePublisher{coalescer: coalescer}
	runner := &runnerSpy{execute: []runnerResult{{status: spi.ActionStatusSucceeded}}}
	actor = reflex.NewReflexActor(reflexID, reflex.ReflexActorConfig{
		State: sm, Publisher: pub, Reminders: pub,
		Domain:  reflex.ReflexDomainAdapter{State: sm, LogicalNow: func() time.Time { return time.Unix(1, 0) }},
		Effects: (&reflex.ReflexEffectsAdapter{State: sm, Runner: runner}).ActorEffects(),
	})
	bus := relay.NewRelayBus(invoker, relay.BusOptions{})
	req := dispatchRequest(spi.IdempotencyIdempotent)
	item := protocol.OutboxEnvelope{
		Seq: 1, Boundary: protocol.BoundaryGateToReflex, SourceActorType: "gate", SourceActorID: "upstream",
		TargetActorType: "reflex", TargetActorID: reflexID, TargetMethod: "EvaluateAndDispatch",
		OperationID: req.ActionSpec.Causal.OperationID, AuthzEpoch: epoch, Payload: jsonBytes(t, req),
	}

	verdict, err := bus.HandleOutbox(t.Context(), item)
	mustReflex(t, err)
	if verdict != protocol.AckRetryable {
		t.Fatalf("first delivery verdict = %v; want AckRetryable", verdict)
	}
	env, _ := assertPhase(t, sm, actors.ReflexDispatched, false)
	if !env.Control.WakePending {
		t.Fatal("failed initial wake did not retain WakePending intent")
	}
	runner.assertCalls(t, 0, 0)

	verdict, err = bus.HandleOutbox(t.Context(), item)
	mustReflex(t, err)
	if verdict != protocol.AckOK {
		t.Fatalf("redelivery verdict = %v; want AckOK", verdict)
	}
	select {
	case runErr := <-runDone:
		mustReflex(t, runErr)
	case <-time.After(2 * time.Second):
		t.Fatal("recovered wake did not deliver RunStep")
	}

	env, _ = assertPhase(t, sm, actors.ReflexSucceeded, false)
	if env.Control.WakePending {
		t.Fatal("WakePending was not cleared after the recovered wake succeeded")
	}
	runner.assertCalls(t, 1, 0)
	runner.assertExecuteRequests(t, req.ActionSpec)
	pub.assertPublicationCount(t, 1)
	pub.mu.Lock()
	attempts := append([]protocol.WakeEnvelope(nil), pub.attempts...)
	pub.mu.Unlock()
	if len(attempts) != 2 || attempts[1].TargetMethod != "RunStep" || attempts[1].AuthzEpoch == 0 {
		t.Fatalf("wake attempts = %+v; want one rejected and one recovered RunStep wake", attempts)
	}

	verdict, err = bus.HandleOutbox(t.Context(), item)
	mustReflex(t, err)
	if verdict != protocol.AckOK {
		t.Fatalf("duplicate delivery verdict = %v; want AckOK", verdict)
	}
	runner.assertCalls(t, 1, 0)
	pub.assertPublicationCount(t, 1)
	pub.mu.Lock()
	attemptsAfterDuplicate := len(pub.attempts)
	pub.mu.Unlock()
	if attemptsAfterDuplicate != 2 {
		t.Fatalf("duplicate dispatch published another wake: attempts=%d; want 2", attemptsAfterDuplicate)
	}
}
