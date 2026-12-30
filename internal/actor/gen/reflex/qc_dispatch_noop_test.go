package reflex_test

import (
	"context"
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"github.com/lonegunmanb/nerv/internal/actor/gen/reflex"
	"github.com/lonegunmanb/nerv/internal/actor/reflex/domain"
	"github.com/lonegunmanb/nerv/internal/actorrt"
	"github.com/lonegunmanb/nerv/internal/protocol"
	"github.com/lonegunmanb/nerv/internal/relay"
	"github.com/lonegunmanb/nerv/internal/spi"
)

func TestQCRedeliveryKeepsAdmittedRequest(t *testing.T) {
	io := &reflexIO{}
	runner := &runnerSpy{execute: []runnerResult{{status: spi.ActionStatusSucceeded}}}
	sm := &actorrt.MemStateManager{}
	actor := newReflex(sm, io, runner)

	req := dispatchRequest(spi.IdempotencyIdempotent)
	req.ActionSpec.Timeout = 3 * time.Second
	mustReflex(t, req.ActionSpec.Validate())

	var decisions []domain.ReflexDecision
	invoker := invokeFunc(func(ctx context.Context, typ, id, method string, raw []byte) ([]byte, error) {
		switch {
		case typ == "reflex" && id == reflexID && method == "EvaluateAndDispatch":
			resp, err := actor.Invoke(ctx, method, raw)
			if err != nil {
				return nil, err
			}
			var decision domain.ReflexDecision
			if err := json.Unmarshal(resp, &decision); err != nil {
				return nil, err
			}
			decisions = append(decisions, decision)
			return resp, nil
		case typ == "gate" && id == "upstream" && method == relay.AckOutboxMethod:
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
	if verdict != protocol.AckOK || len(decisions) != 1 || decisions[0].Kind != domain.DecisionExecute {
		t.Fatalf("initial dispatch = %v / %+v; want AckOK/EXECUTE", verdict, decisions)
	}
	var stored reflex.PersistedReflexDomain
	mustReflex(t, sm.Get(t.Context(), reflex.KeyReflexDomainState, &stored))
	if stored.ActionSpec.Timeout != 3*time.Second {
		t.Fatalf("admitted ActionSpec timeout = %s; want 3s", stored.ActionSpec.Timeout)
	}
	saves := sm.SaveCount()

	replay := req
	replay.ActionSpec.Timeout = 4 * time.Second
	mustReflex(t, replay.ActionSpec.Validate())
	item.Payload = jsonBytes(t, replay)
	verdict, err = bus.HandleOutbox(t.Context(), item)
	mustReflex(t, err)
	if verdict != protocol.AckOK || len(decisions) != 2 || decisions[1].Kind != domain.DecisionNoOp {
		t.Fatalf("redelivery = %v / %+v; want AckOK/NOOP", verdict, decisions)
	}
	if sm.SaveCount() != saves {
		t.Fatalf("NOOP persisted state: saves=%d; want %d", sm.SaveCount(), saves)
	}
	var staged reflex.PersistedReflexDomain
	mustReflex(t, sm.Get(t.Context(), reflex.KeyReflexDomainState, &staged))
	if staged.ActionSpec.Timeout != 3*time.Second {
		t.Fatalf("staged ActionSpec timeout = %s; want admitted 3s", staged.ActionSpec.Timeout)
	}
	mustReflex(t, sm.Flush(t.Context()))
	var committed reflex.PersistedReflexDomain
	mustReflex(t, sm.Get(t.Context(), reflex.KeyReflexDomainState, &committed))
	if committed.ActionSpec.Timeout != 3*time.Second {
		t.Fatalf("committed ActionSpec timeout = %s; want admitted 3s", committed.ActionSpec.Timeout)
	}

	_, err = actor.Invoke(t.Context(), io.dispatchWake(t).TargetMethod, nil)
	mustReflex(t, err)
	runner.assertCalls(t, 1, 0)
	runner.assertExecuteRequests(t, req.ActionSpec)
	io.assertBusinessEffects(t, 1, 0)
}
