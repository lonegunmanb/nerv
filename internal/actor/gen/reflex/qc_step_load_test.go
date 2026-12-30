package reflex_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/lonegunmanb/nerv/contracts/actors"
	"github.com/lonegunmanb/nerv/internal/actor/gen/reflex"
	"github.com/lonegunmanb/nerv/internal/actorrt"
	"github.com/lonegunmanb/nerv/internal/spi"
)

type qcFailedEffectsRead struct {
	actorrt.StateManager
	fail bool
}

func (s *qcFailedEffectsRead) Get(ctx context.Context, key string, v any) error {
	if s.fail && key == reflex.KeyReflexDomainState {
		s.fail = false
		return errors.New("temporary state read failure")
	}
	return s.StateManager.Get(ctx, key, v)
}

func TestQCEffectsReadFailureConverges(t *testing.T) {
	for _, tc := range []struct {
		name                       string
		mode                       spi.IdempotencyClass
		runner                     *runnerSpy
		recoveredPhase             actors.ReflexPhase
		wantExecute, wantReconcile int
	}{
		{
			name: "reconcilable",
			mode: spi.IdempotencyReconcilable,
			runner: &runnerSpy{
				reconcile: []runnerResult{{status: spi.ActionStatusSucceeded, ref: "remote/ok"}},
			},
			recoveredPhase: actors.ReflexReconciling,
			wantReconcile:  1,
		},
		{
			name: "idempotent",
			mode: spi.IdempotencyIdempotent,
			runner: &runnerSpy{
				execute: []runnerResult{{status: spi.ActionStatusSucceeded, ref: "remote/ok"}},
			},
			recoveredPhase: actors.ReflexDispatched,
			wantExecute:    1,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sm := &actorrt.MemStateManager{}
			state := &qcFailedEffectsRead{StateManager: sm}
			io := &reflexIO{}
			fx := &reflex.ReflexEffectsAdapter{State: state, Runner: tc.runner}
			actor := reflex.NewReflexActor(reflexID, reflex.ReflexActorConfig{
				State: state, Publisher: io, Reminders: io,
				Domain:  reflex.ReflexDomainAdapter{State: state, LogicalNow: func() time.Time { return time.Unix(1, 0) }},
				Effects: fx.ActorEffects(),
			})
			afterDispatch(t, actor, dispatchRequest(tc.mode))
			state.fail = true
			_, err := actor.Invoke(t.Context(), io.dispatchWake(t).TargetMethod, nil)
			mustReflex(t, err)
			tc.runner.assertCalls(t, 0, 0)
			if len(io.reminders) != 1 {
				t.Fatalf("failed effects read did not schedule recovery: reminders=%+v", io.reminders)
			}
			_, recovered := assertPhase(t, sm, tc.recoveredPhase, false)
			if recovered.State.OperationID == "" || recovered.ActionSpec.Causal.OperationID == "" {
				t.Fatalf("state read failure lost persisted operation correlation: %+v", recovered)
			}
			mustReflex(t, actor.DispatchReminder(t.Context(), actors.ReflexRetryReminder))
			env, final := assertPhase(t, sm, actors.ReflexSucceeded, false)
			tc.runner.assertCalls(t, tc.wantExecute, tc.wantReconcile)
			if final.State.RemoteRef != "remote/ok" || len(env.Outbox) != 1 {
				t.Fatalf("recovered step did not commit success: %+v %+v", env, final)
			}
			io.assertPublicationCount(t, 1)
		})
	}
}
