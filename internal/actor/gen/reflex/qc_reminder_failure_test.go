package reflex_test

import (
	"context"
	"testing"
	"time"

	"github.com/lonegunmanb/nerv/contracts/actors"
	"github.com/lonegunmanb/nerv/internal/actor/gen/reflex"
	"github.com/lonegunmanb/nerv/internal/actorrt"
	"github.com/lonegunmanb/nerv/internal/spi"
)

func TestQCRetryReminderFailureRecovery(t *testing.T) {
	sm := &actorrt.MemStateManager{}
	io := &reflexIO{}
	reminders := &actorrt.MemReminderScheduler{}
	runner := &runnerSpy{
		execute:   []runnerResult{{status: spi.ActionStatusPending}},
		reconcile: []runnerResult{{status: spi.ActionStatusSucceeded, ref: "remote/ok"}},
	}
	fx := &reflex.ReflexEffectsAdapter{State: sm, Runner: runner}
	actor := reflex.NewReflexActor(reflexID, reflex.ReflexActorConfig{
		State: sm, Publisher: io, Reminders: reminders,
		Domain:  reflex.ReflexDomainAdapter{State: sm, LogicalNow: func() time.Time { return time.Unix(1, 0) }},
		Effects: fx.ActorEffects(),
	})
	afterDispatch(t, actor, dispatchRequest(spi.IdempotencyReconcilable))
	reminders.FailNextSchedule(context.DeadlineExceeded)
	_, err := actor.Invoke(t.Context(), io.dispatchWake(t).TargetMethod, nil)
	mustReflex(t, err)
	env, state := assertPhase(t, sm, actors.ReflexReconciling, false)
	if env.Control.RetryPending {
		t.Fatal("RetryPending was not cleared after recovered registration")
	}
	if state.State.OperationID == "" {
		t.Fatal("reconciliation lost operation id")
	}
	if reminders.ScheduledCount != 1 {
		t.Fatalf("recovered reflex_retry registrations = %d; want 1", reminders.ScheduledCount)
	}
	runner.assertCalls(t, 1, 0)
	io.assertBusinessEffects(t, 1, 0)
	io.assertPublicationCount(t, 0)

	// Deliver through the recovered reminder registration, not a manual RunStep.
	mustReflex(t, actor.DispatchReminder(t.Context(), actors.ReflexRetryReminder))
	env, state = assertPhase(t, sm, actors.ReflexSucceeded, false)
	if state.State.RemoteRef != "remote/ok" {
		t.Fatalf("confirmed RemoteRef = %q; want remote/ok", state.State.RemoteRef)
	}
	assertSuccessHead(t, env)
	runner.assertCalls(t, 1, 1)
	io.assertPublicationCount(t, 1)
}
