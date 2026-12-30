package reflex_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/lonegunmanb/nerv/contracts/actors"
	"github.com/lonegunmanb/nerv/internal/actor/gen/reflex"
	"github.com/lonegunmanb/nerv/internal/actorrt"
	"github.com/lonegunmanb/nerv/internal/protocol"
	"github.com/lonegunmanb/nerv/internal/relay"
	"github.com/lonegunmanb/nerv/internal/spi"
)

type earlyRetryWakePublisher struct {
	reflexIO
	wake      *relay.WakeCoalescer
	completed <-chan error
	wakeErr   error
}

func (p *earlyRetryWakePublisher) PublishWake(ctx context.Context, env protocol.WakeEnvelope) error {
	if env.Reason != "retry" {
		return p.reflexIO.PublishWake(ctx, env)
	}
	if err := p.wake.Trigger(ctx, env); err != nil {
		return err
	}
	select {
	case p.wakeErr = <-p.completed:
		return nil
	case <-time.After(2 * time.Second):
		p.wakeErr = errors.New("retry wake did not complete")
		return p.wakeErr
	}
}

type briefRetryOutageScheduler struct {
	actorrt.MemReminderScheduler
	failures           int
	retryAttempts      int
	retryRegistrations int
}

func (s *briefRetryOutageScheduler) Schedule(ctx context.Context, typ, id, name string, ttl time.Duration) error {
	if name == actors.ReflexRetryReminder {
		s.retryAttempts++
	}
	if name == actors.ReflexRetryReminder && s.failures > 0 {
		s.failures--
		return context.DeadlineExceeded
	}
	err := s.MemReminderScheduler.Schedule(ctx, typ, id, name, ttl)
	if err == nil && name == actors.ReflexRetryReminder {
		s.retryRegistrations++
	}
	return err
}

func TestQCRetryFallbackWakeSurvivesSingleFlight(t *testing.T) {
	ctx := t.Context()
	sm := &actorrt.MemStateManager{}
	done := make(chan error, 1)
	var actor *reflex.ReflexActor
	coalescer := relay.NewWakeCoalescer(invokeFunc(func(ctx context.Context, _, _, method string, raw []byte) ([]byte, error) {
		res, err := actor.Invoke(ctx, method, raw)
		done <- err
		return res, err
	}), relay.BusOptions{DisableWakeWait: true})
	defer coalescer.Close()
	pub := &earlyRetryWakePublisher{wake: coalescer, completed: done}
	scheduler := &briefRetryOutageScheduler{}
	runner := &runnerSpy{
		execute:   []runnerResult{{status: spi.ActionStatusPending}},
		reconcile: []runnerResult{{status: spi.ActionStatusPending}, {status: spi.ActionStatusSucceeded, ref: "remote/ok"}},
	}
	actor = reflex.NewReflexActor(reflexID, reflex.ReflexActorConfig{
		State: sm, Publisher: pub, Reminders: scheduler,
		Domain:  reflex.ReflexDomainAdapter{State: sm, LogicalNow: func() time.Time { return time.Unix(1, 0) }},
		Effects: (&reflex.ReflexEffectsAdapter{State: sm, Runner: runner}).ActorEffects(),
	})

	afterDispatch(t, actor, dispatchRequest(spi.IdempotencyReconcilable))
	_, err := actor.Invoke(ctx, pub.dispatchWake(t).TargetMethod, nil)
	mustReflex(t, err)
	if scheduler.retryRegistrations != 1 {
		t.Fatalf("initial retry registrations = %d; want 1", scheduler.retryRegistrations)
	}
	mustReflex(t, scheduler.Cancel(ctx, "reflex", reflexID, actors.ReflexRetryReminder))
	scheduler.failures = 2

	_ = actor.DispatchReminder(ctx, actors.ReflexRetryReminder)
	if scheduler.retryAttempts != 3 || scheduler.retryRegistrations != 1 {
		t.Fatalf("retry attempts=%d registrations=%d; want 3 attempts and 1 registration", scheduler.retryAttempts, scheduler.retryRegistrations)
	}
	if pub.wakeErr != nil {
		t.Fatalf("retry fallback wake failed: %v", pub.wakeErr)
	}
	env, state := assertPhase(t, sm, actors.ReflexSucceeded, false)
	if env.Control.RetryPending {
		t.Fatal("RetryPending was not cleared after fallback-driven reconciliation")
	}
	if state.State.RemoteRef != "remote/ok" {
		t.Fatalf("confirmed RemoteRef = %q; want remote/ok", state.State.RemoteRef)
	}
	assertSuccessHead(t, env)
	runner.assertCalls(t, 1, 2)
	pub.assertPublicationCount(t, 1)
}
