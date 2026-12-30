package timeout_test

import (
	"context"
	"errors"
	"github.com/lonegunmanb/nerv/internal/protocol"
	"testing"
)

type qcTransientTimeoutPublisher struct {
	timeoutPublisher
	fault error
}

func (p *qcTransientTimeoutPublisher) PublishOutbox(ctx context.Context, env protocol.OutboxEnvelope) error {
	if err := p.fault; err != nil {
		p.fault = nil
		return err
	}
	return p.timeoutPublisher.PublishOutbox(ctx, env)
}
func TestQCTimeoutWakeSurvivesPublishFailure(t *testing.T) {
	pub := &qcTransientTimeoutPublisher{fault: errors.New("transient outbox transport failure")}
	sm, actor := memTimeout(pub, &timeoutReminders{})
	start := timeoutStart()
	firstArm(t, sm, actor, armAt(start, repeatEvery))
	_, _ = actor.OnTick(t.Context(), tickAt(1, start.Add(initialDelay), "first-expiry"))
	env, _ := readTimeout(t, sm)
	if len(env.Outbox) != 1 {
		t.Fatalf("expected committed expiry; got %+v", env)
	}
	mustTimeout(t, actor.DispatchReminder(t.Context(), "nerv_outbox_ack_retry"))
	ackTimeoutHead(t, actor, 1)
	if len(pub.wakes) != 1 {
		t.Fatalf("outbox recovered but repeat wake count=%d, want 1", len(pub.wakes))
	}
}
