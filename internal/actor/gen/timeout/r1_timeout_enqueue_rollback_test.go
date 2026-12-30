package timeout_test

import (
	"github.com/lonegunmanb/nerv/internal/actor/timeout/domain"
	"testing"
)

func TestQCTimeoutEnqueueRollback(t *testing.T) {
	sm, actor := memTimeout(&timeoutPublisher{}, &timeoutReminders{})
	start := timeoutStart()
	firstArm(t, sm, actor, armAt(start, 0))
	req := tickAt(1, start.Add(initialDelay), "first-expiry")
	req.DownstreamID = ""
	if _, err := actor.OnTick(t.Context(), req); err == nil {
		t.Fatal("expected missing downstream error")
	}
	req.DownstreamID = reflexID
	effect, err := actor.OnTick(t.Context(), req)
	if err != nil || effect.Kind != domain.EffectExpire {
		t.Fatalf("corrected retry: %+v, %v; want EXPIRE", effect, err)
	}
}
