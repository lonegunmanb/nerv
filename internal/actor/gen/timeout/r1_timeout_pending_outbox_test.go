package timeout_test

import "testing"

func TestQCTimeoutDueWithPendingOutbox(t *testing.T) {
	sm, actor := memTimeout(&timeoutPublisher{}, &timeoutReminders{})
	start := timeoutStart()
	firstArm(t, sm, actor, armAt(start, repeatEvery))
	firstDue := start.Add(initialDelay)
	mustInvoke(t, actor, "OnTick", tickAt(1, firstDue, "first-expiry"))
	mustInvoke(t, actor, "RearmRepeat", nil)
	mustInvoke(t, actor, "OnTick", tickAt(1, firstDue.Add(repeatEvery), "second-expiry"))
	env, state := readTimeout(t, sm)
	if len(env.Outbox) != 2 || state.FireCount != 2 {
		t.Fatalf("outbox=%d, fires=%d; want 2,2", len(env.Outbox), state.FireCount)
	}
}
