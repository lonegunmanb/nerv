package timeout_test

import (
	"errors"
	"github.com/lonegunmanb/nerv/internal/actorrt"
	"testing"
)

func TestQCTimeoutRetryRearm(t *testing.T) {
	reminders := &actorrt.MemReminderScheduler{}
	sm, actor := memTimeout(&timeoutPublisher{}, reminders)
	start := timeoutStart()
	firstArm(t, sm, actor, armAt(start, repeatEvery))
	mustInvoke(t, actor, "OnTick", tickAt(1, start.Add(initialDelay), "first-expiry"))
	ackTimeoutHead(t, actor, 1)
	fault := errors.New("temporary scheduler failure")
	reminders.FailNextSchedule(fault)
	if err := actor.RearmRepeat(t.Context()); !errors.Is(err, fault) {
		t.Fatalf("first rearm: %v", err)
	}
	if err := actor.RearmRepeat(t.Context()); err != nil {
		t.Fatalf("retry rearm: %v", err)
	}
	if reminders.ScheduledCount != 3 {
		t.Fatalf("expected arm, ack retry, and successful repeat reminder; got %d schedules", reminders.ScheduledCount)
	}
}
