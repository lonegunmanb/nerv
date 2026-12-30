package timeout_test

import (
	"context"
	"github.com/lonegunmanb/nerv/internal/actor/gen/timeout"
	"testing"
	"testing/synctest"
	"time"
)

func TestQCTimeoutDisarmThenRearmDoesNotLoseReminder(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := &qcOneDelayedCancel{started: make(chan struct{}), release: make(chan struct{})}
		sm, actor := memTimeout(&timeoutPublisher{}, r)
		start := timeoutStart()
		firstArm(t, sm, actor, armAt(start, 0))
		disarmed, armed := make(chan error, 1), make(chan error, 1)
		go func() {
			_, err := actor.Disarm(t.Context(), timeout.TimeoutDisarmReq{LogicalNow: start.Add(time.Minute)})
			disarmed <- err
		}()
		<-r.started
		go func() { _, err := actor.Arm(t.Context(), armAt(start.Add(2*time.Minute), 0)); armed <- err }()
		synctest.Wait()
		close(r.release)
		mustTimeout(t, <-disarmed)
		mustTimeout(t, <-armed)
		assertArmed(t, sm, 3, start.Add(2*time.Minute))
		if r.last != "schedule" {
			t.Fatalf("last applied scheduler operation=%q, want schedule for generation 3", r.last)
		}
	})
}

type qcOneDelayedCancel struct {
	started, release chan struct{}
	last             string
}

func (r *qcOneDelayedCancel) Schedule(_ context.Context, _, _, _ string, _ time.Duration) error {
	r.last = "schedule"
	return nil
}
func (r *qcOneDelayedCancel) Cancel(ctx context.Context, _, _, _ string) error {
	close(r.started)
	select {
	case <-r.release:
	case <-ctx.Done():
		return ctx.Err()
	}
	r.last = "cancel"
	return nil
}
