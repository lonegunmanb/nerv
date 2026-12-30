package engine

import (
	"context"
	"time"

	"github.com/lonegunmanb/nerv/internal/actorrt"
	"github.com/lonegunmanb/nerv/internal/store"
)

// PersistentReminderScheduler is the Slice 027 test-author stub.
type PersistentReminderScheduler struct{}

var _ actorrt.ReminderScheduler = (*PersistentReminderScheduler)(nil)

func NewPersistentReminderScheduler(store.ReminderStore, store.StateStore, func() time.Time) (*PersistentReminderScheduler, error) {
	return &PersistentReminderScheduler{}, nil
}

func (*PersistentReminderScheduler) Schedule(context.Context, string, string, string, time.Duration) error {
	return errPendingImplementation
}

func (*PersistentReminderScheduler) Cancel(context.Context, string, string, string) error {
	return errPendingImplementation
}

func (*PersistentReminderScheduler) PollDue(context.Context, func(context.Context, store.ReminderRecord) error) (int, error) {
	return 0, errPendingImplementation
}
