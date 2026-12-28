package actorrt

import (
	"context"
	"time"
)

type MemStateManager struct{}

func (m *MemStateManager) Get(ctx context.Context, key string, out any) error {
	return errPendingImplementation
}
func (m *MemStateManager) Set(ctx context.Context, key string, val any) error {
	return errPendingImplementation
}
func (m *MemStateManager) Contains(ctx context.Context, key string) (bool, error) {
	return false, errPendingImplementation
}
func (m *MemStateManager) Save(ctx context.Context) error  { return errPendingImplementation }
func (m *MemStateManager) Flush(ctx context.Context) error { return errPendingImplementation }
func (m *MemStateManager) Remove(ctx context.Context, key string) error {
	return errPendingImplementation
}
func (m *MemStateManager) FailNextSave(err error) {}
func (m *MemStateManager) FailNextGet(err error)  {}
func (m *MemStateManager) FlushCount() int        { return 0 }
func (m *MemStateManager) SaveCount() int         { return 0 }

type MemReminderScheduler struct {
	ScheduledCount int
	CanceledCount  int
}

func (m *MemReminderScheduler) Schedule(ctx context.Context, actorType, actorID, name string, ttl time.Duration) error {
	return errPendingImplementation
}
func (m *MemReminderScheduler) Cancel(ctx context.Context, actorType, actorID, name string) error {
	return errPendingImplementation
}
func (m *MemReminderScheduler) FailNextSchedule(err error) {}
func (m *MemReminderScheduler) FailNextCancel(err error)   {}

type MemHarness[TActor any] struct {
	factory func(actorID string, sm *MemStateManager) TActor
}

func NewMemHarness[TActor any](factory func(actorID string, sm *MemStateManager) TActor) *MemHarness[TActor] {
	return &MemHarness[TActor]{factory: factory}
}

func (h *MemHarness[TActor]) GetOrCreate(actorID string) TActor {
	return h.factory(actorID, h.State(actorID))
}

func (h *MemHarness[TActor]) State(actorID string) *MemStateManager { return &MemStateManager{} }
func (h *MemHarness[TActor]) DropCache(actorID string)              {}
