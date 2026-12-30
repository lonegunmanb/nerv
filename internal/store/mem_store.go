package store

import (
	"context"
	"time"

	"github.com/lonegunmanb/nerv/internal/actorrt"
)

// MemStore is the in-memory backend.
type MemStore struct{}

var _ Store = (*MemStore)(nil)

func NewMemStore() *MemStore { return &MemStore{} }

func (*MemStore) Driver() string { return "memory" }
func (*MemStore) Close() error   { return nil }

func (*MemStore) StateManager(string, string) (actorrt.StateManager, error) {
	return nil, errPendingImplementation
}

func (*MemStore) ListActors(context.Context, string) ([]string, error) {
	return nil, errPendingImplementation
}

func (*MemStore) LoadCursor(context.Context, string) (string, bool, error) {
	return "", false, errPendingImplementation
}

func (*MemStore) SaveCursor(context.Context, string, string) error { return errPendingImplementation }

func (*MemStore) UpsertUnit(context.Context, UnitRecord) error { return errPendingImplementation }

func (*MemStore) GetUnit(context.Context, string) (UnitRecord, bool, error) {
	return UnitRecord{}, false, errPendingImplementation
}

func (*MemStore) ListUnits(context.Context) ([]UnitRecord, error) {
	return nil, errPendingImplementation
}

func (*MemStore) ArchiveUnit(context.Context, string, string, time.Time) error {
	return errPendingImplementation
}

func (*MemStore) UpsertReminder(context.Context, ReminderRecord) error {
	return errPendingImplementation
}

func (*MemStore) DeleteReminder(context.Context, string, string, string) error {
	return errPendingImplementation
}

func (*MemStore) ListDueReminders(context.Context, time.Time) ([]ReminderRecord, error) {
	return nil, errPendingImplementation
}
