package local

import (
	"context"
	"errors"
	"time"

	"github.com/lonegunmanb/nerv/internal/store"
)

var _ store.Store = (*SQLiteStore)(nil)

var errPendingStoreImplementation = errors.New("store: pending implementation")

func (*SQLiteStore) Driver() string { return "sqlite" }

func (*SQLiteStore) ListActors(context.Context, string) ([]string, error) {
	return nil, errPendingStoreImplementation
}

func (*SQLiteStore) UpsertUnit(context.Context, store.UnitRecord) error {
	return errPendingStoreImplementation
}

func (*SQLiteStore) GetUnit(context.Context, string) (store.UnitRecord, bool, error) {
	return store.UnitRecord{}, false, errPendingStoreImplementation
}

func (*SQLiteStore) ListUnits(context.Context) ([]store.UnitRecord, error) {
	return nil, errPendingStoreImplementation
}

func (*SQLiteStore) ArchiveUnit(context.Context, string, string, time.Time) error {
	return errPendingStoreImplementation
}

func (*SQLiteStore) UpsertReminder(context.Context, store.ReminderRecord) error {
	return errPendingStoreImplementation
}

func (*SQLiteStore) DeleteReminder(context.Context, string, string, string) error {
	return errPendingStoreImplementation
}

func (*SQLiteStore) ListDueReminders(context.Context, time.Time) ([]store.ReminderRecord, error) {
	return nil, errPendingStoreImplementation
}
