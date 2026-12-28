package local

import (
	"context"
	"errors"

	"github.com/lonegunmanb/nerv/internal/actorrt"
	_ "modernc.org/sqlite" // Register the pure Go SQLite driver.
)

var errPendingImplementation = errors.New("local: pending SQLite/CAS implementation")

type SQLiteStore struct{}

func OpenSQLiteStore(context.Context, string) (*SQLiteStore, error) {
	return &SQLiteStore{}, nil
}

func (*SQLiteStore) LoadCursor(context.Context, string) (string, bool, error) {
	return "", false, errPendingImplementation
}

func (*SQLiteStore) SaveCursor(context.Context, string, string) error {
	return errPendingImplementation
}

func (*SQLiteStore) StateManager(string, string) (actorrt.StateManager, error) {
	return &SQLiteStateManager{}, nil
}

func (*SQLiteStore) Close() error { return nil }
