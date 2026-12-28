package local

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/lonegunmanb/nerv/internal/actorrt"
	_ "modernc.org/sqlite" // Register the pure Go SQLite driver.
)

const (
	actorStateSchema = `CREATE TABLE IF NOT EXISTS actor_state (
    actor_type TEXT NOT NULL,
    actor_id   TEXT NOT NULL,
    state_key  TEXT NOT NULL,
    value_json BLOB NOT NULL,
    updated_at INTEGER NOT NULL,
    PRIMARY KEY (actor_type, actor_id, state_key)
);`
	collectorCursorSchema = `CREATE TABLE IF NOT EXISTS collector_cursors (
    collector_id TEXT PRIMARY KEY,
    cursor_value TEXT NOT NULL,
    updated_at   INTEGER NOT NULL
);`
)

var sqlitePragmas = []string{
	"PRAGMA journal_mode=WAL;",
	"PRAGMA busy_timeout=5000;",
	"PRAGMA synchronous=NORMAL;",
	"PRAGMA foreign_keys=ON;",
}

type SQLiteStore struct {
	db *sql.DB
}

func OpenSQLiteStore(ctx context.Context, dbPath string) (*SQLiteStore, error) {
	if strings.TrimSpace(dbPath) == "" {
		return nil, errors.New("local: SQLite database path must not be blank")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if dbPath != ":memory:" && !strings.HasPrefix(dbPath, "file:") {
		if err := os.MkdirAll(filepath.Dir(dbPath), 0o750); err != nil {
			return nil, fmt.Errorf("local: create SQLite directory: %w", err)
		}
	}
	db, err := sql.Open("sqlite", dbPath)
	if err != nil {
		return nil, fmt.Errorf("local: open SQLite database: %w", err)
	}
	db.SetMaxOpenConns(1)
	if err := initializeSQLite(ctx, db); err != nil {
		_ = db.Close()
		return nil, err
	}
	return &SQLiteStore{db: db}, nil
}

func initializeSQLite(ctx context.Context, db *sql.DB) error {
	for _, pragma := range sqlitePragmas {
		if _, err := db.ExecContext(ctx, pragma); err != nil {
			return fmt.Errorf("local: execute %s: %w", pragma, err)
		}
	}
	for _, schema := range []string{actorStateSchema, collectorCursorSchema} {
		if _, err := db.ExecContext(ctx, schema); err != nil {
			return fmt.Errorf("local: initialize SQLite schema: %w", err)
		}
	}
	return nil
}

func (s *SQLiteStore) LoadCursor(ctx context.Context, collectorID string) (string, bool, error) {
	if err := ctx.Err(); err != nil {
		return "", false, err
	}
	if strings.TrimSpace(collectorID) == "" {
		return "", false, errors.New("local: collector ID must not be blank")
	}
	var cursor string
	err := s.db.QueryRowContext(ctx,
		`SELECT cursor_value FROM collector_cursors WHERE collector_id = ?`, collectorID,
	).Scan(&cursor)
	if errors.Is(err, sql.ErrNoRows) {
		return "", false, nil
	}
	if err != nil {
		return "", false, fmt.Errorf("local: load cursor for %q: %w", collectorID, err)
	}
	return cursor, true, nil
}

func (s *SQLiteStore) SaveCursor(ctx context.Context, collectorID, cursor string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if strings.TrimSpace(collectorID) == "" {
		return errors.New("local: collector ID must not be blank")
	}
	updatedAt := time.Now().UTC().UnixMilli()
	_, err := s.db.ExecContext(ctx, `
INSERT INTO collector_cursors (collector_id, cursor_value, updated_at)
VALUES (?, ?, ?)
ON CONFLICT(collector_id) DO UPDATE SET
    cursor_value = excluded.cursor_value,
    updated_at = excluded.updated_at`,
		collectorID, cursor, updatedAt)
	if err != nil {
		return fmt.Errorf("local: save cursor for %q: %w", collectorID, err)
	}
	return nil
}

func (s *SQLiteStore) StateManager(actorType, actorID string) (actorrt.StateManager, error) {
	if strings.TrimSpace(actorType) == "" {
		return nil, errors.New("local: actor type must not be blank")
	}
	if strings.TrimSpace(actorID) == "" {
		return nil, errors.New("local: actor ID must not be blank")
	}
	return &SQLiteStateManager{
		db:        s.db,
		actorType: actorType,
		actorID:   actorID,
		saveGate:  newSaveGate(),
	}, nil
}

func (s *SQLiteStore) Close() error {
	if s == nil || s.db == nil {
		return nil
	}
	return s.db.Close()
}
