// Package postgres implements the database-independent store contract on
// PostgreSQL using the pure-Go pgx/v5 database/sql driver.
package postgres

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	_ "github.com/jackc/pgx/v5/stdlib"
	"github.com/lonegunmanb/nerv/internal/actorrt"
	"github.com/lonegunmanb/nerv/internal/store"
	"github.com/lonegunmanb/nerv/internal/store/migrate"
)

const (
	defaultMaxOpenConns = 16
	defaultMaxIdleConns = 4
	defaultConnMaxLife  = 30 * time.Minute

	unitSelectColumns = `unit_id, plan_revision, source_path, status, retire_reason, authz_epoch, created_at, updated_at, archived_at, dir_path, visibility`
)

// OpenOptions configures a PostgreSQL store connection.
type OpenOptions struct {
	AutoMigrate     bool
	MaxOpenConns    int
	MaxIdleConns    int
	ConnMaxLifetime time.Duration
}

// Store is the PostgreSQL persistence backend.
type Store struct {
	db *sql.DB
}

var _ store.Store = (*Store)(nil)

// Open opens a PostgreSQL store with production defaults and a fail-closed
// schema readiness check.
func Open(ctx context.Context, dsn string) (*Store, error) {
	return OpenWithOptions(ctx, dsn, OpenOptions{})
}

// OpenWithOptions opens a PostgreSQL store with explicit options.
func OpenWithOptions(ctx context.Context, dsn string, opts OpenOptions) (*Store, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if strings.TrimSpace(dsn) == "" {
		return nil, fmt.Errorf("%w: postgres DSN must not be blank", store.ErrInvalidArgument)
	}
	opts = withOpenDefaults(opts)
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		return nil, fmt.Errorf("postgres: open database: %w", SanitizeOpenError(err))
	}
	db.SetMaxOpenConns(opts.MaxOpenConns)
	db.SetMaxIdleConns(opts.MaxIdleConns)
	db.SetConnMaxLifetime(opts.ConnMaxLifetime)
	if err := db.PingContext(ctx); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("postgres: connect database: %w", SanitizeOpenError(err))
	}
	st, err := OpenDB(ctx, db, opts)
	if err != nil {
		_ = db.Close()
		return nil, err
	}
	return st, nil
}

// OpenDB wraps an existing database handle and enforces the schema migration
// gate. It is exported to allow dependency injection in tests.
func OpenDB(ctx context.Context, db *sql.DB, opts OpenOptions) (*Store, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if db == nil {
		return nil, fmt.Errorf("%w: database handle must not be nil", store.ErrInvalidArgument)
	}
	if opts.AutoMigrate {
		if _, err := migrate.Migrate(ctx, db, migrate.DialectPostgres); err != nil {
			return nil, SanitizeOpenError(fmt.Errorf("postgres: migrate schema: %w", err))
		}
	} else if err := migrate.RequireUpToDate(ctx, db, migrate.DialectPostgres); err != nil {
		return nil, SanitizeOpenError(wrapSchemaReadinessError(err))
	}
	return &Store{db: db}, nil
}

// SanitizeOpenError renders pgx connection-configuration failures without
// their raw parser text, which can contain partially masked DSN credentials.
// Migration sentinels and context cancellation are preserved.
func SanitizeOpenError(err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, context.Canceled) {
		return context.Canceled
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return context.DeadlineExceeded
	}
	if errors.Is(err, migrate.ErrSchemaNotInitialized) ||
		errors.Is(err, migrate.ErrSchemaVersionBehind) ||
		errors.Is(err, migrate.ErrSchemaVersionAhead) ||
		errors.Is(err, migrate.ErrMigrationChecksumMismatch) {
		return err
	}
	var parseErr *pgconn.ParseConfigError
	if errors.As(err, &parseErr) {
		return errors.New("invalid connection configuration (credentials redacted)")
	}
	return err
}

func withOpenDefaults(opts OpenOptions) OpenOptions {
	if opts.MaxOpenConns <= 0 {
		opts.MaxOpenConns = defaultMaxOpenConns
	}
	if opts.MaxIdleConns <= 0 {
		opts.MaxIdleConns = defaultMaxIdleConns
	}
	if opts.ConnMaxLifetime <= 0 {
		opts.ConnMaxLifetime = defaultConnMaxLife
	}
	return opts
}

func wrapSchemaReadinessError(err error) error {
	if errors.Is(err, migrate.ErrSchemaNotInitialized) || errors.Is(err, migrate.ErrSchemaVersionBehind) {
		return fmt.Errorf("%w; run: nerv db migrate --db-driver postgres --dsn <dsn>", err)
	}
	return err
}

// Driver returns the store driver identifier.
func (*Store) Driver() string { return "postgres" }

// Close closes the underlying database pool.
func (s *Store) Close() error {
	if s == nil || s.db == nil {
		return nil
	}
	return s.db.Close()
}

// StateManager returns a transactional state manager for one actor.
func (s *Store) StateManager(actorType, actorID string) (actorrt.StateManager, error) {
	if err := validateNonBlank("actor type", actorType); err != nil {
		return nil, err
	}
	if err := validateNonBlank("actor ID", actorID); err != nil {
		return nil, err
	}
	return &stateManager{db: s.db, actorType: actorType, actorID: actorID}, nil
}

// ListActors returns sorted, distinct actor IDs with committed state.
func (s *Store) ListActors(ctx context.Context, actorType string) ([]string, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := validateNonBlank("actor type", actorType); err != nil {
		return nil, err
	}
	rows, err := s.db.QueryContext(ctx,
		`SELECT DISTINCT actor_id COLLATE "C" FROM actor_state WHERE actor_type = $1 ORDER BY 1 ASC`,
		actorType,
	)
	if err != nil {
		return nil, fmt.Errorf("postgres: list actors for %q: %w", actorType, err)
	}
	defer func() { _ = rows.Close() }()
	ids := make([]string, 0)
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, fmt.Errorf("postgres: scan actor: %w", err)
		}
		ids = append(ids, id)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("postgres: iterate actors: %w", err)
	}
	return ids, nil
}

// LoadCursor loads an opaque collector cursor from its BYTEA column.
func (s *Store) LoadCursor(ctx context.Context, collectorID string) (string, bool, error) {
	if err := ctx.Err(); err != nil {
		return "", false, err
	}
	if err := validateNonBlank("collector ID", collectorID); err != nil {
		return "", false, err
	}
	var raw []byte
	err := s.db.QueryRowContext(ctx,
		`SELECT cursor_value FROM collector_cursors WHERE collector_id = $1`,
		collectorID,
	).Scan(&raw)
	if errors.Is(err, sql.ErrNoRows) {
		return "", false, nil
	}
	if err != nil {
		return "", false, fmt.Errorf("postgres: load cursor for %q: %w", collectorID, err)
	}
	return string(raw), true, nil
}

// SaveCursor stores an opaque collector cursor in its BYTEA column.
func (s *Store) SaveCursor(ctx context.Context, collectorID, cursor string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := validateNonBlank("collector ID", collectorID); err != nil {
		return err
	}
	updatedAt := time.Now().UTC().UnixMicro()
	_, err := s.db.ExecContext(ctx, `
INSERT INTO collector_cursors (collector_id, cursor_value, updated_at)
VALUES ($1, $2, $3)
ON CONFLICT (collector_id) DO UPDATE SET
    cursor_value = EXCLUDED.cursor_value,
    updated_at = EXCLUDED.updated_at`,
		collectorID, []byte(cursor), updatedAt)
	if err != nil {
		return fmt.Errorf("postgres: save cursor for %q: %w", collectorID, err)
	}
	return nil
}

// UpsertUnit inserts or replaces a managed unit while preserving created_at.
func (s *Store) UpsertUnit(ctx context.Context, rec store.UnitRecord) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := rec.Validate(); err != nil {
		return err
	}
	dirPath, err := store.NormalizeDirPath(rec.DirPath)
	if err != nil {
		return err
	}
	_, err = s.db.ExecContext(ctx, `
INSERT INTO managed_units (
    unit_id, plan_revision, source_path, status, retire_reason, authz_epoch,
    created_at, updated_at, archived_at, dir_path, visibility
) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)
ON CONFLICT (unit_id) DO UPDATE SET
    plan_revision = EXCLUDED.plan_revision,
    source_path = EXCLUDED.source_path,
    status = EXCLUDED.status,
    retire_reason = EXCLUDED.retire_reason,
    authz_epoch = EXCLUDED.authz_epoch,
    updated_at = EXCLUDED.updated_at,
    archived_at = EXCLUDED.archived_at,
    dir_path = EXCLUDED.dir_path,
    visibility = EXCLUDED.visibility`,
		rec.UnitID, rec.PlanRevision, rec.SourcePath, string(rec.Status), rec.RetireReason,
		int64(rec.AuthzEpoch), //nolint:gosec // rec.Validate caps authz_epoch at MaxInt64.
		timeToMicros(rec.CreatedAt), timeToMicros(rec.UpdatedAt),
		nullableMicros(rec.ArchivedAt), dirPath, string(rec.Visibility),
	)
	if err != nil {
		return fmt.Errorf("postgres: upsert unit %q: %w", rec.UnitID, err)
	}
	return nil
}

// GetUnit returns one managed unit by ID.
func (s *Store) GetUnit(ctx context.Context, unitID string) (store.UnitRecord, bool, error) {
	if err := ctx.Err(); err != nil {
		return store.UnitRecord{}, false, err
	}
	if err := validateNonBlank("unit ID", unitID); err != nil {
		return store.UnitRecord{}, false, err
	}
	rec, err := scanUnit(s.db.QueryRowContext(ctx,
		`SELECT `+unitSelectColumns+` FROM managed_units WHERE unit_id = $1`, unitID))
	if errors.Is(err, sql.ErrNoRows) {
		return store.UnitRecord{}, false, nil
	}
	if err != nil {
		return store.UnitRecord{}, false, fmt.Errorf("postgres: get unit %q: %w", unitID, err)
	}
	return rec, true, nil
}

// ListUnits returns all managed units sorted by unit ID.
func (s *Store) ListUnits(ctx context.Context) ([]store.UnitRecord, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	rows, err := s.db.QueryContext(ctx,
		`SELECT `+unitSelectColumns+` FROM managed_units ORDER BY unit_id COLLATE "C" ASC`)
	if err != nil {
		return nil, fmt.Errorf("postgres: list units: %w", err)
	}
	defer func() { _ = rows.Close() }()
	units := make([]store.UnitRecord, 0)
	for rows.Next() {
		rec, err := scanUnit(rows)
		if err != nil {
			return nil, fmt.Errorf("postgres: scan unit: %w", err)
		}
		units = append(units, rec)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("postgres: iterate units: %w", err)
	}
	return units, nil
}

// ArchiveUnit archives a unit idempotently and returns ErrUnitNotFound when
// the unit does not exist.
func (s *Store) ArchiveUnit(ctx context.Context, unitID, reason string, archivedAt time.Time) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := validateNonBlank("unit ID", unitID); err != nil {
		return err
	}
	if archivedAt.IsZero() {
		return fmt.Errorf("%w: archive time must not be zero", store.ErrInvalidArgument)
	}
	archived := string(store.UnitStatusArchived)
	result, err := s.db.ExecContext(ctx, `
UPDATE managed_units
SET status = CASE WHEN status = $1 THEN status ELSE $2 END,
    retire_reason = CASE WHEN status = $1 THEN retire_reason ELSE $3 END,
    archived_at = CASE WHEN status = $1 THEN archived_at ELSE $4 END,
    updated_at = CASE WHEN status = $1 THEN updated_at ELSE $4 END
WHERE unit_id = $5`,
		archived, archived, reason, timeToMicros(archivedAt), unitID,
	)
	if err != nil {
		return fmt.Errorf("postgres: archive unit %q: %w", unitID, err)
	}
	affected, err := result.RowsAffected()
	if err != nil {
		return fmt.Errorf("postgres: archive unit %q rows affected: %w", unitID, err)
	}
	if affected == 0 {
		return fmt.Errorf("%w: %q", store.ErrUnitNotFound, unitID)
	}
	return nil
}

// UpsertReminder inserts or replaces a durable reminder.
func (s *Store) UpsertReminder(ctx context.Context, rec store.ReminderRecord) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := rec.Validate(); err != nil {
		return err
	}
	_, err := s.db.ExecContext(ctx, `
INSERT INTO actor_reminders (actor_type, actor_id, name, due_at, tick_gen, updated_at)
VALUES ($1, $2, $3, $4, $5, $6)
ON CONFLICT (actor_type, actor_id, name) DO UPDATE SET
    due_at = EXCLUDED.due_at,
    tick_gen = EXCLUDED.tick_gen,
    updated_at = EXCLUDED.updated_at`,
		rec.ActorType, rec.ActorID, rec.Name, timeToMicros(rec.DueAt),
		int64(rec.TickGen), //nolint:gosec // rec.Validate caps tick_gen at MaxInt64.
		timeToMicros(rec.UpdatedAt),
	)
	if err != nil {
		return fmt.Errorf("postgres: upsert reminder %q: %w", rec.Name, err)
	}
	return nil
}

// DeleteReminder deletes one reminder idempotently.
func (s *Store) DeleteReminder(ctx context.Context, actorType, actorID, name string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := validateNonBlank("actor type", actorType); err != nil {
		return err
	}
	if err := validateNonBlank("actor ID", actorID); err != nil {
		return err
	}
	if err := validateNonBlank("reminder name", name); err != nil {
		return err
	}
	_, err := s.db.ExecContext(ctx,
		`DELETE FROM actor_reminders WHERE actor_type = $1 AND actor_id = $2 AND name = $3`,
		actorType, actorID, name,
	)
	if err != nil {
		return fmt.Errorf("postgres: delete reminder %q: %w", name, err)
	}
	return nil
}

// ListDueReminders returns reminders due at or before now in deterministic
// order.
func (s *Store) ListDueReminders(ctx context.Context, now time.Time) ([]store.ReminderRecord, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if now.IsZero() {
		return nil, fmt.Errorf("%w: due cutoff must not be zero", store.ErrInvalidArgument)
	}
	rows, err := s.db.QueryContext(ctx, `
SELECT actor_type, actor_id, name, due_at, tick_gen, updated_at
FROM actor_reminders
WHERE due_at <= $1
ORDER BY due_at ASC, actor_type COLLATE "C" ASC, actor_id COLLATE "C" ASC, name COLLATE "C" ASC`,
		timeToMicros(now),
	)
	if err != nil {
		return nil, fmt.Errorf("postgres: list due reminders: %w", err)
	}
	defer func() { _ = rows.Close() }()
	due := make([]store.ReminderRecord, 0)
	for rows.Next() {
		rec, err := scanReminder(rows)
		if err != nil {
			return nil, fmt.Errorf("postgres: scan reminder: %w", err)
		}
		due = append(due, rec)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("postgres: iterate reminders: %w", err)
	}
	return due, nil
}

type rowScanner interface {
	Scan(dest ...any) error
}

func scanUnit(scanner rowScanner) (store.UnitRecord, error) {
	var (
		rec                          store.UnitRecord
		status, dirPath, visibility  string
		authzEpoch, created, updated int64
		archived                     sql.NullInt64
	)
	if err := scanner.Scan(
		&rec.UnitID, &rec.PlanRevision, &rec.SourcePath, &status, &rec.RetireReason,
		&authzEpoch, &created, &updated, &archived, &dirPath, &visibility,
	); err != nil {
		return store.UnitRecord{}, err
	}
	if authzEpoch < 0 {
		return store.UnitRecord{}, fmt.Errorf("postgres: negative authz_epoch %d", authzEpoch)
	}
	rec.Status = store.UnitStatus(status)
	rec.AuthzEpoch = uint64(authzEpoch)
	rec.CreatedAt = microsToTime(created)
	rec.UpdatedAt = microsToTime(updated)
	rec.ArchivedAt = nullableTime(archived)
	rec.DirPath = dirPath
	rec.Visibility = store.Visibility(visibility)
	return rec, nil
}

func scanReminder(scanner rowScanner) (store.ReminderRecord, error) {
	var (
		rec                    store.ReminderRecord
		dueAt, updatedAt, tick int64
	)
	if err := scanner.Scan(
		&rec.ActorType, &rec.ActorID, &rec.Name, &dueAt, &tick, &updatedAt,
	); err != nil {
		return store.ReminderRecord{}, err
	}
	if tick < 0 {
		return store.ReminderRecord{}, fmt.Errorf("postgres: negative reminder tick_gen %d", tick)
	}
	rec.DueAt = microsToTime(dueAt)
	rec.TickGen = uint64(tick)
	rec.UpdatedAt = microsToTime(updatedAt)
	return rec, nil
}

func validateNonBlank(field, value string) error {
	if strings.TrimSpace(value) == "" {
		return fmt.Errorf("%w: %s must not be blank", store.ErrInvalidArgument, field)
	}
	return nil
}

func normalizeTime(t time.Time) time.Time {
	return t.UTC().Truncate(time.Microsecond)
}

func timeToMicros(t time.Time) int64 {
	return normalizeTime(t).UnixMicro()
}

func microsToTime(value int64) time.Time {
	return time.UnixMicro(value).UTC()
}

func nullableMicros(t *time.Time) any {
	if t == nil {
		return nil
	}
	return timeToMicros(*t)
}

func nullableTime(value sql.NullInt64) *time.Time {
	if !value.Valid {
		return nil
	}
	t := microsToTime(value.Int64)
	return &t
}
