package cli

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"strings"

	_ "github.com/jackc/pgx/v5/stdlib" // Register the pure Go pgx database/sql driver.
	"github.com/lonegunmanb/nerv/internal/store/migrate"
	pgstore "github.com/lonegunmanb/nerv/internal/store/postgres"
	"github.com/spf13/cobra"
	_ "modernc.org/sqlite" // Register the pure Go SQLite driver.
)

// SQLDBOpener opens a database/sql handle for one migration CLI invocation.
type SQLDBOpener func(ctx context.Context, dsn string) (*sql.DB, error)

var (
	urlPasswordRegexp = regexp.MustCompile(`(?i)([a-z][a-z0-9+.\-]*://[^:/@\s]*:)([^@\s]*)(@)`)
	kvPasswordRegexp  = regexp.MustCompile(`(?i)(password\s*=\s*)(?:'(?:\\.|''|[^'\\])*'|"(?:\\.|""|[^"\\])*"|[^\s;&]+)`)
)

// DefaultDBOpeners returns a fresh map of migration database openers.
func DefaultDBOpeners() map[string]SQLDBOpener {
	return map[string]SQLDBOpener{
		string(migrate.DialectSQLite):   openSQLiteDB,
		string(migrate.DialectPostgres): openPostgresDB,
	}
}

func newDBCmd(opts Options) *cobra.Command {
	cmd := &cobra.Command{
		Use:   "db",
		Short: "Manage the nerv database schema",
	}
	cmd.AddCommand(newDBMigrateCmd(opts), newDBStatusCmd(opts))
	return cmd
}

func newDBMigrateCmd(opts Options) *cobra.Command {
	cmd := &cobra.Command{
		Use:   "migrate",
		Short: "Initialize or upgrade the nerv database schema",
		Args:  noArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			return runDBMigrate(cmd, opts)
		},
	}
	addDBFlags(cmd)
	return cmd
}

func newDBStatusCmd(opts Options) *cobra.Command {
	cmd := &cobra.Command{
		Use:   "status",
		Short: "Report the nerv database schema status",
		Args:  noArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			return runDBStatus(cmd, opts)
		},
	}
	addDBFlags(cmd)
	return cmd
}

func addDBFlags(cmd *cobra.Command) {
	cmd.Flags().String("state-dir", ".nerv", "Directory for state and the default SQLite database")
	cmd.Flags().String("db-driver", "sqlite", "Database driver (sqlite or postgres)")
	cmd.Flags().String("dsn", "", "Driver-specific data source name")
	cmd.Flags().Bool("json", false, "Write JSON output")
}

type dbCommandConfig struct {
	stateDir string
	driver   string
	dsn      string
	asJSON   bool
}

type dbOpenMode uint8

const (
	dbOpenForMigration dbOpenMode = iota
	dbOpenForStatus
)

func parseDBCommandConfig(cmd *cobra.Command) (dbCommandConfig, error) {
	stateDir, err := cmd.Flags().GetString("state-dir")
	if err != nil {
		return dbCommandConfig{}, &ExitError{Code: ExitRuntimeError, Err: err}
	}
	if strings.TrimSpace(stateDir) == "" {
		stateDir = ".nerv"
	}
	driver, dsn, err := resolveDBConfig(cmd, stateDir)
	if err != nil {
		return dbCommandConfig{}, err
	}
	asJSON, err := cmd.Flags().GetBool("json")
	if err != nil {
		return dbCommandConfig{}, &ExitError{Code: ExitRuntimeError, Err: err}
	}
	return dbCommandConfig{stateDir: stateDir, driver: driver, dsn: dsn, asJSON: asJSON}, nil
}

func resolveDBConfig(cmd *cobra.Command, stateDir string) (driver, dsn string, err error) {
	driver, err = cmd.Flags().GetString("db-driver")
	if err != nil {
		return "", "", &ExitError{Code: ExitRuntimeError, Err: err}
	}
	dsn, err = cmd.Flags().GetString("dsn")
	if err != nil {
		return "", "", &ExitError{Code: ExitRuntimeError, Err: err}
	}
	if !cmd.Flags().Changed("db-driver") {
		if env := strings.TrimSpace(os.Getenv("NERV_DB_DRIVER")); env != "" {
			driver = env
		}
	}
	if !cmd.Flags().Changed("dsn") {
		if env := os.Getenv("NERV_DB_DSN"); strings.TrimSpace(env) != "" {
			dsn = env
		}
	}
	driver = strings.ToLower(strings.TrimSpace(driver))
	if driver == "" {
		driver = string(migrate.DialectSQLite)
	}
	if driver == string(migrate.DialectSQLite) && strings.TrimSpace(dsn) == "" {
		dsn = filepath.Join(stateDir, "nerv.db")
	}
	if driver == string(migrate.DialectPostgres) && strings.TrimSpace(dsn) == "" {
		return "", "", &ExitError{
			Code: ExitUsageOrValidationError,
			Err:  errors.New("nerv: --db-driver=postgres requires --dsn (or NERV_DB_DSN)"),
		}
	}
	return driver, dsn, nil
}

func runDBMigrate(cmd *cobra.Command, opts Options) error {
	cfg, err := parseDBCommandConfig(cmd)
	if err != nil {
		return err
	}
	dialect, err := dialectForDriver(cfg.driver)
	if err != nil {
		return &ExitError{Code: ExitRuntimeError, Err: err}
	}
	db, err := openDBForConfig(cmd.Context(), opts, cfg, dbOpenForMigration)
	if err != nil {
		return err
	}
	defer func() { _ = db.Close() }()
	result, err := migrate.Migrate(cmd.Context(), db, dialect)
	if err != nil {
		return dbCommandError(err, cfg.dsn)
	}
	return writeMigrateResult(cmd, result, cfg.asJSON)
}

func runDBStatus(cmd *cobra.Command, opts Options) error {
	cfg, err := parseDBCommandConfig(cmd)
	if err != nil {
		return err
	}
	dialect, err := dialectForDriver(cfg.driver)
	if err != nil {
		return &ExitError{Code: ExitRuntimeError, Err: err}
	}
	db, err := openDBForConfig(cmd.Context(), opts, cfg, dbOpenForStatus)
	if err != nil {
		return err
	}
	defer func() { _ = db.Close() }()
	report, err := migrate.Status(cmd.Context(), db, dialect)
	if err != nil {
		return dbCommandError(err, cfg.dsn)
	}
	return writeStatusReport(cmd, report, cfg.asJSON)
}

func dialectForDriver(driver string) (migrate.Dialect, error) {
	switch strings.ToLower(strings.TrimSpace(driver)) {
	case string(migrate.DialectSQLite):
		return migrate.DialectSQLite, nil
	case string(migrate.DialectPostgres):
		return migrate.DialectPostgres, nil
	default:
		return "", fmt.Errorf("%w: driver %q", migrate.ErrUnsupportedDialect, driver)
	}
}

func openDBForConfig(ctx context.Context, opts Options, cfg dbCommandConfig, mode dbOpenMode) (*sql.DB, error) {
	openers := opts.DBOpeners
	if openers == nil {
		if mode == dbOpenForStatus {
			openers = map[string]SQLDBOpener{
				string(migrate.DialectSQLite):   openSQLiteStatusDB,
				string(migrate.DialectPostgres): openPostgresDB,
			}
		} else {
			openers = DefaultDBOpeners()
		}
	}
	opener := openers[cfg.driver]
	if opener == nil {
		return nil, &ExitError{
			Code: ExitRuntimeError,
			Err:  fmt.Errorf("nerv: no database opener registered for driver %q", cfg.driver),
		}
	}
	db, err := opener(ctx, cfg.dsn)
	if err != nil {
		return nil, dbCommandError(err, cfg.dsn)
	}
	if db == nil {
		return nil, dbCommandError(errors.New("database opener returned a nil handle"), cfg.dsn)
	}
	return db, nil
}

func writeMigrateResult(cmd *cobra.Command, result migrate.MigrateResult, asJSON bool) error {
	if asJSON {
		if err := writeJSON(cmd.OutOrStdout(), result); err != nil {
			return &ExitError{Code: ExitRuntimeError, Err: err}
		}
		return nil
	}
	out := cmd.OutOrStdout()
	if result.AppliedCount == 0 {
		if _, err := fmt.Fprintf(out, "database schema is up to date (version %d)\n", result.CurrentVersion); err != nil {
			return &ExitError{Code: ExitRuntimeError, Err: err}
		}
		return nil
	}
	if _, err := fmt.Fprintf(out, "migrated database schema from version %d to version %d (%d applied)\n",
		result.PreviousVersion, result.CurrentVersion, result.AppliedCount); err != nil {
		return &ExitError{Code: ExitRuntimeError, Err: err}
	}
	return nil
}

func writeStatusReport(cmd *cobra.Command, report migrate.StatusReport, asJSON bool) error {
	if asJSON {
		if err := writeJSON(cmd.OutOrStdout(), report); err != nil {
			return &ExitError{Code: ExitRuntimeError, Err: err}
		}
		return nil
	}
	out := cmd.OutOrStdout()
	if _, err := fmt.Fprintf(out, "initialized: %t\ncurrent_version: %d\ntarget_version: %d\npending_count: %d\n",
		report.Initialized, report.CurrentVersion, report.TargetVersion, report.PendingCount); err != nil {
		return &ExitError{Code: ExitRuntimeError, Err: err}
	}
	for _, applied := range report.Applied {
		if _, err := fmt.Fprintf(out, "applied: version=%d name=%s checksum=%s applied_at=%d\n",
			applied.Version, applied.Name, applied.Checksum, applied.AppliedAt); err != nil {
			return &ExitError{Code: ExitRuntimeError, Err: err}
		}
	}
	return nil
}

func dbCommandError(err error, rawDSN string) error {
	err = pgstore.SanitizeOpenError(err)
	msg := err.Error()
	if rawDSN != "" {
		msg = strings.ReplaceAll(msg, rawDSN, RedactDSN(rawDSN))
	}
	msg = RedactDSN(msg)
	return &ExitError{Code: ExitRuntimeError, Err: &redactedDSNError{msg: msg, err: err}}
}

type redactedDSNError struct {
	msg string
	err error
}

func (e *redactedDSNError) Error() string { return e.msg }
func (e *redactedDSNError) Unwrap() error { return e.err }

// RedactDSN masks passwords in URL and key/value DSNs with "***".
func RedactDSN(raw string) string {
	if raw == "" {
		return raw
	}
	redacted := urlPasswordRegexp.ReplaceAllString(raw, "${1}***${3}")
	return kvPasswordRegexp.ReplaceAllString(redacted, "${1}***")
}

func openSQLiteDB(ctx context.Context, dsn string) (*sql.DB, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if strings.TrimSpace(dsn) == "" {
		return nil, errors.New("cli: sqlite database DSN must not be blank")
	}
	if path, ok := sqlitePathFromDSN(dsn); ok {
		if err := os.MkdirAll(filepath.Dir(path), 0o750); err != nil {
			return nil, fmt.Errorf("cli: create sqlite database directory: %w", err)
		}
	}
	return openSQLiteHandle(ctx, dsn, true)
}

func openPostgresDB(ctx context.Context, dsn string) (*sql.DB, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if strings.TrimSpace(dsn) == "" {
		return nil, errors.New("cli: postgres database DSN must not be blank")
	}
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		return nil, fmt.Errorf("cli: open postgres database: %w", pgstore.SanitizeOpenError(err))
	}
	if err := db.PingContext(ctx); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("cli: connect postgres database: %w", pgstore.SanitizeOpenError(err))
	}
	return db, nil
}

func openSQLiteStatusDB(ctx context.Context, dsn string) (*sql.DB, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if strings.TrimSpace(dsn) == "" {
		return nil, errors.New("cli: sqlite database DSN must not be blank")
	}
	openDSN := dsn
	if path, ok := sqlitePathFromDSN(dsn); ok {
		if _, err := os.Stat(path); errors.Is(err, os.ErrNotExist) {
			openDSN = ":memory:"
		} else if err != nil {
			return nil, fmt.Errorf("cli: inspect sqlite database: %w", err)
		}
	}
	return openSQLiteHandle(ctx, openDSN, false)
}

func openSQLiteHandle(ctx context.Context, dsn string, configureForMigration bool) (*sql.DB, error) {
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, fmt.Errorf("cli: open sqlite database: %w", err)
	}
	db.SetMaxOpenConns(1)
	pragmas := []string{"PRAGMA busy_timeout=5000;"}
	if configureForMigration {
		pragmas = append([]string{"PRAGMA journal_mode=WAL;"}, pragmas...)
	}
	for _, pragma := range pragmas {
		if _, err := db.ExecContext(ctx, pragma); err != nil {
			_ = db.Close()
			return nil, fmt.Errorf("cli: configure sqlite database: %w", err)
		}
	}
	return db, nil
}

func sqlitePathFromDSN(dsn string) (string, bool) {
	raw := dsn
	if strings.HasPrefix(raw, "file:") {
		raw = strings.TrimPrefix(raw, "file:")
		if idx := strings.IndexAny(raw, "?#"); idx >= 0 {
			raw = raw[:idx]
		}
		if unescaped, err := url.PathUnescape(raw); err == nil {
			raw = unescaped
		}
	}
	if raw == "" || strings.HasPrefix(raw, ":memory:") {
		return "", false
	}
	return raw, true
}
