package cli_test

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/lonegunmanb/nerv/internal/cli"
	"github.com/lonegunmanb/nerv/internal/store/migrate"
)

func TestPostgresDSNRedaction(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	const dsn = `host=localhost port=invalid user=nerv password='qc_prefix\' qc_suffix_068'`
	entries := []struct {
		name string
		args []string
	}{
		{"db_migrate", []string{"db", "migrate", "--json", "--db-driver", "postgres", "--dsn", dsn}},
		{"db_status", []string{"db", "status", "--json", "--db-driver", "postgres", "--dsn", dsn}},
		{"watch_list", []string{"watch", "list", "--db-driver", "postgres", "--dsn", dsn}},
		{"server_dev", []string{"server", "--dev", "--db-driver", "postgres", "--dsn", dsn}},
	}
	for _, entry := range entries {
		t.Run(entry.name, func(t *testing.T) {
			r := runCLI(ctx, cli.Options{}, entry.args...)
			if r.code != cli.ExitRuntimeError {
				t.Fatalf("%s exit code = %d, want %d; stdout=%q stderr=%q",
					entry.name, r.code, cli.ExitRuntimeError, r.stdout, r.stderr)
			}
			combined := r.stdout + "\n" + r.stderr
			for _, fragment := range []string{"qc_prefix", "qc_suffix_068"} {
				if strings.Contains(combined, fragment) {
					t.Fatalf("%s leaked password fragment %q: stdout=%q stderr=%q",
						entry.name, fragment, r.stdout, r.stderr)
				}
			}
			if !strings.Contains(combined, "invalid connection configuration") {
				t.Fatalf("%s missing safe diagnostic: stdout=%q stderr=%q", entry.name, r.stdout, r.stderr)
			}
		})
	}
}

func TestRedactDSNEscapedQuotedPassword(t *testing.T) {
	t.Parallel()
	raw := `host=localhost password='qc_prefix\' qc_suffix_068' user=nerv`
	redacted := cli.RedactDSN(raw)
	for _, fragment := range []string{"qc_prefix", "qc_suffix_068"} {
		if strings.Contains(redacted, fragment) {
			t.Fatalf("RedactDSN leaked %q in %q", fragment, redacted)
		}
	}
}

func TestDBMigrateStatusLifecycle(t *testing.T) {
	t.Parallel()
	stateDir := t.TempDir()
	ctx := t.Context()

	initial := requireJSON[migrate.StatusReport](t, runCLI(ctx, cli.Options{},
		"db", "status", "--state-dir", stateDir, "--json"), 0)
	if initial.Initialized || initial.CurrentVersion != 0 || initial.TargetVersion != 2 || initial.PendingCount != 2 || len(initial.Applied) != 0 {
		t.Fatalf("unexpected initial status: %+v", initial)
	}

	dbPath := filepath.Join(stateDir, "nerv.db")
	raw, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatalf("open raw default database: %v", err)
	}
	var tables int
	if err := raw.QueryRowContext(ctx, `SELECT count(*) FROM sqlite_master WHERE type='table'`).Scan(&tables); err != nil {
		_ = raw.Close()
		t.Fatalf("count initial tables: %v", err)
	}
	if err := raw.Close(); err != nil {
		t.Fatalf("close raw default database: %v", err)
	}
	if tables != 0 {
		t.Fatalf("db status created %d tables in %s", tables, dbPath)
	}

	migrated := requireJSON[migrate.MigrateResult](t, runCLI(ctx, cli.Options{},
		"db", "migrate", "--state-dir", stateDir, "--json"), 0)
	if migrated.AppliedCount != 2 || migrated.CurrentVersion != 2 || migrated.TargetVersion != 2 {
		t.Fatalf("unexpected migrate result: %+v", migrated)
	}
	if _, err := os.Stat(dbPath); err != nil {
		t.Fatalf("default database path %s missing: %v", dbPath, err)
	}

	final := requireJSON[migrate.StatusReport](t, runCLI(ctx, cli.Options{},
		"db", "status", "--state-dir", stateDir, "--json"), 0)
	if !final.Initialized || final.CurrentVersion != 2 || final.PendingCount != 0 || len(final.Applied) != 2 {
		t.Fatalf("unexpected final status: %+v", final)
	}

	repeated := requireJSON[migrate.MigrateResult](t, runCLI(ctx, cli.Options{},
		"db", "migrate", "--state-dir", stateDir, "--json"), 0)
	if repeated.AppliedCount != 0 || repeated.CurrentVersion != 2 {
		t.Fatalf("unexpected repeated migrate result: %+v", repeated)
	}
}

func TestDBCommandEnvFallbacks(t *testing.T) {
	stateDir := t.TempDir()
	envDB := filepath.Join(stateDir, "env.db")
	t.Setenv("NERV_DB_DRIVER", "sqlite")
	t.Setenv("NERV_DB_DSN", envDB)

	migrated := requireJSON[migrate.MigrateResult](t, runCLI(t.Context(), cli.Options{},
		"db", "migrate", "--state-dir", stateDir, "--json"), 0)
	if migrated.AppliedCount != 2 {
		t.Fatalf("unexpected env migrate result: %+v", migrated)
	}
	if _, err := os.Stat(envDB); err != nil {
		t.Fatalf("NERV_DB_DSN database %s missing: %v", envDB, err)
	}
}

func TestDBStatusPreservesSQLiteJournalModeAndSchema(t *testing.T) {
	t.Parallel()
	dbPath := filepath.Join(t.TempDir(), "status-readonly.db")
	ctx := t.Context()

	raw, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatalf("open temporary sqlite database: %v", err)
	}
	var mode string
	if err := raw.QueryRowContext(ctx, "PRAGMA journal_mode=DELETE").Scan(&mode); err != nil {
		_ = raw.Close()
		t.Fatalf("set DELETE journal mode: %v", err)
	}
	if mode != "delete" {
		_ = raw.Close()
		t.Fatalf("journal_mode after setup = %q, want delete", mode)
	}
	if err := raw.Close(); err != nil {
		t.Fatalf("close temporary sqlite database: %v", err)
	}

	status := requireJSON[migrate.StatusReport](t, runCLI(ctx, cli.Options{},
		"db", "status", "--dsn", dbPath, "--json"), 0)
	if status.Initialized || status.CurrentVersion != 0 || status.TargetVersion != 2 || status.PendingCount != 2 {
		t.Fatalf("unexpected status before migrate: %+v", status)
	}

	raw, err = sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatalf("reopen sqlite database after status: %v", err)
	}
	if err := raw.QueryRowContext(ctx, "PRAGMA journal_mode").Scan(&mode); err != nil {
		_ = raw.Close()
		t.Fatalf("read journal_mode after status: %v", err)
	}
	if mode != "delete" {
		_ = raw.Close()
		t.Fatalf("db status changed journal_mode to %q, want delete", mode)
	}
	var tables int
	if err := raw.QueryRowContext(ctx, `SELECT count(*) FROM sqlite_master WHERE type='table'`).Scan(&tables); err != nil {
		_ = raw.Close()
		t.Fatalf("count tables after status: %v", err)
	}
	if tables != 0 {
		_ = raw.Close()
		t.Fatalf("db status created %d tables, want 0", tables)
	}
	if err := raw.Close(); err != nil {
		t.Fatalf("close sqlite database after status: %v", err)
	}

	migrated := requireJSON[migrate.MigrateResult](t, runCLI(ctx, cli.Options{},
		"db", "migrate", "--dsn", dbPath, "--json"), 0)
	if migrated.AppliedCount != 2 || migrated.CurrentVersion != 2 || migrated.TargetVersion != 2 {
		t.Fatalf("unexpected migrate result: %+v", migrated)
	}

	raw, err = sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatalf("reopen sqlite database after migrate: %v", err)
	}
	if err := raw.QueryRowContext(ctx, "PRAGMA journal_mode").Scan(&mode); err != nil {
		_ = raw.Close()
		t.Fatalf("read journal_mode after migrate: %v", err)
	}
	if err := raw.Close(); err != nil {
		t.Fatalf("close sqlite database after migrate: %v", err)
	}
	if mode != "wal" {
		t.Fatalf("db migrate journal_mode = %q, want wal", mode)
	}
}

func TestDBSQLDBOpenerErrorRedaction(t *testing.T) {
	t.Parallel()
	const secretDSN = "postgres://nerv:s3cr3t@127.0.0.1:5432/nerv"
	opts := cli.Options{
		DBOpeners: map[string]cli.SQLDBOpener{
			"postgres": func(_ context.Context, dsn string) (*sql.DB, error) {
				return nil, fmt.Errorf("dial %s: connection refused", dsn)
			},
		},
	}
	for _, args := range [][]string{
		{"db", "migrate", "--db-driver", "postgres", "--dsn", secretDSN, "--json"},
		{"db", "status", "--db-driver", "postgres", "--dsn", secretDSN, "--json"},
	} {
		res := runCLI(t.Context(), opts, args...)
		if res.code == 0 {
			t.Fatalf("command %v exited 0, want non-zero", args)
		}
		combined := res.stdout + res.stderr
		if strings.Contains(combined, "s3cr3t") {
			t.Fatalf("command %v leaked DSN password: %q", args, combined)
		}
		if !strings.Contains(combined, "***") {
			t.Fatalf("command %v did not mask DSN password: %q", args, combined)
		}
	}
}

func TestRedactDSN(t *testing.T) {
	t.Parallel()
	for _, raw := range []string{
		"postgres://nerv:s3cr3t@127.0.0.1:5432/nerv",
		"host=127.0.0.1 user=nerv password=s3cr3t dbname=nerv",
		"host=127.0.0.1;password=s3cr3t;user=nerv",
		"postgres://nerv:s3cr3t@127.0.0.1:5432/nerv?password=other&sslmode=disable",
	} {
		got := cli.RedactDSN(raw)
		if strings.Contains(got, "s3cr3t") || strings.Contains(got, "other") {
			t.Fatalf("RedactDSN(%q) = %q leaked password", raw, got)
		}
		if !strings.Contains(got, "***") {
			t.Fatalf("RedactDSN(%q) = %q did not mask password", raw, got)
		}
	}
}
