package postgres

import (
	"context"
	"database/sql"
	"errors"
	"fmt"

	"github.com/lonegunmanb/nerv/internal/store"
)

const (
	directorySelectColumns = `path, visibility, vault_fence, created_at, updated_at, archived_at`
	grantSelectColumns     = `dir_path, principal_type, principal_id, role, created_at`
)

// UpsertDirectory inserts or replaces a directory while preserving created_at.
func (s *Store) UpsertDirectory(ctx context.Context, rec store.DirectoryRecord) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := rec.Validate(); err != nil {
		return err
	}
	path, err := store.NormalizeDirPath(rec.Path)
	if err != nil {
		return err
	}
	_, err = s.db.ExecContext(ctx, `
INSERT INTO nerv_directories (path, visibility, vault_fence, created_at, updated_at, archived_at)
VALUES ($1, $2, $3, $4, $5, $6)
ON CONFLICT (path) DO UPDATE SET
    visibility = EXCLUDED.visibility,
    vault_fence = EXCLUDED.vault_fence,
    updated_at = EXCLUDED.updated_at,
    archived_at = EXCLUDED.archived_at`,
		path, string(rec.Visibility), rec.VaultFence,
		timeToMicros(rec.CreatedAt), timeToMicros(rec.UpdatedAt), nullableMicros(rec.ArchivedAt),
	)
	if err != nil {
		return fmt.Errorf("postgres: upsert directory %q: %w", path, err)
	}
	return nil
}

// GetDirectory returns one directory by normalized path.
func (s *Store) GetDirectory(ctx context.Context, path string) (store.DirectoryRecord, bool, error) {
	if err := ctx.Err(); err != nil {
		return store.DirectoryRecord{}, false, err
	}
	normalized, err := store.NormalizeDirPath(path)
	if err != nil {
		return store.DirectoryRecord{}, false, err
	}
	rec, err := scanDirectory(s.db.QueryRowContext(ctx,
		`SELECT `+directorySelectColumns+` FROM nerv_directories WHERE path = $1`, normalized))
	if errors.Is(err, sql.ErrNoRows) {
		return store.DirectoryRecord{}, false, nil
	}
	if err != nil {
		return store.DirectoryRecord{}, false, fmt.Errorf("postgres: get directory %q: %w", normalized, err)
	}
	return rec, true, nil
}

// ListDirectories returns all directories sorted by path.
func (s *Store) ListDirectories(ctx context.Context) ([]store.DirectoryRecord, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	rows, err := s.db.QueryContext(ctx,
		`SELECT `+directorySelectColumns+` FROM nerv_directories ORDER BY path COLLATE "C" ASC`)
	if err != nil {
		return nil, fmt.Errorf("postgres: list directories: %w", err)
	}
	defer func() { _ = rows.Close() }()
	directories := make([]store.DirectoryRecord, 0)
	for rows.Next() {
		rec, err := scanDirectory(rows)
		if err != nil {
			return nil, fmt.Errorf("postgres: scan directory: %w", err)
		}
		directories = append(directories, rec)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("postgres: iterate directories: %w", err)
	}
	return directories, nil
}

// UpsertGrant inserts or updates a directory grant, preserving created_at and
// updating only role on conflict.
func (s *Store) UpsertGrant(ctx context.Context, grant store.DirectoryGrant) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := grant.Validate(); err != nil {
		return err
	}
	dirPath, err := store.NormalizeDirPath(grant.DirPath)
	if err != nil {
		return err
	}
	_, err = s.db.ExecContext(ctx, `
INSERT INTO nerv_directory_grants (dir_path, principal_type, principal_id, role, created_at)
VALUES ($1, $2, $3, $4, $5)
ON CONFLICT (dir_path, principal_type, principal_id) DO UPDATE SET
    role = EXCLUDED.role`,
		dirPath, string(grant.PrincipalType), grant.PrincipalID, string(grant.Role),
		timeToMicros(grant.CreatedAt),
	)
	if err != nil {
		return fmt.Errorf("postgres: upsert grant for %q: %w", dirPath, err)
	}
	return nil
}

// DeleteGrant deletes one directory grant idempotently.
func (s *Store) DeleteGrant(ctx context.Context, dirPath string, pType store.PrincipalType, pID string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	normalized, err := store.NormalizeDirPath(dirPath)
	if err != nil {
		return err
	}
	if pType != store.PrincipalUser && pType != store.PrincipalAgent {
		return fmt.Errorf("%w: unknown principal type %q", store.ErrInvalidArgument, pType)
	}
	if err := validateNonBlank("principal ID", pID); err != nil {
		return err
	}
	_, err = s.db.ExecContext(ctx,
		`DELETE FROM nerv_directory_grants WHERE dir_path = $1 AND principal_type = $2 AND principal_id = $3`,
		normalized, string(pType), pID,
	)
	if err != nil {
		return fmt.Errorf("postgres: delete grant for %q: %w", normalized, err)
	}
	return nil
}

// ListGrants returns grants for a directory ordered by principal type and ID.
func (s *Store) ListGrants(ctx context.Context, dirPath string) ([]store.DirectoryGrant, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	normalized, err := store.NormalizeDirPath(dirPath)
	if err != nil {
		return nil, err
	}
	rows, err := s.db.QueryContext(ctx, `
SELECT `+grantSelectColumns+`
FROM nerv_directory_grants
WHERE dir_path = $1
ORDER BY principal_type COLLATE "C" ASC, principal_id COLLATE "C" ASC`, normalized)
	if err != nil {
		return nil, fmt.Errorf("postgres: list grants for %q: %w", normalized, err)
	}
	defer func() { _ = rows.Close() }()
	grants := make([]store.DirectoryGrant, 0)
	for rows.Next() {
		grant, err := scanGrant(rows)
		if err != nil {
			return nil, fmt.Errorf("postgres: scan grant: %w", err)
		}
		grants = append(grants, grant)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("postgres: iterate grants: %w", err)
	}
	return grants, nil
}

func scanDirectory(scanner rowScanner) (store.DirectoryRecord, error) {
	var (
		rec              store.DirectoryRecord
		visibility       string
		created, updated int64
		archived         sql.NullInt64
	)
	if err := scanner.Scan(
		&rec.Path, &visibility, &rec.VaultFence, &created, &updated, &archived,
	); err != nil {
		return store.DirectoryRecord{}, err
	}
	rec.Visibility = store.Visibility(visibility)
	rec.CreatedAt = microsToTime(created)
	rec.UpdatedAt = microsToTime(updated)
	rec.ArchivedAt = nullableTime(archived)
	return rec, nil
}

func scanGrant(scanner rowScanner) (store.DirectoryGrant, error) {
	var (
		grant               store.DirectoryGrant
		principalType, role string
		created             int64
	)
	if err := scanner.Scan(
		&grant.DirPath, &principalType, &grant.PrincipalID, &role, &created,
	); err != nil {
		return store.DirectoryGrant{}, err
	}
	grant.PrincipalType = store.PrincipalType(principalType)
	grant.Role = store.Role(role)
	grant.CreatedAt = microsToTime(created)
	return grant, nil
}
