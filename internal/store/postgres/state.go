package postgres

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"sync"
	"time"

	"github.com/lonegunmanb/nerv/internal/actorrt"
	"github.com/lonegunmanb/nerv/internal/store"
)

type stagedWrite struct {
	data []byte
	gen  uint64
}

type stateManager struct {
	db        *sql.DB
	actorType string
	actorID   string

	mu            sync.Mutex
	nextGen       uint64
	staged        map[string]stagedWrite
	stagedDeletes map[string]uint64
	saveGate      chan struct{}
}

var _ actorrt.StateManager = (*stateManager)(nil)

func (m *stateManager) Get(ctx context.Context, key string, out any) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := validateNonBlank("state key", key); err != nil {
		return err
	}
	if out == nil {
		return fmt.Errorf("%w: state destination must not be nil", store.ErrInvalidArgument)
	}
	raw, found, deleted := m.readStaged(key)
	if deleted {
		return actorrt.ErrStateNotFound
	}
	if !found {
		var err error
		raw, found, err = m.readCommitted(ctx, key)
		if err != nil {
			return err
		}
	}
	if !found {
		return actorrt.ErrStateNotFound
	}
	if err := json.Unmarshal(raw, out); err != nil {
		return fmt.Errorf("postgres: decode state %q: %w", key, err)
	}
	return nil
}

func (m *stateManager) Set(ctx context.Context, key string, val any) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := validateNonBlank("state key", key); err != nil {
		return err
	}
	raw, err := json.Marshal(val)
	if err != nil {
		return fmt.Errorf("postgres: encode state %q: %w", key, err)
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.nextGen++
	if m.staged == nil {
		m.staged = make(map[string]stagedWrite)
	}
	m.staged[key] = stagedWrite{data: raw, gen: m.nextGen}
	delete(m.stagedDeletes, key)
	return nil
}

func (m *stateManager) Contains(ctx context.Context, key string) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	if err := validateNonBlank("state key", key); err != nil {
		return false, err
	}
	_, found, deleted := m.readStaged(key)
	if deleted {
		return false, nil
	}
	if found {
		return true, nil
	}
	var one int
	err := m.db.QueryRowContext(ctx,
		`SELECT 1 FROM actor_state WHERE actor_type = $1 AND actor_id = $2 AND state_key = $3`,
		m.actorType, m.actorID, key,
	).Scan(&one)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("postgres: check state %q: %w", key, err)
	}
	return true, nil
}

func (m *stateManager) Remove(ctx context.Context, key string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := validateNonBlank("state key", key); err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.nextGen++
	delete(m.staged, key)
	if m.stagedDeletes == nil {
		m.stagedDeletes = make(map[string]uint64)
	}
	m.stagedDeletes[key] = m.nextGen
	return nil
}

func (m *stateManager) Save(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	gate := m.saveGateForSave()
	select {
	case <-gate:
	default:
		select {
		case <-gate:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	defer func() { gate <- struct{}{} }()
	if err := ctx.Err(); err != nil {
		return err
	}
	staged, deletes := m.snapshotStaged()
	if len(staged) == 0 && len(deletes) == 0 {
		return nil
	}
	tx, err := m.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("postgres: begin state transaction: %w", err)
	}
	defer func() { _ = tx.Rollback() }()
	now := time.Now().UTC().UnixMicro()
	if err := m.saveStaged(ctx, tx, staged, now); err != nil {
		return err
	}
	if err := m.saveDeletes(ctx, tx, deletes); err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("postgres: commit state transaction: %w", err)
	}
	m.clearCommitted(staged, deletes)
	return nil
}

func (m *stateManager) Flush(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.staged = nil
	m.stagedDeletes = nil
	return nil
}

func (m *stateManager) saveGateForSave() chan struct{} {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.saveGate == nil {
		gate := make(chan struct{}, 1)
		gate <- struct{}{}
		m.saveGate = gate
	}
	return m.saveGate
}

func (m *stateManager) snapshotStaged() (map[string]stagedWrite, map[string]uint64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return cloneStagedWrites(m.staged), cloneDeleteSet(m.stagedDeletes)
}

func (m *stateManager) saveStaged(ctx context.Context, tx *sql.Tx, staged map[string]stagedWrite, now int64) error {
	for _, key := range sortedByteKeys(staged) {
		_, err := tx.ExecContext(ctx, `
INSERT INTO actor_state (actor_type, actor_id, state_key, value_json, updated_at)
VALUES ($1, $2, $3, $4, $5)
ON CONFLICT (actor_type, actor_id, state_key) DO UPDATE SET
    value_json = EXCLUDED.value_json,
    updated_at = EXCLUDED.updated_at`,
			m.actorType, m.actorID, key, staged[key].data, now,
		)
		if err != nil {
			return fmt.Errorf("postgres: save state %q: %w", key, err)
		}
	}
	return nil
}

func (m *stateManager) saveDeletes(ctx context.Context, tx *sql.Tx, deletes map[string]uint64) error {
	for _, key := range sortedDeleteKeys(deletes) {
		_, err := tx.ExecContext(ctx,
			`DELETE FROM actor_state WHERE actor_type = $1 AND actor_id = $2 AND state_key = $3`,
			m.actorType, m.actorID, key,
		)
		if err != nil {
			return fmt.Errorf("postgres: delete state %q: %w", key, err)
		}
	}
	return nil
}

func (m *stateManager) clearCommitted(staged map[string]stagedWrite, deletes map[string]uint64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for key, write := range staged {
		if current, ok := m.staged[key]; ok && current.gen == write.gen {
			delete(m.staged, key)
		}
	}
	for key, gen := range deletes {
		if current, ok := m.stagedDeletes[key]; ok && current == gen {
			delete(m.stagedDeletes, key)
		}
	}
	if len(m.staged) == 0 {
		m.staged = nil
	}
	if len(m.stagedDeletes) == 0 {
		m.stagedDeletes = nil
	}
}

func (m *stateManager) readCommitted(ctx context.Context, key string) ([]byte, bool, error) {
	var raw []byte
	err := m.db.QueryRowContext(ctx,
		`SELECT value_json FROM actor_state WHERE actor_type = $1 AND actor_id = $2 AND state_key = $3`,
		m.actorType, m.actorID, key,
	).Scan(&raw)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, fmt.Errorf("postgres: read state %q: %w", key, err)
	}
	return raw, true, nil
}

func (m *stateManager) readStaged(key string) ([]byte, bool, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, deleted := m.stagedDeletes[key]; deleted {
		return nil, false, true
	}
	raw, found := m.staged[key]
	if !found {
		return nil, false, false
	}
	return bytes.Clone(raw.data), true, false
}

func sortedByteKeys(values map[string]stagedWrite) []string {
	keys := make([]string, 0, len(values))
	for key := range values {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	return keys
}

func sortedDeleteKeys(values map[string]uint64) []string {
	keys := make([]string, 0, len(values))
	for key := range values {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	return keys
}

func cloneStagedWrites(values map[string]stagedWrite) map[string]stagedWrite {
	cloned := make(map[string]stagedWrite, len(values))
	for key, write := range values {
		cloned[key] = stagedWrite{data: bytes.Clone(write.data), gen: write.gen}
	}
	return cloned
}

func cloneDeleteSet(values map[string]uint64) map[string]uint64 {
	cloned := make(map[string]uint64, len(values))
	for key, gen := range values {
		cloned[key] = gen
	}
	return cloned
}
