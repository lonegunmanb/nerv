package local

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/lonegunmanb/nerv/internal/actorrt"
)

type stagedWrite struct {
	data []byte
	gen  uint64
}

type SQLiteStateManager struct {
	db        *sql.DB
	actorType string
	actorID   string

	mu            sync.Mutex
	nextGen       uint64
	staged        map[string]stagedWrite
	stagedDeletes map[string]uint64
	saveGate      chan struct{}
}

var _ actorrt.StateManager = (*SQLiteStateManager)(nil)

func (m *SQLiteStateManager) Get(ctx context.Context, key string, out any) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if strings.TrimSpace(key) == "" {
		return errors.New("local: state key must not be blank")
	}
	if out == nil {
		return errors.New("local: state destination must not be nil")
	}
	raw, found, deleted := m.readStaged(key)
	if deleted {
		return actorrt.ErrStateNotFound
	}
	if found {
		if err := json.Unmarshal(raw, out); err != nil {
			return fmt.Errorf("local: decode staged state %q: %w", key, err)
		}
		return nil
	}
	err := m.db.QueryRowContext(ctx, `
SELECT value_json FROM actor_state
WHERE actor_type = ? AND actor_id = ? AND state_key = ?`,
		m.actorType, m.actorID, key,
	).Scan(&raw)
	if errors.Is(err, sql.ErrNoRows) {
		return actorrt.ErrStateNotFound
	}
	if err != nil {
		return fmt.Errorf("local: load state %q: %w", key, err)
	}
	if err := json.Unmarshal(raw, out); err != nil {
		return fmt.Errorf("local: decode state %q: %w", key, err)
	}
	return nil
}

func (m *SQLiteStateManager) readStaged(key string) (data []byte, found, deleted bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.stagedDeletes[key]; ok {
		return nil, false, true
	}
	write, ok := m.staged[key]
	if !ok {
		return nil, false, false
	}
	return bytes.Clone(write.data), true, false
}

func (m *SQLiteStateManager) Set(ctx context.Context, key string, val any) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if strings.TrimSpace(key) == "" {
		return errors.New("local: state key must not be blank")
	}
	raw, err := json.Marshal(val)
	if err != nil {
		return fmt.Errorf("local: encode state %q: %w", key, err)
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

func (m *SQLiteStateManager) Contains(ctx context.Context, key string) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	if strings.TrimSpace(key) == "" {
		return false, errors.New("local: state key must not be blank")
	}
	_, found, deleted := m.readStaged(key)
	if deleted {
		return false, nil
	}
	if found {
		return true, nil
	}
	var one int
	err := m.db.QueryRowContext(ctx, `
SELECT 1 FROM actor_state
WHERE actor_type = ? AND actor_id = ? AND state_key = ?`,
		m.actorType, m.actorID, key,
	).Scan(&one)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("local: check state %q: %w", key, err)
	}
	return true, nil
}

func (m *SQLiteStateManager) Save(ctx context.Context) error {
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
	writes, deletes := m.snapshotStaged()
	if len(writes) == 0 && len(deletes) == 0 {
		return nil
	}
	tx, err := m.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("local: begin state transaction: %w", err)
	}
	defer func() { _ = tx.Rollback() }()
	if err := m.applyDeletes(ctx, tx, deletes); err != nil {
		return err
	}
	if err := m.applyWrites(ctx, tx, writes); err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("local: commit state transaction: %w", err)
	}
	m.clearCommitted(writes, deletes)
	return nil
}

func newSaveGate() chan struct{} {
	gate := make(chan struct{}, 1)
	gate <- struct{}{}
	return gate
}

func (m *SQLiteStateManager) saveGateForSave() chan struct{} {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.saveGate == nil {
		m.saveGate = newSaveGate()
	}
	return m.saveGate
}

func (m *SQLiteStateManager) snapshotStaged() (map[string]stagedWrite, map[string]uint64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return maps.Clone(m.staged), maps.Clone(m.stagedDeletes)
}

func (m *SQLiteStateManager) applyDeletes(ctx context.Context, tx *sql.Tx, deletes map[string]uint64) error {
	for _, key := range slices.Sorted(maps.Keys(deletes)) {
		if _, err := tx.ExecContext(ctx, `
DELETE FROM actor_state
WHERE actor_type = ? AND actor_id = ? AND state_key = ?`,
			m.actorType, m.actorID, key); err != nil {
			return fmt.Errorf("local: delete state %q: %w", key, err)
		}
	}
	return nil
}

func (m *SQLiteStateManager) applyWrites(ctx context.Context, tx *sql.Tx, writes map[string]stagedWrite) error {
	updatedAt := time.Now().UTC().UnixMilli()
	for _, key := range slices.Sorted(maps.Keys(writes)) {
		write := writes[key]
		if _, err := tx.ExecContext(ctx, `
INSERT INTO actor_state (actor_type, actor_id, state_key, value_json, updated_at)
VALUES (?, ?, ?, ?, ?)
ON CONFLICT(actor_type, actor_id, state_key) DO UPDATE SET
    value_json = excluded.value_json,
    updated_at = excluded.updated_at`,
			m.actorType, m.actorID, key, write.data, updatedAt); err != nil {
			return fmt.Errorf("local: write state %q: %w", key, err)
		}
	}
	return nil
}

func (m *SQLiteStateManager) clearCommitted(writes map[string]stagedWrite, deletes map[string]uint64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for key, write := range writes {
		if current, ok := m.staged[key]; ok && current.gen == write.gen {
			delete(m.staged, key)
		}
	}
	for key, gen := range deletes {
		if current, ok := m.stagedDeletes[key]; ok && current == gen {
			delete(m.stagedDeletes, key)
		}
	}
}

func (m *SQLiteStateManager) Flush(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.staged = nil
	m.stagedDeletes = nil
	return nil
}

func (m *SQLiteStateManager) Remove(ctx context.Context, key string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if strings.TrimSpace(key) == "" {
		return errors.New("local: state key must not be blank")
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.nextGen++
	if m.stagedDeletes == nil {
		m.stagedDeletes = make(map[string]uint64)
	}
	m.stagedDeletes[key] = m.nextGen
	delete(m.staged, key)
	return nil
}
