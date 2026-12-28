package actorrt

import (
	"bytes"
	"context"
	"encoding/json"
	"sync"
	"time"
)

type MemStateManager struct {
	mu            sync.Mutex
	committed     map[string][]byte
	staged        map[string][]byte
	stagedDeletes map[string]struct{}
	failNextSave  error
	failNextGet   error
	saveCount     int
	flushCount    int
}

func (m *MemStateManager) Get(ctx context.Context, key string, out any) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	m.mu.Lock()
	if m.failNextGet != nil {
		err := m.failNextGet
		m.failNextGet = nil
		m.mu.Unlock()
		return err
	}
	if _, deleted := m.stagedDeletes[key]; deleted {
		m.mu.Unlock()
		return ErrStateNotFound
	}
	raw, exists := m.staged[key]
	if !exists {
		raw, exists = m.committed[key]
	}
	if !exists {
		m.mu.Unlock()
		return ErrStateNotFound
	}
	encoded := bytes.Clone(raw)
	m.mu.Unlock()
	return json.Unmarshal(encoded, out)
}

func (m *MemStateManager) Set(ctx context.Context, key string, val any) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	raw, err := json.Marshal(val)
	if err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.staged == nil {
		m.staged = make(map[string][]byte)
	}
	m.staged[key] = raw
	delete(m.stagedDeletes, key)
	return nil
}

func (m *MemStateManager) Contains(ctx context.Context, key string) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, deleted := m.stagedDeletes[key]; deleted {
		return false, nil
	}
	if _, exists := m.staged[key]; exists {
		return true, nil
	}
	_, exists := m.committed[key]
	return exists, nil
}

func (m *MemStateManager) Save(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.saveCount++
	if m.failNextSave != nil {
		err := m.failNextSave
		m.failNextSave = nil
		return err
	}
	if m.committed == nil {
		m.committed = make(map[string][]byte)
	}
	for key, raw := range m.staged {
		m.committed[key] = raw
	}
	for key := range m.stagedDeletes {
		delete(m.committed, key)
	}
	m.staged = nil
	m.stagedDeletes = nil
	return nil
}

func (m *MemStateManager) Flush(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.flushCount++
	m.staged = nil
	m.stagedDeletes = nil
	return nil
}

func (m *MemStateManager) discardStaged() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.staged = nil
	m.stagedDeletes = nil
}

func (m *MemStateManager) Remove(ctx context.Context, key string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.stagedDeletes == nil {
		m.stagedDeletes = make(map[string]struct{})
	}
	delete(m.staged, key)
	m.stagedDeletes[key] = struct{}{}
	return nil
}

func (m *MemStateManager) FailNextSave(err error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.failNextSave = err
}

func (m *MemStateManager) FailNextGet(err error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.failNextGet = err
}

func (m *MemStateManager) FlushCount() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.flushCount
}

func (m *MemStateManager) SaveCount() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.saveCount
}

type reminderID struct {
	actorType string
	actorID   string
	name      string
}

type MemReminderScheduler struct {
	ScheduledCount int
	CanceledCount  int

	mu               sync.Mutex
	active           map[reminderID]time.Duration
	failNextSchedule error
	failNextCancel   error
}

func (m *MemReminderScheduler) Schedule(ctx context.Context, actorType, actorID, name string, ttl time.Duration) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.failNextSchedule != nil {
		err := m.failNextSchedule
		m.failNextSchedule = nil
		return err
	}
	if m.active == nil {
		m.active = make(map[reminderID]time.Duration)
	}
	m.active[reminderID{actorType: actorType, actorID: actorID, name: name}] = ttl
	m.ScheduledCount++
	return nil
}

func (m *MemReminderScheduler) Cancel(ctx context.Context, actorType, actorID, name string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.failNextCancel != nil {
		err := m.failNextCancel
		m.failNextCancel = nil
		return err
	}
	delete(m.active, reminderID{actorType: actorType, actorID: actorID, name: name})
	m.CanceledCount++
	return nil
}

func (m *MemReminderScheduler) FailNextSchedule(err error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.failNextSchedule = err
}

func (m *MemReminderScheduler) FailNextCancel(err error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.failNextCancel = err
}

type MemHarness[TActor any] struct {
	mu      sync.Mutex
	factory func(actorID string, sm *MemStateManager) TActor
	states  map[string]*MemStateManager
	actors  map[string]TActor
}

func NewMemHarness[TActor any](factory func(actorID string, sm *MemStateManager) TActor) *MemHarness[TActor] {
	return &MemHarness[TActor]{
		factory: factory,
		states:  make(map[string]*MemStateManager),
		actors:  make(map[string]TActor),
	}
}

func (h *MemHarness[TActor]) GetOrCreate(actorID string) TActor {
	h.mu.Lock()
	defer h.mu.Unlock()
	if actor, ok := h.actors[actorID]; ok {
		return actor
	}
	if h.actors == nil {
		h.actors = make(map[string]TActor)
	}
	actor := h.factory(actorID, h.stateLocked(actorID))
	h.actors[actorID] = actor
	return actor
}

func (h *MemHarness[TActor]) State(actorID string) *MemStateManager {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.stateLocked(actorID)
}

func (h *MemHarness[TActor]) DropCache(actorID string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	delete(h.actors, actorID)
	if state, ok := h.states[actorID]; ok {
		state.discardStaged()
	}
}

func (h *MemHarness[TActor]) stateLocked(actorID string) *MemStateManager {
	if h.states == nil {
		h.states = make(map[string]*MemStateManager)
	}
	state, ok := h.states[actorID]
	if !ok {
		state = &MemStateManager{}
		h.states[actorID] = state
	}
	return state
}
