package store

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/lonegunmanb/nerv/internal/actorrt"
)

type actorKey struct {
	actorType string
	actorID   string
}

type reminderKey struct {
	actorType string
	actorID   string
	name      string
}

type directoryGrantKey struct {
	dirPath       string
	principalType PrincipalType
	principalID   string
}

// MemStore is the in-memory backend.
type MemStore struct {
	mu          sync.Mutex
	committed   map[actorKey]map[string][]byte
	cursors     map[string]string
	units       map[string]UnitRecord
	reminders   map[reminderKey]ReminderRecord
	directories map[string]DirectoryRecord
	grants      map[directoryGrantKey]DirectoryGrant
}

var _ Store = (*MemStore)(nil)

func NewMemStore() *MemStore {
	now := normalizeTime(time.Now())
	return &MemStore{
		committed: make(map[actorKey]map[string][]byte),
		cursors:   make(map[string]string),
		units:     make(map[string]UnitRecord),
		reminders: make(map[reminderKey]ReminderRecord),
		directories: map[string]DirectoryRecord{
			"/": {Path: "/", Visibility: VisibilityInternal, CreatedAt: now, UpdatedAt: now},
		},
		grants: make(map[directoryGrantKey]DirectoryGrant),
	}
}

func (*MemStore) Driver() string { return "memory" }
func (*MemStore) Close() error   { return nil }

func (s *MemStore) StateManager(actorType, actorID string) (actorrt.StateManager, error) {
	if strings.TrimSpace(actorType) == "" {
		return nil, fmt.Errorf("%w: actor type must not be blank", ErrInvalidArgument)
	}
	if strings.TrimSpace(actorID) == "" {
		return nil, fmt.Errorf("%w: actor ID must not be blank", ErrInvalidArgument)
	}
	return &memStateManager{store: s, actorType: actorType, actorID: actorID}, nil
}

func (s *MemStore) ListActors(ctx context.Context, actorType string) ([]string, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if strings.TrimSpace(actorType) == "" {
		return nil, fmt.Errorf("%w: actor type must not be blank", ErrInvalidArgument)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	ids := make([]string, 0)
	for key, state := range s.committed {
		if key.actorType == actorType && len(state) > 0 {
			ids = append(ids, key.actorID)
		}
	}
	sort.Strings(ids)
	return ids, nil
}

func (s *MemStore) LoadCursor(ctx context.Context, collectorID string) (string, bool, error) {
	if err := ctx.Err(); err != nil {
		return "", false, err
	}
	if strings.TrimSpace(collectorID) == "" {
		return "", false, fmt.Errorf("%w: collector ID must not be blank", ErrInvalidArgument)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	cursor, found := s.cursors[collectorID]
	return cursor, found, nil
}

func (s *MemStore) SaveCursor(ctx context.Context, collectorID, cursor string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if strings.TrimSpace(collectorID) == "" {
		return fmt.Errorf("%w: collector ID must not be blank", ErrInvalidArgument)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.cursors == nil {
		s.cursors = make(map[string]string)
	}
	s.cursors[collectorID] = cursor
	return nil
}

func (s *MemStore) UpsertUnit(ctx context.Context, rec UnitRecord) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := rec.Validate(); err != nil {
		return err
	}
	rec = normalizeUnitRecord(rec)
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.units == nil {
		s.units = make(map[string]UnitRecord)
	}
	if existing, ok := s.units[rec.UnitID]; ok {
		rec.CreatedAt = existing.CreatedAt
	}
	s.units[rec.UnitID] = cloneUnitRecord(rec)
	return nil
}

func (s *MemStore) GetUnit(ctx context.Context, unitID string) (UnitRecord, bool, error) {
	if err := ctx.Err(); err != nil {
		return UnitRecord{}, false, err
	}
	if strings.TrimSpace(unitID) == "" {
		return UnitRecord{}, false, fmt.Errorf("%w: unit ID must not be blank", ErrInvalidArgument)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	rec, found := s.units[unitID]
	if !found {
		return UnitRecord{}, false, nil
	}
	return cloneUnitRecord(normalizeUnitRecord(rec)), true, nil
}

func (s *MemStore) ListUnits(ctx context.Context) ([]UnitRecord, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	units := make([]UnitRecord, 0, len(s.units))
	for _, rec := range s.units {
		units = append(units, cloneUnitRecord(normalizeUnitRecord(rec)))
	}
	sort.Slice(units, func(i, j int) bool { return units[i].UnitID < units[j].UnitID })
	return units, nil
}

func (s *MemStore) ArchiveUnit(ctx context.Context, unitID, reason string, archivedAt time.Time) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if strings.TrimSpace(unitID) == "" {
		return fmt.Errorf("%w: unit ID must not be blank", ErrInvalidArgument)
	}
	if archivedAt.IsZero() {
		return fmt.Errorf("%w: archive time must not be zero", ErrInvalidArgument)
	}
	normalizedAt := normalizeTime(archivedAt)
	s.mu.Lock()
	defer s.mu.Unlock()
	rec, found := s.units[unitID]
	if !found {
		return fmt.Errorf("%w: %q", ErrUnitNotFound, unitID)
	}
	if rec.Status == UnitStatusArchived {
		return nil
	}
	rec.Status = UnitStatusArchived
	rec.RetireReason = reason
	rec.ArchivedAt = &normalizedAt
	rec.UpdatedAt = normalizedAt
	s.units[unitID] = cloneUnitRecord(rec)
	return nil
}

func (s *MemStore) UpsertReminder(ctx context.Context, rec ReminderRecord) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := rec.Validate(); err != nil {
		return err
	}
	rec = normalizeReminderRecord(rec)
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.reminders == nil {
		s.reminders = make(map[reminderKey]ReminderRecord)
	}
	key := reminderKey{actorType: rec.ActorType, actorID: rec.ActorID, name: rec.Name}
	s.reminders[key] = rec
	return nil
}

func (s *MemStore) DeleteReminder(ctx context.Context, actorType, actorID, name string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if strings.TrimSpace(actorType) == "" {
		return fmt.Errorf("%w: actor type must not be blank", ErrInvalidArgument)
	}
	if strings.TrimSpace(actorID) == "" {
		return fmt.Errorf("%w: actor ID must not be blank", ErrInvalidArgument)
	}
	if strings.TrimSpace(name) == "" {
		return fmt.Errorf("%w: reminder name must not be blank", ErrInvalidArgument)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.reminders, reminderKey{actorType: actorType, actorID: actorID, name: name})
	return nil
}

func (s *MemStore) ListDueReminders(ctx context.Context, now time.Time) ([]ReminderRecord, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if now.IsZero() {
		return nil, fmt.Errorf("%w: due cutoff must not be zero", ErrInvalidArgument)
	}
	cutoff := normalizeTime(now)
	s.mu.Lock()
	defer s.mu.Unlock()
	due := make([]ReminderRecord, 0)
	for _, rec := range s.reminders {
		if !rec.DueAt.After(cutoff) {
			due = append(due, rec)
		}
	}
	sort.Slice(due, func(i, j int) bool {
		if !due[i].DueAt.Equal(due[j].DueAt) {
			return due[i].DueAt.Before(due[j].DueAt)
		}
		if due[i].ActorType != due[j].ActorType {
			return due[i].ActorType < due[j].ActorType
		}
		if due[i].ActorID != due[j].ActorID {
			return due[i].ActorID < due[j].ActorID
		}
		return due[i].Name < due[j].Name
	})
	return due, nil
}

type memStateManager struct {
	store     *MemStore
	actorType string
	actorID   string

	mu            sync.Mutex
	staged        map[string][]byte
	stagedDeletes map[string]struct{}
}

var _ actorrt.StateManager = (*memStateManager)(nil)

func (m *memStateManager) Get(ctx context.Context, key string, out any) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if strings.TrimSpace(key) == "" {
		return fmt.Errorf("%w: state key must not be blank", ErrInvalidArgument)
	}
	if out == nil {
		return fmt.Errorf("%w: state destination must not be nil", ErrInvalidArgument)
	}
	raw, found, deleted := m.readStaged(key)
	if deleted {
		return actorrt.ErrStateNotFound
	}
	if !found {
		raw, found = m.store.readCommitted(m.actorKey(), key)
	}
	if !found {
		return actorrt.ErrStateNotFound
	}
	if err := json.Unmarshal(raw, out); err != nil {
		return fmt.Errorf("store: decode state %q: %w", key, err)
	}
	return nil
}

func (m *memStateManager) Set(ctx context.Context, key string, val any) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if strings.TrimSpace(key) == "" {
		return fmt.Errorf("%w: state key must not be blank", ErrInvalidArgument)
	}
	raw, err := json.Marshal(val)
	if err != nil {
		return fmt.Errorf("store: encode state %q: %w", key, err)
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

func (m *memStateManager) Contains(ctx context.Context, key string) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	if strings.TrimSpace(key) == "" {
		return false, fmt.Errorf("%w: state key must not be blank", ErrInvalidArgument)
	}
	_, found, deleted := m.readStaged(key)
	if deleted {
		return false, nil
	}
	if found {
		return true, nil
	}
	_, found = m.store.readCommitted(m.actorKey(), key)
	return found, nil
}

func (m *memStateManager) Save(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if len(m.staged) == 0 && len(m.stagedDeletes) == 0 {
		return nil
	}
	m.store.mu.Lock()
	defer m.store.mu.Unlock()
	key := m.actorKey()
	if m.store.committed == nil {
		m.store.committed = make(map[actorKey]map[string][]byte)
	}
	state := m.store.committed[key]
	if len(m.staged) > 0 && state == nil {
		state = make(map[string][]byte)
		m.store.committed[key] = state
	}
	for stateKey, raw := range m.staged {
		state[stateKey] = bytes.Clone(raw)
	}
	for stateKey := range m.stagedDeletes {
		delete(state, stateKey)
	}
	if len(state) == 0 {
		delete(m.store.committed, key)
	}
	m.staged = nil
	m.stagedDeletes = nil
	return nil
}

func (m *memStateManager) Flush(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.staged = nil
	m.stagedDeletes = nil
	return nil
}

func (m *memStateManager) Remove(ctx context.Context, key string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if strings.TrimSpace(key) == "" {
		return fmt.Errorf("%w: state key must not be blank", ErrInvalidArgument)
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.staged, key)
	if m.stagedDeletes == nil {
		m.stagedDeletes = make(map[string]struct{})
	}
	m.stagedDeletes[key] = struct{}{}
	return nil
}

func (m *memStateManager) actorKey() actorKey {
	return actorKey{actorType: m.actorType, actorID: m.actorID}
}

func (m *memStateManager) readStaged(key string) ([]byte, bool, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, deleted := m.stagedDeletes[key]; deleted {
		return nil, false, true
	}
	raw, found := m.staged[key]
	if !found {
		return nil, false, false
	}
	return bytes.Clone(raw), true, false
}

func (s *MemStore) readCommitted(key actorKey, stateKey string) ([]byte, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	raw, found := s.committed[key][stateKey]
	if !found {
		return nil, false
	}
	return bytes.Clone(raw), true
}

func cloneUnitRecord(rec UnitRecord) UnitRecord {
	if rec.ArchivedAt != nil {
		archived := *rec.ArchivedAt
		rec.ArchivedAt = &archived
	}
	return rec
}

func normalizeUnitRecord(rec UnitRecord) UnitRecord {
	rec.CreatedAt = normalizeTime(rec.CreatedAt)
	rec.UpdatedAt = normalizeTime(rec.UpdatedAt)
	if rec.ArchivedAt != nil {
		archived := normalizeTime(*rec.ArchivedAt)
		rec.ArchivedAt = &archived
	}
	if path, err := NormalizeDirPath(rec.DirPath); err == nil {
		rec.DirPath = path
	}
	return rec
}

func normalizeReminderRecord(rec ReminderRecord) ReminderRecord {
	rec.DueAt = normalizeTime(rec.DueAt)
	rec.UpdatedAt = normalizeTime(rec.UpdatedAt)
	return rec
}

func (s *MemStore) UpsertDirectory(ctx context.Context, rec DirectoryRecord) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := rec.Validate(); err != nil {
		return err
	}
	rec = normalizeDirectoryRecord(rec)
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.directories == nil {
		s.directories = make(map[string]DirectoryRecord)
	}
	if existing, ok := s.directories[rec.Path]; ok {
		rec.CreatedAt = existing.CreatedAt
	}
	s.directories[rec.Path] = cloneDirectoryRecord(rec)
	return nil
}

func (s *MemStore) GetDirectory(ctx context.Context, path string) (DirectoryRecord, bool, error) {
	if err := ctx.Err(); err != nil {
		return DirectoryRecord{}, false, err
	}
	normalized, err := NormalizeDirPath(path)
	if err != nil {
		return DirectoryRecord{}, false, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	rec, found := s.directories[normalized]
	if !found {
		return DirectoryRecord{}, false, nil
	}
	return cloneDirectoryRecord(rec), true, nil
}

func (s *MemStore) ListDirectories(ctx context.Context) ([]DirectoryRecord, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	records := make([]DirectoryRecord, 0, len(s.directories))
	for _, rec := range s.directories {
		records = append(records, cloneDirectoryRecord(rec))
	}
	sort.Slice(records, func(i, j int) bool { return records[i].Path < records[j].Path })
	return records, nil
}

func (s *MemStore) UpsertGrant(ctx context.Context, grant DirectoryGrant) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := grant.Validate(); err != nil {
		return err
	}
	grant = normalizeGrantRecord(grant)
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.grants == nil {
		s.grants = make(map[directoryGrantKey]DirectoryGrant)
	}
	key := directoryGrantKey{dirPath: grant.DirPath, principalType: grant.PrincipalType, principalID: grant.PrincipalID}
	if existing, ok := s.grants[key]; ok {
		grant.CreatedAt = existing.CreatedAt
	}
	s.grants[key] = grant
	return nil
}

func (s *MemStore) DeleteGrant(ctx context.Context, dirPath string, pType PrincipalType, pID string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	normalized, err := NormalizeDirPath(dirPath)
	if err != nil {
		return err
	}
	if !validPrincipalType(pType) {
		return fmt.Errorf("%w: unknown principal type %q", ErrInvalidArgument, pType)
	}
	if strings.TrimSpace(pID) == "" {
		return fmt.Errorf("%w: principal ID must not be blank", ErrInvalidArgument)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.grants, directoryGrantKey{dirPath: normalized, principalType: pType, principalID: pID})
	return nil
}

func (s *MemStore) ListGrants(ctx context.Context, dirPath string) ([]DirectoryGrant, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	normalized, err := NormalizeDirPath(dirPath)
	if err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	grants := make([]DirectoryGrant, 0)
	for key, grant := range s.grants {
		if key.dirPath == normalized {
			grants = append(grants, grant)
		}
	}
	sort.Slice(grants, func(i, j int) bool {
		if grants[i].PrincipalType != grants[j].PrincipalType {
			return grants[i].PrincipalType < grants[j].PrincipalType
		}
		return grants[i].PrincipalID < grants[j].PrincipalID
	})
	return grants, nil
}

func normalizeDirectoryRecord(rec DirectoryRecord) DirectoryRecord {
	if path, err := NormalizeDirPath(rec.Path); err == nil {
		rec.Path = path
	}
	rec.CreatedAt = normalizeTime(rec.CreatedAt)
	rec.UpdatedAt = normalizeTime(rec.UpdatedAt)
	if rec.ArchivedAt != nil {
		archived := normalizeTime(*rec.ArchivedAt)
		rec.ArchivedAt = &archived
	}
	return rec
}

func cloneDirectoryRecord(rec DirectoryRecord) DirectoryRecord {
	if rec.ArchivedAt != nil {
		archived := *rec.ArchivedAt
		rec.ArchivedAt = &archived
	}
	return rec
}

func normalizeGrantRecord(grant DirectoryGrant) DirectoryGrant {
	if path, err := NormalizeDirPath(grant.DirPath); err == nil {
		grant.DirPath = path
	}
	grant.CreatedAt = normalizeTime(grant.CreatedAt)
	return grant
}
