// Package store defines the database independent persistence contract.
package store

import (
	"context"
	"errors"
	"time"

	"github.com/lonegunmanb/nerv/internal/actorrt"
)

var (
	ErrInvalidArgument = errors.New("store: invalid argument")
	ErrUnitNotFound    = errors.New("store: unit not found")
	ErrDriverNotFound  = errors.New("store: driver not found")

	errPendingImplementation = errors.New("store: pending implementation")
)

// UnitStatus describes the lifecycle of a managed unit.
type UnitStatus string

const (
	UnitStatusActive   UnitStatus = "ACTIVE"
	UnitStatusArchived UnitStatus = "ARCHIVED"
)

// UnitRecord represents a managed unit. Stores normalize times to UTC microseconds.
type UnitRecord struct {
	UnitID       string     `json:"unit_id"`
	PlanRevision string     `json:"plan_revision"`
	SourcePath   string     `json:"source_path"`
	Status       UnitStatus `json:"status"`
	RetireReason string     `json:"retire_reason,omitempty"`
	AuthzEpoch   uint64     `json:"authz_epoch"`
	CreatedAt    time.Time  `json:"created_at"`
	UpdatedAt    time.Time  `json:"updated_at"`
	ArchivedAt   *time.Time `json:"archived_at,omitempty"`
}

func (UnitRecord) Validate() error { return errPendingImplementation }

// ReminderRecord represents a durable reminder keyed by actor type, ID and name.
type ReminderRecord struct {
	ActorType string    `json:"actor_type"`
	ActorID   string    `json:"actor_id"`
	Name      string    `json:"name"`
	DueAt     time.Time `json:"due_at"`
	TickGen   uint64    `json:"tick_gen"` // Generation fence; zero for non-timeout reminders.
	UpdatedAt time.Time `json:"updated_at"`
}

func (ReminderRecord) Validate() error { return errPendingImplementation }

type StateStore interface {
	StateManager(actorType, actorID string) (actorrt.StateManager, error)
	// ListActors returns sorted, distinct IDs with committed state, in a non-nil slice.
	ListActors(ctx context.Context, actorType string) ([]string, error)
}

type CursorStore interface {
	LoadCursor(ctx context.Context, collectorID string) (string, bool, error)
	SaveCursor(ctx context.Context, collectorID, cursor string) error
}

type UnitStore interface {
	UpsertUnit(ctx context.Context, rec UnitRecord) error
	GetUnit(ctx context.Context, unitID string) (UnitRecord, bool, error)
	// ListUnits returns records sorted by UnitID, in a non-nil slice.
	ListUnits(ctx context.Context) ([]UnitRecord, error)
	ArchiveUnit(ctx context.Context, unitID, reason string, archivedAt time.Time) error
}

type ReminderStore interface {
	UpsertReminder(ctx context.Context, rec ReminderRecord) error
	DeleteReminder(ctx context.Context, actorType, actorID, name string) error
	// ListDueReminders returns DueAt <= now in a non-nil slice sorted by DueAt, ActorType, ActorID, Name.
	ListDueReminders(ctx context.Context, now time.Time) ([]ReminderRecord, error)
}

type Store interface {
	StateStore
	CursorStore
	UnitStore
	ReminderStore
	Driver() string
	Close() error
}

type Opener func(ctx context.Context, dsn string) (Store, error)

// Registry is an instance of the driver registry.
type Registry struct{}

func NewRegistry() *Registry { return &Registry{} }

func (*Registry) Register(string, Opener) error { return errPendingImplementation }

func (*Registry) Open(context.Context, string, string) (Store, error) {
	return nil, errPendingImplementation
}
