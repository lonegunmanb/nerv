// Package watch manages single-file nerv watches.
package watch

import (
	"context"
	"errors"
	"time"

	"github.com/lonegunmanb/nerv/internal/lang"
	"github.com/lonegunmanb/nerv/internal/store"
)

var (
	ErrInvalidUnitID      = errors.New("watch: invalid unit ID")
	ErrWatchAlreadyExists = errors.New("watch: unit already exists")
	ErrWatchNotFound      = errors.New("watch: unit not found")
	ErrNilLoader          = errors.New("watch: loader is nil")
	errPending            = errors.New("watch: pending implementation")
)

type UnitLoader interface {
	LoadUnit(ctx context.Context, unitID, sourcePath string, plan *lang.CompiledPlan) error
	UnloadUnit(ctx context.Context, unitID, reason string) error
}

type WatchEntry struct {
	UnitID       string           `json:"unit_id"`
	PlanRevision string           `json:"plan_revision"`
	Status       store.UnitStatus `json:"status"`
	SourcePath   string           `json:"source_path"`
	RetireReason string           `json:"retire_reason,omitempty"`
	AuthzEpoch   uint64           `json:"authz_epoch"`
	CreatedAt    time.Time        `json:"created_at"`
	UpdatedAt    time.Time        `json:"updated_at"`
	ArchivedAt   *time.Time       `json:"archived_at,omitempty"`
}

type ManagerOptions struct {
	RootDir    string
	Units      store.UnitStore
	Registry   *lang.SchemaRegistry
	Loader     UnitLoader
	NibEnabled bool
	Now        func() time.Time
}

// Manager is the signature scaffold for Slice 028.
type Manager struct{}

func ValidateUnitID(string) error { return errPending }

func NewManager(ManagerOptions) (*Manager, error) { return &Manager{}, nil }

func (*Manager) Add(context.Context, string, string) (WatchEntry, error) {
	return WatchEntry{}, errPending
}

func (*Manager) SyncActive(context.Context) ([]WatchEntry, error) { return nil, errPending }

func (*Manager) Archive(context.Context, string, string) error { return errPending }

func (*Manager) List(context.Context) ([]WatchEntry, error) { return nil, errPending }
