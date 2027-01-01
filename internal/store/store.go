// Package store defines the database independent persistence contract.
package store

import (
	"context"
	"errors"
	"fmt"
	"math"
	"regexp"
	"strings"
	"sync"
	"time"

	"github.com/lonegunmanb/nerv/internal/actorrt"
)

var (
	ErrInvalidArgument = errors.New("store: invalid argument")
	ErrUnitNotFound    = errors.New("store: unit not found")
	ErrDriverNotFound  = errors.New("store: driver not found")
)

// UnitStatus describes the lifecycle of a managed unit.
type UnitStatus string

const (
	UnitStatusActive   UnitStatus = "ACTIVE"
	UnitStatusDormant  UnitStatus = "DORMANT"
	UnitStatusArchived UnitStatus = "ARCHIVED"
	UnitStatusResolved UnitStatus = "RESOLVED"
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
	DirPath      string     `json:"dir_path"`
	Visibility   Visibility `json:"visibility,omitempty"`
}

func (u UnitRecord) Validate() error {
	if strings.TrimSpace(u.UnitID) == "" {
		return fmt.Errorf("%w: unit ID must not be blank", ErrInvalidArgument)
	}
	if strings.TrimSpace(u.PlanRevision) == "" {
		return fmt.Errorf("%w: plan revision must not be blank", ErrInvalidArgument)
	}
	switch u.Status {
	case UnitStatusActive, UnitStatusDormant:
		if u.ArchivedAt != nil {
			return fmt.Errorf("%w: %s unit must not have archived_at", ErrInvalidArgument, strings.ToLower(string(u.Status)))
		}
	case UnitStatusArchived, UnitStatusResolved:
		if u.ArchivedAt == nil || u.ArchivedAt.IsZero() {
			return fmt.Errorf("%w: %s unit requires archived_at", ErrInvalidArgument, strings.ToLower(string(u.Status)))
		}
	default:
		return fmt.Errorf("%w: unknown unit status %q", ErrInvalidArgument, u.Status)
	}
	if u.AuthzEpoch == 0 || u.AuthzEpoch > math.MaxInt64 {
		return fmt.Errorf("%w: authz_epoch out of range", ErrInvalidArgument)
	}
	if u.CreatedAt.IsZero() || u.UpdatedAt.IsZero() {
		return fmt.Errorf("%w: unit timestamps must not be zero", ErrInvalidArgument)
	}
	if _, err := NormalizeDirPath(u.DirPath); err != nil {
		return err
	}
	if u.Visibility != "" && !validVisibility(u.Visibility) {
		return fmt.Errorf("%w: unknown unit visibility %q", ErrInvalidArgument, u.Visibility)
	}
	return nil
}

// ReminderRecord represents a durable reminder keyed by actor type, ID and name.
type ReminderRecord struct {
	ActorType string    `json:"actor_type"`
	ActorID   string    `json:"actor_id"`
	Name      string    `json:"name"`
	DueAt     time.Time `json:"due_at"`
	TickGen   uint64    `json:"tick_gen"` // Generation fence; zero for non-timeout reminders.
	UpdatedAt time.Time `json:"updated_at"`
}

func (r ReminderRecord) Validate() error {
	if strings.TrimSpace(r.ActorType) == "" {
		return fmt.Errorf("%w: reminder actor type must not be blank", ErrInvalidArgument)
	}
	if strings.TrimSpace(r.ActorID) == "" {
		return fmt.Errorf("%w: reminder actor ID must not be blank", ErrInvalidArgument)
	}
	if strings.TrimSpace(r.Name) == "" {
		return fmt.Errorf("%w: reminder name must not be blank", ErrInvalidArgument)
	}
	if r.TickGen > math.MaxInt64 {
		return fmt.Errorf("%w: reminder tick_gen out of range", ErrInvalidArgument)
	}
	if r.DueAt.IsZero() || r.UpdatedAt.IsZero() {
		return fmt.Errorf("%w: reminder timestamps must not be zero", ErrInvalidArgument)
	}
	return nil
}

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

// Visibility controls who can read a directory or unit.
type Visibility string

const (
	VisibilityPublic   Visibility = "public"
	VisibilityInternal Visibility = "internal"
	VisibilityPrivate  Visibility = "private"
)

// PrincipalType distinguishes user and agent grants.
type PrincipalType string

const (
	PrincipalUser  PrincipalType = "user"
	PrincipalAgent PrincipalType = "agent"
)

// Role represents the permission level of a grant.
type Role string

const (
	RoleViewer   Role = "viewer"
	RoleOperator Role = "operator"
	RoleOwner    Role = "owner"
)

// DirectoryRecord stores a directory's default visibility and inheritance fence.
type DirectoryRecord struct {
	Path       string     `json:"path"`
	Visibility Visibility `json:"visibility"`
	VaultFence bool       `json:"vault_fence"`
	CreatedAt  time.Time  `json:"created_at"`
	UpdatedAt  time.Time  `json:"updated_at"`
	ArchivedAt *time.Time `json:"archived_at,omitempty"`
}

// DirectoryGrant is keyed by directory path, principal type, and principal ID.
type DirectoryGrant struct {
	DirPath       string        `json:"dir_path"`
	PrincipalType PrincipalType `json:"principal_type"`
	PrincipalID   string        `json:"principal_id"`
	Role          Role          `json:"role"`
	CreatedAt     time.Time     `json:"created_at"`
}

// DirectoryStore persists directories and their grants.
type DirectoryStore interface {
	UpsertDirectory(ctx context.Context, rec DirectoryRecord) error
	GetDirectory(ctx context.Context, path string) (DirectoryRecord, bool, error)
	// ListDirectories returns a non-nil slice sorted by path.
	ListDirectories(ctx context.Context) ([]DirectoryRecord, error)
	UpsertGrant(ctx context.Context, grant DirectoryGrant) error
	DeleteGrant(ctx context.Context, dirPath string, pType PrincipalType, pID string) error
	// ListGrants returns a non-nil slice sorted by principal type, then principal ID.
	ListGrants(ctx context.Context, dirPath string) ([]DirectoryGrant, error)
}

var directorySegmentPattern = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9._-]{0,63}$`)

// NormalizeDirPath returns the canonical absolute directory path.
func NormalizeDirPath(raw string) (string, error) {
	path := strings.ReplaceAll(strings.TrimSpace(raw), `\`, "/")
	if path == "" || path == "/" {
		return "/", nil
	}
	if !strings.HasPrefix(path, "/") {
		return "", fmt.Errorf("%w: directory path %q must be absolute", ErrInvalidArgument, raw)
	}
	if strings.Contains(path, "//") {
		return "", fmt.Errorf("%w: directory path %q contains an empty segment", ErrInvalidArgument, raw)
	}
	path = strings.TrimSuffix(path, "/")
	if path == "" {
		return "/", nil
	}
	segments := strings.Split(strings.TrimPrefix(path, "/"), "/")
	if len(segments) == 0 || len(segments) > 8 {
		return "", fmt.Errorf("%w: directory path %q must have 1 to 8 segments", ErrInvalidArgument, raw)
	}
	for _, segment := range segments {
		if !directorySegmentPattern.MatchString(segment) || strings.Contains(segment, "..") || strings.HasSuffix(segment, ".") {
			return "", fmt.Errorf("%w: invalid directory segment %q", ErrInvalidArgument, segment)
		}
		if isWindowsReservedName(segment) {
			return "", fmt.Errorf("%w: reserved directory segment %q", ErrInvalidArgument, segment)
		}
	}
	return "/" + strings.Join(segments, "/"), nil
}

func isWindowsReservedName(segment string) bool {
	base := strings.ToUpper(strings.SplitN(segment, ".", 2)[0])
	switch base {
	case "CON", "PRN", "AUX", "NUL":
		return true
	}
	if len(base) == 4 && (strings.HasPrefix(base, "COM") || strings.HasPrefix(base, "LPT")) {
		return base[3] >= '1' && base[3] <= '9'
	}
	return false
}

func validVisibility(v Visibility) bool {
	switch v {
	case VisibilityPublic, VisibilityInternal, VisibilityPrivate:
		return true
	default:
		return false
	}
}

func validPrincipalType(p PrincipalType) bool {
	return p == PrincipalUser || p == PrincipalAgent
}

func validRole(r Role) bool {
	switch r {
	case RoleViewer, RoleOperator, RoleOwner:
		return true
	default:
		return false
	}
}

// Validate checks a directory record before persistence.
func (d DirectoryRecord) Validate() error {
	path, err := NormalizeDirPath(d.Path)
	if err != nil {
		return err
	}
	if !validVisibility(d.Visibility) {
		return fmt.Errorf("%w: unknown directory visibility %q", ErrInvalidArgument, d.Visibility)
	}
	if d.CreatedAt.IsZero() || d.UpdatedAt.IsZero() {
		return fmt.Errorf("%w: directory timestamps must not be zero", ErrInvalidArgument)
	}
	if d.ArchivedAt != nil && d.ArchivedAt.IsZero() {
		return fmt.Errorf("%w: directory archived_at must not be zero", ErrInvalidArgument)
	}
	if path == "/" && d.ArchivedAt != nil {
		return fmt.Errorf("%w: root directory cannot be archived", ErrInvalidArgument)
	}
	return nil
}

// Validate checks a directory grant before persistence.
func (g DirectoryGrant) Validate() error {
	if _, err := NormalizeDirPath(g.DirPath); err != nil {
		return err
	}
	if !validPrincipalType(g.PrincipalType) {
		return fmt.Errorf("%w: unknown principal type %q", ErrInvalidArgument, g.PrincipalType)
	}
	if strings.TrimSpace(g.PrincipalID) == "" {
		return fmt.Errorf("%w: principal ID must not be blank", ErrInvalidArgument)
	}
	if !validRole(g.Role) {
		return fmt.Errorf("%w: unknown role %q", ErrInvalidArgument, g.Role)
	}
	if g.CreatedAt.IsZero() {
		return fmt.Errorf("%w: grant created_at must not be zero", ErrInvalidArgument)
	}
	return nil
}

type Store interface {
	StateStore
	CursorStore
	UnitStore
	ReminderStore
	DirectoryStore
	Driver() string
	Close() error
}

type Opener func(ctx context.Context, dsn string) (Store, error)

// Registry is an instance of the driver registry.
type Registry struct {
	mu      sync.RWMutex
	openers map[string]Opener
}

func NewRegistry() *Registry {
	return &Registry{openers: make(map[string]Opener)}
}

func (r *Registry) Register(driver string, opener Opener) error {
	if strings.TrimSpace(driver) == "" {
		return fmt.Errorf("%w: driver name must not be blank", ErrInvalidArgument)
	}
	if opener == nil {
		return fmt.Errorf("%w: opener must not be nil", ErrInvalidArgument)
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.openers == nil {
		r.openers = make(map[string]Opener)
	}
	r.openers[driver] = opener
	return nil
}

func (r *Registry) Open(ctx context.Context, driver, dsn string) (Store, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	r.mu.RLock()
	opener := r.openers[driver]
	r.mu.RUnlock()
	if opener == nil {
		return nil, fmt.Errorf("%w: %q", ErrDriverNotFound, driver)
	}
	return opener(ctx, dsn)
}

func normalizeTime(t time.Time) time.Time {
	return t.UTC().Truncate(time.Microsecond)
}
