// Package watch manages single-file nerv watches.
package watch

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/lonegunmanb/nerv/internal/lang"
	"github.com/lonegunmanb/nerv/internal/store"
)

var (
	ErrInvalidUnitID      = errors.New("watch: invalid unit ID")
	ErrWatchAlreadyExists = errors.New("watch: unit already exists")
	ErrWatchNotFound      = errors.New("watch: unit not found")
	ErrNilLoader          = errors.New("watch: loader is nil")
)

const (
	activeDirName   = "active"
	archivedDirName = "archived"
	stagingDirName  = ".staging"
	claimsDirName   = ".claims"
	metaSuffix      = ".meta.json"
	claimSuffix     = ".claim"
	detachTimeout   = 10 * time.Second
	addRollbackWhy  = "watch add rollback"
)

var unitIDPattern = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9._-]{0,63}$`)

var reservedDeviceNames = map[string]struct{}{
	"CON": {}, "PRN": {}, "AUX": {}, "NUL": {},
	"COM1": {}, "COM2": {}, "COM3": {}, "COM4": {}, "COM5": {}, "COM6": {}, "COM7": {}, "COM8": {}, "COM9": {},
	"LPT1": {}, "LPT2": {}, "LPT3": {}, "LPT4": {}, "LPT5": {}, "LPT6": {}, "LPT7": {}, "LPT8": {}, "LPT9": {},
}

var activeClaimRegistry = struct {
	mu     sync.Mutex
	tokens map[string]uint64
	next   uint64
}{tokens: make(map[string]uint64), next: uint64(time.Now().UnixNano())}

var processStart = time.Now()

type UnitLoader interface {
	LoadUnit(ctx context.Context, unitID, sourcePath string, plan *lang.CompiledPlan) error
	UnloadUnit(ctx context.Context, unitID, reason string) error
}

type WatchEntry struct {
	DirPath      string           `json:"dir_path"`
	Visibility   store.Visibility `json:"visibility,omitempty"`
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
	ModuleResolver lang.ModuleResolver
	Dirs           store.DirectoryStore
	RootDir        string
	Units          store.UnitStore
	Registry       *lang.SchemaRegistry
	Loader         UnitLoader
	NibEnabled     bool
	Now            func() time.Time
}

type Manager struct {
	rootDir        string
	units          store.UnitStore
	reg            *lang.SchemaRegistry
	loader         UnitLoader
	moduleResolver lang.ModuleResolver
	nibEnabled     bool
	now            func() time.Time
	opSem          chan struct{}
	tmpSeq         atomic.Uint64

	mu     sync.Mutex
	loaded map[string]bool
}

type archiveMetadata struct {
	RetireReason string    `json:"retire_reason"`
	ArchivedAt   time.Time `json:"archived_at"`
}

type claimInfo struct {
	PID       int       `json:"pid"`
	Token     uint64    `json:"token"`
	CreatedAt time.Time `json:"created_at"`
}

type activationOutcome struct {
	rec    store.UnitRecord
	loaded bool
	unload bool
	err    error
}

func ValidateUnitID(id string) error {
	if !unitIDPattern.MatchString(id) || strings.Contains(id, "..") || strings.HasSuffix(id, ".") {
		return fmt.Errorf("%w: %q", ErrInvalidUnitID, id)
	}
	device := strings.ToUpper(strings.SplitN(id, ".", 2)[0])
	if _, reserved := reservedDeviceNames[device]; reserved {
		return fmt.Errorf("%w: %q", ErrInvalidUnitID, id)
	}
	return nil
}

func NewManager(opts ManagerOptions) (*Manager, error) {
	if strings.TrimSpace(opts.RootDir) == "" {
		return nil, errors.New("watch: root directory must not be blank")
	}
	if isNilValue(opts.Units) {
		return nil, errors.New("watch: unit store must not be nil")
	}
	if opts.Registry == nil {
		return nil, errors.New("watch: schema registry must not be nil")
	}
	if isNilValue(opts.Loader) {
		opts.Loader = nil
	}
	now := opts.Now
	if now == nil {
		now = time.Now
	}
	return &Manager{
		rootDir:        filepath.Clean(opts.RootDir),
		units:          opts.Units,
		reg:            opts.Registry,
		loader:         opts.Loader,
		moduleResolver: opts.ModuleResolver,
		nibEnabled:     opts.NibEnabled,
		now:            now,
		opSem:          make(chan struct{}, 1),
		loaded:         make(map[string]bool),
	}, nil
}

// AddOptions specifies the source and placement of a watch.
type AddOptions struct {
	SourcePath string
	UnitID     string
	DirPath    string
	Visibility store.Visibility
}

func (m *Manager) Add(ctx context.Context, srcPath, unitID string) (WatchEntry, error) {
	return m.AddWithOptions(ctx, AddOptions{SourcePath: srcPath, UnitID: unitID, DirPath: "/"})
}

func (m *Manager) AddWithOptions(ctx context.Context, opts AddOptions) (WatchEntry, error) {
	if err := m.acquireOp(ctx); err != nil {
		return WatchEntry{}, err
	}
	entry, unloadID, err := m.addWithOptionsWithinOp(ctx, opts)
	m.releaseOp()
	if unloadID != "" {
		err = errors.Join(err, m.compensateUnload(ctx, unloadID, addRollbackWhy))
	}
	return entry, err
}

func (m *Manager) MoveUnit(ctx context.Context, unitID, targetDirPath string) (WatchEntry, error) {
	if err := m.acquireOp(ctx); err != nil {
		return WatchEntry{}, err
	}
	defer m.releaseOp()
	if err := ValidateUnitID(unitID); err != nil {
		return WatchEntry{}, err
	}
	targetDir, err := store.NormalizeDirPath(targetDirPath)
	if err != nil {
		return WatchEntry{}, fmt.Errorf("watch: invalid target directory %q: %w", targetDirPath, err)
	}
	rec, found, err := m.units.GetUnit(ctx, unitID)
	if err != nil {
		return WatchEntry{}, err
	}
	if !found {
		return WatchEntry{}, fmt.Errorf("%w: %q", ErrWatchNotFound, unitID)
	}
	if rec.Status != store.UnitStatusActive {
		return WatchEntry{}, fmt.Errorf("watch: cannot move unit %q with status %s", unitID, rec.Status)
	}
	root, err := m.openRoot()
	if err != nil {
		return WatchEntry{}, err
	}
	defer func() { _ = root.Close() }()
	srcRel, srcExists, err := m.resolveActiveRel(root, rec, unitID)
	if err != nil {
		return WatchEntry{}, err
	}
	if !srcExists {
		return WatchEntry{}, fmt.Errorf("%w: active source for %q", ErrWatchNotFound, unitID)
	}
	targetRel, err := activeRelPath(targetDir, unitID)
	if err != nil {
		return WatchEntry{}, err
	}
	if targetRel == srcRel {
		return entryFromRecord(rec), nil
	}
	targetExists, err := rootExists(root, targetRel)
	if err != nil {
		return WatchEntry{}, err
	}
	if targetExists {
		return WatchEntry{}, fmt.Errorf("%w: %q (move destination exists)", ErrWatchAlreadyExists, unitID)
	}
	if err := root.MkdirAll(filepath.Dir(targetRel), 0o700); err != nil {
		return WatchEntry{}, fmt.Errorf("watch: create move destination %q: %w", filepath.Dir(targetRel), err)
	}
	if err := root.Rename(srcRel, targetRel); err != nil {
		return WatchEntry{}, fmt.Errorf("watch: move unit %q to %q: %w", unitID, targetDir, err)
	}
	pruneEmptyActiveParents(root, srcRel)
	activePath, err := activeFilePath(m.rootDir, targetDir, unitID)
	if err != nil {
		_ = root.Rename(targetRel, srcRel)
		return WatchEntry{}, err
	}
	rec.DirPath = targetDir
	rec.SourcePath = activePath
	rec.UpdatedAt = m.nowUTC()
	if err := m.units.UpsertUnit(ctx, rec); err != nil {
		_ = root.Rename(targetRel, srcRel)
		pruneEmptyActiveParents(root, targetRel)
		return WatchEntry{}, fmt.Errorf("watch: persist moved unit %q: %w", unitID, err)
	}
	return entryFromRecord(rec), nil
}

func (m *Manager) addWithOptionsWithinOp(ctx context.Context, opts AddOptions) (WatchEntry, string, error) {
	id, err := resolveAddUnitID(opts.SourcePath, opts.UnitID)
	if err != nil {
		return WatchEntry{}, "", err
	}
	dirPath, err := store.NormalizeDirPath(opts.DirPath)
	if err != nil {
		return WatchEntry{}, "", fmt.Errorf("watch: invalid directory %q: %w", opts.DirPath, err)
	}
	if opts.Visibility != "" && !validVisibility(opts.Visibility) {
		return WatchEntry{}, "", fmt.Errorf("%w: unknown visibility %q", store.ErrInvalidArgument, opts.Visibility)
	}
	src, err := os.ReadFile(opts.SourcePath)
	if err != nil {
		return WatchEntry{}, "", fmt.Errorf("watch: read source %q: %w", opts.SourcePath, err)
	}
	plan, err := m.compileWatchBytes(id+lang.ConfigSuffix, src)
	if err != nil {
		return WatchEntry{}, "", err
	}
	root, err := m.openRoot()
	if err != nil {
		return WatchEntry{}, "", err
	}
	defer func() { _ = root.Close() }()
	if err := m.checkAddCollision(ctx, root, id, dirPath); err != nil {
		return WatchEntry{}, "", err
	}
	releaseClaim, err := m.acquireClaim(ctx, root, id)
	if err != nil {
		return WatchEntry{}, "", err
	}
	defer releaseClaim()
	if err := m.checkAddCollision(ctx, root, id, dirPath); err != nil {
		return WatchEntry{}, "", err
	}
	if m.loader == nil {
		entry, err := m.addOffline(ctx, root, id, dirPath, opts.Visibility, src, plan)
		return entry, "", err
	}
	return m.addOnline(ctx, root, id, dirPath, opts.Visibility, src, plan)
}

func (m *Manager) addOffline(ctx context.Context, root *os.Root, id, dirPath string, visibility store.Visibility, src []byte, plan *lang.CompiledPlan) (WatchEntry, error) {
	if err := m.writeRootFileAtomic(root, stagingDirName, ".stage-", stagingRel(id), src); err != nil {
		return WatchEntry{}, err
	}
	targetRel, err := activeRelPath(dirPath, id)
	if err != nil {
		_ = removeIfExists(root, stagingRel(id))
		return WatchEntry{}, err
	}
	if err := root.MkdirAll(filepath.Dir(targetRel), 0o700); err != nil {
		_ = removeIfExists(root, stagingRel(id))
		return WatchEntry{}, fmt.Errorf("watch: create active directory %q: %w", filepath.Dir(targetRel), err)
	}
	activePath, err := activeFilePath(m.rootDir, dirPath, id)
	if err != nil {
		_ = removeIfExists(root, stagingRel(id))
		return WatchEntry{}, err
	}
	now := m.nowUTC()
	rec := store.UnitRecord{
		UnitID: id, PlanRevision: plan.PlanRevision, SourcePath: activePath,
		Status: store.UnitStatusActive, AuthzEpoch: 1, CreatedAt: now, UpdatedAt: now,
		DirPath: dirPath, Visibility: visibility,
	}
	if err := m.units.UpsertUnit(ctx, rec); err != nil {
		_ = removeIfExists(root, stagingRel(id))
		return WatchEntry{}, fmt.Errorf("watch: persist unit %q: %w", id, err)
	}
	if err := m.publishStaged(root, id, dirPath); err != nil {
		return WatchEntry{}, err
	}
	return entryFromRecord(rec), nil
}

func (m *Manager) addOnline(ctx context.Context, root *os.Root, id, dirPath string, visibility store.Visibility, src []byte, plan *lang.CompiledPlan) (WatchEntry, string, error) {
	targetRel, err := activeRelPath(dirPath, id)
	if err != nil {
		return WatchEntry{}, "", err
	}
	activePath, err := activeFilePath(m.rootDir, dirPath, id)
	if err != nil {
		return WatchEntry{}, "", err
	}
	if err := m.writeRootFileAtomic(root, activeDirName, ".watch-", targetRel, src); err != nil {
		return WatchEntry{}, "", err
	}
	outcome := m.activateUnit(ctx, id, activePath, dirPath, visibility, plan)
	if outcome.err == nil {
		return entryFromRecord(outcome.rec), "", nil
	}
	if !outcome.loaded {
		m.setLoaded(id, false)
		rollbackErr := removeIfExists(root, targetRel)
		pruneEmptyActiveParents(root, targetRel)
		return WatchEntry{}, "", errors.Join(outcome.err, rollbackErr)
	}
	if outcome.unload {
		m.setLoaded(id, false)
		rollbackErr := removeIfExists(root, targetRel)
		pruneEmptyActiveParents(root, targetRel)
		return WatchEntry{}, id, errors.Join(outcome.err, rollbackErr)
	}
	return entryFromRecord(outcome.rec), "", outcome.err
}

func (m *Manager) activateUnit(ctx context.Context, unitID, activePath, dirPath string, visibility store.Visibility, plan *lang.CompiledPlan) activationOutcome {
	if err := m.loader.LoadUnit(ctx, unitID, activePath, plan); err != nil {
		return activationOutcome{err: fmt.Errorf("watch: load unit %q: %w", unitID, err)}
	}
	m.setLoaded(unitID, true)
	readCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), detachTimeout)
	defer cancel()
	rec, found, err := m.units.GetUnit(readCtx, unitID)
	if err != nil {
		return activationOutcome{
			rec: m.bestEffortRecord(unitID, activePath, dirPath, visibility, plan), loaded: true,
			err: fmt.Errorf("watch: lookup loaded unit %q: %w", unitID, err),
		}
	}
	if found {
		if normalizeWatchDir(rec.DirPath) != dirPath || rec.Visibility != visibility {
			rec.DirPath = dirPath
			rec.Visibility = visibility
			if err := m.units.UpsertUnit(readCtx, rec); err != nil {
				return activationOutcome{
					rec: rec, loaded: true, unload: true,
					err: fmt.Errorf("watch: persist loaded unit %q placement: %w", unitID, err),
				}
			}
		}
		return activationOutcome{rec: rec, loaded: true}
	}
	rec = m.bestEffortRecord(unitID, activePath, dirPath, visibility, plan)
	if err := m.units.UpsertUnit(readCtx, rec); err != nil {
		return activationOutcome{
			rec: rec, loaded: true, unload: true,
			err: fmt.Errorf("watch: persist unit %q: %w", unitID, err),
		}
	}
	return activationOutcome{rec: rec, loaded: true}
}

func (m *Manager) compensateUnload(ctx context.Context, unitID, reason string) error {
	cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), detachTimeout)
	defer cancel()
	if err := m.loader.UnloadUnit(cleanupCtx, unitID, reason); err != nil {
		return fmt.Errorf("watch: unload rolled-back unit %q: %w", unitID, err)
	}
	return nil
}

func (m *Manager) SyncActive(ctx context.Context) ([]WatchEntry, error) {
	if err := m.acquireOp(ctx); err != nil {
		return nil, err
	}
	defer m.releaseOp()
	if m.loader == nil {
		return nil, ErrNilLoader
	}
	if _, err := os.Stat(m.rootDir); err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return []WatchEntry{}, nil
		}
		return nil, fmt.Errorf("watch: stat root directory %q: %w", m.rootDir, err)
	}
	root, err := m.openRoot()
	if err != nil {
		return nil, err
	}
	defer func() { _ = root.Close() }()
	var errs []error
	errs = append(errs, m.recoverStagedPublications(ctx, root)...)
	errs = append(errs, m.reconcileClaims(ctx, root)...)
	entries, activeErrs := m.syncActiveDir(ctx, root)
	errs = append(errs, activeErrs...)
	errs = append(errs, m.reconcileArchived(ctx, root)...)
	slices.SortFunc(entries, func(a, b WatchEntry) int {
		return strings.Compare(a.UnitID, b.UnitID)
	})
	if len(errs) > 0 {
		return entries, errors.Join(errs...)
	}
	return entries, nil
}

func (m *Manager) syncActiveDir(ctx context.Context, root *os.Root) ([]WatchEntry, []error) {
	exists, err := rootExists(root, activeDirName)
	if err != nil {
		return nil, []error{err}
	}
	if !exists {
		return []WatchEntry{}, nil
	}
	relPaths := make([]string, 0)
	var errs []error
	walkErr := fs.WalkDir(root.FS(), activeDirName, func(relPath string, d fs.DirEntry, entryErr error) error {
		if entryErr != nil {
			errs = append(errs, fmt.Errorf("watch: walk active path %s: %w", relPath, entryErr))
			return nil
		}
		name := d.Name()
		if d.IsDir() {
			if relPath != activeDirName && strings.HasSuffix(name, lang.ConfigSuffix) {
				errs = append(errs, fmt.Errorf("watch: active file %s is not a regular file", name))
				return fs.SkipDir
			}
			return nil
		}
		if !strings.HasSuffix(name, lang.ConfigSuffix) {
			return nil
		}
		info, infoErr := d.Info()
		if infoErr != nil {
			errs = append(errs, fmt.Errorf("watch: stat active file %s: %w", name, infoErr))
			return nil
		}
		if !info.Mode().IsRegular() {
			errs = append(errs, fmt.Errorf("watch: active file %s is not a regular file", name))
			return nil
		}
		relPaths = append(relPaths, relPath)
		return nil
	})
	if walkErr != nil {
		errs = append(errs, fmt.Errorf("watch: walk active directory %q: %w", m.activeDir(), walkErr))
	}
	slices.Sort(relPaths)
	seen := make(map[string]string, len(relPaths))
	entries := make([]WatchEntry, 0, len(relPaths))
	for _, relPath := range relPaths {
		entry, loaded, syncErr := m.syncActivePath(ctx, root, relPath, seen)
		if syncErr != nil {
			errs = append(errs, syncErr)
		}
		if loaded {
			entries = append(entries, entry)
		}
	}
	return entries, errs
}

func (m *Manager) syncActivePath(ctx context.Context, root *os.Root, relPath string, seen map[string]string) (WatchEntry, bool, error) {
	filename := filepath.Base(relPath)
	unitID := strings.TrimSuffix(filename, lang.ConfigSuffix)
	if err := ValidateUnitID(unitID); err != nil {
		return WatchEntry{}, false, fmt.Errorf("watch: active file %s: %w", filename, err)
	}
	dirPath, err := activeDirPathFromRel(relPath)
	if err != nil {
		return WatchEntry{}, false, fmt.Errorf("watch: active file %s: %w", filename, err)
	}
	if previous, duplicate := seen[unitID]; duplicate {
		return WatchEntry{}, false, fmt.Errorf("%w: %q at %s conflicts with %s", ErrWatchAlreadyExists, unitID, filepath.ToSlash(relPath), filepath.ToSlash(previous))
	}
	seen[unitID] = relPath
	rec, found, err := m.units.GetUnit(ctx, unitID)
	if err != nil {
		return WatchEntry{}, false, fmt.Errorf("watch: lookup active file %s: %w", filename, err)
	}
	if found && rec.Status == store.UnitStatusActive && normalizeWatchDir(rec.DirPath) != dirPath {
		return WatchEntry{}, false, fmt.Errorf("%w: %q is already active in %q, duplicate found in %q", ErrWatchAlreadyExists, unitID, normalizeWatchDir(rec.DirPath), dirPath)
	}
	if found && rec.Status == store.UnitStatusArchived {
		if err := m.archivePath(ctx, root, unitID, relPath, rec.RetireReason); err != nil {
			return WatchEntry{}, false, fmt.Errorf("watch: reconcile archived file %s: %w", filename, err)
		}
		return WatchEntry{}, false, nil
	}
	archivedExists, err := rootExists(root, archivedRel(unitID))
	if err != nil {
		return WatchEntry{}, false, err
	}
	if archivedExists {
		return WatchEntry{}, false, fmt.Errorf("%w: %q (archived source exists)", ErrWatchAlreadyExists, unitID)
	}
	if m.isLoaded(unitID) {
		return WatchEntry{}, false, nil
	}
	relNative := filepath.FromSlash(relPath)
	src, err := root.ReadFile(relNative)
	if err != nil {
		return WatchEntry{}, false, fmt.Errorf("watch: read active file %s: %w", filename, err)
	}
	plan, err := m.compileWatchBytes(filename, src)
	if err != nil {
		return WatchEntry{}, false, err
	}
	activePath, err := activeFilePath(m.rootDir, dirPath, unitID)
	if err != nil {
		return WatchEntry{}, false, err
	}
	if err := m.loader.LoadUnit(ctx, unitID, activePath, plan); err != nil {
		return WatchEntry{}, false, fmt.Errorf("watch: load unit %q: %w", unitID, err)
	}
	m.setLoaded(unitID, true)
	readCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), detachTimeout)
	defer cancel()
	latest, ok, getErr := m.units.GetUnit(readCtx, unitID)
	if getErr != nil {
		best := m.bestEffortRecord(unitID, activePath, dirPath, "", plan)
		return entryFromRecord(best), true, fmt.Errorf("watch: lookup loaded unit %q: %w", unitID, getErr)
	}
	if ok {
		if normalizeWatchDir(latest.DirPath) != dirPath {
			latest.DirPath = dirPath
			if err := m.units.UpsertUnit(readCtx, latest); err != nil {
				return entryFromRecord(latest), true, fmt.Errorf("watch: sync loaded unit %q directory: %w", unitID, err)
			}
		}
		return entryFromRecord(latest), true, nil
	}
	return entryFromRecord(m.bestEffortRecord(unitID, activePath, dirPath, "", plan)), true, nil
}

func (m *Manager) Archive(ctx context.Context, unitID, reason string) error {
	if err := m.acquireOp(ctx); err != nil {
		return err
	}
	defer m.releaseOp()
	if err := ValidateUnitID(unitID); err != nil {
		return err
	}
	_, found, err := m.units.GetUnit(ctx, unitID)
	if err != nil {
		return err
	}
	if !found {
		return fmt.Errorf("%w: %q", ErrWatchNotFound, unitID)
	}
	root, err := m.openRoot()
	if err != nil {
		return err
	}
	defer func() { _ = root.Close() }()
	return m.archiveWithinOp(ctx, root, unitID, reason)
}

func (m *Manager) List(ctx context.Context) ([]WatchEntry, error) {
	units, err := m.units.ListUnits(ctx)
	if err != nil {
		return nil, err
	}
	entries := make([]WatchEntry, 0, len(units))
	for _, rec := range units {
		entries = append(entries, entryFromRecord(rec))
	}
	slices.SortFunc(entries, func(a, b WatchEntry) int {
		return strings.Compare(a.UnitID, b.UnitID)
	})
	return entries, nil
}

func (m *Manager) archiveWithinOp(ctx context.Context, root *os.Root, unitID, reason string) error {
	rec, found, err := m.units.GetUnit(ctx, unitID)
	if err != nil {
		return err
	}
	if !found {
		return fmt.Errorf("%w: %q", ErrWatchNotFound, unitID)
	}
	activePath, activeExists, err := m.resolveActiveRel(root, rec, unitID)
	if err != nil {
		return err
	}
	return m.archiveRecord(ctx, root, unitID, rec, activePath, activeExists, reason)
}

func (m *Manager) archivePath(ctx context.Context, root *os.Root, unitID, activePath, reason string) error {
	rec, found, err := m.units.GetUnit(ctx, unitID)
	if err != nil {
		return err
	}
	if !found {
		return fmt.Errorf("%w: %q", ErrWatchNotFound, unitID)
	}
	return m.archiveRecord(ctx, root, unitID, rec, activePath, true, reason)
}

func (m *Manager) archiveRecord(ctx context.Context, root *os.Root, unitID string, rec store.UnitRecord, activePath string, activeExists bool, reason string) error {
	meta, metaExists, err := readArchiveMetadata(root, unitID)
	if err != nil {
		return err
	}
	effectiveReason, effectiveAt := m.archiveMetadataFor(rec, meta, metaExists, reason)
	if activeExists {
		if err := m.moveActivePathToArchive(root, unitID, activePath); err != nil {
			return err
		}
	}
	if err := m.ensureArchiveMetadata(root, unitID, effectiveReason, effectiveAt); err != nil {
		return err
	}
	if err := m.units.ArchiveUnit(ctx, unitID, effectiveReason, effectiveAt); err != nil {
		return err
	}
	archivedPath := m.archivedPath(unitID)
	updated, found, err := m.units.GetUnit(ctx, unitID)
	if err != nil {
		return err
	}
	if found && updated.SourcePath != archivedPath {
		updated.SourcePath = archivedPath
		if err := m.units.UpsertUnit(ctx, updated); err != nil {
			return err
		}
	}
	m.setLoaded(unitID, false)
	return nil
}

func (m *Manager) resolveActiveRel(root *os.Root, rec store.UnitRecord, unitID string) (string, bool, error) {
	candidates := make([]string, 0, 3)
	if recDir, err := store.NormalizeDirPath(rec.DirPath); err == nil {
		if rel, relErr := activeRelPath(recDir, unitID); relErr == nil {
			candidates = append(candidates, rel)
		}
	}
	if sourceRel, ok := m.relativeActivePath(rec.SourcePath); ok {
		candidates = append(candidates, sourceRel)
	}
	candidates = append(candidates, activeRel(unitID))
	seen := make(map[string]struct{}, len(candidates))
	for _, candidate := range candidates {
		candidate = filepath.Clean(filepath.FromSlash(candidate))
		if _, duplicate := seen[candidate]; duplicate {
			continue
		}
		seen[candidate] = struct{}{}
		exists, err := rootExists(root, candidate)
		if err != nil {
			return "", false, err
		}
		if exists {
			return candidate, true, nil
		}
	}
	return "", false, nil
}

func (m *Manager) relativeActivePath(sourcePath string) (string, bool) {
	if strings.TrimSpace(sourcePath) == "" {
		return "", false
	}
	rel, err := filepath.Rel(m.activeDir(), filepath.Clean(sourcePath))
	if err != nil || rel == "." || rel == ".." || filepath.IsAbs(rel) || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return "", false
	}
	candidate := filepath.Join(activeDirName, rel)
	if candidate == activeDirName || !strings.HasPrefix(candidate, activeDirName+string(filepath.Separator)) {
		return "", false
	}
	return candidate, true
}

func (m *Manager) archiveMetadataFor(rec store.UnitRecord, meta archiveMetadata, metaExists bool, reason string) (string, time.Time) {
	if rec.Status == store.UnitStatusArchived {
		at := m.nowUTC()
		if rec.ArchivedAt != nil && !rec.ArchivedAt.IsZero() {
			at = *rec.ArchivedAt
		} else if metaExists {
			at = meta.ArchivedAt
		}
		return rec.RetireReason, at
	}
	if metaExists {
		return meta.RetireReason, meta.ArchivedAt
	}
	return reason, m.nowUTC()
}

func (m *Manager) moveActivePathToArchive(root *os.Root, unitID, activePath string) error {
	activePath = filepath.Clean(filepath.FromSlash(activePath))
	info, err := root.Lstat(activePath)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return nil
		}
		return fmt.Errorf("watch: stat active source for %q: %w", unitID, err)
	}
	if !info.Mode().IsRegular() {
		return fmt.Errorf("watch: active source for %q is not a regular file", unitID)
	}
	if err := root.MkdirAll(archivedDirName, 0o700); err != nil {
		return fmt.Errorf("watch: create archive directory %q: %w", m.archivedDir(), err)
	}
	if err := root.Rename(activePath, archivedRel(unitID)); err != nil {
		return fmt.Errorf("watch: archive %q: %w", filepath.Join(m.rootDir, activePath), err)
	}
	pruneEmptyActiveParents(root, activePath)
	return nil
}

func (m *Manager) ensureArchiveMetadata(root *os.Root, unitID, reason string, at time.Time) error {
	exists, err := rootExists(root, metaRel(unitID))
	if err != nil {
		return err
	}
	if exists {
		return nil
	}
	raw, err := json.MarshalIndent(archiveMetadata{RetireReason: reason, ArchivedAt: at}, "", "  ")
	if err != nil {
		return fmt.Errorf("watch: encode archive metadata for %q: %w", unitID, err)
	}
	raw = append(raw, '\n')
	return m.writeRootFileAtomic(root, archivedDirName, ".watch-meta-", metaRel(unitID), raw)
}

func readArchiveMetadata(root *os.Root, unitID string) (archiveMetadata, bool, error) {
	raw, err := root.ReadFile(metaRel(unitID))
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return archiveMetadata{}, false, nil
		}
		return archiveMetadata{}, false, fmt.Errorf("watch: read archive metadata for %q: %w", unitID, err)
	}
	var meta archiveMetadata
	if err := json.Unmarshal(raw, &meta); err != nil {
		return archiveMetadata{}, true, fmt.Errorf("watch: decode archive metadata for %q: %w", unitID, err)
	}
	if meta.ArchivedAt.IsZero() {
		return archiveMetadata{}, true, fmt.Errorf("watch: archive metadata for %q is incomplete", unitID)
	}
	return meta, true, nil
}

func (m *Manager) reconcileArchived(ctx context.Context, root *os.Root) []error {
	dirEntries, err := fs.ReadDir(root.FS(), archivedDirName)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return nil
		}
		return []error{fmt.Errorf("watch: read archive directory %q: %w", m.archivedDir(), err)}
	}
	var errs []error
	for _, dirEntry := range dirEntries {
		name := dirEntry.Name()
		if !strings.HasSuffix(name, lang.ConfigSuffix) {
			continue
		}
		unitID := strings.TrimSuffix(name, lang.ConfigSuffix)
		if err := ValidateUnitID(unitID); err != nil {
			errs = append(errs, fmt.Errorf("watch: archived file %s: %w", name, err))
			continue
		}
		if err := m.reconcileArchivedFile(ctx, root, unitID, name); err != nil {
			errs = append(errs, err)
		}
	}
	return errs
}

func (m *Manager) reconcileArchivedFile(ctx context.Context, root *os.Root, unitID, name string) error {
	info, err := root.Lstat(archivedRel(unitID))
	if err != nil {
		return fmt.Errorf("watch: stat archived file %s: %w", name, err)
	}
	if !info.Mode().IsRegular() {
		return fmt.Errorf("watch: archived file %s is not a regular file", name)
	}
	rec, found, err := m.units.GetUnit(ctx, unitID)
	if err != nil {
		return fmt.Errorf("watch: lookup archived file %s: %w", name, err)
	}
	if !found {
		return nil
	}
	if rec.Status == store.UnitStatusActive {
		_, activeExists, err := m.resolveActiveRel(root, rec, unitID)
		if err != nil {
			return err
		}
		if activeExists {
			return nil
		}
		if err := m.archiveWithinOp(ctx, root, unitID, rec.RetireReason); err != nil {
			return fmt.Errorf("watch: reconcile interrupted archive %s: %w", name, err)
		}
		return nil
	}
	if rec.Status != store.UnitStatusArchived {
		return nil
	}
	metaExists, err := rootExists(root, metaRel(unitID))
	if err != nil {
		return err
	}
	if rec.SourcePath == m.archivedPath(unitID) && metaExists {
		return nil
	}
	if err := m.archiveWithinOp(ctx, root, unitID, rec.RetireReason); err != nil {
		return fmt.Errorf("watch: reconcile archived file %s: %w", name, err)
	}
	return nil
}

func (m *Manager) acquireOp(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	select {
	case m.opSem <- struct{}{}:
		if err := ctx.Err(); err != nil {
			<-m.opSem
			return err
		}
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (m *Manager) releaseOp() {
	<-m.opSem
}

func resolveAddUnitID(srcPath, unitID string) (string, error) {
	info, err := os.Stat(srcPath)
	if err != nil {
		return "", fmt.Errorf("watch: stat source %q: %w", srcPath, err)
	}
	if !info.Mode().IsRegular() {
		return "", fmt.Errorf("watch: source %q must be a regular file", srcPath)
	}
	if !strings.HasSuffix(srcPath, lang.ConfigSuffix) {
		return "", fmt.Errorf("watch: source %q must use suffix %s", srcPath, lang.ConfigSuffix)
	}
	if unitID == "" {
		unitID = strings.TrimSuffix(filepath.Base(srcPath), lang.ConfigSuffix)
	}
	if err := ValidateUnitID(unitID); err != nil {
		return "", err
	}
	return unitID, nil
}

func (m *Manager) checkAddCollision(ctx context.Context, root *os.Root, unitID, dirPath string) error {
	_, found, err := m.units.GetUnit(ctx, unitID)
	if err != nil {
		return err
	}
	if found {
		return fmt.Errorf("%w: %q", ErrWatchAlreadyExists, unitID)
	}
	targetRel, err := activeRelPath(dirPath, unitID)
	if err != nil {
		return err
	}
	for _, rel := range []string{targetRel, archivedRel(unitID)} {
		exists, statErr := rootExists(root, rel)
		if statErr != nil {
			return statErr
		}
		if exists {
			return fmt.Errorf("%w: %q", ErrWatchAlreadyExists, unitID)
		}
	}
	return nil
}

func (m *Manager) acquireClaim(ctx context.Context, root *os.Root, unitID string) (func(), error) {
	key := claimKey(m.rootDir, unitID)
	token, reserved := reserveClaim(key)
	if !reserved {
		return nil, fmt.Errorf("%w: %q", ErrWatchAlreadyExists, unitID)
	}
	committed := false
	defer func() {
		if !committed {
			unregisterClaim(key, token)
		}
	}()
	if err := root.MkdirAll(claimsDirName, 0o700); err != nil {
		return nil, fmt.Errorf("watch: create claim directory: %w", err)
	}
	claimRelPath := claimRel(unitID)
	for range 2 {
		tmpRel, err := m.writeClaimTemp(root, unitID, claimInfo{
			PID: os.Getpid(), Token: token, CreatedAt: m.nowUTC(),
		})
		if err != nil {
			return nil, err
		}
		linkErr := root.Link(tmpRel, claimRelPath)
		removeErr := root.Remove(tmpRel)
		if linkErr == nil {
			if removeErr != nil && !errors.Is(removeErr, fs.ErrNotExist) {
				_ = root.Remove(claimRelPath)
				return nil, fmt.Errorf("watch: clean claim temp %q: %w", unitID, removeErr)
			}
			committed = true
			return func() {
				unregisterClaim(key, token)
				_ = root.Remove(claimRelPath)
			}, nil
		}
		if !errors.Is(linkErr, fs.ErrExist) {
			return nil, fmt.Errorf("watch: claim %q: %w", unitID, linkErr)
		}
		retry, recErr := m.recoverClaimedAdd(ctx, root, unitID)
		if recErr != nil {
			return nil, recErr
		}
		if !retry {
			return nil, fmt.Errorf("%w: %q", ErrWatchAlreadyExists, unitID)
		}
	}
	return nil, fmt.Errorf("%w: %q", ErrWatchAlreadyExists, unitID)
}

func (m *Manager) writeClaimTemp(root *os.Root, unitID string, info claimInfo) (string, error) {
	raw, err := json.MarshalIndent(info, "", "  ")
	if err != nil {
		return "", fmt.Errorf("watch: encode claim %q: %w", unitID, err)
	}
	raw = append(raw, '\n')
	tmpRel := filepath.Join(claimsDirName, m.tempName(".claim-"))
	file, err := root.OpenFile(tmpRel, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return "", fmt.Errorf("watch: create temp claim %q: %w", unitID, err)
	}
	closed := false
	keep := false
	defer func() {
		if !closed {
			_ = file.Close()
		}
		if !keep {
			_ = root.Remove(tmpRel)
		}
	}()
	if _, err := file.Write(raw); err != nil {
		return "", fmt.Errorf("watch: write temp claim %q: %w", unitID, err)
	}
	if err := file.Sync(); err != nil {
		return "", fmt.Errorf("watch: sync temp claim %q: %w", unitID, err)
	}
	if err := file.Close(); err != nil {
		closed = true
		return "", fmt.Errorf("watch: close temp claim %q: %w", unitID, err)
	}
	closed = true
	keep = true
	return tmpRel, nil
}

func (m *Manager) reclaimStaleClaim(root *os.Root, unitID string) error {
	if err := removeIfExists(root, claimRel(unitID)); err != nil {
		return err
	}
	return removeIfExists(root, stagingRel(unitID))
}

func (m *Manager) recoverClaimedAdd(ctx context.Context, root *os.Root, unitID string) (bool, error) {
	rec, found, err := m.units.GetUnit(ctx, unitID)
	if err != nil {
		return false, err
	}
	if found {
		if err := m.finishClaimedPublication(root, unitID, rec); err != nil {
			return false, err
		}
		return false, removeIfExists(root, claimRel(unitID))
	}
	info, ok := readClaimInfo(root, unitID)
	if ok && claimIsLive(m.rootDir, unitID, info) {
		return false, nil
	}
	if err := m.reclaimStaleClaim(root, unitID); err != nil {
		return false, err
	}
	return true, nil
}

func (m *Manager) recoverStagedPublications(ctx context.Context, root *os.Root) []error {
	dirEntries, err := fs.ReadDir(root.FS(), stagingDirName)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return nil
		}
		return []error{fmt.Errorf("watch: read staging directory: %w", err)}
	}
	var errs []error
	for _, dirEntry := range dirEntries {
		name := dirEntry.Name()
		if !strings.HasSuffix(name, lang.ConfigSuffix) {
			continue
		}
		unitID := strings.TrimSuffix(name, lang.ConfigSuffix)
		if err := ValidateUnitID(unitID); err != nil {
			errs = append(errs, fmt.Errorf("watch: staged file %s: %w", name, err))
			continue
		}
		if err := m.recoverStagedFile(ctx, root, unitID); err != nil {
			errs = append(errs, err)
		}
	}
	return errs
}

func (m *Manager) recoverStagedFile(ctx context.Context, root *os.Root, unitID string) error {
	rec, found, err := m.units.GetUnit(ctx, unitID)
	if err != nil {
		return fmt.Errorf("watch: lookup staged unit %q: %w", unitID, err)
	}
	if found {
		if err := m.finishClaimedPublication(root, unitID, rec); err != nil {
			return fmt.Errorf("watch: recover staged unit %q: %w", unitID, err)
		}
		return removeIfExists(root, claimRel(unitID))
	}
	claimExists, err := rootExists(root, claimRel(unitID))
	if err != nil {
		return err
	}
	if !claimExists {
		return removeIfExists(root, stagingRel(unitID))
	}
	info, ok := readClaimInfo(root, unitID)
	if ok && claimIsLive(m.rootDir, unitID, info) {
		return nil
	}
	return m.reclaimStaleClaim(root, unitID)
}

func (m *Manager) reconcileClaims(ctx context.Context, root *os.Root) []error {
	dirEntries, err := fs.ReadDir(root.FS(), claimsDirName)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return nil
		}
		return []error{fmt.Errorf("watch: read claims directory: %w", err)}
	}
	var errs []error
	for _, dirEntry := range dirEntries {
		name := dirEntry.Name()
		if !strings.HasSuffix(name, claimSuffix) {
			continue
		}
		unitID := strings.TrimSuffix(name, claimSuffix)
		if err := ValidateUnitID(unitID); err != nil {
			errs = append(errs, fmt.Errorf("watch: claim file %s: %w", name, err))
			continue
		}
		if err := m.reconcileClaim(ctx, root, unitID); err != nil {
			errs = append(errs, err)
		}
	}
	return errs
}

func (m *Manager) reconcileClaim(ctx context.Context, root *os.Root, unitID string) error {
	rec, found, err := m.units.GetUnit(ctx, unitID)
	if err != nil {
		return fmt.Errorf("watch: lookup claimed unit %q: %w", unitID, err)
	}
	if found {
		if err := m.finishClaimedPublication(root, unitID, rec); err != nil {
			return fmt.Errorf("watch: recover claimed unit %q: %w", unitID, err)
		}
		return removeIfExists(root, claimRel(unitID))
	}
	info, ok := readClaimInfo(root, unitID)
	if ok && claimIsLive(m.rootDir, unitID, info) {
		return nil
	}
	return m.reclaimStaleClaim(root, unitID)
}

func (m *Manager) finishClaimedPublication(root *os.Root, unitID string, rec store.UnitRecord) error {
	if rec.Status == store.UnitStatusActive {
		return m.finishActiveClaimedPublication(root, unitID, rec)
	}
	if rec.Status == store.UnitStatusArchived {
		return m.finishArchivedClaimedPublication(root, unitID)
	}
	return nil
}

func (m *Manager) finishActiveClaimedPublication(root *os.Root, unitID string, rec store.UnitRecord) error {
	targetRel, err := activeRelPath(rec.DirPath, unitID)
	if err != nil {
		return err
	}
	activeExists, err := rootExists(root, targetRel)
	if err != nil {
		return err
	}
	if activeExists {
		return removeIfExists(root, stagingRel(unitID))
	}
	stagingExists, err := rootExists(root, stagingRel(unitID))
	if err != nil {
		return err
	}
	if !stagingExists {
		return nil
	}
	return m.publishStaged(root, unitID, rec.DirPath)
}

func (m *Manager) finishArchivedClaimedPublication(root *os.Root, unitID string) error {
	stagingExists, err := rootExists(root, stagingRel(unitID))
	if err != nil {
		return err
	}
	if !stagingExists {
		return nil
	}
	archivedExists, err := rootExists(root, archivedRel(unitID))
	if err != nil {
		return err
	}
	if archivedExists {
		return removeIfExists(root, stagingRel(unitID))
	}
	if err := root.MkdirAll(archivedDirName, 0o700); err != nil {
		return fmt.Errorf("watch: create archive directory %q: %w", m.archivedDir(), err)
	}
	if err := root.Rename(stagingRel(unitID), archivedRel(unitID)); err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			archivedExists, statErr := rootExists(root, archivedRel(unitID))
			if statErr == nil && archivedExists {
				return nil
			}
		}
		return err
	}
	return nil
}

func (m *Manager) publishStaged(root *os.Root, unitID, dirPath string) error {
	targetRel, err := activeRelPath(dirPath, unitID)
	if err != nil {
		return err
	}
	activeDir := filepath.Dir(targetRel)
	if err := root.MkdirAll(activeDir, 0o700); err != nil {
		return fmt.Errorf("watch: create active directory %q: %w", filepath.Join(m.rootDir, activeDir), err)
	}
	activeExists, err := rootExists(root, targetRel)
	if err != nil {
		return err
	}
	if activeExists {
		return removeIfExists(root, stagingRel(unitID))
	}
	stagingExists, err := rootExists(root, stagingRel(unitID))
	if err != nil {
		return err
	}
	if !stagingExists {
		return fmt.Errorf("watch: staged source for %q is missing", unitID)
	}
	if err := root.Rename(stagingRel(unitID), targetRel); err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			activeExists, statErr := rootExists(root, targetRel)
			if statErr == nil && activeExists {
				return nil
			}
		}
		return fmt.Errorf("watch: publish staged watch %q: %w", unitID, err)
	}
	return nil
}

func claimKey(rootDir, unitID string) string {
	if abs, err := filepath.Abs(rootDir); err == nil {
		rootDir = abs
	}
	return filepath.Clean(rootDir) + "\x00" + unitID
}

func reserveClaim(key string) (uint64, bool) {
	activeClaimRegistry.mu.Lock()
	defer activeClaimRegistry.mu.Unlock()
	if _, exists := activeClaimRegistry.tokens[key]; exists {
		return 0, false
	}
	activeClaimRegistry.next++
	token := activeClaimRegistry.next
	activeClaimRegistry.tokens[key] = token
	return token, true
}

func unregisterClaim(key string, token uint64) {
	activeClaimRegistry.mu.Lock()
	defer activeClaimRegistry.mu.Unlock()
	if activeClaimRegistry.tokens[key] == token {
		delete(activeClaimRegistry.tokens, key)
	}
}

func registeredClaimToken(key string) (uint64, bool) {
	activeClaimRegistry.mu.Lock()
	defer activeClaimRegistry.mu.Unlock()
	token, ok := activeClaimRegistry.tokens[key]
	return token, ok
}

func claimIsLive(rootDir, unitID string, info claimInfo) bool {
	if info.PID <= 0 {
		return false
	}
	if info.PID == os.Getpid() {
		token, ok := registeredClaimToken(claimKey(rootDir, unitID))
		if ok && token == info.Token {
			return true
		}
		return info.CreatedAt.After(processStart)
	}
	return processAlive(info.PID)
}

func processAlive(pid int) bool {
	if pid <= 0 {
		return false
	}
	if runtime.GOOS == "windows" {
		return true
	}
	proc, err := os.FindProcess(pid)
	if err != nil {
		return false
	}
	err = proc.Signal(syscall.Signal(0))
	return err == nil || errors.Is(err, syscall.EPERM)
}

func readClaimInfo(root *os.Root, unitID string) (claimInfo, bool) {
	raw, err := root.ReadFile(claimRel(unitID))
	if err != nil {
		return claimInfo{}, false
	}
	var info claimInfo
	if err := json.Unmarshal(raw, &info); err != nil {
		return claimInfo{}, false
	}
	if info.PID <= 0 || info.Token == 0 || info.CreatedAt.IsZero() {
		return claimInfo{}, false
	}
	return info, true
}

func (m *Manager) compileWatchBytes(filename string, src []byte) (*lang.CompiledPlan, error) {
	loaded, loadDiags, err := lang.LoadSourceBytes(filename, src)
	if err != nil {
		return nil, fmt.Errorf("watch: load %s: %w", filename, err)
	}
	if loadDiags.HasErrors() {
		return nil, fmt.Errorf("watch: compile %s: %s", filename, lang.FormatDiagnostics(loadDiags))
	}
	plan, compileDiags, err := lang.CompileModule(loaded, m.reg, lang.ValidateOptions{
		NibEnabled:     m.nibEnabled,
		ModuleResolver: m.moduleResolver,
	})
	if err != nil {
		return nil, fmt.Errorf("watch: compile %s: %w", filename, err)
	}
	if compileDiags.HasErrors() {
		return nil, fmt.Errorf("watch: compile %s: %s", filename, lang.FormatDiagnostics(compileDiags))
	}
	if plan == nil {
		return nil, fmt.Errorf("watch: compile %s: compiler returned nil plan", filename)
	}
	return plan, nil
}

func (m *Manager) isLoaded(unitID string) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.loaded[unitID]
}

func (m *Manager) setLoaded(unitID string, loaded bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if loaded {
		m.loaded[unitID] = true
		return
	}
	delete(m.loaded, unitID)
}

func (m *Manager) nowUTC() time.Time {
	return m.now().UTC().Truncate(time.Microsecond)
}

func (m *Manager) bestEffortRecord(unitID, activePath, dirPath string, visibility store.Visibility, plan *lang.CompiledPlan) store.UnitRecord {
	now := m.nowUTC()
	return store.UnitRecord{
		UnitID: unitID, PlanRevision: plan.PlanRevision, SourcePath: activePath,
		Status: store.UnitStatusActive, AuthzEpoch: 1, CreatedAt: now, UpdatedAt: now,
		DirPath: dirPath, Visibility: visibility,
	}
}

func (m *Manager) openRoot() (*os.Root, error) {
	if err := os.MkdirAll(m.rootDir, 0o700); err != nil {
		return nil, fmt.Errorf("watch: create root directory %q: %w", m.rootDir, err)
	}
	root, err := os.OpenRoot(m.rootDir)
	if err != nil {
		return nil, fmt.Errorf("watch: open root directory %q: %w", m.rootDir, err)
	}
	return root, nil
}

func (m *Manager) writeRootFileAtomic(root *os.Root, dir, prefix, targetRel string, data []byte) error {
	if err := root.MkdirAll(dir, 0o700); err != nil {
		return fmt.Errorf("watch: create directory %q: %w", dir, err)
	}
	if parent := filepath.Dir(targetRel); parent != "." {
		if err := root.MkdirAll(parent, 0o700); err != nil {
			return fmt.Errorf("watch: create directory %q: %w", parent, err)
		}
	}
	tmpRel := filepath.Join(dir, m.tempName(prefix))
	file, err := root.OpenFile(tmpRel, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return fmt.Errorf("watch: create temp file for %q: %w", targetRel, err)
	}
	published := false
	closed := false
	defer func() {
		if !closed {
			_ = file.Close()
		}
		if !published {
			_ = root.Remove(tmpRel)
		}
	}()
	if _, err := file.Write(data); err != nil {
		return fmt.Errorf("watch: write temp file for %q: %w", targetRel, err)
	}
	if err := file.Sync(); err != nil {
		return fmt.Errorf("watch: sync temp file for %q: %w", targetRel, err)
	}
	if err := file.Close(); err != nil {
		closed = true
		return fmt.Errorf("watch: close temp file for %q: %w", targetRel, err)
	}
	closed = true
	if err := root.Rename(tmpRel, targetRel); err != nil {
		return fmt.Errorf("watch: publish %q: %w", targetRel, err)
	}
	published = true
	return nil
}

func (m *Manager) tempName(prefix string) string {
	return fmt.Sprintf("%s%d-%d.tmp", prefix, os.Getpid(), m.tmpSeq.Add(1))
}

func (m *Manager) activeDir() string   { return filepath.Join(m.rootDir, activeDirName) }
func (m *Manager) archivedDir() string { return filepath.Join(m.rootDir, archivedDirName) }

func (m *Manager) archivedPath(unitID string) string {
	return filepath.Join(m.archivedDir(), unitID+lang.ConfigSuffix)
}

func activeRel(unitID string) string {
	return filepath.Join(activeDirName, unitID+lang.ConfigSuffix)
}

func activeFilePath(rootDir, dirPath, unitID string) (string, error) {
	rel, err := activeRelPath(dirPath, unitID)
	if err != nil {
		return "", err
	}
	return filepath.Join(rootDir, rel), nil
}

func activeRelPath(dirPath, unitID string) (string, error) {
	normDir, err := store.NormalizeDirPath(dirPath)
	if err != nil {
		return "", err
	}
	if err := ValidateUnitID(unitID); err != nil {
		return "", err
	}
	if normDir == "/" {
		return filepath.Join(activeDirName, unitID+lang.ConfigSuffix), nil
	}
	return filepath.Join(activeDirName, filepath.FromSlash(strings.TrimPrefix(normDir, "/")), unitID+lang.ConfigSuffix), nil
}

func activeDirPathFromRel(relPath string) (string, error) {
	slashed := filepath.ToSlash(relPath)
	prefix := activeDirName + "/"
	if !strings.HasPrefix(slashed, prefix) {
		return "", fmt.Errorf("path %q is outside %s", relPath, activeDirName)
	}
	trimmed := strings.TrimPrefix(slashed, prefix)
	dir := filepath.ToSlash(filepath.Dir(filepath.FromSlash(trimmed)))
	if dir == "." || dir == "" {
		return "/", nil
	}
	return store.NormalizeDirPath("/" + dir)
}

func normalizeWatchDir(path string) string {
	if normalized, err := store.NormalizeDirPath(path); err == nil {
		return normalized
	}
	return path
}

func validVisibility(v store.Visibility) bool {
	switch v {
	case store.VisibilityPublic, store.VisibilityInternal, store.VisibilityPrivate:
		return true
	default:
		return false
	}
}

func pruneEmptyActiveParents(root *os.Root, activePath string) {
	activePath = filepath.Clean(filepath.FromSlash(activePath))
	prefix := activeDirName + string(filepath.Separator)
	for dir := filepath.Dir(activePath); dir != activeDirName && dir != "." && dir != string(filepath.Separator) && strings.HasPrefix(dir, prefix); dir = filepath.Dir(dir) {
		if err := root.Remove(dir); err != nil {
			return
		}
	}
}

func archivedRel(unitID string) string {
	return filepath.Join(archivedDirName, unitID+lang.ConfigSuffix)
}

func stagingRel(unitID string) string {
	return filepath.Join(stagingDirName, unitID+lang.ConfigSuffix)
}

func metaRel(unitID string) string {
	return filepath.Join(archivedDirName, unitID+metaSuffix)
}

func claimRel(unitID string) string {
	return filepath.Join(claimsDirName, unitID+claimSuffix)
}

func entryFromRecord(rec store.UnitRecord) WatchEntry {
	entry := WatchEntry{
		DirPath: rec.DirPath, Visibility: rec.Visibility,
		UnitID:       rec.UnitID,
		PlanRevision: rec.PlanRevision,
		Status:       rec.Status,
		SourcePath:   rec.SourcePath,
		RetireReason: rec.RetireReason,
		AuthzEpoch:   rec.AuthzEpoch,
		CreatedAt:    rec.CreatedAt,
		UpdatedAt:    rec.UpdatedAt,
	}
	if rec.ArchivedAt != nil {
		archivedAt := *rec.ArchivedAt
		entry.ArchivedAt = &archivedAt
	}
	return entry
}

func rootExists(root *os.Root, rel string) (bool, error) {
	_, err := root.Lstat(rel)
	if err == nil {
		return true, nil
	}
	if errors.Is(err, fs.ErrNotExist) {
		return false, nil
	}
	return false, fmt.Errorf("watch: stat %q: %w", rel, err)
}

func removeIfExists(root *os.Root, rel string) error {
	err := root.Remove(rel)
	if err == nil || errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	return fmt.Errorf("watch: remove %q: %w", rel, err)
}

func isNilValue(value any) bool {
	if value == nil {
		return true
	}
	rv := reflect.ValueOf(value)
	switch rv.Kind() {
	case reflect.Chan, reflect.Func, reflect.Interface, reflect.Map, reflect.Pointer, reflect.Slice:
		return rv.IsNil()
	default:
		return false
	}
}
