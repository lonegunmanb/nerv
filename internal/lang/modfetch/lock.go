package modfetch

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"

	"github.com/lonegunmanb/nerv/internal/lang"
)

const (
	LockFileName        = "modules.lock.json"
	ModulesDirName      = "modules"
	maxModuleFileBytes  = 256 << 10
	maxModuleTotalBytes = 1 << 20
	maxModuleFiles      = 64
)

var (
	ErrModuleDigestMismatch = errors.New("modfetch: module digest mismatch")
	ErrLockfileCorrupt      = errors.New("modfetch: corrupt module lockfile")
)

type LockFile struct {
	Entries []LockEntry `json:"entries"`
}

type LockEntry struct {
	RawSource     string `json:"raw_source"`
	CanonicalKey  string `json:"canonical_key"`
	RepoURL       string `json:"repo_url"`
	Subdir        string `json:"subdir"`
	Ref           string `json:"ref"`
	CommitSHA     string `json:"commit_sha"`
	ContentSHA256 string `json:"content_sha256"`
}

// ComputeDirDigest returns a deterministic LF-normalized digest over the
// top-level regular *.nerv.hcl files in dir.
func ComputeDirDigest(dir string) (string, []lang.SourceFile, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return "", nil, fmt.Errorf("modfetch: read module directory %q: %w", dir, err)
	}
	names := make([]string, 0, len(entries))
	for _, entry := range entries {
		if strings.HasSuffix(entry.Name(), lang.ConfigSuffix) {
			names = append(names, entry.Name())
		}
	}
	slices.Sort(names)
	if len(names) == 0 {
		return "", nil, fmt.Errorf("modfetch: module directory %q contains no %s files", dir, lang.ConfigSuffix)
	}
	if len(names) > maxModuleFiles {
		return "", nil, fmt.Errorf("modfetch: module directory contains %d files, exceeding the %d file limit", len(names), maxModuleFiles)
	}
	files := make([]lang.SourceFile, 0, len(names))
	hasher := sha256.New()
	var total int64
	for _, name := range names {
		path := filepath.Join(dir, name)
		info, err := os.Lstat(path)
		if err != nil {
			return "", nil, fmt.Errorf("modfetch: stat module file %q: %w", path, err)
		}
		if info.Mode()&os.ModeSymlink != 0 || !info.Mode().IsRegular() {
			return "", nil, fmt.Errorf("modfetch: module file %q must be a regular file", path)
		}
		if info.Size() > maxModuleFileBytes {
			return "", nil, fmt.Errorf("modfetch: module file %q is %d bytes, exceeding the %d byte limit", path, info.Size(), maxModuleFileBytes)
		}
		raw, err := os.ReadFile(path) //nolint:gosec // G304: path is validated as a regular top-level module file inside dir.
		if err != nil {
			return "", nil, fmt.Errorf("modfetch: read module file %q: %w", path, err)
		}
		if len(raw) > maxModuleFileBytes {
			return "", nil, fmt.Errorf("modfetch: module file %q exceeds the %d byte limit", path, maxModuleFileBytes)
		}
		total += int64(len(raw))
		if total > maxModuleTotalBytes {
			return "", nil, fmt.Errorf("modfetch: module directory exceeds the %d byte total limit", maxModuleTotalBytes)
		}
		normalized := normalizeLF(raw)
		files = append(files, lang.SourceFile{Path: path, Source: normalized})

		_, _ = hasher.Write([]byte(name))
		_, _ = hasher.Write([]byte{0})
		var size [8]byte
		binary.BigEndian.PutUint64(size[:], uint64(len(normalized)))
		_, _ = hasher.Write(size[:])
		_, _ = hasher.Write(normalized)
	}
	return hex.EncodeToString(hasher.Sum(nil)), files, nil
}

func normalizeLF(raw []byte) []byte {
	if !strings.Contains(string(raw), "\r\n") {
		return slices.Clone(raw)
	}
	return []byte(strings.ReplaceAll(string(raw), "\r\n", "\n"))
}

// LoadLockFile reads <stateDir>/modules.lock.json.
func LoadLockFile(stateDir string) (LockFile, error) {
	path := filepath.Join(stateDir, LockFileName)
	raw, err := os.ReadFile(path) //nolint:gosec // G304: stateDir is supplied by the caller for module cache state.
	if err != nil {
		return LockFile{}, err
	}
	var lock LockFile
	if err := json.Unmarshal(raw, &lock); err != nil {
		return LockFile{}, fmt.Errorf("%w: %w", ErrLockfileCorrupt, err)
	}
	if lock.Entries == nil {
		lock.Entries = []LockEntry{}
	}
	return lock, nil
}

// WriteLockFile atomically writes <stateDir>/modules.lock.json sorted by raw source.
func WriteLockFile(stateDir string, lock LockFile) error {
	entries := slices.Clone(lock.Entries)
	if entries == nil {
		entries = []LockEntry{}
	}
	slices.SortFunc(entries, func(a, b LockEntry) int { return strings.Compare(a.RawSource, b.RawSource) })
	data, err := json.MarshalIndent(LockFile{Entries: entries}, "", "  ")
	if err != nil {
		return fmt.Errorf("modfetch: encode module lockfile: %w", err)
	}
	data = append(data, '\n')
	if err := atomicWriteFile(filepath.Join(stateDir, LockFileName), data); err != nil {
		return fmt.Errorf("modfetch: write module lockfile: %w", err)
	}
	return nil
}

func atomicWriteFile(target string, data []byte) error {
	dir := filepath.Dir(target)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(dir, ".modules.lock-*.tmp")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpName)
		}
	}()
	if err := tmp.Chmod(0o600); err != nil {
		_ = tmp.Close()
		return err
	}
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if runtime.GOOS != "windows" {
		if err := os.Rename(tmpName, target); err != nil {
			return err
		}
		cleanup = false
		return nil
	}
	backup := target + ".bak"
	if err := os.Remove(backup); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	hadTarget := false
	if err := os.Rename(target, backup); err == nil {
		hadTarget = true
	} else if !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	if err := os.Rename(tmpName, target); err != nil {
		if hadTarget {
			_ = os.Rename(backup, target)
		}
		return err
	}
	cleanup = false
	if hadTarget {
		if err := os.Remove(backup); err != nil {
			return err
		}
	}
	return nil
}

type LockedModuleResolver struct {
	rootDir  string
	stateDir string
}

func NewLockedModuleResolver(baseDir, stateDir string) *LockedModuleResolver {
	return &LockedModuleResolver{rootDir: baseDir, stateDir: stateDir}
}

func (r *LockedModuleResolver) Resolve(ctx context.Context, fromBaseDir, rawSource string) (lang.ResolvedModule, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return lang.ResolvedModule{}, err
		}
	}
	if isRelativeModuleSource(rawSource) {
		inside, err := pathWithin(r.modulesDir(), fromBaseDir)
		if err != nil || inside {
			return lang.ResolvedModule{}, fmt.Errorf("%w: remote cache modules may not reference local paths", ErrUnsupportedSource)
		}
		return (lang.LocalModuleResolver{AllowedRoot: r.rootDir}).Resolve(ctx, fromBaseDir, rawSource)
	}
	src, err := ParseGitSource(rawSource)
	if err != nil {
		return lang.ResolvedModule{}, err
	}
	lock, err := LoadLockFile(r.stateDir)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return lang.ResolvedModule{}, moduleNotInstalled(rawSource)
		}
		if errors.Is(err, ErrLockfileCorrupt) {
			return lang.ResolvedModule{}, err
		}
		return lang.ResolvedModule{}, fmt.Errorf("modfetch: read module lockfile: %w", err)
	}
	var entry *LockEntry
	for i := range lock.Entries {
		if lock.Entries[i].RawSource == rawSource {
			entry = &lock.Entries[i]
			break
		}
	}
	if entry == nil {
		return lang.ResolvedModule{}, moduleNotInstalled(rawSource)
	}
	if !isLowerHex(entry.CanonicalKey, 16) || entry.CanonicalKey != src.CanonicalKey() ||
		entry.RepoURL != src.RepoURL || entry.Subdir != src.Subdir || entry.Ref != src.Ref ||
		!isLowerHex(entry.ContentSHA256, 64) {
		return lang.ResolvedModule{}, fmt.Errorf("%w: lock entry for %q does not match its source", ErrLockfileCorrupt, rawSource)
	}
	modulesDir, err := filepath.Abs(filepath.Join(r.stateDir, ModulesDirName))
	if err != nil {
		return lang.ResolvedModule{}, fmt.Errorf("modfetch: resolve module cache directory: %w", err)
	}
	cacheDir := filepath.Join(modulesDir, entry.CanonicalKey)
	rel, err := filepath.Rel(modulesDir, cacheDir)
	if err != nil || rel != entry.CanonicalKey {
		return lang.ResolvedModule{}, fmt.Errorf("%w: lock entry canonical key escapes the module cache", ErrLockfileCorrupt)
	}
	info, err := os.Lstat(cacheDir)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return lang.ResolvedModule{}, moduleNotInstalled(rawSource)
		}
		return lang.ResolvedModule{}, fmt.Errorf("modfetch: stat cached module %q: %w", cacheDir, err)
	}
	if info.Mode()&os.ModeSymlink != 0 || !info.IsDir() {
		return lang.ResolvedModule{}, fmt.Errorf("%w: cached module %q is not a regular directory", ErrLockfileCorrupt, cacheDir)
	}
	digest, files, err := ComputeDirDigest(cacheDir)
	if err != nil {
		return lang.ResolvedModule{}, fmt.Errorf("%w: %w", ErrModuleDigestMismatch, err)
	}
	if digest != entry.ContentSHA256 {
		return lang.ResolvedModule{}, fmt.Errorf("%w: cached module %q no longer matches the lockfile", ErrModuleDigestMismatch, entry.CanonicalKey)
	}
	return lang.ResolvedModule{
		CanonicalKey: entry.CanonicalKey,
		DisplayRoot:  ".nerv/modules/" + entry.CanonicalKey,
		BaseDir:      cacheDir,
		Files:        files,
	}, nil
}

func (r *LockedModuleResolver) modulesDir() string {
	return filepath.Join(r.stateDir, ModulesDirName)
}

func moduleNotInstalled(rawSource string) error {
	return fmt.Errorf("module source %q is not installed; run 'nerv init': %w", rawSource, lang.ErrModuleNotInstalled)
}

func isRelativeModuleSource(raw string) bool {
	return strings.HasPrefix(raw, "./") || strings.HasPrefix(raw, "../") ||
		strings.HasPrefix(raw, `.\`) || strings.HasPrefix(raw, `..\`)
}

func pathWithin(parent, candidate string) (bool, error) {
	if strings.TrimSpace(candidate) == "" {
		return false, nil
	}
	parentAbs, err := filepath.Abs(filepath.Clean(parent))
	if err != nil {
		return false, err
	}
	candidateAbs, err := filepath.Abs(filepath.Clean(candidate))
	if err != nil {
		return false, err
	}
	if realParent, err := filepath.EvalSymlinks(parentAbs); err == nil {
		parentAbs = realParent
	}
	if realCandidate, err := filepath.EvalSymlinks(candidateAbs); err == nil {
		candidateAbs = realCandidate
	}
	rel, err := filepath.Rel(parentAbs, candidateAbs)
	if err != nil {
		return false, err
	}
	if rel == "." {
		return true, nil
	}
	return rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator)) && !filepath.IsAbs(rel), nil
}
