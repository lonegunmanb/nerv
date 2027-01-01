package modfetch

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"

	getter "github.com/hashicorp/go-getter/v2"
	"github.com/lonegunmanb/nerv/internal/lang"
	"github.com/zclconf/go-cty/cty"
)

var (
	ErrInvalidModule = errors.New("modfetch: invalid module configuration")
	ErrModuleCycle   = errors.New("modfetch: circular module dependency")
	ErrModuleDepth   = errors.New("modfetch: module nesting depth exceeds limit")
)

const maxModuleDepth = 4

// IsConfigError reports whether err represents an invalid module graph or source.
func IsConfigError(err error) bool {
	return errors.Is(err, ErrUnsupportedSource) || errors.Is(err, ErrInvalidModule) ||
		errors.Is(err, ErrModuleCycle) || errors.Is(err, ErrModuleDepth)
}

type RemoteFetcher interface {
	Fetch(ctx context.Context, src GitSource, dstDir string) (commitSHA string, err error)
}

type GoGetterFetcher struct{ client *getter.Client }

func NewGoGetterFetcher() *GoGetterFetcher {
	return &GoGetterFetcher{client: &getter.Client{Getters: []getter.Getter{&getter.GitGetter{}}}}
}

func (f *GoGetterFetcher) Fetch(ctx context.Context, src GitSource, dstDir string) (string, error) {
	parsed, err := validateGitSourceFields(src)
	if err != nil {
		return "", err
	}
	parent, err := os.MkdirTemp("", "nerv-modfetch-*")
	if err != nil {
		return "", fmt.Errorf("modfetch: create staging directory: %w", err)
	}
	defer func() { _ = os.RemoveAll(parent) }()
	stageDir := filepath.Join(parent, "repo")

	query := url.Values{}
	query.Set("ref", parsed.Ref)
	if !isLowerHex(parsed.Ref, 40) {
		query.Set("depth", "1")
	}
	sourceURL := "git::" + parsed.RepoURL + "?" + query.Encode()
	client := f.client
	if client == nil {
		client = NewGoGetterFetcher().client
	}
	if _, err := client.Get(ctx, &getter.Request{Src: sourceURL, Dst: stageDir, GetMode: getter.ModeAny}); err != nil {
		return "", fmt.Errorf("modfetch: fetch %s: %w", parsed.RepoURL, err)
	}
	commitSHA, err := resolveCommitSHA(stageDir, parsed.Ref)
	if err != nil {
		return "", err
	}
	if err := extractModuleFiles(stageDir, parsed.Subdir, dstDir); err != nil {
		return "", err
	}
	return commitSHA, nil
}

func validateGitSourceFields(src GitSource) (GitSource, error) {
	raw := "git::" + src.RepoURL
	if src.Subdir != "" {
		raw += "//" + src.Subdir
	}
	raw += "?ref=" + url.QueryEscape(src.Ref)
	parsed, err := ParseGitSource(raw)
	if err != nil {
		return GitSource{}, err
	}
	if parsed.RepoURL != src.RepoURL || parsed.Subdir != src.Subdir {
		return GitSource{}, fmt.Errorf("%w: malformed Git source fields", ErrUnsupportedSource)
	}
	return parsed, nil
}

func resolveCommitSHA(stageDir, ref string) (string, error) {
	gitDir := filepath.Join(stageDir, ".git")
	candidate := ""
	if info, err := os.Stat(gitDir); err == nil && info.IsDir() {
		candidate = readGitHeadCommit(gitDir)
		if candidate == "" {
			candidate = readPackedRef(gitDir, ref)
		}
		if candidate == "" {
			candidate = readGitRefFiles(gitDir, ref)
		}
		if candidate == "" {
			candidate = readFetchHead(gitDir)
		}
	}
	candidate = strings.ToLower(strings.TrimSpace(candidate))
	if isLowerHex(ref, 40) {
		if candidate != "" && candidate != ref {
			return "", fmt.Errorf("modfetch: resolved commit %q does not match pinned ref %q", candidate, ref)
		}
		return ref, nil
	}
	if !isLowerHex(candidate, 40) {
		return "", fmt.Errorf("modfetch: cannot resolve 40-character commit SHA for ref %q", ref)
	}
	return candidate, nil
}

func readGitHeadCommit(gitDir string) string {
	raw, err := os.ReadFile(filepath.Join(gitDir, "HEAD")) //nolint:gosec // G304: gitDir is the staging repository created by this fetcher.
	if err != nil {
		return ""
	}
	line := strings.TrimSpace(string(raw))
	if strings.HasPrefix(line, "ref: ") {
		return readGitRef(gitDir, strings.TrimSpace(strings.TrimPrefix(line, "ref: ")))
	}
	if isLowerHex(strings.ToLower(line), 40) {
		return line
	}
	return ""
}

func readGitRef(gitDir, refName string) string {
	if refName == "" || strings.Contains(refName, "..") || filepath.IsAbs(refName) {
		return ""
	}
	path := filepath.Join(gitDir, filepath.FromSlash(refName))
	if raw, err := os.ReadFile(path); err == nil { //nolint:gosec // G304: refName is constrained to relative Git ref paths under gitDir.
		if line := strings.TrimSpace(string(raw)); isLowerHex(strings.ToLower(line), 40) {
			return line
		}
	}
	return readPackedRefName(gitDir, refName)
}

func readPackedRef(gitDir, ref string) string {
	for _, name := range []string{"refs/tags/" + ref, "refs/heads/" + ref, "refs/remotes/origin/" + ref, ref} {
		if sha := readGitRef(gitDir, name); sha != "" {
			return sha
		}
	}
	return readPackedRefName(gitDir, "refs/tags/"+ref)
}

func readPackedRefName(gitDir, refName string) string {
	raw, err := os.ReadFile(filepath.Join(gitDir, "packed-refs")) //nolint:gosec // G304: gitDir is the staging repository created by this fetcher.
	if err != nil {
		return ""
	}
	for _, line := range strings.Split(string(raw), "\n") {
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "#") || strings.HasPrefix(line, "^") {
			continue
		}
		fields := strings.Fields(line)
		if len(fields) == 2 && fields[1] == refName {
			return fields[0]
		}
	}
	return ""
}

func readGitRefFiles(gitDir, ref string) string {
	for _, name := range []string{"refs/tags/" + ref, "refs/heads/" + ref, "refs/remotes/origin/" + ref} {
		if sha := readGitRef(gitDir, name); sha != "" {
			return sha
		}
	}
	return ""
}

func readFetchHead(gitDir string) string {
	raw, err := os.ReadFile(filepath.Join(gitDir, "FETCH_HEAD")) //nolint:gosec // G304: gitDir is the staging repository created by this fetcher.
	if err != nil {
		return ""
	}
	for _, line := range strings.Split(string(raw), "\n") {
		fields := strings.Fields(line)
		if len(fields) > 0 && isLowerHex(strings.ToLower(fields[0]), 40) {
			return fields[0]
		}
	}
	return ""
}

func extractModuleFiles(stageDir, subdir, dstDir string) error {
	sourceDir, err := secureModuleSourceDir(stageDir, subdir)
	if err != nil {
		return err
	}
	entries, err := os.ReadDir(sourceDir)
	if err != nil {
		return fmt.Errorf("modfetch: read fetched module directory: %w", err)
	}
	type moduleFile struct {
		name string
		data []byte
	}
	var files []moduleFile
	var total int64
	for _, entry := range entries {
		name := entry.Name()
		if !strings.HasSuffix(name, lang.ConfigSuffix) {
			continue
		}
		path := filepath.Join(sourceDir, name)
		info, err := os.Lstat(path)
		if err != nil {
			return fmt.Errorf("modfetch: stat fetched module file %q: %w", path, err)
		}
		if info.Mode()&os.ModeSymlink != 0 || !info.Mode().IsRegular() {
			return fmt.Errorf("modfetch: fetched module file %q must be a regular file", path)
		}
		if info.Size() > maxModuleFileBytes {
			return fmt.Errorf("modfetch: fetched module file %q exceeds the %d byte limit", path, maxModuleFileBytes)
		}
		if len(files)+1 > maxModuleFiles {
			return fmt.Errorf("modfetch: fetched module exceeds the %d file limit", maxModuleFiles)
		}
		data, err := os.ReadFile(path) //nolint:gosec // G304: path is a validated regular top-level file in the staging repository.
		if err != nil {
			return fmt.Errorf("modfetch: read fetched module file %q: %w", path, err)
		}
		if len(data) > maxModuleFileBytes {
			return fmt.Errorf("modfetch: fetched module file %q exceeds the %d byte limit", path, maxModuleFileBytes)
		}
		total += int64(len(data))
		if total > maxModuleTotalBytes {
			return fmt.Errorf("modfetch: fetched module exceeds the %d byte total limit", maxModuleTotalBytes)
		}
		files = append(files, moduleFile{name: name, data: data})
	}
	if len(files) == 0 {
		return fmt.Errorf("modfetch: fetched module contains no %s files", lang.ConfigSuffix)
	}
	if err := os.MkdirAll(dstDir, 0o700); err != nil {
		return fmt.Errorf("modfetch: create module destination: %w", err)
	}
	for _, file := range files {
		target := filepath.Join(dstDir, file.name)
		out, err := os.OpenFile(target, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600) //nolint:gosec // G304: file.name is a validated base name from the fetched module directory.
		if err != nil {
			return fmt.Errorf("modfetch: create extracted module file %q: %w", target, err)
		}
		if _, err := out.Write(file.data); err != nil {
			_ = out.Close()
			return fmt.Errorf("modfetch: write extracted module file %q: %w", target, err)
		}
		if err := out.Close(); err != nil {
			return fmt.Errorf("modfetch: close extracted module file %q: %w", target, err)
		}
	}
	return nil
}

func secureModuleSourceDir(stageDir, subdir string) (string, error) {
	current := stageDir
	if subdir == "" {
		info, err := os.Lstat(current)
		if err != nil {
			return "", fmt.Errorf("modfetch: stat staging directory: %w", err)
		}
		if info.Mode()&os.ModeSymlink != 0 || !info.IsDir() {
			return "", fmt.Errorf("modfetch: staging repository is not a directory")
		}
		return current, nil
	}
	for _, segment := range strings.Split(subdir, "/") {
		if segment == "" || segment == "." || segment == ".." {
			return "", fmt.Errorf("%w: invalid module subdirectory %q", ErrUnsupportedSource, subdir)
		}
		current = filepath.Join(current, segment)
		info, err := os.Lstat(current)
		if err != nil {
			return "", fmt.Errorf("modfetch: resolve module subdirectory %q: %w", subdir, err)
		}
		if info.Mode()&os.ModeSymlink != 0 || !info.IsDir() {
			return "", fmt.Errorf("modfetch: module subdirectory %q must contain only regular directories", subdir)
		}
	}
	return current, nil
}

type Installer struct{ Fetcher RemoteFetcher }

func (in Installer) Install(ctx context.Context, rootDir, stateDir string, upgrade bool) (LockFile, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return LockFile{}, err
		}
	}
	rootAbs, err := filepath.Abs(filepath.Clean(rootDir))
	if err != nil {
		return LockFile{}, fmt.Errorf("modfetch: resolve root directory %q: %w", rootDir, err)
	}
	stateAbs, err := filepath.Abs(filepath.Clean(stateDir))
	if err != nil {
		return LockFile{}, fmt.Errorf("modfetch: resolve state directory %q: %w", stateDir, err)
	}
	fetcher := in.Fetcher
	if fetcher == nil {
		fetcher = NewGoGetterFetcher()
	}
	run := &installRun{
		ctx:           ctx,
		fetcher:       fetcher,
		rootDir:       rootAbs,
		stateDir:      stateAbs,
		modulesDir:    filepath.Join(stateAbs, ModulesDirName),
		upgrade:       upgrade,
		existingByRaw: make(map[string]LockEntry),
		remotesByRaw:  make(map[string]*remoteDiscovery),
	}
	defer func() {
		if run.stagingRoot != "" {
			_ = os.RemoveAll(run.stagingRoot)
		}
	}()
	lock, err := LoadLockFile(stateAbs)
	if err == nil {
		for _, entry := range lock.Entries {
			if _, exists := run.existingByRaw[entry.RawSource]; !exists {
				run.existingByRaw[entry.RawSource] = entry
			}
		}
	} else if !errors.Is(err, fs.ErrNotExist) && !errors.Is(err, ErrLockfileCorrupt) {
		return LockFile{}, err
	}
	rootKey := rootAbs
	if realRoot, err := filepath.EvalSymlinks(rootAbs); err == nil {
		rootKey = realRoot
	}
	rootLoaded, loadDiags, err := lang.LoadDirectory(ctx, rootAbs)
	if err != nil {
		if errors.Is(err, lang.ErrNoConfigFiles) {
			return LockFile{}, fmt.Errorf("%w: %w", ErrInvalidModule, err)
		}
		return LockFile{}, err
	}
	if loadDiags.HasErrors() {
		return LockFile{}, fmt.Errorf("%w: %s", ErrInvalidModule, lang.FormatDiagnostics(loadDiags))
	}
	if err := run.scanLoaded(rootLoaded, rootAbs, 0, []string{rootKey}, false); err != nil {
		return LockFile{}, err
	}
	entries := make([]LockEntry, 0, len(run.remotesByRaw))
	for _, discovery := range run.remotesByRaw {
		entries = append(entries, discovery.entry)
	}
	slices.SortFunc(entries, func(a, b LockEntry) int { return strings.Compare(a.RawSource, b.RawSource) })
	if err := run.commit(entries); err != nil {
		return LockFile{}, err
	}
	return LockFile{Entries: entries}, nil
}

type remoteDiscovery struct {
	entry   LockEntry
	baseDir string
	tmpDir  string
	loaded  lang.LoadedConfig
	reused  bool
}

type installRun struct {
	ctx           context.Context
	fetcher       RemoteFetcher
	rootDir       string
	stateDir      string
	modulesDir    string
	upgrade       bool
	existingByRaw map[string]LockEntry
	remotesByRaw  map[string]*remoteDiscovery
	stagingRoot   string
	swapSeq       int
}

type moduleEdge struct {
	name      string
	rawSource string
}

func (in *installRun) collectModuleEdges(loaded lang.LoadedConfig, baseDir string) ([]moduleEdge, error) {
	evalCtx := lang.NewBaseConfig(in.ctx, baseDir, lang.OverrideFunctions()).EmptyEvalContext()
	edges := make([]moduleEdge, 0)
	for _, block := range loaded.Blocks {
		if block == nil || block.Block == nil || block.Type != "module" {
			continue
		}
		if len(block.Labels) != 1 || strings.TrimSpace(block.Labels[0]) == "" {
			return nil, fmt.Errorf("%w: module block requires exactly one non-empty name label", ErrInvalidModule)
		}
		name := block.Labels[0]
		sourceAttr, ok := block.Attributes()["source"]
		if !ok || sourceAttr == nil || sourceAttr.Expr == nil {
			return nil, fmt.Errorf("%w: module %q is missing a source attribute", ErrInvalidModule, name)
		}
		value, valueDiags := sourceAttr.Expr.Value(evalCtx)
		if valueDiags.HasErrors() || !value.IsKnown() || value.IsNull() || !value.Type().Equals(cty.String) {
			return nil, fmt.Errorf("%w: module %q source must be a static string", ErrInvalidModule, name)
		}
		rawSource := value.AsString()
		if strings.TrimSpace(rawSource) == "" {
			return nil, fmt.Errorf("%w: module %q source must not be blank", ErrInvalidModule, name)
		}
		edges = append(edges, moduleEdge{name: name, rawSource: rawSource})
	}
	return edges, nil
}

func (in *installRun) scanLoaded(loaded lang.LoadedConfig, baseDir string, depth int, stack []string, remote bool) error {
	edges, err := in.collectModuleEdges(loaded, baseDir)
	if err != nil {
		return err
	}
	for _, edge := range edges {
		childDepth := depth + 1
		if childDepth > maxModuleDepth {
			return fmt.Errorf("%w: module %q at depth %d exceeds maximum depth %d", ErrModuleDepth, edge.name, childDepth, maxModuleDepth)
		}
		if isRelativeModuleSource(edge.rawSource) {
			if err := in.scanLocalEdge(edge, baseDir, childDepth, stack, remote); err != nil {
				return err
			}
			continue
		}
		if err := in.scanRemoteEdge(edge, childDepth, stack); err != nil {
			return err
		}
	}
	return nil
}

func (in *installRun) scanLocalEdge(edge moduleEdge, baseDir string, childDepth int, stack []string, remote bool) error {
	if remote {
		return fmt.Errorf("%w: remote module %q may not reference local source %q", ErrUnsupportedSource, edge.name, edge.rawSource)
	}
	resolved, err := (lang.LocalModuleResolver{AllowedRoot: in.rootDir}).Resolve(in.ctx, baseDir, edge.rawSource)
	if err != nil {
		if in.ctx != nil && in.ctx.Err() != nil {
			return in.ctx.Err()
		}
		return fmt.Errorf("%w: resolve local module %q: %w", ErrInvalidModule, edge.rawSource, err)
	}
	if slices.Contains(stack, resolved.CanonicalKey) {
		return fmt.Errorf("%w: local module %q", ErrModuleCycle, edge.rawSource)
	}
	childLoaded, childDiags, err := lang.LoadDirectory(in.ctx, resolved.BaseDir)
	if err != nil {
		if errors.Is(err, lang.ErrNoConfigFiles) {
			return fmt.Errorf("%w: %w", ErrInvalidModule, err)
		}
		return err
	}
	if childDiags.HasErrors() {
		return fmt.Errorf("%w: %s", ErrInvalidModule, lang.FormatDiagnostics(childDiags))
	}
	nextStack := append(slices.Clone(stack), resolved.CanonicalKey)
	return in.scanLoaded(childLoaded, resolved.BaseDir, childDepth, nextStack, false)
}

func (in *installRun) scanRemoteEdge(edge moduleEdge, childDepth int, stack []string) error {
	src, err := ParseGitSource(edge.rawSource)
	if err != nil {
		return err
	}
	key := src.CanonicalKey()
	if slices.Contains(stack, key) {
		return fmt.Errorf("%w: remote module %q", ErrModuleCycle, edge.rawSource)
	}
	discovery, err := in.resolveRemoteEdge(edge.rawSource, src)
	if err != nil {
		return err
	}
	nextStack := append(slices.Clone(stack), key)
	return in.scanLoaded(discovery.loaded, discovery.baseDir, childDepth, nextStack, true)
}

func (in *installRun) resolveRemoteEdge(rawSource string, src GitSource) (*remoteDiscovery, error) {
	if prior, ok := in.remotesByRaw[rawSource]; ok {
		return prior, nil
	}
	if !in.upgrade {
		reused, ok, err := in.tryReuse(rawSource, src)
		if err != nil {
			return nil, err
		}
		if ok {
			in.remotesByRaw[rawSource] = reused
			return reused, nil
		}
	}
	discovery, err := in.fetchRemote(rawSource, src)
	if err != nil {
		return nil, err
	}
	in.remotesByRaw[rawSource] = discovery
	return discovery, nil
}

func (in *installRun) reusableCacheDir(entry LockEntry, src GitSource) (string, bool) {
	if entry.CanonicalKey != src.CanonicalKey() || entry.RepoURL != src.RepoURL || entry.Subdir != src.Subdir || entry.Ref != src.Ref ||
		!isLowerHex(entry.CanonicalKey, 16) || !isLowerHex(entry.CommitSHA, 40) || !isLowerHex(entry.ContentSHA256, 64) {
		return "", false
	}
	cacheDir := filepath.Join(in.modulesDir, entry.CanonicalKey)
	rel, err := filepath.Rel(in.modulesDir, cacheDir)
	if err != nil || rel != entry.CanonicalKey {
		return "", false
	}
	info, err := os.Lstat(cacheDir)
	if err != nil || info.Mode()&os.ModeSymlink != 0 || !info.IsDir() {
		return "", false
	}
	digest, _, err := ComputeDirDigest(cacheDir)
	if err != nil || digest != entry.ContentSHA256 {
		return "", false
	}
	return cacheDir, true
}

func (in *installRun) tryReuse(rawSource string, src GitSource) (*remoteDiscovery, bool, error) {
	entry, ok := in.existingByRaw[rawSource]
	if !ok {
		return nil, false, nil
	}
	cacheDir, ok := in.reusableCacheDir(entry, src)
	if !ok {
		return nil, false, nil
	}
	loaded, loadDiags, err := lang.LoadDirectory(in.ctx, cacheDir)
	if err != nil {
		if errors.Is(err, lang.ErrNoConfigFiles) {
			return nil, false, fmt.Errorf("%w: %w", ErrInvalidModule, err)
		}
		return nil, false, err
	}
	if loadDiags.HasErrors() {
		return nil, false, fmt.Errorf("%w: %s", ErrInvalidModule, lang.FormatDiagnostics(loadDiags))
	}
	return &remoteDiscovery{entry: entry, baseDir: cacheDir, loaded: loaded, reused: true}, true, nil
}

func (in *installRun) fetchRemote(rawSource string, src GitSource) (*remoteDiscovery, error) {
	if in.stagingRoot == "" {
		if err := os.MkdirAll(in.stateDir, 0o700); err != nil {
			return nil, fmt.Errorf("modfetch: create state directory: %w", err)
		}
		root, err := os.MkdirTemp(in.stateDir, ".modfetch-stage-*")
		if err != nil {
			return nil, fmt.Errorf("modfetch: create staging root: %w", err)
		}
		in.stagingRoot = root
	}
	tmpDir, err := os.MkdirTemp(in.stagingRoot, "module-*")
	if err != nil {
		return nil, fmt.Errorf("modfetch: create module staging directory: %w", err)
	}
	commitSHA, err := in.fetcher.Fetch(in.ctx, src, tmpDir)
	if err != nil {
		return nil, err
	}
	if !isLowerHex(commitSHA, 40) {
		return nil, fmt.Errorf("modfetch: fetcher returned invalid commit SHA %q", commitSHA)
	}
	digest, _, err := ComputeDirDigest(tmpDir)
	if err != nil {
		return nil, err
	}
	loaded, loadDiags, err := lang.LoadDirectory(in.ctx, tmpDir)
	if err != nil {
		if errors.Is(err, lang.ErrNoConfigFiles) {
			return nil, fmt.Errorf("%w: %w", ErrInvalidModule, err)
		}
		return nil, err
	}
	if loadDiags.HasErrors() {
		return nil, fmt.Errorf("%w: %s", ErrInvalidModule, lang.FormatDiagnostics(loadDiags))
	}
	return &remoteDiscovery{
		entry: LockEntry{
			RawSource:     rawSource,
			CanonicalKey:  src.CanonicalKey(),
			RepoURL:       src.RepoURL,
			Subdir:        src.Subdir,
			Ref:           src.Ref,
			CommitSHA:     commitSHA,
			ContentSHA256: digest,
		},
		baseDir: tmpDir,
		tmpDir:  tmpDir,
		loaded:  loaded,
	}, nil
}

type dirSwap struct {
	target string
	backup string
	hadOld bool
}

func (in *installRun) pendingInstalls(entries []LockEntry) []*remoteDiscovery {
	var toInstall []*remoteDiscovery
	for _, entry := range entries {
		discovery := in.remotesByRaw[entry.RawSource]
		if discovery != nil && !discovery.reused {
			toInstall = append(toInstall, discovery)
		}
	}
	return toInstall
}

func (in *installRun) commit(entries []LockEntry) error {
	swaps, err := in.applySwaps(in.pendingInstalls(entries))
	if err != nil {
		return err
	}
	if err := WriteLockFile(in.stateDir, LockFile{Entries: entries}); err != nil {
		rollbackDirSwaps(swaps)
		return err
	}
	return cleanupDirBackups(swaps)
}

func (in *installRun) applySwaps(toInstall []*remoteDiscovery) ([]dirSwap, error) {
	if len(toInstall) > 0 {
		if err := os.MkdirAll(in.modulesDir, 0o700); err != nil {
			return nil, fmt.Errorf("modfetch: create module cache directory: %w", err)
		}
	}
	swaps := make([]dirSwap, 0, len(toInstall))
	for _, discovery := range toInstall {
		swap, err := in.moveModuleIntoCache(discovery)
		if err != nil {
			rollbackDirSwaps(swaps)
			return nil, err
		}
		swaps = append(swaps, swap)
	}
	return swaps, nil
}

func (in *installRun) moveModuleIntoCache(discovery *remoteDiscovery) (dirSwap, error) {
	target := filepath.Join(in.modulesDir, discovery.entry.CanonicalKey)
	in.swapSeq++
	swap := dirSwap{
		target: target,
		backup: filepath.Join(in.modulesDir, fmt.Sprintf(".%s.bak-%d", discovery.entry.CanonicalKey, in.swapSeq)),
	}
	exists, err := pathExists(target)
	if err != nil {
		return dirSwap{}, fmt.Errorf("modfetch: stat existing module cache %q: %w", target, err)
	}
	if exists {
		if err := os.Rename(target, swap.backup); err != nil {
			return dirSwap{}, fmt.Errorf("modfetch: move existing module cache %q aside: %w", target, err)
		}
		swap.hadOld = true
	}
	if err := os.Rename(discovery.tmpDir, target); err != nil {
		if !swap.hadOld {
			return dirSwap{}, fmt.Errorf("modfetch: publish module cache %q: %w", target, err)
		}
		restoreErr := os.Rename(swap.backup, target)
		if restoreErr != nil {
			return dirSwap{}, errors.Join(
				fmt.Errorf("modfetch: publish module cache %q: %w", target, err),
				fmt.Errorf("modfetch: restore module cache backup: %w", restoreErr),
			)
		}
		return dirSwap{}, fmt.Errorf("modfetch: publish module cache %q: %w", target, err)
	}
	return swap, nil
}

func rollbackDirSwaps(swaps []dirSwap) {
	for i := len(swaps) - 1; i >= 0; i-- {
		swap := swaps[i]
		_ = os.RemoveAll(swap.target)
		if swap.hadOld {
			_ = os.Rename(swap.backup, swap.target)
		}
	}
}

func cleanupDirBackups(swaps []dirSwap) error {
	for _, swap := range swaps {
		if swap.hadOld {
			if err := os.RemoveAll(swap.backup); err != nil {
				return fmt.Errorf("modfetch: remove module cache backup %q: %w", swap.backup, err)
			}
		}
	}
	return nil
}

func pathExists(path string) (bool, error) {
	_, err := os.Lstat(path)
	if err == nil {
		return true, nil
	}
	if errors.Is(err, fs.ErrNotExist) {
		return false, nil
	}
	return false, err
}
