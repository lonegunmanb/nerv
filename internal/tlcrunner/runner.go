package tlcrunner

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"regexp"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/lonegunmanb/nerv/tools/tla2tools"
)

const (
	defaultJarPath   = "tools/tla/tla2tools.jar"
	defaultMaxHeap   = "1536m"
	defaultWorkers   = 2
	defaultTimeout   = 5 * time.Minute
	maxHeapEnvVar    = "NERV_TLC_MAX_HEAP"
	workersEnvVar    = "NERV_TLC_WORKERS"
	containerImage   = "eclipse-temurin:21-jre-alpine"
	containerMetaDir = "/tmp/tlc-meta"
	containerWorkDir = "/work"
	containerCfgDir  = "/cfg"
	containerJarPath = "/tla/tla2tools.jar"
	cleanupTimeout   = 15 * time.Second
	successBanner    = "Model checking completed. No error has been found."
)

var (
	distinctStatesPattern = regexp.MustCompile(`([\d,]+)\s+distinct states found`)
	exitStatusPattern     = regexp.MustCompile(`exit status (\d+)`)
	containerSequence     atomic.Uint64
)

var (
	lockMutexesMu sync.Mutex
	lockMutexes   = map[string]*lockMutexEntry{}
)

type lockMutexEntry struct {
	mutex sync.Mutex
	refs  int
}

// CommandExec is the subprocess boundary; implementations return combined stdout and stderr.
type CommandExec interface {
	CombinedOutput(ctx context.Context, name string, args ...string) ([]byte, error)
}

// RunOptions configures one TLC model-check invocation and its proof cache behavior.
type RunOptions struct {
	ModelName       string
	TLAPath         string
	CFGPath         string
	JarPath         string
	LockPath        string
	MaxHeap         string
	Workers         int
	CheckDeadlock   bool
	Force           bool
	UpdateLock      bool
	Timeout         time.Duration
	Exec            CommandExec
	LookPath        func(string) (string, error)
	VerifyJar       func(path, expectedSHA256 string) error
	ReplaceLockFile ReplaceFileFunc
}

// VerifyResult reports the outcome of a TLC run or proof cache hit.
type VerifyResult struct {
	ModelName      string
	Fingerprint    string
	Skipped        bool
	DistinctStates int64
	Duration       time.Duration
	RawOutput      string
}

type osCommandExec struct{}

func (osCommandExec) CombinedOutput(ctx context.Context, name string, args ...string) ([]byte, error) {
	//nolint:gosec // G204: TLC runtime and arguments are constructed from fixed flags and resolved paths.
	cmd := exec.CommandContext(ctx, name, args...)
	return cmd.CombinedOutput()
}

type tlcInvocation func(ctx context.Context, opts RunOptions) ([]byte, error)

// Run executes tlc2.TLC for opts using local Java when available, otherwise a container runtime.
func Run(ctx context.Context, opts RunOptions) (VerifyResult, error) {
	resolved := resolveRunOptions(opts)
	if err := resolved.VerifyJar(resolved.JarPath, tla2tools.PinnedSHA256); err != nil {
		return VerifyResult{ModelName: resolved.ModelName}, fmt.Errorf("tlcrunner: verify pinned TLC JAR %s: %w", resolved.JarPath, err)
	}
	start := time.Now()
	invocation, err := selectRuntime(resolved)
	if err != nil {
		return VerifyResult{ModelName: resolved.ModelName}, err
	}
	commandCtx, cancel := context.WithTimeout(ctx, resolved.Timeout)
	defer cancel()

	output, execErr := invocation(commandCtx, resolved)
	result := VerifyResult{
		ModelName: resolved.ModelName,
		Duration:  time.Since(start),
		RawOutput: string(output),
	}
	if err := evaluateTLCResult(output, execErr); err != nil {
		return result, err
	}
	result.DistinctStates = parseDistinctStates(output)
	return result, nil
}

// VerifyCached skips TLC on a matching proofs.lock.json entry and atomically updates the lock on success.
func VerifyCached(ctx context.Context, opts RunOptions) (VerifyResult, error) {
	tlaBytes, err := os.ReadFile(opts.TLAPath)
	if err != nil {
		return VerifyResult{ModelName: opts.ModelName}, fmt.Errorf("tlcrunner: read TLA model %s: %w", opts.TLAPath, err)
	}
	cfgBytes, err := os.ReadFile(opts.CFGPath)
	if err != nil {
		return VerifyResult{ModelName: opts.ModelName}, fmt.Errorf("tlcrunner: read TLC config %s: %w", opts.CFGPath, err)
	}
	fingerprint := ComputeFingerprint(tlaBytes, cfgBytes, tla2tools.PinnedSHA256, opts.CheckDeadlock)

	if !opts.Force && opts.LockPath != "" {
		lock, err := LoadProofLock(opts.LockPath)
		if err != nil {
			return VerifyResult{ModelName: opts.ModelName, Fingerprint: fingerprint}, err
		}
		if CheckProofLock(lock, opts.ModelName, fingerprint) {
			return VerifyResult{ModelName: opts.ModelName, Fingerprint: fingerprint, Skipped: true}, nil
		}
	}

	stagedTLA, stagedCFG, cleanup, err := stageModelInputs(opts.TLAPath, opts.CFGPath, tlaBytes, cfgBytes)
	if err != nil {
		return VerifyResult{ModelName: opts.ModelName, Fingerprint: fingerprint}, err
	}
	defer cleanup()
	runOpts := opts
	runOpts.TLAPath, runOpts.CFGPath = stagedTLA, stagedCFG

	result, err := Run(ctx, runOpts)
	result.ModelName = opts.ModelName
	result.Fingerprint = fingerprint
	if err != nil {
		return result, err
	}
	if !opts.UpdateLock || opts.LockPath == "" {
		return result, nil
	}
	if err := updateProofLock(opts, fingerprint, result.DistinctStates); err != nil {
		return result, err
	}
	return result, nil
}

func updateProofLock(opts RunOptions, fingerprint string, distinctStates int64) error {
	key, entry := lockMutexFor(opts.LockPath)
	entry.mutex.Lock()
	defer releaseLockMutex(key, entry)

	lock, err := LoadProofLock(opts.LockPath)
	if err != nil {
		return err
	}
	lock.Version = proofLockVersion
	if lock.Models == nil {
		lock.Models = map[string]ProofLockEntry{}
	}
	lock.Models[opts.ModelName] = ProofLockEntry{
		Fingerprint:    fingerprint,
		DistinctStates: distinctStates,
		VerifiedAt:     time.Now().UTC().Format(time.RFC3339),
	}
	return SaveProofLockWithReplace(opts.LockPath, lock, opts.ReplaceLockFile)
}

func lockMutexFor(lockPath string) (string, *lockMutexEntry) {
	key := canonicalLockPath(lockPath)
	lockMutexesMu.Lock()
	defer lockMutexesMu.Unlock()
	entry := lockMutexes[key]
	if entry == nil {
		entry = &lockMutexEntry{}
		lockMutexes[key] = entry
	}
	entry.refs++
	return key, entry
}

func canonicalLockPath(lockPath string) string {
	abs, err := filepath.Abs(lockPath)
	if err != nil {
		abs = filepath.Clean(lockPath)
	} else {
		abs = filepath.Clean(abs)
	}
	parent, ok := resolveExistingAncestor(filepath.Dir(abs))
	if !ok {
		parent = filepath.Dir(abs)
	}
	key := filepath.Join(parent, filepath.Base(abs))
	if runtime.GOOS == "windows" || runtime.GOOS == "darwin" {
		key = strings.ToLower(key)
	}
	return key
}

func resolveExistingAncestor(candidate string) (string, bool) {
	clean := filepath.Clean(candidate)
	var missing []string
	current := clean
	for {
		if resolved, err := filepath.EvalSymlinks(current); err == nil {
			for i := len(missing) - 1; i >= 0; i-- {
				resolved = filepath.Join(resolved, missing[i])
			}
			return resolved, true
		}
		parent := filepath.Dir(current)
		if parent == current {
			return clean, false
		}
		missing = append(missing, filepath.Base(current))
		current = parent
	}
}

func releaseLockMutex(key string, entry *lockMutexEntry) {
	entry.mutex.Unlock()
	lockMutexesMu.Lock()
	entry.refs--
	if entry.refs == 0 {
		delete(lockMutexes, key)
	}
	lockMutexesMu.Unlock()
}

func resolveRunOptions(opts RunOptions) RunOptions {
	if opts.JarPath == "" {
		opts.JarPath = tla2tools.ResolveJarPath(defaultJarPath)
	}
	if opts.MaxHeap == "" {
		opts.MaxHeap = os.Getenv(maxHeapEnvVar)
	}
	if opts.MaxHeap == "" {
		opts.MaxHeap = defaultMaxHeap
	}
	if opts.Workers <= 0 {
		opts.Workers = parseWorkers(os.Getenv(workersEnvVar))
	}
	if opts.Timeout <= 0 {
		opts.Timeout = defaultTimeout
	}
	if opts.Exec == nil {
		opts.Exec = osCommandExec{}
	}
	if opts.LookPath == nil {
		opts.LookPath = exec.LookPath
	}
	if opts.VerifyJar == nil {
		opts.VerifyJar = tla2tools.VerifyFileSHA256
	}
	return opts
}

func parseWorkers(raw string) int {
	if raw == "" {
		return defaultWorkers
	}
	workers, err := strconv.Atoi(strings.TrimSpace(raw))
	if err != nil || workers <= 0 {
		return defaultWorkers
	}
	return workers
}

func selectRuntime(opts RunOptions) (tlcInvocation, error) {
	if javaPath, err := opts.LookPath("java"); err == nil {
		return func(ctx context.Context, runOpts RunOptions) ([]byte, error) {
			return runLocalJava(ctx, runOpts, javaPath)
		}, nil
	}
	for _, runtimeName := range []string{"podman", "docker"} {
		runtimePath, err := opts.LookPath(runtimeName)
		if err != nil {
			continue
		}
		return func(ctx context.Context, runOpts RunOptions) ([]byte, error) {
			return runContainer(ctx, runOpts, runtimePath)
		}, nil
	}
	return nil, errors.New("tlcrunner: neither local java nor podman/docker container runtime is available")
}

func runLocalJava(ctx context.Context, opts RunOptions, javaPath string) ([]byte, error) {
	inputs, err := prepareLocalRunInputs(opts)
	if err != nil {
		return nil, err
	}
	defer inputs.cleanup()

	metaDir, err := os.MkdirTemp("", "nerv-tlc-meta-*")
	if err != nil {
		return nil, fmt.Errorf("tlcrunner: create TLC metadata directory: %w", err)
	}
	defer func() { _ = os.RemoveAll(metaDir) }()

	args := []string{
		"-XX:+UseParallelGC",
		"-Xmx" + opts.MaxHeap,
		"-cp", opts.JarPath,
		"tlc2.TLC",
		"-workers", strconv.Itoa(opts.Workers),
		"-metadir", metaDir,
	}
	args = appendDeadlockFlag(args, opts.CheckDeadlock)
	args = append(args, "-config", inputs.cfgArgument, inputs.tlaPath)
	return opts.Exec.CombinedOutput(ctx, javaPath, args...)
}

type localRunInputs struct {
	tlaPath     string
	cfgArgument string
	cleanup     func()
}

func prepareLocalRunInputs(opts RunOptions) (localRunInputs, error) {
	tlaAbs, err := filepath.Abs(opts.TLAPath)
	if err != nil {
		return localRunInputs{}, fmt.Errorf("tlcrunner: resolve TLA path: %w", err)
	}
	cfgAbs, err := filepath.Abs(opts.CFGPath)
	if err != nil {
		return localRunInputs{}, fmt.Errorf("tlcrunner: resolve CFG path: %w", err)
	}
	tlaDir := filepath.Dir(tlaAbs)
	if cfgArgument, ok := relativeTLCConfigArgument(tlaDir, cfgAbs); ok {
		return localRunInputs{tlaPath: tlaAbs, cfgArgument: cfgArgument, cleanup: func() {}}, nil
	}
	resolvedTLADir := resolveDirectorySymlinks(tlaDir)
	resolvedCFGDir := resolveDirectorySymlinks(filepath.Dir(cfgAbs))
	resolvedTLAPath := filepath.Join(resolvedTLADir, filepath.Base(tlaAbs))
	resolvedCFGPath := filepath.Join(resolvedCFGDir, filepath.Base(cfgAbs))
	if cfgArgument, ok := relativeTLCConfigArgument(resolvedTLADir, resolvedCFGPath); ok {
		return localRunInputs{tlaPath: resolvedTLAPath, cfgArgument: cfgArgument, cleanup: func() {}}, nil
	}

	tlaBytes, err := os.ReadFile(opts.TLAPath)
	if err != nil {
		return localRunInputs{}, fmt.Errorf("tlcrunner: read TLA model %s: %w", opts.TLAPath, err)
	}
	cfgBytes, err := os.ReadFile(opts.CFGPath)
	if err != nil {
		return localRunInputs{}, fmt.Errorf("tlcrunner: read TLC config %s: %w", opts.CFGPath, err)
	}
	stagedTLA, stagedCFG, cleanup, err := stageModelInputs(opts.TLAPath, opts.CFGPath, tlaBytes, cfgBytes)
	if err != nil {
		return localRunInputs{}, err
	}
	return localRunInputs{tlaPath: stagedTLA, cfgArgument: filepath.Base(stagedCFG), cleanup: cleanup}, nil
}

func relativeTLCConfigArgument(modelDir, cfgPath string) (string, bool) {
	cfgArgument, err := filepath.Rel(modelDir, cfgPath)
	if err != nil || cfgArgument == "" || filepath.IsAbs(cfgArgument) {
		return "", false
	}
	wantInfo, err := os.Stat(cfgPath)
	if err != nil {
		return "", false
	}
	candidate := strings.TrimSuffix(modelDir, string(filepath.Separator)) + string(filepath.Separator) + cfgArgument
	gotInfo, err := os.Stat(candidate)
	if err != nil || !os.SameFile(wantInfo, gotInfo) {
		return "", false
	}
	return cfgArgument, true
}

func resolveDirectorySymlinks(candidate string) string {
	if resolved, err := filepath.EvalSymlinks(candidate); err == nil {
		return resolved
	}
	return candidate
}

func runContainer(ctx context.Context, opts RunOptions, runtimePath string) ([]byte, error) {
	tlaDir, err := filepath.Abs(filepath.Dir(opts.TLAPath))
	if err != nil {
		return nil, fmt.Errorf("tlcrunner: resolve TLA directory: %w", err)
	}
	cfgDir, err := filepath.Abs(filepath.Dir(opts.CFGPath))
	if err != nil {
		return nil, fmt.Errorf("tlcrunner: resolve CFG directory: %w", err)
	}
	jarPath, err := filepath.Abs(opts.JarPath)
	if err != nil {
		return nil, fmt.Errorf("tlcrunner: resolve JAR path: %w", err)
	}

	containerName := newContainerName()
	separateConfig := cfgDir != tlaDir
	args := []string{"run", "--rm", "--name", containerName, "-v", tlaDir + ":" + containerWorkDir + ":ro"}
	if separateConfig {
		args = append(args, "-v", cfgDir+":"+containerCfgDir+":ro")
	}
	args = append(args, "-v", jarPath+":"+containerJarPath+":ro", containerImage,
		"java", "-XX:+UseParallelGC", "-Xmx"+opts.MaxHeap, "-cp", containerJarPath, "tlc2.TLC",
		"-workers", strconv.Itoa(opts.Workers), "-metadir", containerMetaDir)
	args = appendDeadlockFlag(args, opts.CheckDeadlock)
	cfgBase := path.Base(filepath.ToSlash(opts.CFGPath))
	cfgArgument := cfgBase
	if separateConfig {
		cfgArgument = path.Join("..", strings.TrimPrefix(containerCfgDir, "/"), cfgBase)
	}
	tlaBase := path.Base(filepath.ToSlash(opts.TLAPath))
	args = append(args, "-config", cfgArgument, path.Join(containerWorkDir, tlaBase))

	output, execErr := opts.Exec.CombinedOutput(ctx, runtimePath, args...)
	if execErr != nil && ctx.Err() != nil {
		if cleanupErr := removeContainer(runtimePath, containerName, opts.Exec); cleanupErr != nil {
			return output, fmt.Errorf("%w (container cleanup failed: %w)", execErr, cleanupErr)
		}
	}
	return output, execErr
}

func newContainerName() string {
	return fmt.Sprintf("nerv-tlc-%d-%d-%d", os.Getpid(), time.Now().UnixNano(), containerSequence.Add(1))
}

func removeContainer(runtimePath, containerName string, exec CommandExec) error {
	cleanupCtx, cancel := context.WithTimeout(context.Background(), cleanupTimeout)
	defer cancel()
	output, err := exec.CombinedOutput(cleanupCtx, runtimePath, "rm", "-f", containerName)
	if err == nil {
		return nil
	}
	lower := strings.ToLower(string(output))
	if strings.Contains(lower, "no such container") || strings.Contains(lower, "no container with name or id") ||
		strings.Contains(lower, "no such object") {
		return nil
	}
	return fmt.Errorf("remove container %s: %w: %s", containerName, err, strings.TrimSpace(string(output)))
}

func appendDeadlockFlag(args []string, checkDeadlock bool) []string {
	if !checkDeadlock {
		return append(args, "-deadlock")
	}
	return args
}

func evaluateTLCResult(output []byte, execErr error) error {
	text := string(output)
	success := strings.Contains(text, successBanner)
	if execErr == nil && success {
		return nil
	}
	diagnosis := classifyFailure(text, execErr, success)
	if execErr != nil {
		return fmt.Errorf("tlc: %s: %w: %s", diagnosis, execErr, strings.TrimSpace(text))
	}
	return fmt.Errorf("tlc: %s: %s", diagnosis, strings.TrimSpace(text))
}

func classifyFailure(text string, execErr error, success bool) string {
	if diagnosis := classifyFailureLines(text); diagnosis != "" {
		return diagnosis
	}
	if diagnosis := classifyFailureExitCode(execErr); diagnosis != "" {
		return diagnosis
	}
	switch {
	case execErr != nil:
		return "TLC exited with an error"
	case !success:
		return "TLC did not report a successful model check"
	default:
		return "TLC failed"
	}
}

func classifyFailureLines(text string) string {
	for _, rawLine := range strings.Split(text, "\n") {
		line := strings.ToLower(strings.TrimSpace(rawLine))
		line = strings.TrimSpace(strings.TrimPrefix(line, "error:"))
		line = strings.TrimSpace(strings.TrimPrefix(line, "***"))
		switch {
		case strings.HasPrefix(line, "syntax error"):
			return "syntax error"
		case strings.HasPrefix(line, "parse error"):
			return "parse/semantic failure"
		case strings.HasPrefix(line, "parsing or semantic analysis failed"):
			return "parse/semantic failure"
		case strings.HasPrefix(line, "deadlock reached"):
			return "deadlock reached"
		case strings.HasPrefix(line, "invariant ") && strings.Contains(line, "violated"):
			return "invariant violated"
		case strings.HasPrefix(line, "temporal properties were violated"):
			return "temporal property violated"
		case strings.HasPrefix(line, "property ") && strings.Contains(line, "violated"):
			return "temporal property violated"
		case strings.HasPrefix(line, "action property ") && strings.Contains(line, "violated"):
			return "temporal property violated"
		}
	}
	return ""
}

func classifyFailureExitCode(execErr error) string {
	code := -1
	var exitErr *exec.ExitError
	if errors.As(execErr, &exitErr) {
		code = exitErr.ExitCode()
	}
	if code < 0 && execErr != nil {
		if match := exitStatusPattern.FindStringSubmatch(execErr.Error()); len(match) == 2 {
			if parsed, err := strconv.Atoi(match[1]); err == nil {
				code = parsed
			}
		}
	}
	switch code {
	case 10:
		return "assumption violated"
	case 11:
		return "deadlock reached"
	case 12:
		return "invariant violated"
	case 13:
		return "temporal property violated"
	case 14:
		return "assertion violated"
	case 150, 151:
		return "parse/semantic failure"
	default:
		return ""
	}
}

func parseDistinctStates(output []byte) int64 {
	matches := distinctStatesPattern.FindAllSubmatch(output, -1)
	if len(matches) == 0 {
		return 0
	}
	raw := strings.ReplaceAll(string(matches[len(matches)-1][1]), ",", "")
	states, err := strconv.ParseInt(raw, 10, 64)
	if err != nil {
		return 0
	}
	return states
}

func stageModelInputs(tlaPath, cfgPath string, tlaBytes, cfgBytes []byte) (string, string, func(), error) {
	stageDir, err := os.MkdirTemp("", "nerv-tlc-inputs-*")
	if err != nil {
		return "", "", func() {}, fmt.Errorf("tlcrunner: create TLC input snapshot: %w", err)
	}
	cleanup := func() { _ = os.RemoveAll(stageDir) }

	tlaAbs, err := filepath.Abs(tlaPath)
	if err != nil {
		cleanup()
		return "", "", func() {}, fmt.Errorf("tlcrunner: resolve TLA path for snapshot: %w", err)
	}
	if err := copySupportingTLAModules(filepath.Dir(tlaAbs), stageDir, tlaAbs); err != nil {
		cleanup()
		return "", "", func() {}, err
	}

	stagedTLA := filepath.Join(stageDir, filepath.Base(tlaAbs))
	stagedCFG := filepath.Join(stageDir, filepath.Base(cfgPath))
	if err := os.WriteFile(stagedTLA, tlaBytes, 0o600); err != nil { //nolint:gosec // G703: snapshot paths are built inside a private temp directory.
		cleanup()
		return "", "", func() {}, fmt.Errorf("tlcrunner: snapshot TLA model %s: %w", tlaPath, err)
	}
	if err := os.WriteFile(stagedCFG, cfgBytes, 0o600); err != nil { //nolint:gosec // G703: snapshot paths are built inside a private temp directory.
		cleanup()
		return "", "", func() {}, fmt.Errorf("tlcrunner: snapshot TLC config %s: %w", cfgPath, err)
	}
	return stagedTLA, stagedCFG, cleanup, nil
}

type supportingModuleSnapshot struct {
	srcDir  string
	dstDir  string
	dstPath string
	skipTLA string
	dstInfo fs.FileInfo
}

func copySupportingTLAModules(srcDir, dstDir, skipTLA string) error {
	cleanDst := filepath.Clean(dstDir)
	dstInfo, err := os.Stat(cleanDst)
	if err != nil {
		return fmt.Errorf("tlcrunner: inspect TLC input snapshot %s: %w", dstDir, err)
	}
	snapshot := supportingModuleSnapshot{
		srcDir: srcDir, dstDir: dstDir, dstPath: cleanDst, skipTLA: filepath.Clean(skipTLA), dstInfo: dstInfo,
	}
	return filepath.WalkDir(srcDir, snapshot.walk)
}

func (s supportingModuleSnapshot) walk(current string, entry fs.DirEntry, walkErr error) error {
	if walkErr != nil {
		return walkErr
	}
	if entry.IsDir() {
		return s.copyDirectory(current, entry)
	}
	return s.copyFile(current, entry)
}

func (s supportingModuleSnapshot) copyDirectory(current string, entry fs.DirEntry) error {
	if current == s.srcDir {
		return nil
	}
	if sameDirectoryEntry(current, entry, s.dstPath, s.dstInfo) || strings.HasPrefix(entry.Name(), ".") {
		return filepath.SkipDir
	}
	rel, err := filepath.Rel(s.srcDir, current)
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Join(s.dstDir, rel), 0o700); err != nil {
		return fmt.Errorf("tlcrunner: create snapshot module directory %s: %w", rel, err)
	}
	return nil
}

func (s supportingModuleSnapshot) copyFile(current string, entry fs.DirEntry) error {
	if !entry.Type().IsRegular() || !strings.EqualFold(filepath.Ext(entry.Name()), ".tla") || filepath.Clean(current) == s.skipTLA {
		return nil
	}
	rel, err := filepath.Rel(s.srcDir, current)
	if err != nil {
		return err
	}
	data, err := os.ReadFile(current) //nolint:gosec // G304: supporting modules are read from the caller's model directory.
	if err != nil {
		return fmt.Errorf("tlcrunner: read supporting TLA module %s: %w", current, err)
	}
	destination := filepath.Join(s.dstDir, rel)
	if err := os.MkdirAll(filepath.Dir(destination), 0o700); err != nil {
		return fmt.Errorf("tlcrunner: create snapshot module directory: %w", err)
	}
	if err := os.WriteFile(destination, data, 0o600); err != nil { //nolint:gosec // G703: destination is relative to the private snapshot directory.
		return fmt.Errorf("tlcrunner: snapshot supporting TLA module %s: %w", current, err)
	}
	return nil
}

func sameDirectoryEntry(current string, entry fs.DirEntry, dstPath string, dstInfo fs.FileInfo) bool {
	if filepath.Clean(current) == dstPath {
		return true
	}
	info, err := entry.Info()
	return err == nil && os.SameFile(info, dstInfo)
}
