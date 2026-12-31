//go:build ignore

package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"go/format"
	"io"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/lonegunmanb/nerv/scripts/qualityscope"
	"github.com/lonegunmanb/nerv/tools/formallock"
	"github.com/lonegunmanb/nerv/tools/slowtest"
)

const (
	customGCLConfig = ".custom-gcl.yml"

	customGCLName       = "nerv-golangci-lint"
	customGCLVersion    = "v2.16.0"
	customGCLModule     = "github.com/golangci/golangci-lint/v2/cmd/golangci-lint@" + customGCLVersion
	verifyTLAPath       = "scripts/verify-tla.go"
	proofsLockPath      = "verification/tla/generated/proofs.lock.json"
	hookspurityMainPath = "tools/hookspurity/cmd/hookspurity/main.go"
)

type options struct {
	full            bool
	noRace          bool
	forceTLA        bool
	allTLA          bool
	withIntegration bool
}

type taskResult struct {
	name     string
	duration time.Duration
	output   string
	err      error
}

type testPass struct {
	label   string
	extra   []string
	targets []string
}

type deadcodePackage struct {
	Name  string             `json:"Name"`
	Path  string             `json:"Path"`
	Funcs []deadcodeFunction `json:"Funcs"`
}

type deadcodeFunction struct {
	Name      string           `json:"Name"`
	Position  deadcodePosition `json:"Position"`
	Generated bool             `json:"Generated"`
	Marker    bool             `json:"Marker"`
}

type deadcodePosition struct {
	File string `json:"File"`
	Line int    `json:"Line"`
	Col  int    `json:"Col"`
}

func main() {
	err := run(os.Args[1:], os.Environ())
	if err == nil || errors.Is(err, flag.ErrHelp) {
		return
	}
	fmt.Fprintf(os.Stderr, "check-go-quality: %v\n", err)
	os.Exit(1)
}

func run(args, env []string) error {
	start := time.Now()
	opts, err := parseOptions(args, env)
	if err != nil {
		return err
	}
	stageStart := time.Now()
	if err := checkGofmt("."); err != nil {
		finishStage(1, "gofmt", stageStart)
		return err
	}
	finishStage(1, "gofmt", stageStart)
	stageStart = time.Now()
	sel, targets, err := resolveScope(opts, env)
	if err != nil {
		finishStage(2, "scope", stageStart)
		return err
	}
	finishStage(2, "scope", stageStart)
	if !sel.Full && !sel.NonDocChanged && !opts.allTLA {
		output, err := runFormalLock()
		if err != nil {
			if text := strings.TrimSpace(output); text != "" {
				fmt.Println(text)
			}
			return err
		}
		if opts.forceTLA {
			stageStart = time.Now()
			if err := runTLACheck(sel, opts, env); err != nil {
				finishStage(5, "tla", stageStart)
				return err
			}
			finishStage(5, "tla", stageStart)
			fmt.Println("docs-only change: formallock passed; forced TLA stage finished")
		} else {
			fmt.Println("docs-only change: formallock passed; skipping tests")
		}
		fmt.Printf("total: %s\n", time.Since(start).Round(time.Millisecond))
		return nil
	}
	stageStart = time.Now()
	if err := runStaticChecks(targets, sel, opts, env); err != nil {
		finishStage(3, "static", stageStart)
		return err
	}
	finishStage(3, "static", stageStart)
	stageStart = time.Now()
	if err := runOverlapChecks(targets, opts, env); err != nil {
		finishStage(4, "overlap", stageStart)
		return err
	}
	finishStage(4, "overlap", stageStart)
	stageStart = time.Now()
	if err := runTLACheck(sel, opts, env); err != nil {
		finishStage(5, "tla", stageStart)
		return err
	}
	finishStage(5, "tla", stageStart)
	fmt.Printf("total: %s\n", time.Since(start).Round(time.Millisecond))
	return nil
}

func parseOptions(args, env []string) (options, error) {
	var opts options
	var err error
	if opts.full, err = envBool(env, "NERV_QUALITY_FULL"); err != nil {
		return options{}, err
	}
	if opts.noRace, err = envBool(env, "NERV_NO_RACE"); err != nil {
		return options{}, err
	}
	if opts.forceTLA, err = envBool(env, "NERV_FORCE_TLA"); err != nil {
		return options{}, err
	}
	if opts.allTLA, err = envBool(env, "NERV_ALL_TLA"); err != nil {
		return options{}, err
	}
	if opts.withIntegration, err = envBool(env, "NERV_WITH_INTEGRATION"); err != nil {
		return options{}, err
	}
	fs := flag.NewFlagSet("check-go-quality", flag.ContinueOnError)
	fs.SetOutput(os.Stderr)
	fs.BoolVar(&opts.full, "full", opts.full, "force full-repo lint and tests")
	fs.BoolVar(&opts.noRace, "no-race", opts.noRace, "disable -race in --full mode")
	fs.BoolVar(&opts.forceTLA, "force-tla", opts.forceTLA, "ignore proofs.lock.json cache")
	fs.BoolVar(&opts.allTLA, "all-tla", opts.allTLA, "force TLA+ verification")
	fs.BoolVar(&opts.withIntegration, "with-integration", opts.withIntegration, "also run go test -tags=integration")
	if err := fs.Parse(args); err != nil {
		return options{}, err
	}
	if fs.NArg() > 0 {
		return options{}, fmt.Errorf("unexpected arguments: %s", strings.Join(fs.Args(), " "))
	}
	return opts, nil
}

func finishStage(index int, name string, start time.Time) {
	fmt.Printf("[%d/5] %s: %s\n", index, name, time.Since(start).Round(time.Millisecond))
}

func checkGofmt(root string) error {
	var bad []string
	err := filepath.WalkDir(root, func(path string, entry fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if entry.IsDir() {
			if path != root && skipGofmtDir(entry.Name()) {
				return fs.SkipDir
			}
			return nil
		}
		if !entry.Type().IsRegular() || filepath.Ext(path) != ".go" {
			return nil
		}
		src, err := os.ReadFile(path)
		if err != nil {
			return fmt.Errorf("read %s: %w", path, err)
		}
		normalized := bytes.ReplaceAll(src, []byte("\r\n"), []byte("\n"))
		formatted, err := format.Source(normalized)
		if err != nil {
			bad = append(bad, fmt.Sprintf("%s: %v", path, err))
			return nil
		}
		if !bytes.Equal(formatted, normalized) {
			bad = append(bad, path)
		}
		return nil
	})
	if err != nil {
		return fmt.Errorf("scan Go files: %w", err)
	}
	if len(bad) > 0 {
		return fmt.Errorf("gofmt check failed for:\n  %s", strings.Join(bad, "\n  "))
	}
	return nil
}

func skipGofmtDir(name string) bool {
	switch name {
	case ".git", "vendor", "node_modules", ".cache", "testdata":
		return true
	default:
		return strings.HasPrefix(name, ".nerv")
	}
}

func resolveScope(opts options, env []string) (qualityscope.Selection, []string, error) {
	if opts.full {
		sel := fullSelection()
		if changed, ok := collectChangedPaths(env); ok {
			sel.RunFormalCheck = qualityscope.Select(changed).RunFormalCheck
		}
		return sel, []string{"./..."}, nil
	}
	changed, ok := collectChangedPaths(env)
	if !ok {
		fmt.Fprintln(os.Stderr, "scope: git unavailable or HEAD missing; falling back to full repository")
		return fullSelection(), []string{"./..."}, nil
	}
	sel := qualityscope.Select(changed)
	if !sel.Full && !sel.NonDocChanged && !opts.allTLA {
		return sel, nil, nil
	}
	if sel.Full {
		return sel, []string{"./..."}, nil
	}
	pkgs, err := listPackages(env)
	if err != nil {
		return sel, nil, err
	}
	targets, fullFallback := qualityscope.ExpandReverseDeps(pkgs, sel.AddDirs)
	if fullFallback || len(targets) == 0 {
		return sel, []string{"./..."}, nil
	}
	return sel, targets, nil
}

func fullSelection() qualityscope.Selection {
	return qualityscope.Selection{Full: true, LintAll: true, NonDocChanged: true}
}

func collectChangedPaths(env []string) ([]string, bool) {
	statusOut, err := runGit(env, "status", "--porcelain", "-z", "--untracked-files=all")
	if err != nil {
		return nil, false
	}
	diffOut, err := runGit(env, "diff", "--name-only", "-z", "HEAD")
	if err != nil {
		return nil, false
	}
	statusPaths, err := parsePorcelainStatusZ(statusOut)
	if err != nil {
		return nil, false
	}
	diffPaths := parseNULPaths(diffOut)
	changed := make([]string, 0, len(statusPaths)+len(diffPaths))
	changed = append(changed, statusPaths...)
	changed = append(changed, diffPaths...)
	return dedupeSorted(changed), true
}

func runGit(env []string, args ...string) ([]byte, error) {
	cmd := exec.Command("git", args...)
	cmd.Env = pureGoEnv(env)
	return cmd.Output()
}

func parsePorcelainStatusZ(data []byte) ([]string, error) {
	if len(data) == 0 {
		return nil, nil
	}
	tokens := bytes.Split(data, []byte{0})
	for len(tokens) > 0 && len(tokens[len(tokens)-1]) == 0 {
		tokens = tokens[:len(tokens)-1]
	}
	var paths []string
	for index := 0; index < len(tokens); index++ {
		record := tokens[index]
		if len(record) < 4 || record[2] != ' ' {
			return nil, fmt.Errorf("malformed git status record %q", record)
		}
		status := record[:2]
		path := string(record[3:])
		if path == "" {
			return nil, fmt.Errorf("empty path in git status record %q", record)
		}
		paths = append(paths, path)
		if status[0] == 'R' || status[0] == 'C' || status[1] == 'R' || status[1] == 'C' {
			if index+1 >= len(tokens) || len(tokens[index+1]) == 0 {
				return nil, fmt.Errorf("missing rename source for %q", record)
			}
			paths = append(paths, string(tokens[index+1]))
			index++
		}
	}
	return paths, nil
}

func parseNULPaths(data []byte) []string {
	if len(data) == 0 {
		return nil
	}
	tokens := bytes.Split(data, []byte{0})
	paths := make([]string, 0, len(tokens))
	for _, token := range tokens {
		if len(token) > 0 {
			paths = append(paths, string(token))
		}
	}
	return paths
}

func dedupeSorted(paths []string) []string {
	if len(paths) == 0 {
		return nil
	}
	seen := make(map[string]bool, len(paths))
	out := make([]string, 0, len(paths))
	for _, path := range paths {
		if path == "" || seen[path] {
			continue
		}
		seen[path] = true
		out = append(out, path)
	}
	sort.Strings(out)
	return out
}

func listPackages(env []string, tags ...string) ([]qualityscope.PackageMeta, error) {
	cwd, err := os.Getwd()
	if err != nil {
		return nil, fmt.Errorf("get working directory: %w", err)
	}
	args := []string{"list", "-json"}
	if len(tags) > 0 {
		args = append(args, "-tags="+strings.Join(tags, ","))
	}
	args = append(args, "./...")
	cmd := exec.Command("go", args...)
	cmd.Env = pureGoEnv(env)
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		return nil, fmt.Errorf("go list -json ./...: %w\n%s", err, strings.TrimSpace(stderr.String()))
	}
	type listedPackage struct {
		Dir          string
		ImportPath   string
		Imports      []string
		TestImports  []string
		XTestImports []string
	}
	decoder := json.NewDecoder(bytes.NewReader(stdout.Bytes()))
	var pkgs []qualityscope.PackageMeta
	for {
		var raw listedPackage
		err := decoder.Decode(&raw)
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return nil, fmt.Errorf("decode go list JSON: %w", err)
		}
		dir := raw.Dir
		if dir == "" {
			dir = cwd
		}
		rel, err := relativePackageDir(cwd, dir)
		if err != nil {
			return nil, fmt.Errorf("relativize package dir %q: %w", dir, err)
		}
		pkgs = append(pkgs, qualityscope.PackageMeta{
			Dir:          rel,
			ImportPath:   raw.ImportPath,
			Imports:      raw.Imports,
			TestImports:  raw.TestImports,
			XTestImports: raw.XTestImports,
		})
	}
	return pkgs, nil
}

func relativePackageDir(cwd, dir string) (string, error) {
	rel, err := filepath.Rel(cwd, dir)
	if err == nil && rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return filepath.ToSlash(rel), nil
	}
	evalCwd, cwdErr := filepath.EvalSymlinks(cwd)
	evalDir, dirErr := filepath.EvalSymlinks(dir)
	if cwdErr == nil && dirErr == nil {
		rel, err = filepath.Rel(evalCwd, evalDir)
	}
	if err != nil {
		return "", err
	}
	return filepath.ToSlash(rel), nil
}

func runStaticChecks(targets []string, sel qualityscope.Selection, opts options, env []string) error {
	goEnv := pureGoEnv(env)
	if out, err := runCommand("go", append([]string{"vet"}, targets...), goEnv); err != nil {
		return commandError("go vet", targets, out, err)
	}
	if out, err := runCommand("go", []string{"vet", "./scripts/check-go-quality.go"}, goEnv); err != nil {
		return commandError("go vet ./scripts/check-go-quality.go", nil, out, err)
	}
	binary, err := resolveGolangCILint(env)
	if err != nil {
		return err
	}
	lintTargets := targets
	if sel.LintAll || opts.full {
		lintTargets = []string{"./..."}
	}
	args := append([]string{"run", "--allow-parallel-runners"}, lintTargets...)
	if out, err := runCommand(binary, args, goEnv); err != nil {
		return commandError(binary+" run", lintTargets, out, err)
	}
	return nil
}

func commandError(label string, targets []string, output string, err error) error {
	if len(targets) > 0 {
		label += " " + strings.Join(targets, " ")
	}
	trimmed := strings.TrimSpace(output)
	if trimmed == "" {
		return fmt.Errorf("%s: %w", label, err)
	}
	return fmt.Errorf("%s: %w\n%s", label, err, trimmed)
}

func resolveGolangCILint(env []string) (string, error) {
	if override, ok := envLookup(env, "NERV_GOLANGCI_LINT"); ok && override != "" {
		return override, nil
	}
	configInfo, err := os.Stat(customGCLConfig)
	if err != nil {
		return "", fmt.Errorf("stat %s: %w (custom golangci-lint requires this manifest)", customGCLConfig, err)
	}
	if configInfo.IsDir() {
		return "", fmt.Errorf("%s must be a file", customGCLConfig)
	}
	cache, err := os.UserCacheDir()
	if err != nil {
		return "", fmt.Errorf("locate custom golangci-lint cache: %w", err)
	}
	manifest, err := os.ReadFile(customGCLConfig)
	if err != nil {
		return "", err
	}
	destination := filepath.Join(cache, "nerv", "gcl", fmt.Sprintf("%x", sha256.Sum256(manifest)))
	binary := customGCLBinaryPathIn(destination)
	if info, err := os.Stat(binary); err == nil && !info.IsDir() && !info.ModTime().Before(configInfo.ModTime()) {
		return binary, nil
	}
	if err := buildCustomGolangCILint(env, destination); err != nil {
		return "", err
	}
	info, err := os.Stat(binary)
	if err != nil {
		return "", fmt.Errorf("custom golangci-lint build did not produce %s: %w", binary, err)
	}
	if info.IsDir() {
		return "", fmt.Errorf("custom golangci-lint build produced a directory at %s", binary)
	}
	return binary, nil
}

func customGCLBinaryPathIn(dir string) string {
	name := customGCLName
	if runtime.GOOS == "windows" {
		name += ".exe"
	}
	return filepath.Join(dir, name)
}

func buildCustomGolangCILint(env []string, destination string) error {
	if err := os.MkdirAll(destination, 0o750); err != nil {
		return fmt.Errorf("create %s: %w", destination, err)
	}
	stagingDir, err := os.MkdirTemp(destination, ".build-*")
	if err != nil {
		return fmt.Errorf("create staging directory under %s: %w", destination, err)
	}
	defer os.RemoveAll(stagingDir)
	name, args := customGCLBuildCommand(env)
	args = append(args, "--destination", stagingDir, "--name", customGCLName)
	output, err := runCommand(name, args, customGCLBuildEnv(env, destination))
	if err != nil {
		return fmt.Errorf("build custom golangci-lint via %s %s: %w\n%s\nfix: verify %s, network/module access, and golangci-lint %s; or set NERV_GOLANGCI_LINT to a prebuilt binary", name, strings.Join(args, " "), err, strings.TrimSpace(output), customGCLConfig, customGCLVersion)
	}
	staged := customGCLBinaryPathIn(stagingDir)
	info, err := os.Stat(staged)
	if err != nil {
		return fmt.Errorf("custom golangci-lint build did not produce %s: %w", staged, err)
	}
	if info.IsDir() {
		return fmt.Errorf("custom golangci-lint build produced a directory at %s", staged)
	}
	final := customGCLBinaryPathIn(destination)
	if err := publishCustomGCLBinary(staged, final); err != nil {
		return fmt.Errorf("publish custom golangci-lint to %s: %w", final, err)
	}
	return nil
}

func publishCustomGCLBinary(staged, final string) error {
	if err := os.Rename(staged, final); err == nil {
		return nil
	} else if runtime.GOOS != "windows" {
		return err
	}
	backup := fmt.Sprintf("%s.bak-%d-%d", final, os.Getpid(), time.Now().UnixNano())
	hadExisting := false
	if _, err := os.Stat(final); err == nil {
		if err := os.Rename(final, backup); err != nil {
			return err
		}
		hadExisting = true
	}
	if err := os.Rename(staged, final); err != nil {
		if hadExisting {
			_ = os.Rename(backup, final)
		}
		return err
	}
	if hadExisting {
		_ = os.Remove(backup)
	}
	return nil
}

func customGCLBuildEnv(env []string, destination string) []string {
	base := pureGoEnv(env)
	if _, ok := envLookup(env, "GOMODCACHE"); ok {
		return base
	}
	if moduleCacheWritable(base) {
		return base
	}
	fallback, err := filepath.Abs(filepath.Join(destination, "gomodcache"))
	if err != nil {
		return base
	}
	if err := os.MkdirAll(fallback, 0o750); err != nil {
		return base
	}
	return append(base, "GOMODCACHE="+fallback)
}

func moduleCacheWritable(env []string) bool {
	cmd := exec.Command("go", "env", "GOMODCACHE")
	cmd.Env = env
	output, err := cmd.Output()
	if err != nil {
		return false
	}
	dir := strings.TrimSpace(string(output))
	if dir == "" {
		return false
	}
	probeDir := filepath.Join(dir, "cache", "download")
	if err := os.MkdirAll(probeDir, 0o750); err != nil {
		return false
	}
	probe, err := os.CreateTemp(probeDir, ".nerv-write-probe-*")
	if err != nil {
		return false
	}
	name := probe.Name()
	_ = probe.Close()
	_ = os.Remove(name)
	return true
}

func customGCLBuildCommand(env []string) (string, []string) {
	if path, ok := lookPathInEnv("golangci-lint", env); ok {
		return path, []string{"custom"}
	}
	return "go", []string{"run", customGCLModule, "custom"}
}

func runCommand(name string, args, env []string) (string, error) {
	cmd := exec.Command(name, args...)
	cmd.Env = env
	output, err := cmd.CombinedOutput()
	return string(output), err
}

func runCommandSplit(name string, args, env []string) ([]byte, []byte, error) {
	cmd := exec.Command(name, args...)
	cmd.Env = env
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	err := cmd.Run()
	return stdout.Bytes(), stderr.Bytes(), err
}

func combineOutput(stdout, stderr []byte) string {
	var parts []string
	if text := strings.TrimSpace(string(stdout)); text != "" {
		parts = append(parts, text)
	}
	if text := strings.TrimSpace(string(stderr)); text != "" {
		parts = append(parts, text)
	}
	return strings.Join(parts, "\n")
}

func runOverlapChecks(targets []string, opts options, env []string) error {
	plan := qualityscope.PlanOverlapChecks(fileExists(hookspurityMainPath))
	tasks := []func() taskResult{
		func() taskResult {
			return runTask("go test", func() (string, error) {
				return runTests(targets, opts, env)
			})
		},
	}
	if plan.Deadcode {
		tasks = append(tasks, func() taskResult {
			return runTask("deadcode", func() (string, error) {
				return runDeadcode(env)
			})
		})
	}
	if plan.FormalLock {
		tasks = append(tasks, func() taskResult {
			return runTask("formallock", runFormalLock)
		})
	}
	if plan.HooksPurity {
		tasks = append(tasks, func() taskResult {
			return runTask("hookspurity", func() (string, error) {
				return runHookspurity(env)
			})
		})
	}
	results := make([]taskResult, len(tasks))
	var wg sync.WaitGroup
	for index, task := range tasks {
		wg.Add(1)
		go func(index int, task func() taskResult) {
			defer wg.Done()
			results[index] = task()
		}(index, task)
	}
	wg.Wait()
	var errs []error
	for _, result := range results {
		fmt.Printf("  %s: %s\n", result.name, result.duration.Round(time.Millisecond))
		if text := strings.TrimSpace(result.output); text != "" {
			fmt.Println(text)
		}
		if result.err != nil {
			errs = append(errs, fmt.Errorf("%s: %w", result.name, result.err))
		}
	}
	return errors.Join(errs...)
}

func runTask(name string, fn func() (string, error)) taskResult {
	start := time.Now()
	output, err := fn()
	return taskResult{name: name, duration: time.Since(start), output: output, err: err}
}

func runTests(targets []string, opts options, env []string) (string, error) {
	allowlist, err := loadAllowlist()
	if err != nil {
		return "", err
	}
	budget, err := slowtest.ResolveBudget(envValue(env, "NERV_SLOW_TEST_BUDGET"), slowtest.DefaultBudget)
	if err != nil {
		return "", err
	}
	race := opts.full && !opts.noRace && raceSupported(env)
	testEnv := pureGoEnv(env)
	if race {
		if len(env) == 0 {
			testEnv = os.Environ()
		} else {
			testEnv = env
		}
	}
	passes := []testPass{{label: "unit", targets: targets}}
	if opts.withIntegration {
		tagged, err := integrationTargets(targets, opts, env)
		if err != nil {
			return "", err
		}
		passes = append(passes, testPass{label: "integration", extra: []string{"-tags=integration"}, targets: tagged})
	}
	var outputs []string
	var errs []error
	for _, pass := range passes {
		output, passErr := runTestPass(pass, race, testEnv, budget, allowlist)
		if text := strings.TrimSpace(output); text != "" {
			outputs = append(outputs, text)
		}
		if passErr != nil {
			errs = append(errs, passErr)
		}
	}
	return strings.Join(outputs, "\n"), errors.Join(errs...)
}

func integrationTargets(targets []string, opts options, env []string) ([]string, error) {
	if opts.full || slices.Contains(targets, "./...") {
		return []string{"./..."}, nil
	}
	changed, ok := collectChangedPaths(env)
	if !ok {
		return []string{"./..."}, nil
	}
	sel := qualityscope.Select(changed)
	if sel.Full || len(sel.AddDirs) == 0 {
		return []string{"./..."}, nil
	}
	pkgs, err := listPackages(env, "integration")
	if err != nil {
		return nil, err
	}
	tagged, fullFallback := qualityscope.ExpandReverseDeps(pkgs, sel.AddDirs)
	if fullFallback || len(tagged) == 0 {
		return []string{"./..."}, nil
	}
	return dedupeSorted(append(append([]string{}, targets...), tagged...)), nil
}

func loadAllowlist() (map[string]slowtest.AllowlistEntry, error) {
	data, err := os.ReadFile(slowtest.AllowlistPath)
	if err != nil {
		return nil, fmt.Errorf("read %s: %w", slowtest.AllowlistPath, err)
	}
	entries, err := slowtest.ParseAllowlist(bytes.NewReader(data))
	if err != nil {
		return nil, fmt.Errorf("parse %s: %w", slowtest.AllowlistPath, err)
	}
	return entries, nil
}

func runTestPass(pass testPass, race bool, env []string, budget time.Duration, allowlist map[string]slowtest.AllowlistEntry) (string, error) {
	args := []string{"test", "-json", "-count=1"}
	if race {
		args = append(args, "-race")
	}
	args = append(args, pass.extra...)
	args = append(args, pass.targets...)
	cmd := exec.Command("go", args...)
	cmd.Env = env
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return "", fmt.Errorf("%s: stdout pipe: %w", pass.label, err)
	}
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	if err := cmd.Start(); err != nil {
		return "", fmt.Errorf("%s: start go test: %w", pass.label, err)
	}
	summary, parseErr := slowtest.ParseJSON(stdout)
	if parseErr != nil {
		_, _ = io.Copy(io.Discard, stdout)
	}
	waitErr := cmd.Wait()
	if parseErr != nil {
		return "", fmt.Errorf("%s: parse go test JSON: %w\n%s", pass.label, parseErr, strings.TrimSpace(stderr.String()))
	}
	if waitErr != nil || len(summary.FailedPackages) > 0 {
		return "", testFailure(pass.label, waitErr, summary, stderr.String())
	}
	report := slowtest.Evaluate(summary.Timings, budget, allowlist)
	if len(report.Violations) > 0 {
		return report.Error(), fmt.Errorf("%s: slow test budget exceeded", pass.label)
	}
	return report.FormatTop(5), nil
}

func testFailure(label string, waitErr error, summary slowtest.JSONSummary, stderr string) error {
	var builder strings.Builder
	fmt.Fprintf(&builder, "%s: go test failed", label)
	if waitErr != nil {
		fmt.Fprintf(&builder, ": %v", waitErr)
	}
	if len(summary.FailedPackages) > 0 {
		fmt.Fprintf(&builder, " (failed packages: %s)", strings.Join(summary.FailedPackages, ", "))
	}
	if text := strings.TrimSpace(summary.FailureOutput); text != "" {
		builder.WriteString("\n" + text)
	}
	if text := strings.TrimSpace(stderr); text != "" {
		builder.WriteString("\n" + text)
	}
	return errors.New(builder.String())
}

func runDeadcode(env []string) (string, error) {
	name, args := deadcodeCommand(env)
	stdout, stderr, err := runCommandSplit(name, args, pureGoEnv(env))
	if err != nil {
		return combineOutput(stdout, stderr), fmt.Errorf("command failed: %w", err)
	}
	output, err := checkDeadcodeJSON(stdout)
	if err != nil {
		if text := strings.TrimSpace(string(stderr)); text != "" {
			if output != "" {
				return output + "\n" + text, err
			}
			return text, err
		}
		return output, err
	}
	return output, nil
}

func deadcodeCommand(env []string) (string, []string) {
	if path, ok := lookPathInEnv("deadcode", env); ok {
		return path, []string{"-test", "-json", "./..."}
	}
	return "go", []string{"run", "golang.org/x/tools/cmd/deadcode@latest", "-test", "-json", "./..."}
}

func checkDeadcodeJSON(data []byte) (string, error) {
	trimmed := bytes.TrimSpace(data)
	if len(trimmed) == 0 {
		return "", errors.New("deadcode produced empty JSON output")
	}
	var packages []deadcodePackage
	if err := json.Unmarshal(trimmed, &packages); err != nil {
		return "", fmt.Errorf("decode deadcode JSON array: %w", err)
	}
	var findings []string
	for _, pkg := range packages {
		name := pkg.Path
		if name == "" {
			name = pkg.Name
		}
		for _, fn := range pkg.Funcs {
			if fn.Generated || fn.Marker {
				continue
			}
			findings = append(findings, fmt.Sprintf("%s:%s (%s:%d)", name, fn.Name, fn.Position.File, fn.Position.Line))
		}
	}
	if len(findings) == 0 {
		return "", nil
	}
	sort.Strings(findings)
	message := "deadcode: unreachable functions found:\n  " + strings.Join(findings, "\n  ")
	return message, errors.New("unreachable functions found")
}

func runFormalLock() (string, error) {
	violations, err := formallock.CheckRepo(".")
	if err != nil {
		return "", fmt.Errorf("formallock: %w", err)
	}
	if len(violations) == 0 {
		return "", nil
	}
	return formallock.FormatViolations(violations), errors.New("formallock: formal tests must verify proofs.lock.json before invoking TLC")
}

func runHookspurity(env []string) (string, error) {
	output, err := runCommand("go", []string{"run", "./tools/hookspurity/cmd/hookspurity", "./..."}, pureGoEnv(env))
	if err != nil {
		return output, fmt.Errorf("command failed: %w", err)
	}
	return output, nil
}

func runTLACheck(sel qualityscope.Selection, opts options, env []string) error {
	if !fileExists(verifyTLAPath) {
		fmt.Println("  skipped: scripts/verify-tla.go not present")
		return nil
	}
	shouldRun := sel.RunFormalCheck || opts.allTLA || opts.forceTLA || !fileExists(proofsLockPath)
	if !shouldRun {
		fmt.Println("  skipped: proofs.lock.json present and no formal trigger")
		return nil
	}
	args := []string{"run", "./scripts/verify-tla.go"}
	if opts.forceTLA {
		args = append(args, "--force")
	}
	output, err := runCommand("go", args, tlaChildEnv(env))
	if err != nil {
		return commandError("go run ./scripts/verify-tla.go", nil, output, err)
	}
	if text := strings.TrimSpace(output); text != "" {
		fmt.Println(text)
	}
	return nil
}

func tlaChildEnv(env []string) []string {
	if len(env) == 0 {
		env = os.Environ()
	}
	return qualityscope.PureGoEnv(withoutEnv(env, "NERV_FORCE_TLA"))
}

func withoutEnv(env []string, keys ...string) []string {
	clean := make([]string, 0, len(env))
	for _, entry := range env {
		key, _, ok := strings.Cut(entry, "=")
		if ok && slices.ContainsFunc(keys, func(candidate string) bool {
			return strings.EqualFold(key, candidate)
		}) {
			continue
		}
		clean = append(clean, entry)
	}
	return clean
}

func fileExists(path string) bool {
	info, err := os.Stat(path)
	return err == nil && !info.IsDir()
}

func envBool(env []string, key string) (bool, error) {
	value, ok := envLookup(env, key)
	if !ok || value == "" {
		return false, nil
	}
	parsed, err := strconv.ParseBool(value)
	if err != nil {
		return false, fmt.Errorf("%s=%q must be a boolean: %w", key, value, err)
	}
	return parsed, nil
}

func envValue(env []string, key string) string {
	value, _ := envLookup(env, key)
	return value
}

func envLookup(env []string, key string) (string, bool) {
	if env == nil {
		env = os.Environ()
	}
	for index := len(env) - 1; index >= 0; index-- {
		name, value, ok := strings.Cut(env[index], "=")
		if ok && strings.EqualFold(name, key) {
			return value, true
		}
	}
	return "", false
}

func pureGoEnv(env []string) []string {
	if len(env) == 0 {
		return qualityscope.PureGoEnv(os.Environ())
	}
	return qualityscope.PureGoEnv(env)
}

func hasCCompiler() bool {
	if strings.TrimSpace(os.Getenv("CC")) != "" {
		return true
	}
	for _, name := range []string{"gcc", "clang"} {
		if _, err := exec.LookPath(name); err == nil {
			return true
		}
	}
	return false
}

func hasCCompilerInEnv(env []string) bool {
	if strings.TrimSpace(envValue(env, "CC")) != "" {
		return true
	}
	for _, name := range []string{"gcc", "clang"} {
		if _, ok := lookPathInEnv(name, env); ok {
			return true
		}
	}
	return false
}

func raceSupported(env []string) bool {
	if !hasCCompilerInEnv(env) {
		return false
	}
	goos, goarch, cgoEnabled, ok := effectiveGoTarget(env)
	if !ok || cgoEnabled != "1" {
		return false
	}
	return raceDetectorSupported(goos, goarch)
}

func effectiveGoTarget(env []string) (goos, goarch, cgoEnabled string, ok bool) {
	cmd := exec.Command("go", "env", "GOOS", "GOARCH", "CGO_ENABLED")
	if len(env) > 0 {
		cmd.Env = env
	}
	output, err := cmd.Output()
	if err != nil {
		return "", "", "", false
	}
	fields := strings.Fields(string(output))
	if len(fields) != 3 {
		return "", "", "", false
	}
	return fields[0], fields[1], fields[2], true
}

func raceDetectorSupported(goos, goarch string) bool {
	switch goos {
	case "linux":
		return goarch == "amd64" || goarch == "arm64" || goarch == "loong64" || goarch == "ppc64le" || goarch == "riscv64" || goarch == "s390x"
	case "darwin":
		return goarch == "amd64" || goarch == "arm64"
	case "freebsd", "netbsd", "windows":
		return goarch == "amd64"
	default:
		return false
	}
}

func lookPathInEnv(name string, env []string) (string, bool) {
	pathValue, ok := envLookup(env, "PATH")
	if !ok || pathValue == os.Getenv("PATH") {
		path, err := exec.LookPath(name)
		return path, err == nil
	}
	for _, dir := range filepath.SplitList(pathValue) {
		if dir == "" {
			dir = "."
		}
		candidate := filepath.Join(dir, name)
		if runtime.GOOS == "windows" {
			candidate += ".exe"
		}
		info, err := os.Stat(candidate)
		if err != nil || info.IsDir() {
			continue
		}
		if runtime.GOOS == "windows" || info.Mode()&0o111 != 0 {
			return candidate, true
		}
	}
	return "", false
}
