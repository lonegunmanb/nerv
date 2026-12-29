//go:build ignore

// verify-tla is the offline-first entry point for generated actor model checks.
package main

import (
	"bytes"
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"path/filepath"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/lonegunmanb/nerv/internal/tlcrunner"
	"github.com/lonegunmanb/nerv/tools/specgen"
	"github.com/lonegunmanb/nerv/tools/tla2tools"
)

const (
	verifyCheckDeadlock = false
	noActorSpecsNotice  = "verify-tla: no actor specs under contracts/actors; skipping"
)

type generatedModel struct {
	name        string
	tlaPath     string
	cfgPath     string
	tla         []byte
	cfg         []byte
	fingerprint string
	cached      bool
}

type verifyOutcome struct {
	result tlcrunner.VerifyResult
	err    error
}

func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintf(os.Stderr, "verify-tla: %v\n", err)
		os.Exit(1)
	}
}

func run(args []string) error {
	enforceOfflineGoEnv()
	forceDefault, err := booleanEnv("NERV_FORCE_TLA")
	if err != nil {
		return err
	}
	fs := flag.NewFlagSet("verify-tla", flag.ContinueOnError)
	fs.SetOutput(os.Stderr)
	force := fs.Bool("force", forceDefault, "ignore proofs.lock.json and re-run TLC")
	write := fs.Bool("write", false, "write generated TLA/CFG files and update proofs.lock.json")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}
	if fs.NArg() > 0 {
		return fmt.Errorf("unexpected arguments: %s", strings.Join(fs.Args(), " "))
	}

	root, err := findRepoRoot(".")
	if err != nil {
		return err
	}
	specPaths, err := findActorSpecs(root)
	if err != nil {
		return err
	}
	if len(specPaths) == 0 {
		fmt.Fprintln(os.Stdout, noActorSpecsNotice)
		return nil
	}

	generatedDir := filepath.Join(root, "verification", "tla", "generated")
	lockPath := filepath.Join(generatedDir, "proofs.lock.json")
	lock, err := tlcrunner.LoadProofLock(lockPath)
	if err != nil {
		return err
	}

	models, err := generateModels(specPaths, generatedDir)
	if err != nil {
		return err
	}
	if *write {
		if err := os.MkdirAll(generatedDir, 0o755); err != nil {
			return fmt.Errorf("create generated model directory %s: %w", generatedDir, err)
		}
	}
	if err := publishModels(models, *write); err != nil {
		return err
	}

	needsTLC := false
	for index := range models {
		model := &models[index]
		model.fingerprint = tlcrunner.ComputeFingerprint(
			model.tla, model.cfg, tla2tools.PinnedSHA256, verifyCheckDeadlock,
		)
		model.cached = !*force && tlcrunner.CheckProofLock(lock, model.name, model.fingerprint)
		if !model.cached {
			needsTLC = true
		}
	}

	if !needsTLC && !*force {
		printCachedModels(models)
		return nil
	}
	return verifyModels(root, lockPath, models, *force, *write)
}

func generateModels(specPaths []string, generatedDir string) ([]generatedModel, error) {
	models := make([]generatedModel, 0, len(specPaths))
	seenNames := make(map[string]string, len(specPaths))
	for _, specPath := range specPaths {
		ir, err := specgen.LoadAndValidate(specPath)
		if err != nil {
			return nil, fmt.Errorf("phase 1 offline dependency load failed (load actor spec %s): %w", specPath, err)
		}
		if ir == nil || ir.ActorName == "" {
			return nil, fmt.Errorf("load actor spec %s: missing actor name", specPath)
		}
		if previous, exists := seenNames[ir.ActorName]; exists {
			return nil, fmt.Errorf("duplicate actor name %q in %s and %s", ir.ActorName, previous, specPath)
		}
		seenNames[ir.ActorName] = specPath
		tla, cfg, err := specgen.GenerateTLA(ir)
		if err != nil {
			return nil, fmt.Errorf("generate TLA for %s: %w", specPath, err)
		}
		models = append(models, generatedModel{
			name:    ir.ActorName,
			tlaPath: filepath.Join(generatedDir, ir.ActorName+".tla"),
			cfgPath: filepath.Join(generatedDir, ir.ActorName+".cfg"),
			tla:     tla,
			cfg:     cfg,
		})
	}
	return models, nil
}

func publishModels(models []generatedModel, write bool) error {
	for index := range models {
		model := models[index]
		if write {
			if err := writeFileAtomic(model.tlaPath, model.tla); err != nil {
				return err
			}
			if err := writeFileAtomic(model.cfgPath, model.cfg); err != nil {
				return err
			}
			continue
		}
		if err := specgen.CheckDrift(model.tlaPath, model.tla); err != nil {
			return err
		}
		if err := specgen.CheckDrift(model.cfgPath, model.cfg); err != nil {
			return err
		}
	}
	return nil
}

func verifyModels(root, lockPath string, models []generatedModel, force, write bool) error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()

	jarPath := tla2tools.ResolveJarPath(filepath.Join(root, "tools", "tla", "tla2tools.jar"))
	if err := tla2tools.Ensure(ctx, jarPath, os.Stderr); err != nil {
		return err
	}

	outcomes := make([]verifyOutcome, len(models))
	pending := make([]int, 0, len(models))
	for index := range models {
		if models[index].cached && !force {
			outcomes[index].result = tlcrunner.VerifyResult{
				ModelName:   models[index].name,
				Fingerprint: models[index].fingerprint,
				Skipped:     true,
			}
			continue
		}
		pending = append(pending, index)
	}

	baseOpts := tlcrunner.RunOptions{
		JarPath:       jarPath,
		LockPath:      lockPath,
		CheckDeadlock: verifyCheckDeadlock,
		Force:         force,
		UpdateLock:    write,
	}
	runVerifyPool(ctx, models, pending, baseOpts, outcomes)

	var failures []error
	for index := range models {
		outcome := outcomes[index]
		switch {
		case outcome.err != nil:
			failures = append(failures, fmt.Errorf("%s: %w", models[index].name, outcome.err))
		case outcome.result.Skipped:
			fmt.Fprintf(os.Stdout, "%s: CACHED (0s)\n", models[index].name)
		default:
			duration := outcome.result.Duration.Round(time.Millisecond)
			fmt.Fprintf(os.Stdout, "%s: VERIFIED (%d states, %s)\n", models[index].name, outcome.result.DistinctStates, duration)
		}
	}
	return errors.Join(failures...)
}

func runVerifyPool(ctx context.Context, models []generatedModel, pending []int, baseOpts tlcrunner.RunOptions, outcomes []verifyOutcome) {
	if len(pending) == 0 {
		return
	}
	workers := runtime.GOMAXPROCS(0)
	if workers < 1 {
		workers = 1
	}
	if workers > len(pending) {
		workers = len(pending)
	}
	jobs := make(chan int)
	var waitGroup sync.WaitGroup
	waitGroup.Add(workers)
	for worker := 0; worker < workers; worker++ {
		go func() {
			defer waitGroup.Done()
			for index := range jobs {
				opts := baseOpts
				opts.ModelName = models[index].name
				opts.TLAPath = models[index].tlaPath
				opts.CFGPath = models[index].cfgPath
				outcomes[index].result, outcomes[index].err = tlcrunner.VerifyCached(ctx, opts)
			}
		}()
	}
	for _, index := range pending {
		jobs <- index
	}
	close(jobs)
	waitGroup.Wait()
}

func findRepoRoot(start string) (string, error) {
	current, err := filepath.Abs(start)
	if err != nil {
		return "", fmt.Errorf("resolve repository root from %q: %w", start, err)
	}
	for {
		info, statErr := os.Stat(filepath.Join(current, "go.mod"))
		if statErr == nil && !info.IsDir() {
			return current, nil
		}
		if statErr != nil && !errors.Is(statErr, os.ErrNotExist) {
			return "", fmt.Errorf("inspect %s: %w", filepath.Join(current, "go.mod"), statErr)
		}
		parent := filepath.Dir(current)
		if parent == current {
			return "", fmt.Errorf("go.mod not found from %s", start)
		}
		current = parent
	}
}

func findActorSpecs(root string) ([]string, error) {
	dir := filepath.Join(root, "contracts", "actors")
	entries, err := os.ReadDir(dir)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, nil
		}
		return nil, fmt.Errorf("read actor directory %s: %w", dir, err)
	}
	matches := make([]string, 0, len(entries))
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), "_spec.go") {
			continue
		}
		matches = append(matches, filepath.Join(dir, entry.Name()))
	}
	sort.Strings(matches)
	return matches, nil
}

func printCachedModels(models []generatedModel) {
	for index := range models {
		fmt.Fprintf(os.Stdout, "%s: CACHED (0s)\n", models[index].name)
	}
}

func booleanEnv(name string) (bool, error) {
	raw, ok := os.LookupEnv(name)
	if !ok || strings.TrimSpace(raw) == "" {
		return false, nil
	}
	value, err := strconv.ParseBool(strings.TrimSpace(raw))
	if err != nil {
		return false, fmt.Errorf("%s=%q must be a boolean: %w", name, raw, err)
	}
	return value, nil
}

func writeFileAtomic(destination string, data []byte) error {
	normalized := bytes.ReplaceAll(data, []byte("\r\n"), []byte("\n"))
	if info, err := os.Lstat(destination); err == nil {
		if info.IsDir() {
			return fmt.Errorf("output path %s is a directory", destination)
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("inspect output path %s: %w", destination, err)
	}

	dir := filepath.Dir(destination)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return fmt.Errorf("create output directory %s: %w", dir, err)
	}
	tmp, err := os.CreateTemp(dir, ".verify-tla-*.tmp")
	if err != nil {
		return fmt.Errorf("create temporary file for %s: %w", destination, err)
	}
	tmpPath := tmp.Name()
	defer func() { _ = os.Remove(tmpPath) }()
	if _, err := tmp.Write(normalized); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("write temporary file for %s: %w", destination, err)
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("close temporary file for %s: %w", destination, err)
	}
	if err := os.Rename(tmpPath, destination); err != nil {
		return fmt.Errorf("publish output %s: %w", destination, err)
	}
	return nil
}

// enforceOfflineGoEnv keeps Phase 1 strictly local: package loading must never
// contact a module proxy, checksum database, VCS server, or toolchain download.
func enforceOfflineGoEnv() {
	for key, value := range map[string]string{
		"GOPROXY":          "off",
		"GOSUMDB":          "off",
		"GOTOOLCHAIN":      "local",
		"GOWORK":           "off",
		"GOPACKAGESDRIVER": "off",
		"GOFLAGS":          "-mod=readonly",
		"GONOPROXY":        "none",
		"GONOSUMDB":        "*",
		"GOVCS":            "*:off",
	} {
		_ = os.Setenv(key, value)
	}
}
