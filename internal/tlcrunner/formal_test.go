//go:build formal

package tlcrunner_test

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lonegunmanb/nerv/internal/tlcrunner"
	"github.com/lonegunmanb/nerv/tools/tla2tools"
)

const counterModel = `---- MODULE Counter ----
EXTENDS Naturals

VARIABLE counter

Init == counter = 0

Next == IF counter < 2 THEN counter' = counter + 1
        ELSE UNCHANGED counter

Spec == Init /\ [][Next]_counter

Inv == counter \in 0..2

====
`

const counterConfig = "SPECIFICATION Spec\nINVARIANT Inv\n"

func TestTLCRunner_Formal_MinimalModel(t *testing.T) {
	opts := formalCounter(t, counterModel)
	opts.UpdateLock = true
	assertRunnerAbsent(t, opts.LockPath)
	cold, err := tlcrunner.VerifyCached(t.Context(), opts)
	if err != nil || cold.Skipped || cold.DistinctStates != 3 || cold.Fingerprint != fixtureFingerprint(t, opts) {
		t.Fatalf("cold run: result = %+v, error = %v (provision TLC with go run ./scripts/fetch-tla2tools.go)", cold, err)
	}
	assertProofEntry(t, opts.LockPath, opts.ModelName, cold.Fingerprint, 3)
	var lookups atomic.Int32
	opts.LookPath = func(string) (string, error) {
		lookups.Add(1)
		return "", errors.New("cache hit must not look up a TLC runtime")
	}
	start := time.Now()
	cached, err := tlcrunner.VerifyCached(t.Context(), opts)
	elapsed := time.Since(start)
	if err != nil || !cached.Skipped || cached.Fingerprint != cold.Fingerprint || cached.Duration != 0 || lookups.Load() != 0 || elapsed >= 50*time.Millisecond {
		t.Fatalf("cached run: result = %+v, error = %v, lookups = %d, elapsed = %v (want < 50ms)", cached, err, lookups.Load(), elapsed)
	}
}

func TestTLCRunner_NegativeControl_InvariantViolation(t *testing.T) {
	invalid := strings.Replace(counterModel, "0..2", "0..1", 1)
	if invalid == counterModel {
		t.Fatal("negative control must restrict the invariant without changing the transition relation")
	}
	opts := formalCounter(t, invalid)
	got, err := tlcrunner.Run(t.Context(), opts)
	if err == nil || !strings.Contains(strings.ToLower(err.Error()), "invariant") ||
		!strings.Contains(got.RawOutput, "Invariant Inv is violated") {
		t.Fatalf("expected a TLC violation of Inv, error = %v, transcript = %q", err, got.RawOutput)
	}
	assertRunnerAbsent(t, opts.LockPath)
}

func TestTLCRunner_Formal_SplitDirectories(t *testing.T) {
	opts := formalSplitCounter(t, counterModel)
	initialFingerprint := fixtureFingerprint(t, opts)
	lock, err := tlcrunner.LoadProofLock(opts.LockPath)
	if err != nil {
		t.Fatal(err)
	}
	if tlcrunner.CheckProofLock(lock, opts.ModelName, initialFingerprint) {
		t.Fatal("fresh split-directory fixture unexpectedly matched proofs.lock.json")
	}
	direct, err := tlcrunner.Run(t.Context(), opts)
	if err != nil || direct.DistinctStates != 3 {
		t.Fatalf("direct split-directory run: result = %+v, error = %v", direct, err)
	}

	opts.UpdateLock = true
	cold, err := tlcrunner.VerifyCached(t.Context(), opts)
	if err != nil || cold.Skipped || cold.DistinctStates != 3 || cold.Fingerprint != fixtureFingerprint(t, opts) {
		t.Fatalf("cached split-directory run: result = %+v, error = %v", cold, err)
	}
	assertProofEntry(t, opts.LockPath, opts.ModelName, cold.Fingerprint, 3)
}

func formalCounter(t *testing.T, model string) tlcrunner.RunOptions {
	t.Helper()
	dir := t.TempDir()
	opts := tlcrunner.RunOptions{
		ModelName: "Counter", TLAPath: filepath.Join(dir, "Counter.tla"),
		CFGPath: filepath.Join(dir, "Counter.cfg"), LockPath: filepath.Join(dir, "proofs.lock.json"),
		JarPath: tla2tools.ResolveJarPath(filepath.Join("..", "..", "tools", "tla", "tla2tools.jar")),
	}
	writeRunnerFile(t, opts.TLAPath, model)
	writeRunnerFile(t, opts.CFGPath, counterConfig)
	return opts
}

func formalSplitCounter(t *testing.T, model string) tlcrunner.RunOptions {
	t.Helper()
	modelDir := t.TempDir()
	configDir := filepath.Join(t.TempDir(), "environment-configs")
	if err := os.MkdirAll(configDir, 0o750); err != nil {
		t.Fatal(err)
	}
	opts := tlcrunner.RunOptions{
		ModelName: "Counter", TLAPath: filepath.Join(modelDir, "Counter.tla"),
		CFGPath: filepath.Join(configDir, "Counter.cfg"), LockPath: filepath.Join(modelDir, "proofs.lock.json"),
		JarPath: tla2tools.ResolveJarPath(filepath.Join("..", "..", "tools", "tla", "tla2tools.jar")),
	}
	writeRunnerFile(t, opts.TLAPath, model)
	writeRunnerFile(t, opts.CFGPath, counterConfig)
	return opts
}
