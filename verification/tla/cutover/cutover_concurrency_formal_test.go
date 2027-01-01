//go:build formal

package cutover_test

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/lonegunmanb/nerv/internal/tlcrunner"
	"github.com/lonegunmanb/nerv/tools/tla2tools"
)

const (
	cutoverModelName          = "CutoverConcurrency"
	invariantStaleEpoch       = "StaleEpochNeverFiresNewReflex"
	invariantInFlightReflex   = "InFlightReflexCompletesExactlyOnceAcrossCutover"
	invariantCooldownPreserve = "CooldownPreservedAcrossCutover"
	invariantUnknownReceipt   = "UnknownRevokedAcrossCutoverPreservesReceipt"

	cutoverTraceSpec     = "UnknownTraceSpec"
	cutoverTraceProperty = "UnknownTraceReceiptAbsorbed"
)

const cutoverTraceConfig = "SPECIFICATION " + cutoverTraceSpec + "\n" +
	"INVARIANT TypeOK\n" +
	"INVARIANT UnknownTraceNoSecondExecute\n" +
	"INVARIANT UnknownTraceExactlyOneEffect\n" +
	"PROPERTY " + cutoverTraceProperty + "\n"

const cutoverTracePropertyConfig = "SPECIFICATION " + cutoverTraceSpec + "\n" +
	"INVARIANT TypeOK\n" +
	"PROPERTY " + cutoverTraceProperty + "\n"

func TestCutoverConcurrency_Formal_TLC(t *testing.T) {
	opts := cutoverFormalOptions()
	tla := readCutoverFormalFile(t, opts.TLAPath)
	cfg := readCutoverFormalFile(t, opts.CFGPath)
	assertCutoverProofConfig(t, cfg)

	lock, err := tlcrunner.LoadProofLock(opts.LockPath)
	if err != nil {
		t.Fatalf("load generated proofs.lock.json: %v", err)
	}
	fingerprint := tlcrunner.ComputeFingerprint(tla, cfg, tla2tools.PinnedSHA256, opts.CheckDeadlock)
	if tlcrunner.CheckProofLock(lock, cutoverModelName, fingerprint) {
		t.Fatalf("%s must execute real TLC rather than reuse verification/tla/generated/proofs.lock.json", cutoverModelName)
	}

	got, err := tlcrunner.Run(t.Context(), opts)
	if err != nil {
		t.Fatalf("TLC failed for standalone cutover model: %v\n%s", err, got.RawOutput)
	}
	if !strings.Contains(got.RawOutput, "Model checking completed. No error has been found.") {
		t.Fatalf("TLC did not report a successful model check:\n%s", got.RawOutput)
	}
	if got.DistinctStates <= 0 || got.DistinctStates >= 2000 {
		t.Fatalf("cutover L3 model must stay bounded and fast: got %d distinct states, want 1..1999", got.DistinctStates)
	}
}

func TestCutoverConcurrency_Formal_UnknownBoundedTrace(t *testing.T) {
	opts := cutoverFormalOptions()
	model := readCutoverFormalFile(t, opts.TLAPath)

	lock, err := tlcrunner.LoadProofLock(opts.LockPath)
	if err != nil {
		t.Fatalf("load generated proofs.lock.json: %v", err)
	}
	fingerprint := tlcrunner.ComputeFingerprint(model, []byte(cutoverTraceConfig), tla2tools.PinnedSHA256, opts.CheckDeadlock)
	if tlcrunner.CheckProofLock(lock, cutoverModelName+"/unknown-trace", fingerprint) {
		t.Fatalf("UNKNOWN bounded trace must execute real TLC rather than reuse proofs.lock.json")
	}

	got := runCutoverTrace(t, opts, model, cutoverTraceConfig)
	if !strings.Contains(got.RawOutput, "Model checking completed. No error has been found.") {
		t.Fatalf("UNKNOWN bounded trace did not pass TLC:\n%s", got.RawOutput)
	}
	if got.DistinctStates <= 0 || got.DistinctStates > 20 {
		t.Fatalf("UNKNOWN bounded trace must be tiny: got %d distinct states, want 1..20", got.DistinctStates)
	}
}

func TestCutoverConcurrency_NegativeControl_StaleEpochFiresNewReflex(t *testing.T) {
	opts := cutoverFormalOptions()
	cfg := readCutoverFormalFile(t, opts.CFGPath)
	assertCutoverProofConfig(t, cfg)
	model := string(readCutoverFormalFile(t, opts.TLAPath))
	mutant := replaceCutoverGuard(t, model, "    /\\ StaleCallbackIgnored\n", "    /\\ StaleCallbackFires\n")
	runCutoverMutant(t, opts, mutant, cfg, invariantStaleEpoch)
}

func TestCutoverConcurrency_NegativeControl_DoubleExecute(t *testing.T) {
	opts := cutoverFormalOptions()
	cfg := readCutoverFormalFile(t, opts.CFGPath)
	assertCutoverProofConfig(t, cfg)
	model := string(readCutoverFormalFile(t, opts.TLAPath))
	mutant := replaceCutoverGuard(t, model,
		"    \\/ ExecuteExternalEffect\n",
		"    \\/ ExecuteExternalEffect\n    \\/ DoubleExecute\n",
	)
	runCutoverMutant(t, opts, mutant, cfg, invariantInFlightReflex)
}

func TestCutoverConcurrency_NegativeControl_CooldownReset(t *testing.T) {
	opts := cutoverFormalOptions()
	cfg := readCutoverFormalFile(t, opts.CFGPath)
	assertCutoverProofConfig(t, cfg)
	model := string(readCutoverFormalFile(t, opts.TLAPath))
	mutant := replaceCutoverGuard(t, model, "    /\\ PreserveCooldown\n", "    /\\ ResetCooldown\n")
	runCutoverMutant(t, opts, mutant, cfg, invariantCooldownPreserve)
}

func TestCutoverConcurrency_NegativeControl_UnknownReexecutes(t *testing.T) {
	opts := cutoverFormalOptions()
	cfg := readCutoverFormalFile(t, opts.CFGPath)
	assertCutoverProofConfig(t, cfg)
	model := string(readCutoverFormalFile(t, opts.TLAPath))
	mutant := replaceCutoverGuard(t, model,
		"    \\/ ExecuteExternalEffect\n",
		"    \\/ ExecuteExternalEffect\n    \\/ ExecuteUnknownAfterCutover\n",
	)
	runCutoverMutant(t, opts, mutant, cfg, invariantInFlightReflex)
}

func TestCutoverConcurrency_NegativeControl_UnknownReceiptDropped(t *testing.T) {
	opts := cutoverFormalOptions()
	cfg := readCutoverFormalFile(t, opts.CFGPath)
	assertCutoverProofConfig(t, cfg)
	model := string(readCutoverFormalFile(t, opts.TLAPath))
	mutant := replaceCutoverGuard(t, model, "    /\\ PreserveUnknownReceipt\n", "    /\\ DropUnknownReceipt\n")
	runCutoverMutant(t, opts, mutant, cfg, invariantUnknownReceipt)
}

func TestCutoverConcurrency_NegativeControl_UnknownTraceDropsReconciliation(t *testing.T) {
	opts := cutoverFormalOptions()
	model := string(readCutoverFormalFile(t, opts.TLAPath))
	mutant := replaceCutoverGuard(t, model,
		"    /\\ phase \\in {\"RECONCILING\", \"UNKNOWN\"}\n",
		"    /\\ phase \\in {\"RECONCILING\"}\n",
	)
	got := runCutoverTraceExpectFailure(t, opts, []byte(mutant), cutoverTracePropertyConfig)
	if !strings.Contains(got.RawOutput, "Error: Temporal properties were violated.") {
		t.Fatalf("dropping UNKNOWN reconciliation must violate %s:\n%s", cutoverTraceProperty, got.RawOutput)
	}
	if strings.Contains(got.RawOutput, "is violated.") && strings.Contains(got.RawOutput, "Invariant") {
		t.Fatalf("dropping UNKNOWN reconciliation must fail the trace property, not an invariant:\n%s", got.RawOutput)
	}
}

func cutoverFormalOptions() tlcrunner.RunOptions {
	root := filepath.Join("..", "..", "..")
	dir := filepath.Join(root, "verification", "tla", "cutover")
	generated := filepath.Join(root, "verification", "tla", "generated")
	return tlcrunner.RunOptions{
		ModelName: cutoverModelName,
		TLAPath:   filepath.Join(dir, cutoverModelName+".tla"),
		CFGPath:   filepath.Join(dir, cutoverModelName+".cfg"),
		LockPath:  filepath.Join(generated, "proofs.lock.json"),
		JarPath:   tla2tools.ResolveJarPath(filepath.Join(root, "tools", "tla", "tla2tools.jar")),
	}
}

func readCutoverFormalFile(t *testing.T, path string) []byte {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	return raw
}

func assertCutoverProofConfig(t *testing.T, cfg []byte) {
	t.Helper()
	entries := make(map[string]int)
	for line := range strings.SplitSeq(string(cfg), "\n") {
		entries[strings.Join(strings.Fields(line), " ")]++
	}
	for _, required := range []string{
		"SPECIFICATION Spec",
		"INVARIANT TypeOK",
		"INVARIANT " + invariantStaleEpoch,
		"INVARIANT " + invariantInFlightReflex,
		"INVARIANT " + invariantCooldownPreserve,
		"INVARIANT " + invariantUnknownReceipt,
	} {
		if entries[required] != 1 {
			t.Fatalf("%s.cfg must contain exactly one %q directive; got %d", cutoverModelName, required, entries[required])
		}
	}
}

func replaceCutoverGuard(t *testing.T, model, old, replacement string) string {
	t.Helper()
	model = strings.ReplaceAll(model, "\r\n", "\n")
	if count := strings.Count(model, old); count != 1 {
		t.Fatalf("cutover negative control must replace exactly one %q guard; found %d", old, count)
	}
	return strings.Replace(model, old, replacement, 1)
}

func runCutoverMutant(t *testing.T, opts tlcrunner.RunOptions, mutant string, cfg []byte, wantInvariant string) {
	t.Helper()
	dir := t.TempDir()
	opts.TLAPath = filepath.Join(dir, cutoverModelName+".tla")
	opts.CFGPath = filepath.Join(dir, cutoverModelName+".cfg")
	opts.LockPath = ""
	if err := os.WriteFile(opts.TLAPath, []byte(mutant), 0o600); err != nil {
		t.Fatalf("write mutant TLA model: %v", err)
	}
	if err := os.WriteFile(opts.CFGPath, cfg, 0o600); err != nil {
		t.Fatalf("write mutant TLC config: %v", err)
	}
	got, err := tlcrunner.Run(t.Context(), opts)
	if err == nil || !strings.HasPrefix(err.Error(), "tlc: invariant violated:") {
		t.Fatalf("negative control for %s: TLC must report an invariant violation; err=%v\n%s", wantInvariant, err, got.RawOutput)
	}
	wantViolation := "Error: Invariant " + wantInvariant + " is violated."
	if !strings.Contains(got.RawOutput, wantViolation) {
		t.Fatalf("negative control must violate %s; transcript:\n%s", wantInvariant, got.RawOutput)
	}
	for _, other := range []string{invariantStaleEpoch, invariantInFlightReflex, invariantCooldownPreserve, invariantUnknownReceipt} {
		if other == wantInvariant {
			continue
		}
		if strings.Contains(got.RawOutput, "Error: Invariant "+other+" is violated.") {
			t.Fatalf("negative control for %s unexpectedly violated %s:\n%s", wantInvariant, other, got.RawOutput)
		}
	}
}

func runCutoverTrace(t *testing.T, opts tlcrunner.RunOptions, model []byte, cfg string) tlcrunner.VerifyResult {
	t.Helper()
	got, err := runCutoverTraceResult(t, opts, model, cfg)
	if err != nil {
		t.Fatalf("UNKNOWN bounded trace TLC failed: %v\n%s", err, got.RawOutput)
	}
	return got
}

func runCutoverTraceExpectFailure(t *testing.T, opts tlcrunner.RunOptions, model []byte, cfg string) tlcrunner.VerifyResult {
	t.Helper()
	got, err := runCutoverTraceResult(t, opts, model, cfg)
	if err == nil || !strings.HasPrefix(err.Error(), "tlc: temporal property violated:") {
		t.Fatalf("UNKNOWN bounded trace negative control must violate %s; err=%v\n%s", cutoverTraceProperty, err, got.RawOutput)
	}
	return got
}

func runCutoverTraceResult(t *testing.T, opts tlcrunner.RunOptions, model []byte, cfg string) (tlcrunner.VerifyResult, error) {
	t.Helper()
	dir := t.TempDir()
	opts.TLAPath = filepath.Join(dir, cutoverModelName+".tla")
	opts.CFGPath = filepath.Join(dir, cutoverModelName+".cfg")
	opts.LockPath = ""
	if err := os.WriteFile(opts.TLAPath, model, 0o600); err != nil {
		t.Fatalf("write UNKNOWN trace TLA model: %v", err)
	}
	if err := os.WriteFile(opts.CFGPath, []byte(cfg), 0o600); err != nil {
		t.Fatalf("write UNKNOWN trace TLC config: %v", err)
	}
	return tlcrunner.Run(t.Context(), opts)
}
