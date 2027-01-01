//go:build formal

package neuron_test

import (
	"errors"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"github.com/lonegunmanb/nerv/internal/tlcrunner"
	"github.com/lonegunmanb/nerv/tools/tla2tools"
)

const neuronRevokedInvariant = "Inv_RevokedNeverFiresEmit"

func TestNeuronActor_Formal_TLC(t *testing.T) {
	opts := neuronFormalOptions()
	cfg := readNeuronFormalFile(t, opts.CFGPath)
	assertNeuronProofConfig(t, cfg)
	lookedUpTLC := false
	opts.LookPath = func(string) (string, error) {
		lookedUpTLC = true
		return "", errors.New("Neuron cache hit must not look up a TLC runtime")
	}
	got, err := tlcrunner.VerifyCached(t.Context(), opts)
	if err != nil || !got.Skipped || got.Duration != 0 || lookedUpTLC {
		t.Fatalf("expected a cached Neuron proof and zero TLC startup: %+v; runtime lookup=%t; err=%v", got, lookedUpTLC, err)
	}
}

func TestNeuronActor_NegativeControl_FireWhileRevoked(t *testing.T) {
	opts := neuronFormalOptions()
	cfg := readNeuronFormalFile(t, opts.CFGPath)
	assertNeuronProofConfig(t, cfg)
	mutant := allowFireWhileRevoked(t, string(readNeuronFormalFile(t, opts.TLAPath)))
	dir := t.TempDir()
	opts.TLAPath, opts.CFGPath = filepath.Join(dir, "Neuron.tla"), filepath.Join(dir, "Neuron.cfg")
	opts.LockPath = ""
	mustWriteNeuronFormal(t, opts.TLAPath, []byte(mutant))
	mustWriteNeuronFormal(t, opts.CFGPath, cfg)
	got, err := tlcrunner.Run(t.Context(), opts)
	if err == nil || !strings.HasPrefix(err.Error(), "tlc: invariant violated:") || !hasRevokedFireWitness(got.RawOutput) {
		t.Fatalf("TLC did not report a Fire while Revoked: err=%v\n%s", err, got.RawOutput)
	}
}

func neuronFormalOptions() tlcrunner.RunOptions {
	root := filepath.Join("..", "..", "..", "..")
	dir := filepath.Join(root, "verification", "tla", "generated")
	return tlcrunner.RunOptions{
		ModelName: "Neuron",
		TLAPath:   filepath.Join(dir, "Neuron.tla"),
		CFGPath:   filepath.Join(dir, "Neuron.cfg"),
		LockPath:  filepath.Join(dir, "proofs.lock.json"),
		JarPath:   tla2tools.ResolveJarPath(filepath.Join(root, "tools", "tla", "tla2tools.jar")),
	}
}

func readNeuronFormalFile(t *testing.T, path string) []byte {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	return raw
}

func mustWriteNeuronFormal(t *testing.T, path string, data []byte) {
	t.Helper()
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatalf("write %s: %v", path, err)
	}
}

func assertNeuronProofConfig(t *testing.T, cfg []byte) {
	t.Helper()
	entries := make(map[string]int)
	for line := range strings.SplitSeq(string(cfg), "\n") {
		entries[strings.Join(strings.Fields(line), " ")]++
	}
	for _, required := range []string{
		"SPECIFICATION Spec",
		"INVARIANT TypeOK",
		"INVARIANT OutboxAckReminderInvariant",
		"INVARIANT " + neuronRevokedInvariant,
		"PROPERTY Live_OutboxDrains",
	} {
		if entries[required] != 1 {
			t.Fatalf("Neuron.cfg must contain exactly one %q directive; got %d", required, entries[required])
		}
	}
}

func allowFireWhileRevoked(t *testing.T, model string) string {
	t.Helper()
	model = strings.ReplaceAll(model, "\r\n", "\n")
	const fireGuard = `(~(Revoked) /\ (Len(outbox) = 0 \/ (PendingBurst < 2)))`
	if got := strings.Count(model, fireGuard); got != 2 {
		t.Fatalf("expected two generated fire guards in Neuron.tla, found %d", got)
	}
	return strings.ReplaceAll(model, fireGuard, `(Len(outbox) = 0 \/ (PendingBurst < 2))`)
}

var neuronTLCState = regexp.MustCompile(`(?m)^State [0-9]+:`)

func hasRevokedFireWitness(trace string) bool {
	trace = strings.ReplaceAll(trace, "\r\n", "\n")
	_, trace, found := strings.Cut(trace, "Error: Invariant "+neuronRevokedInvariant+" is violated.\n")
	if !found {
		return false
	}
	states := neuronTLCState.FindAllStringIndex(trace, -1)
	if len(states) < 2 {
		return false
	}
	prev, last := states[len(states)-2], states[len(states)-1]
	before := trace[prev[0]:last[0]]
	after := trace[last[0]:]
	lineEnd := strings.IndexByte(after, '\n')
	if lineEnd < 0 {
		lineEnd = len(after)
	}
	stateLine := after[:lineEnd]
	if !strings.Contains(stateLine, "<IngestEvidence") {
		return false
	}
	beforeFields := neuronStateFields(before)
	afterFields := neuronStateFields(after)
	return beforeFields["Revoked"] == "TRUE" && beforeFields["LastActionFired"] == "FALSE" &&
		afterFields["Revoked"] == "TRUE" && afterFields["LastActionFired"] == "TRUE"
}

func neuronStateFields(state string) map[string]string {
	fields := make(map[string]string)
	for line := range strings.SplitSeq(state, "\n") {
		trimmed := strings.TrimSpace(strings.TrimPrefix(strings.TrimSpace(line), `/\`))
		key, value, ok := strings.Cut(trimmed, " = ")
		if ok {
			fields[key] = value
		}
	}
	return fields
}
