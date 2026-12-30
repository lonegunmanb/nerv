//go:build formal

package reflex_test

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

const revokedExecuteInvariant = "Inv_RevokedNeverStartsNewExecute"

func TestReflexActor_Formal_TLC(t *testing.T) {
	opts := reflexFormalOptions()
	cfg := readReflexFormalFile(t, opts.CFGPath)
	assertReflexProofConfig(t, cfg)
	lookedUpTLC := false
	opts.LookPath = func(string) (string, error) {
		lookedUpTLC = true
		return "", errors.New("Reflex cache hit must not look up a TLC runtime")
	}
	got, err := tlcrunner.VerifyCached(t.Context(), opts)
	if err != nil || !got.Skipped || got.Duration != 0 || lookedUpTLC {
		t.Fatalf("expected a cached Reflex proof and zero TLC startup: %+v; runtime lookup=%t; err=%v", got, lookedUpTLC, err)
	}
}

func TestReflexActor_NegativeControl_ExecuteWhileRevoked(t *testing.T) {
	opts := reflexFormalOptions()
	cfg := readReflexFormalFile(t, opts.CFGPath)
	assertReflexProofConfig(t, cfg)
	mutant := allowExecuteWhileRevoked(t, string(readReflexFormalFile(t, opts.TLAPath)))
	dir := t.TempDir()
	opts.TLAPath, opts.CFGPath = filepath.Join(dir, "Reflex.tla"), filepath.Join(dir, "Reflex.cfg")
	opts.LockPath = ""
	mustReflex(t, os.WriteFile(opts.TLAPath, []byte(mutant), 0o600))
	mustReflex(t, os.WriteFile(opts.CFGPath, cfg, 0o600))
	got, err := tlcrunner.Run(t.Context(), opts)
	if err == nil || !strings.HasPrefix(err.Error(), "tlc: invariant violated:") || !hasRevokedExecuteWitness(got.RawOutput) {
		t.Fatalf("TLC did not report a new Execute starting while revoked: err=%v\n%s", err, got.RawOutput)
	}
}

func reflexFormalOptions() tlcrunner.RunOptions {
	root := filepath.Join("..", "..", "..", "..")
	dir := filepath.Join(root, "verification", "tla", "generated")
	return tlcrunner.RunOptions{
		ModelName: "Reflex",
		TLAPath:   filepath.Join(dir, "Reflex.tla"),
		CFGPath:   filepath.Join(dir, "Reflex.cfg"),
		LockPath:  filepath.Join(dir, "proofs.lock.json"),
		JarPath:   tla2tools.ResolveJarPath(filepath.Join(root, "tools", "tla", "tla2tools.jar")),
	}
}

func readReflexFormalFile(t *testing.T, path string) []byte {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	return raw
}

func assertReflexProofConfig(t *testing.T, cfg []byte) {
	t.Helper()
	entries := make(map[string]int)
	for line := range strings.SplitSeq(string(cfg), "\n") {
		entries[strings.Join(strings.Fields(line), " ")]++
	}
	for _, required := range []string{
		"SPECIFICATION Spec",
		"INVARIANT TypeOK",
		"INVARIANT OutboxAckReminderInvariant",
		"INVARIANT " + revokedExecuteInvariant,
		"INVARIANT Inv_NonReplayableNeverReconciles",
		"INVARIANT Inv_UnknownOnlyForNonReplayable",
		"PROPERTY Live_OutboxDrains",
	} {
		if entries[required] != 1 {
			t.Fatalf("Reflex.cfg must contain exactly one %q directive; got %d", required, entries[required])
		}
	}
}

func allowExecuteWhileRevoked(t *testing.T, model string) string {
	t.Helper()
	model = strings.ReplaceAll(model, "\r\n", "\n")
	const guard = `((Phase = "DISPATCHED") /\ ~(Revoked))`
	// The generator inlines Stage 0 into the wake and reminder operators used by Next.
	for _, op := range []string{"RunStep_S0", "RunWake", "FireReminder"} {
		header := "\n" + op + " ==\n"
		before, body, found := strings.Cut(model, header)
		action, after, ended := strings.Cut(body, "\n\n")
		if !found || !ended || strings.Count(action, guard) != 2 {
			t.Fatalf("expected two generated Stage 0 guards in %s", op)
		}
		model = before + header + strings.ReplaceAll(action, guard, `(Phase = "DISPATCHED")`) + "\n\n" + after
	}
	return model
}

var reflexTLCState = regexp.MustCompile(`(?m)^State [0-9]+:`)

func hasRevokedExecuteWitness(trace string) bool {
	trace = strings.ReplaceAll(trace, "\r\n", "\n")
	_, trace, found := strings.Cut(trace, "Error: Invariant "+revokedExecuteInvariant+" is violated.\n")
	states := reflexTLCState.FindAllStringIndex(trace, -1)
	if !found || len(states) < 2 {
		return false
	}
	prev, last := states[len(states)-2], states[len(states)-1]
	before, after := trace[prev[1]:last[0]], trace[last[1]:]
	after = strings.TrimLeft(after, " \t")
	if !strings.HasPrefix(after, "<RunWake ") && !strings.HasPrefix(after, "<FireReminder ") {
		return false
	}
	return revokedDispatchState(before, "FALSE", "NONE") && revokedDispatchState(after, "TRUE", "RunStep_S0")
}

func revokedDispatchState(state, started, inflight string) bool {
	fields := make(map[string]string)
	for line := range strings.SplitSeq(state, "\n") {
		key, value, ok := strings.Cut(strings.TrimSpace(strings.TrimPrefix(strings.TrimSpace(line), `/\`)), " = ")
		if ok {
			fields[key] = value
		}
	}
	return fields["Phase"] == `"DISPATCHED"` && fields["Revoked"] == "TRUE" &&
		fields["StartedExecuteWhileRevoked"] == started && fields["inflight"] == `"`+inflight+`"`
}
