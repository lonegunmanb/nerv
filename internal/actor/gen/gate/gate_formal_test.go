//go:build formal

package gate_test

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"github.com/lonegunmanb/nerv/internal/tlcrunner"
	"github.com/lonegunmanb/nerv/tools/tla2tools"
)

func TestGateActor_Formal_TLC(t *testing.T) {
	opts, _, cfg := gateFormalInputs(t)
	if err := checkGateProofConfig(string(cfg)); err != nil {
		t.Fatal(err)
	}
	lookedUpTLC := false
	opts.LookPath = func(string) (string, error) {
		lookedUpTLC = true
		return "", errors.New("proof cache hit must not look up a TLC runtime")
	}
	got, err := tlcrunner.VerifyCached(t.Context(), opts)
	if err != nil || !got.Skipped || got.Duration != 0 || lookedUpTLC {
		t.Fatalf("Gate proof cache did not skip TLC: result=%+v lookup=%t err=%v", got, lookedUpTLC, err)
	}
}

func TestGateActor_NegativeControl_GCWhileActive(t *testing.T) {
	opts, model, cfg := gateFormalInputs(t)
	mutated := allowGCWhileActive(t, string(model))
	dir := t.TempDir()
	opts.TLAPath, opts.CFGPath = filepath.Join(dir, "Gate.tla"), filepath.Join(dir, "Gate.cfg")
	opts.LockPath = ""
	if err := os.WriteFile(opts.TLAPath, []byte(mutated), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(opts.CFGPath, cfg, 0o600); err != nil {
		t.Fatal(err)
	}
	got, err := tlcrunner.Run(t.Context(), opts)
	if err == nil || !strings.HasPrefix(err.Error(), "tlc: invariant violated:") || !hasActiveGCWitness(got.RawOutput) {
		t.Fatalf("TLC did not reach GCED without resolution: err=%v\n%s", err, got.RawOutput)
	}
}

func TestGateActor_Formal_ProofObligations(t *testing.T) {
	const full = `SPECIFICATION Spec
INVARIANT TypeOK
INVARIANT OutboxAckReminderInvariant
INVARIANT Inv_ConflictBlocksEmit
INVARIANT Inv_ActiveNeverGCed
PROPERTY Live_OutboxDrains
`
	if err := checkGateProofConfig(full); err != nil {
		t.Fatalf("complete Gate CFG rejected: %v", err)
	}
	for _, entry := range []string{"INVARIANT Inv_ConflictBlocksEmit", "PROPERTY Live_OutboxDrains"} {
		t.Run(entry, func(t *testing.T) {
			cfg := strings.Replace(full, entry+"\n", "", 1)
			if err := checkGateProofConfig(cfg); err == nil || !strings.Contains(err.Error(), entry) {
				t.Fatalf("CFG missing %q: got %v", entry, err)
			}
		})
	}
}

func TestGateActor_Formal_GCWitness(t *testing.T) {
	const initial = `Error: Invariant Inv_ActiveNeverGCed is violated.
Error: The behavior up to this point is:
State 1: <Initial predicate>
/\ Phase = "ACTIVE"
/\ EverResolved = FALSE

`
	const resolved = `State 2: <ApplyEvent line 28, col 5 to line 30, col 32 of module Gate>
/\ Phase = "RESOLVED"
/\ EverResolved = TRUE

State 3: <TryGC line 42, col 5 to line 44, col 32 of module Gate>
/\ Phase = "GCED"
/\ EverResolved = TRUE
`
	const activeGC = `State 2: <TryGC line 42, col 5 to line 44, col 32 of module Gate>
/\ Phase = "GCED"
/\ EverResolved = FALSE
`
	for _, tc := range []struct {
		name, trace string
		want        bool
	}{
		{"resolved before collection", initial + resolved, false},
		{"collects while active", initial + activeGC, true},
		{"collection does not preserve unresolved history", initial + strings.Replace(activeGC, "FALSE", "TRUE", 1), false},
		{"wrong transition", initial + strings.Replace(activeGC, "<TryGC ", "<ApplyEvent ", 1), false},
		{"wrong invariant", strings.Replace(initial, "Inv_ActiveNeverGCed", "TypeOK", 1) + activeGC, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := hasActiveGCWitness(tc.trace); got != tc.want {
				t.Fatalf("hasActiveGCWitness = %t, want %t for:\n%s", got, tc.want, tc.trace)
			}
		})
	}
}

func checkGateProofConfig(cfg string) error {
	entries := make(map[string]int)
	for line := range strings.SplitSeq(cfg, "\n") {
		entries[strings.Join(strings.Fields(line), " ")]++
	}
	for _, required := range []string{
		"INVARIANT TypeOK",
		"INVARIANT OutboxAckReminderInvariant",
		"INVARIANT Inv_ConflictBlocksEmit",
		"INVARIANT Inv_ActiveNeverGCed",
		"PROPERTY Live_OutboxDrains",
	} {
		if entries[required] != 1 {
			return fmt.Errorf("Gate CFG: want one %q directive, found %d", required, entries[required])
		}
	}
	return nil
}

var (
	gateGCViolation   = regexp.MustCompile(`(?m)^Error: Invariant Inv_ActiveNeverGCed is violated[.][ \t]*\r?$`)
	gateTLCState      = regexp.MustCompile(`(?m)^State [0-9]+:`)
	gateTryGCStep     = regexp.MustCompile(`^[ \t]+<TryGC(?:_S0)?[ \t>]`)
	gateActivePhase   = regexp.MustCompile(`(?m)^[ \t]*(?:/\\[ \t]+)?Phase[ \t]*=[ \t]*"ACTIVE"[ \t]*\r?$`)
	gateGCedPhase     = regexp.MustCompile(`(?m)^[ \t]*(?:/\\[ \t]+)?Phase[ \t]*=[ \t]*"GCED"[ \t]*\r?$`)
	gateNeverResolved = regexp.MustCompile(`(?m)^[ \t]*(?:/\\[ \t]+)?EverResolved[ \t]*=[ \t]*FALSE[ \t]*\r?$`)
)

func hasActiveGCWitness(trace string) bool {
	diagnostic := gateGCViolation.FindStringIndex(trace)
	if diagnostic == nil {
		return false
	}
	trace = trace[diagnostic[1]:]
	states := gateTLCState.FindAllStringIndex(trace, -1)
	if len(states) < 2 {
		return false
	}
	// The last two state blocks show the transition that violated the invariant.
	prev, last := states[len(states)-2], states[len(states)-1]
	before, after := trace[prev[1]:last[0]], trace[last[1]:]
	return gateActivePhase.MatchString(before) && gateNeverResolved.MatchString(before) &&
		gateTryGCStep.MatchString(after) && gateGCedPhase.MatchString(after) && gateNeverResolved.MatchString(after)
}

func gateFormalInputs(t *testing.T) (tlcrunner.RunOptions, []byte, []byte) {
	t.Helper()
	root := filepath.Join("..", "..", "..", "..")
	dir := filepath.Join(root, "verification", "tla", "generated")
	opts := tlcrunner.RunOptions{
		ModelName: "Gate", TLAPath: filepath.Join(dir, "Gate.tla"), CFGPath: filepath.Join(dir, "Gate.cfg"),
		LockPath: filepath.Join(dir, "proofs.lock.json"),
		JarPath:  tla2tools.ResolveJarPath(filepath.Join(root, "tools", "tla", "tla2tools.jar")),
	}
	model, modelErr := os.ReadFile(opts.TLAPath)
	cfg, cfgErr := os.ReadFile(opts.CFGPath)
	// PENDING_IMPL: Check the generated model and its proof after specgen runs.
	if errors.Is(modelErr, os.ErrNotExist) && errors.Is(cfgErr, os.ErrNotExist) {
		t.Skip("pending implementation in next worker")
	}
	if modelErr != nil || cfgErr != nil {
		t.Fatalf("read generated Gate model and cfg: %v; %v", modelErr, cfgErr)
	}
	return opts, model, cfg
}

func allowGCWhileActive(t *testing.T, model string) string {
	t.Helper()
	model = strings.ReplaceAll(model, "\r\n", "\n")
	header := regexp.MustCompile(`(?m)^TryGC(?:_S0)?[ 	]*==[ 	]*$`).FindStringIndex(model)
	if header == nil {
		t.Fatal("generated model has no TryGC entry operator")
	}
	end := len(model)
	if offset := strings.Index(model[header[1]:], "\n\n"); offset >= 0 {
		end = header[1] + offset
	}
	action := model[header[1]:end]
	const guard = `(Phase = "RESOLVED")`
	if !strings.Contains(action, guard) {
		t.Fatal("generated TryGC entry operator has no resolved-phase guard to mutate")
	}
	return model[:header[1]] + strings.ReplaceAll(action, guard, "TRUE") + model[end:]
}
