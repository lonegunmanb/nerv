//go:build formal

package timeout_test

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

const timeoutInvariant = "Inv_NoGhostExpireWhenIdleOrRevoked"

func TestTimeoutActor_Formal_TLC(t *testing.T) {
	opts, _, cfg := timeoutFormalInputs(t)
	assertTimeoutProofConfig(t, cfg)
	lookedUpTLC := false
	opts.LookPath = func(string) (string, error) {
		lookedUpTLC = true
		return "", errors.New("Timeout cache hit must not look up a TLC runtime")
	}
	got, err := tlcrunner.VerifyCached(t.Context(), opts)
	if err != nil || !got.Skipped || got.Duration != 0 || lookedUpTLC {
		t.Fatalf("expected a cached Timeout proof and zero TLC startup: %+v; runtime lookup=%t; err=%v", got, lookedUpTLC, err)
	}
}

func TestTimeoutActor_Formal_RepeatTickRemainsEnabled(t *testing.T) {
	opts, model, _ := timeoutFormalInputs(t)
	locked, err := tlcrunner.VerifyCached(t.Context(), opts)
	if err != nil || !locked.Skipped {
		t.Fatalf("locked Timeout proof cache miss before enabledness probe: %+v; err=%v", locked, err)
	}
	probe := timeoutRepeatProgressProbe(t, string(model))
	dir := t.TempDir()
	opts.TLAPath, opts.CFGPath = filepath.Join(dir, "Timeout.tla"), filepath.Join(dir, "Timeout.cfg")
	opts.LockPath = ""
	opts.CheckDeadlock = true
	mustTimeout(t, os.WriteFile(opts.TLAPath, []byte(probe), 0o600))
	probeCfg := "INIT Init\nNEXT SerialNext\nINVARIANT RepeatTickRemainsPossible\n"
	mustTimeout(t, os.WriteFile(opts.CFGPath, []byte(probeCfg), 0o600))
	if got, err := tlcrunner.Run(t.Context(), opts); err != nil {
		t.Fatalf("repeat tick disabled after completed rearm: %v\n%s", err, got.RawOutput)
	}
}

func timeoutRepeatProgressProbe(t *testing.T, model string) string {
	t.Helper()
	model = strings.ReplaceAll(model, "\r\n", "\n")
	body, _, found := strings.Cut(model, "\n====\n")
	if !found {
		t.Fatal("generated Timeout model has no module terminator")
	}
	return body + `

SerialNext ==
    /\ Next
    /\ (Len(outbox') > Len(outbox) => Len(outbox) = 0 /\ ~PendingReschedule /\ sf_wake = {})

RepeatTickRemainsPossible ==
    (Phase = "EXPIRED" /\ TimerArmed /\ ~PendingReschedule /\ Len(outbox) = 0 /\ sf_wake = {})
    => ENABLED (OnTick /\ LastTickFired' /\ TimerArmed' /\ PendingReschedule' /\ Len(outbox') = 1)

====
`
}

func TestTimeoutActor_NegativeControl_GhostExpireOnRevoked(t *testing.T) {
	opts, model, cfg := timeoutFormalInputs(t)
	assertTimeoutProofConfig(t, cfg)
	mutated := allowGhostExpireOnRevoked(t, string(model))
	dir := t.TempDir()
	opts.TLAPath, opts.CFGPath = filepath.Join(dir, "Timeout.tla"), filepath.Join(dir, "Timeout.cfg")
	opts.LockPath = ""
	mustTimeout(t, os.WriteFile(opts.TLAPath, []byte(mutated), 0o600))
	mustTimeout(t, os.WriteFile(opts.CFGPath, cfg, 0o600))
	got, err := tlcrunner.Run(t.Context(), opts)
	if err == nil || !strings.HasPrefix(err.Error(), "tlc: invariant violated:") || !hasRevokedGhostWitness(got.RawOutput) {
		t.Fatalf("TLC did not report a Tick firing in the revoked phase: err=%v\n%s", err, got.RawOutput)
	}
}

func timeoutFormalInputs(t *testing.T) (tlcrunner.RunOptions, []byte, []byte) {
	t.Helper()
	root := filepath.Join("..", "..", "..", "..")
	dir := filepath.Join(root, "verification", "tla", "generated")
	opts := tlcrunner.RunOptions{
		ModelName: "Timeout", TLAPath: filepath.Join(dir, "Timeout.tla"), CFGPath: filepath.Join(dir, "Timeout.cfg"),
		LockPath: filepath.Join(dir, "proofs.lock.json"),
		JarPath:  tla2tools.ResolveJarPath(filepath.Join(root, "tools", "tla", "tla2tools.jar")),
	}
	model, modelErr := os.ReadFile(opts.TLAPath)
	cfg, cfgErr := os.ReadFile(opts.CFGPath)
	if modelErr != nil || cfgErr != nil {
		t.Fatalf("read generated Timeout model and configuration: %v; %v", modelErr, cfgErr)
	}
	return opts, model, cfg
}

func assertTimeoutProofConfig(t *testing.T, cfg []byte) {
	t.Helper()
	entries := make(map[string]int)
	for line := range strings.SplitSeq(string(cfg), "\n") {
		entries[strings.Join(strings.Fields(line), " ")]++
	}
	for _, required := range []string{
		"SPECIFICATION Spec", "INVARIANT TypeOK", "INVARIANT OutboxAckReminderInvariant", "INVARIANT " + timeoutInvariant, "PROPERTY Live_OutboxDrains",
	} {
		if entries[required] != 1 {
			t.Fatalf("Timeout.cfg must contain exactly one %q directive; got %d", required, entries[required])
		}
	}
}

func TestHasRevokedGhostWitness(t *testing.T) {
	// TLC counterexample from the retained Slice 020 QC repro.
	const trace = `Error: Invariant Inv_NoGhostExpireWhenIdleOrRevoked is violated.
Error: The behavior up to this point is:
State 1: <Initial predicate>
/\ LastTickFired = FALSE
/\ Phase = "IDLE"

State 2: <Revoke line 4, col 11 to line 4, col 76 of module Timeout>
/\ LastTickFired = FALSE
/\ Phase = "REVOKED"

State 3: <OnTick line 5, col 11 to line 5, col 74 of module Timeout>
/\ LastTickFired = TRUE
/\ Phase = "REVOKED"

3 states generated, 3 distinct states found, 0 states left on queue.
The depth of the complete state graph search is 3.
`

	for _, tc := range []struct {
		name, trace string
		want        bool
	}{
		{"LF", trace, true},
		{"CRLF", strings.ReplaceAll(trace, "\n", "\r\n"), true},
		{"WrongAction", strings.Replace(trace, "<OnTick ", "<Disarm ", 1), false},
		{"TerminalTickDidNotFire", strings.Replace(trace, "LastTickFired = TRUE", "LastTickFired = FALSE", 1), false},
		{"WrongInvariant", strings.Replace(trace, timeoutInvariant, "TypeOK", 1), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := hasRevokedGhostWitness(tc.trace); got != tc.want {
				t.Errorf("hasRevokedGhostWitness = %t, want %t", got, tc.want)
			}
		})
	}
}

var (
	onTickOperator  = regexp.MustCompile(`(?m)^OnTick(?:_S0)?[	 ]*==[	 ]*$`)
	timeoutTLCState = regexp.MustCompile(`(?m)^State [0-9]+:`)
	timeoutTickStep = regexp.MustCompile(`^[	 ]+<OnTick(?:_S0)?[	 >]`)
	// TLC prefixes each field in a multi-variable state with `/\`.
	timeoutTLCField  = `(?m)^[[:blank:]]*/\\[[:blank:]]+`
	timeoutRevoked   = regexp.MustCompile(timeoutTLCField + `Phase[[:blank:]]*=[[:blank:]]*"REVOKED"[[:blank:]]*$`)
	timeoutTickFired = regexp.MustCompile(timeoutTLCField + `LastTickFired[[:blank:]]*=[[:blank:]]*TRUE[[:blank:]]*$`)
	timeoutTickClear = regexp.MustCompile(timeoutTLCField + `LastTickFired[[:blank:]]*=[[:blank:]]*FALSE[[:blank:]]*$`)
)

func allowGhostExpireOnRevoked(t *testing.T, model string) string {
	t.Helper()
	model = strings.ReplaceAll(model, "\r\n", "\n")
	header := onTickOperator.FindStringIndex(model)
	if header == nil {
		t.Fatal("generated Timeout model has no OnTick operator")
	}
	start := header[1]
	action, tail, found := strings.Cut(model[start:], "\n\n")
	const ghost = "LastTickFired' = FALSE"
	if !found || strings.Count(action, ghost) != 1 {
		t.Fatal("expected exactly one ignored Tick assignment to mutate")
	}
	return model[:start] + strings.Replace(action, ghost, `LastTickFired' = (Phase = "REVOKED")`, 1) + "\n\n" + tail
}

func hasRevokedGhostWitness(trace string) bool {
	trace = strings.ReplaceAll(trace, "\r\n", "\n")
	_, trace, found := strings.Cut(trace, "Error: Invariant "+timeoutInvariant+" is violated.")
	states := timeoutTLCState.FindAllStringIndex(trace, -1)
	if !found || len(states) < 2 {
		return false
	}
	prev, last := states[len(states)-2], states[len(states)-1]
	before, after := trace[prev[1]:last[0]], trace[last[1]:]
	return timeoutRevoked.MatchString(before) && timeoutTickClear.MatchString(before) &&
		timeoutTickStep.MatchString(after) && timeoutRevoked.MatchString(after) && timeoutTickFired.MatchString(after)
}
