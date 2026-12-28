//go:build formal

package specgen_test

import (
	"errors"
	"path/filepath"
	"regexp"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lonegunmanb/nerv/internal/tlcrunner"
	"github.com/lonegunmanb/nerv/tools/specgen"
	"github.com/lonegunmanb/nerv/tools/tla2tools"
)

const drainsProperty = `
//tla:liveness
func (s *Sample) Drains() bool { return spec.OutboxEmpty() }
`

func TestSpecGen_Formal_SampleActor(t *testing.T) {
	opts := generatedFormalModel(t, minimalActor+basicAction)
	assertTLAPathAbsent(t, opts.LockPath)
	opts.CheckDeadlock = false
	opts.UpdateLock = true
	cold, err := tlcrunner.VerifyCached(t.Context(), opts)
	wantFP := tlcrunner.ComputeFingerprint(readGoGenFile(t, opts.TLAPath), readGoGenFile(t, opts.CFGPath), tla2tools.PinnedSHA256, false)
	if err != nil || cold.Skipped || cold.DistinctStates != 2 || cold.Fingerprint != wantFP {
		t.Fatalf("cold proof must visit Ready = FALSE and TRUE: result = %+v, err = %v", cold, err)
	}
	lock, err := tlcrunner.LoadProofLock(opts.LockPath)
	if err != nil {
		t.Fatal(err)
	}
	entry, ok := lock.Models[opts.ModelName]
	if !ok || entry.Fingerprint != wantFP || entry.DistinctStates != 2 || entry.VerifiedAt == "" {
		t.Fatalf("missing or incorrect cold proof lock entry: %+v", lock)
	}

	var lookups atomic.Int32
	opts.LookPath = func(string) (string, error) {
		lookups.Add(1)
		return "", errors.New("warm proof must not discover a TLC runtime")
	}
	opts.UpdateLock = false
	start := time.Now()
	warm, err := tlcrunner.VerifyCached(t.Context(), opts)
	elapsed := time.Since(start)
	if err != nil || !warm.Skipped || warm.Fingerprint != wantFP || warm.Duration != 0 || lookups.Load() != 0 || elapsed >= 50*time.Millisecond {
		t.Fatalf("warm proof: result = %+v, err = %v, lookups = %d, elapsed = %v (want <50ms)", warm, err, lookups.Load(), elapsed)
	}
}

func TestSpecGen_NegativeControl_InvariantViolation(t *testing.T) {
	source := strings.Replace(minimalActor, "Ready bool", "//tla:bound 2\n    Count int", 1) + `
//nerv:rpc
func (s *Sample) Advance() {
    s.Require(s.ctrl.Count == 0)
    s.ctrl.Count = 1
}

//tla:invariant
func (s *Sample) AtMostOne() bool { return s.ctrl.Count <= 1 }
`
	opts := generatedFormalModel(t, source)
	assertCFGEntries(t, string(readGoGenFile(t, opts.CFGPath)), "INVARIANT TypeOK", "INVARIANT AtMostOne")
	mutateFormalOperator(t, opts, "AtMostOne", `\bCount[ \t]*<=[ \t]*1\b`, "Count <= 0")
	trace := requireTLCFailure(t, opts, "invariant violated", `Invariant AtMostOne is violated\.`)
	assertTLCState(t, trace, `Count[ \t]*=[ \t]*1\b`)
}

func TestSpecGen_NegativeControl_Deadlock(t *testing.T) {
	const actions = `
//nerv:rpc
func (s *Sample) Start() {
    s.Require(!s.ctrl.Ready)
    s.ctrl.Ready = true
}

//nerv:rpc
func (s *Sample) Reset() {
    s.Require(s.ctrl.Ready)
    s.ctrl.Ready = false
}
`
	opts := generatedFormalModel(t, minimalActor+actions)
	opts.CheckDeadlock = true
	baseline, err := tlcrunner.VerifyCached(t.Context(), opts)
	if err != nil || baseline.Skipped || baseline.DistinctStates != 2 {
		t.Fatalf("unmodified Start/Reset model must pass with deadlock checking: %+v, %v", baseline, err)
	}
	mutateFormalOperator(t, opts, "Next", `\bReset(?:_S0)?\b`, "FALSE")
	trace := requireTLCFailure(t, opts, "deadlock reached", `Deadlock reached\.`)
	assertTLCState(t, trace, `Ready[ \t]*=[ \t]*TRUE\b`)
}

func TestSpecGen_NegativeControl_LivenessViolation(t *testing.T) {
	opts := generatedFormalModel(t, oneShotEmitActor+drainsProperty)
	assertCFGEntries(t, string(readGoGenFile(t, opts.CFGPath)), "INVARIANT TypeOK", "INVARIANT OutboxAckReminderInvariant", "PROPERTY Drains")
	baseline, err := tlcrunner.VerifyCached(t.Context(), opts)
	if err != nil || baseline.Skipped || baseline.DistinctStates < 3 {
		t.Fatalf("one-shot emitter must drain with delivery fairness: %+v, %v", baseline, err)
	}
	model := mutateFormalOperator(t, opts, "Spec", `/\\[ \t\r\n]*WF_vars[ \t]*\(DeliverOutboxHead\)`, "")
	assertTLAPatterns(t, tlaOperator(t, model, "Drains"), drainsFormula)
	trace := requireTLCFailure(t, opts, "temporal property violated", `(?:Temporal properties were violated\.|Property Drains is violated\.)`)
	if !tlcLoop.MatchString(trace) {
		t.Fatalf("expected a temporal counterexample with a loop:\n%s", trace)
	}
	assertTLCState(t, trace, tlcPendingOutbox, `Sent[ \t]*=[ \t]*TRUE\b`, `reminders[ \t]*=[ \t]*\{"ack_retry"\}`)
}

func TestSpecGen_NegativeControl_MissingAckReminder(t *testing.T) {
	opts := generatedFormalModel(t, oneShotEmitActor)
	assertCFGEntries(t, string(readGoGenFile(t, opts.CFGPath)), "INVARIANT TypeOK", "INVARIANT OutboxAckReminderInvariant")
	model := mutateFormalOperator(t, opts, "Publish_S0", `reminders'[ \t]*=[ \t]*reminders[ \t]*\\cup[ \t]*\{"ack_retry"\}`, "reminders' = reminders")
	assertTLAPatterns(t, tlaOperator(t, model, "Publish_S0"), outboxAppend)
	trace := requireTLCFailure(t, opts, "invariant violated", `Invariant OutboxAckReminderInvariant is violated\.`)
	assertTLCState(t, trace, tlcPendingOutbox, `reminders[ \t]*=[ \t]*\{\}`)
}

func generatedFormalModel(t *testing.T, source string) tlcrunner.RunOptions {
	t.Helper()
	ir := loadTLAFixture(t, newSpecFixture(t, source))
	tla, cfg, err := specgen.GenerateTLA(ir)
	requireTLARender(t, tla, cfg, err)
	dir := t.TempDir()
	opts := tlcrunner.RunOptions{
		ModelName: ir.ActorName,
		TLAPath:   filepath.Join(dir, ir.ActorName+".tla"),
		CFGPath:   filepath.Join(dir, ir.ActorName+".cfg"),
		LockPath:  filepath.Join(dir, "proofs.lock.json"),
		JarPath:   tla2tools.ResolveJarPath(filepath.Join(tlaModuleRoot(t), "tools", "tla", "tla2tools.jar")),
	}
	writeFixture(t, opts.TLAPath, string(tla))
	writeFixture(t, opts.CFGPath, string(cfg))
	return opts
}

func mutateFormalOperator(t *testing.T, opts tlcrunner.RunOptions, name, pattern, replacement string) string {
	t.Helper()
	model := string(readGoGenFile(t, opts.TLAPath))
	body := tlaOperator(t, model, name)
	changes := regexp.MustCompile(pattern).FindAllStringIndex(body, -1)
	if len(changes) != 1 || strings.Count(model, body) != 1 {
		t.Fatalf("mutation needs one unambiguous %s clause (%s), got %d in:\n%s", name, pattern, len(changes), body)
	}
	loc := changes[0]
	if body[loc[0]:loc[1]] == replacement {
		t.Fatalf("mutation left %s unchanged", name)
	}
	model = strings.Replace(model, body, body[:loc[0]]+replacement+body[loc[1]:], 1)
	writeFixture(t, opts.TLAPath, model)
	return model
}

func requireTLCFailure(t *testing.T, opts tlcrunner.RunOptions, kind, diagnostic string) string {
	t.Helper()
	result, err := tlcrunner.Run(t.Context(), opts)
	diagnosticLine := regexp.MustCompile(`(?m)^Error: ` + diagnostic + `[ \t]*\r?$`)
	if err == nil || !strings.HasPrefix(err.Error(), "tlc: "+kind+":") || !diagnosticLine.MatchString(result.RawOutput) {
		t.Fatalf("expected real TLC to report %s; error = %v, transcript:\n%s", diagnostic, err, result.RawOutput)
	}
	return result.RawOutput
}

const tlcPendingOutbox = `outbox[ \t]*=[ \t]*<<[ \t\r\n]*[^>\s]`

var (
	tlcStateHeader = regexp.MustCompile(`(?m)^State [0-9]+:`)
	tlcLoop        = regexp.MustCompile(`(?m)^(?:State [0-9]+:[ \t]+<?Stuttering>?|Back to state [0-9]+:)`)
)

func assertTLCState(t *testing.T, trace string, clauses ...string) {
	t.Helper()
	// Examine the final concrete state before the lasso marker (if any). With
	// the one-shot emitter TLC can only loop after enqueueing by stuttering.
	if loop := tlcLoop.FindStringIndex(trace); loop != nil {
		trace = trace[:loop[0]]
	}
	states := tlcStateHeader.FindAllStringIndex(trace, -1)
	if len(states) < 2 {
		t.Fatalf("expected a violation after at least one transition:\n%s", trace)
	}
	witness := trace[states[len(states)-1][1]:]
	for _, clause := range clauses {
		if !regexp.MustCompile(`(?m)^[ \t]*(?:/\\[ \t]+)?` + clause).MatchString(witness) {
			t.Errorf("final concrete TLC state lacks %s:\n%s", clause, witness)
		}
	}
}
