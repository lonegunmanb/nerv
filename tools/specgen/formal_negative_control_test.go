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

func requireFormalTLC(t *testing.T, opts tlcrunner.RunOptions) tlcrunner.VerifyResult {
	t.Helper()
	opts.CheckDeadlock = false
	opts.Force = false
	opts.UpdateLock = true
	result, err := tlcrunner.VerifyCached(t.Context(), opts)
	if err != nil {
		t.Fatalf("generated model must pass TLC: %v\n%s", err, result.RawOutput)
	}
	if result.Skipped {
		t.Fatalf("fresh formal model unexpectedly skipped TLC")
	}
	return result
}

const boundedBuiltinsFormalActor = `package sample

import spec "github.com/lonegunmanb/nerv/internal/actorspec"

type Domain interface { IsActorDomain() }

type Control struct {
    //tla:set
    //tla:bound 2
    Seen []string
    //tla:seq
    //tla:bound 3
    Queue []string
    //tla:bound 2
    Labels map[string]int
    //tla:bound 2
    Picked string
    //tla:bound 2
    Second string
    //tla:bound 2
    Count int
    //tla:bound 5
    Step int
}

//nerv:actor Sample
type Sample struct { spec.Ctx; business Domain; ctrl Control }

//nerv:rpc
func (s *Sample) EmptyChecks() {
    s.Require(s.ctrl.Step == 0)
    s.Require(!spec.SetHas(s.ctrl.Seen, "s1"))
    s.Require(spec.SetLen(s.ctrl.Seen) == 0)
    s.Require(spec.SetPeek(s.ctrl.Seen) == "")
    s.Require(!spec.SeqHas(s.ctrl.Queue, "s1"))
    s.Require(spec.SetLen(s.ctrl.Queue) == 0)
    s.Require(spec.SeqHead(s.ctrl.Queue) == "")
    s.Require(spec.SeqLen(spec.SeqTail(s.ctrl.Queue)) == 0)
    s.Require(spec.MapGet(s.ctrl.Labels, "s1") == 0)
    s.ctrl.Step = 1
}

//nerv:rpc
func (s *Sample) Fill() {
    s.Require(s.ctrl.Step == 1)
    spec.SetAdd(&s.ctrl.Seen, "s1")
    spec.MapSet(&s.ctrl.Labels, "s1", 2)
    s.ctrl.Queue = spec.SeqPrepend("s1", s.ctrl.Queue)
    s.ctrl.Queue = spec.SeqAppend(s.ctrl.Queue, "s2")
    s.ctrl.Queue = spec.SeqAppend(s.ctrl.Queue, "s1")
    s.ctrl.Step = 2
}

//nerv:rpc
func (s *Sample) CheckAndRemove() {
    s.Require(s.ctrl.Step == 2)
    s.Require(spec.SetHas(s.ctrl.Seen, "s1"))
    s.Require(spec.SetPeek(s.ctrl.Seen) == "s1")
    s.Require(spec.SetLen(s.ctrl.Seen) == 1)
    s.Require(spec.SetHas(s.ctrl.Queue, "s1"))
    s.Require(spec.SeqHas(s.ctrl.Queue, "s1"))
    s.Require(spec.SeqHead(s.ctrl.Queue) == "s1")
    s.Require(spec.SeqLen(s.ctrl.Queue) == 3)
    s.Require(spec.MapGet(s.ctrl.Labels, "s1") == 2)
    s.Require(spec.MapGet(s.ctrl.Labels, "s2") == 0)
    s.ctrl.Queue = spec.SeqRemove(s.ctrl.Queue, "s1")
    s.ctrl.Second = spec.SeqHead(s.ctrl.Queue)
    s.ctrl.Count = spec.MapGet(s.ctrl.Labels, "s1")
    s.ctrl.Step = 3
}

//nerv:rpc
func (s *Sample) AfterRemove() {
    s.Require(s.ctrl.Step == 3)
    s.Require(spec.SeqLen(s.ctrl.Queue) == 2)
    s.Require(spec.SeqHead(s.ctrl.Queue) == "s2")
    s.Require(spec.SeqLen(spec.SeqTail(s.ctrl.Queue)) == 1)
    s.ctrl.Picked = spec.SetPeek(s.ctrl.Seen)
    s.ctrl.Queue = spec.SeqTail(s.ctrl.Queue)
    s.ctrl.Step = 4
}

//nerv:rpc
func (s *Sample) DrainBuiltins() {
    s.Require(s.ctrl.Step == 4)
    s.Require(spec.SeqLen(s.ctrl.Queue) == 1)
    s.Require(spec.SeqHead(s.ctrl.Queue) == "s1")
    s.Require(s.ctrl.Picked == "s1")
    s.Require(s.ctrl.Second == "s2")
    s.Require(s.ctrl.Count == 2)
    s.ctrl.Queue = spec.SeqTail(s.ctrl.Queue)
    s.ctrl.Step = 5
}

//nerv:rpc
func (s *Sample) DoneBuiltins() {
    s.Require(s.ctrl.Step == 5)
    s.Require(spec.SeqLen(s.ctrl.Queue) == 0)
    s.Require(spec.SeqHead(s.ctrl.Queue) == "")
    s.Require(spec.MapGet(s.ctrl.Labels, "s2") == 0)
    s.ctrl.Step = 5
}
`

func TestSpecGen_Formal_BoundedBuiltins(t *testing.T) {
	opts := generatedFormalModel(t, boundedBuiltinsFormalActor)
	model := string(readGoGenFile(t, opts.TLAPath))
	if strings.Contains(model, "SetHas(") {
		t.Fatalf("SetHas must be lowered rather than emitted as an unresolved operator:\n%s", model)
	}
	for _, name := range []string{"SetPeek", "SeqHas", "SeqHead", "SeqTail", "SeqPrepend", "SeqRemove", "MapGet"} {
		_ = tlaOperator(t, model, name)
	}
	result := requireFormalTLC(t, opts)
	if result.DistinctStates != 6 {
		t.Fatalf("all bounded builtin steps must be reachable, got %d distinct states; want 6", result.DistinctStates)
	}
}

const effectsFormalActor = `package sample

import spec "github.com/lonegunmanb/nerv/internal/actorspec"

type Domain interface { IsActorDomain() }
type Effects interface { IsActorEffects(); Call(string) (string, error) }
type Control struct { RunStarted bool; RunReady bool; WakeStarted bool; WakeReady bool }

//nerv:actor Sample
type Sample struct { spec.Ctx; business Domain; remote Effects; ctrl Control }

//nerv:rpc
func (s *Sample) Start() { s.WakeSelf("Resume", "go") }

//nerv:rpc
func (s *Sample) Run() {
    s.ctrl.RunStarted = true
    reply, err := s.remote.Call("run")
    s.Require(err == nil && reply != "")
    s.ctrl.RunReady = true
}

//nerv:rpc
//nerv:trigger=wake
func (s *Sample) Resume() {
    s.ctrl.WakeStarted = true
    reply, err := s.remote.Call("resume")
    s.Require(err == nil && reply != "")
    s.ctrl.WakeReady = true
}

//tla:invariant
func (s *Sample) ReadyRequiresStarted() bool {
    return (!s.ctrl.RunReady || s.ctrl.RunStarted) && (!s.ctrl.WakeReady || s.ctrl.WakeStarted)
}
`

func TestSpecGen_Formal_EffectsResultBindings(t *testing.T) {
	opts := generatedFormalModel(t, effectsFormalActor)
	model := string(readGoGenFile(t, opts.TLAPath))
	for _, tc := range []struct {
		action    string
		readyFlag string
	}{
		{"Run", "RunReady"},
		{"Resume", "WakeReady"},
	} {
		body := tlaOperator(t, model, tc.action+"_S1")
		assertTLACompactContains(t, body,
			`\E res_`+tc.action+`_S1_err \in {"NONE", "ERR"} :`,
			`\E res_`+tc.action+`_S1_val_reply \in {"", "s1"} :`,
			`res_`+tc.action+`_S1_err = "NONE"`,
			`res_`+tc.action+`_S1_val_reply /= ""`,
			`inflight = "`+tc.action+`_S0"`,
			`inflight' = "NONE"`,
		)
		if !strings.Contains(body, `~(res_`+tc.action+`_S1_err = "NONE")`) {
			t.Errorf("%s_S1 lacks an explicit error path:\n%s", tc.action, body)
		}
		if got := strings.Count(body, tc.readyFlag+"' = TRUE"); got != 1 {
			t.Errorf("%s_S1 must apply the success update once, got %d:\n%s", tc.action, got, body)
		}
	}
	assertTLACompactContains(t, tlaOperator(t, model, "Next"), `Run_S1`, `Resume_S1`)
	result := requireFormalTLC(t, opts)
	if result.DistinctStates < 6 {
		t.Fatalf("expected both RPC and wake continuations to be explored, got %d states", result.DistinctStates)
	}
}

func TestSpecGen_Formal_WakeAndReminderEffectsContinuations(t *testing.T) {
	opts := generatedFormalModel(t, wakeReminderEffectsActor)
	model := string(readGoGenFile(t, opts.TLAPath))
	for _, tc := range []struct {
		operator, token, continuation string
	}{
		{"RunWake", `"Resume" \in sf_wake`, "Resume_S1"},
		{"FireReminder", `"retry" \in reminders`, "Retry_S1"},
	} {
		dispatch := tlaOperator(t, model, tc.operator)
		assertTLACompactContains(t, dispatch, tc.token, `inflight = "NONE"`,
			`inflight' = "`+strings.TrimSuffix(tc.continuation, "_S1")+`_S0"`)
		if strings.Contains(dispatch, "Ready' = TRUE") {
			t.Errorf("%s must not apply the post-call update before the continuation:\n%s", tc.operator, dispatch)
		}
		cont := tlaOperator(t, model, tc.continuation)
		assertTLACompactContains(t, cont, `inflight = "`+strings.TrimSuffix(tc.continuation, "_S1")+`_S0"`,
			`Ready' = TRUE`, `inflight' = "NONE"`)
	}
	assertTLACompactContains(t, tlaOperator(t, model, "Next"), `Resume_S1`, `Retry_S1`, `RunWake`, `FireReminder`)
	assertTLACompactContains(t, tlaOperator(t, model, "Spec"),
		`WF_vars(RunWake)`, `WF_vars(FireReminder)`, `WF_vars(Resume_S1)`, `WF_vars(Retry_S1)`)
	result := requireFormalTLC(t, opts)
	if result.DistinctStates < 5 {
		t.Fatalf("expected wake and reminder dispatch states to be explored, got %d states", result.DistinctStates)
	}
}

func TestSpecGen_Formal_PinZeroValuesAndNumericDomains(t *testing.T) {
	opts := generatedFormalModel(t, pinZeroActor)
	model := string(readGoGenFile(t, opts.TLAPath))
	assertTLACompactContains(t, tlaOperator(t, model, "Init"),
		`pin_PinCount_value = 0`, `pin_PinReady_flag = FALSE`, `pin_PinNext_next = 0`)
	assertTLACompactContains(t, tlaOperator(t, model, "TypeOK"),
		`pin_PinCount_value \in 0..5`, `pin_PinReady_flag \in BOOLEAN`, `pin_PinNext_next \in 0..6`)
	for _, tc := range []struct {
		operator, guard, assignment, cleared string
	}{
		{"PinCount_S1", `inflight = "PinCount_S0"`, `Count' = pin_PinCount_value`, `pin_PinCount_value' = 0`},
		{"PinReady_S1", `inflight = "PinReady_S0"`, `Ready' = pin_PinReady_flag`, `pin_PinReady_flag' = FALSE`},
		{"PinNext_S1", `inflight = "PinNext_S0"`, `Count' = pin_PinNext_next`, `pin_PinNext_next' = 0`},
	} {
		body := tlaOperator(t, model, tc.operator)
		assertTLACompactContains(t, body, tc.guard, tc.assignment, tc.cleared)
	}
	result := requireFormalTLC(t, opts)
	if result.DistinctStates != 7 {
		t.Fatalf("zero-valued and numeric pin continuations must all resume, got %d distinct states; want 7", result.DistinctStates)
	}
}

const effectOwnershipFormalActor = `package sample

import spec "github.com/lonegunmanb/nerv/internal/actorspec"

type Domain interface { IsActorDomain() }
type Effects interface { IsActorEffects(); Notify(string) }
type Control struct {
    AStarted bool
    Done bool
    BStarted bool
    BFinished bool
    Armed bool
    TickFired bool
    TerminalStarted bool
    TerminalDone bool
}

//nerv:actor Sample
type Sample struct { spec.Ctx; business Domain; remote Effects; ctrl Control }

//nerv:rpc
func (s *Sample) A() {
    s.ctrl.AStarted = true
    s.remote.Notify("a")
    s.ctrl.Done = true
}

//nerv:rpc
func (s *Sample) B() {
    s.Require(!s.ctrl.BFinished)
    s.ctrl.BStarted = true
    s.remote.Notify("b")
    s.ctrl.BFinished = true
}

//nerv:rpc
func (s *Sample) Arm() {
    s.ctrl.Armed = true
    s.ScheduleReminder("retry", 5)
}

//nerv:rpc
//nerv:trigger=wake
//nerv:reminder=retry
func (s *Sample) Tick() {
    s.ctrl.TickFired = true
}

//nerv:rpc
func (s *Sample) Terminal() {
    s.ctrl.TerminalStarted = true
    s.remote.Notify("end")
    s.ctrl.TerminalDone = true
}

//tla:liveness
func (s *Sample) ACompletes() bool { return spec.Implies(s.ctrl.AStarted, s.ctrl.Done) }

//tla:liveness
func (s *Sample) TerminalCompletes() bool { return spec.Implies(s.ctrl.TerminalStarted, s.ctrl.TerminalDone) }
`

func TestSpecGen_Formal_EffectOwnershipAndTerminalCuts(t *testing.T) {
	opts := generatedFormalModel(t, effectOwnershipFormalActor)
	model := string(readGoGenFile(t, opts.TLAPath))
	a0, a1 := tlaOperator(t, model, "A_S0"), tlaOperator(t, model, "A_S1")
	b0 := tlaOperator(t, model, "B_S0")
	assertTLACompactContains(t, a0, `inflight = "NONE"`, `inflight' = "A_S0"`)
	assertTLACompactContains(t, b0, `inflight = "NONE"`, `inflight' = "B_S0"`)
	assertTLACompactContains(t, a1, `inflight = "A_S0"`, `Done' = TRUE`, `inflight' = "NONE"`)
	fire := tlaOperator(t, model, "FireReminder")
	assertTLACompactContains(t, fire, `"retry" \in reminders`, `reminders' = reminders \ {"retry"}`, `TickFired' = TRUE`)
	if strings.Contains(fire, "inflight'") {
		t.Errorf("FireReminder must preserve a pending inflight slot:\n%s", fire)
	}
	term0, term1 := tlaOperator(t, model, "Terminal_S0"), tlaOperator(t, model, "Terminal_S1")
	assertTLACompactContains(t, term0, `inflight = "NONE"`, `inflight' = "Terminal_S0"`)
	assertTLACompactContains(t, term1, `inflight = "Terminal_S0"`, `TerminalDone' = TRUE`, `inflight' = "NONE"`)
	assertTLACompactContains(t, tlaOperator(t, model, "Next"),
		`A_S1`, `B_S1`, `Terminal_S1`, `RunWake`, `FireReminder`)
	result := requireFormalTLC(t, opts)
	if result.DistinctStates < 10 {
		t.Fatalf("expected overlapping effects/reminder states to be explored, got %d states", result.DistinctStates)
	}
}

const requestFormalActor = `package sample

import spec "github.com/lonegunmanb/nerv/internal/actorspec"

type Domain interface { IsActorDomain() }
type Effects interface { IsActorEffects(); Notify(string) }
type Request struct { Enabled bool }
type Control struct { Ready bool; BranchTrue bool; BranchFalse bool }

//nerv:actor Sample
type Sample struct { spec.Ctx; business Domain; remote Effects; ctrl Control }

//nerv:rpc
func (s *Sample) Direct(req Request) { s.ctrl.Ready = req.Enabled }

//nerv:rpc
func (s *Sample) Branch(req Request) {
    if req.Enabled {
        s.ctrl.BranchTrue = true
        s.ctrl.Ready = true
    } else {
        s.ctrl.BranchFalse = true
        s.ctrl.Ready = false
    }
}

//nerv:rpc
func (s *Sample) AcrossCut(req Request) {
    s.remote.Notify("x")
    s.ctrl.Ready = req.Enabled
}
`

func TestSpecGen_Formal_RequestAlternativesAndCutPreservation(t *testing.T) {
	opts := generatedFormalModel(t, requestFormalActor)
	model := string(readGoGenFile(t, opts.TLAPath))
	direct := tlaOperator(t, model, "Direct")
	assertTLACompactContains(t, direct, `\E req_Direct_Enabled_v \in BOOLEAN`, `Ready' = req_Direct_Enabled_v`)
	branch := tlaOperator(t, model, "Branch")
	assertTLACompactContains(t, branch, `\E req_Branch_Enabled_v \in BOOLEAN`,
		`BranchTrue' = TRUE`, `BranchFalse' = TRUE`, `Ready' = TRUE`, `Ready' = FALSE`)
	s0, s1 := tlaOperator(t, model, "AcrossCut_S0"), tlaOperator(t, model, "AcrossCut_S1")
	assertTLACompactContains(t, s0, `req_AcrossCut_Enabled_v \in BOOLEAN`,
		`req_AcrossCut_Enabled' = req_AcrossCut_Enabled_v`, `inflight' = "AcrossCut_S0"`)
	assertTLACompactContains(t, s1, `inflight = "AcrossCut_S0"`, `Ready' = req_AcrossCut_Enabled`, `inflight' = "NONE"`)
	if strings.Contains(compactTLA(model), `Ready'="s1"`) {
		t.Fatalf("boolean control was assigned a string representative:\n%s", model)
	}
	result := requireFormalTLC(t, opts)
	if result.DistinctStates != 32 {
		t.Fatalf("true/false request alternatives and cut preservation must all be reachable, got %d distinct states; want 32", result.DistinctStates)
	}
}

func TestSpecGen_Formal_BranchLocalScope(t *testing.T) {
	opts := generatedFormalModel(t, branchScopeActor)
	model := string(readGoGenFile(t, opts.TLAPath))
	assertCFGEntries(t, string(readGoGenFile(t, opts.CFGPath)), "INVARIANT TypeOK", "INVARIANT ReadyRemainsFalse")
	for _, name := range []string{"ShadowIf", "ShadowSwitch"} {
		body := tlaOperator(t, model, name)
		if !strings.Contains(compactTLA(body), `Other'=TRUE`) {
			t.Errorf("%s must retain the branch state update:\n%s", name, body)
		}
		if strings.Contains(compactTLA(body), `Ready'=`) {
			t.Errorf("%s leaked a shadowed branch local into Ready:\n%s", name, body)
		}
	}
	result := requireFormalTLC(t, opts)
	if result.DistinctStates != 2 {
		t.Fatalf("shadowed branch locals must leave Ready false while Other becomes true, got %d states; want 2", result.DistinctStates)
	}
}

func TestSpecGen_Formal_NonEffectCutCommit(t *testing.T) {
	opts := generatedFormalModel(t, nonEffectCutActor)
	model := string(readGoGenFile(t, opts.TLAPath))
	send0, send1 := tlaOperator(t, model, "Send_S0"), tlaOperator(t, model, "Send_S1")
	assertTLACompactContains(t, send0, `Sent' = TRUE`, `reminders' = reminders \cup {"retry"}`, `cont' = cont \cup {"Send_S1"}`)
	assertTLACompactContains(t, send1, `"Send_S1" \in cont`, `~(Ready)`, `Done' = TRUE`)
	if strings.Contains(compactTLA(send0), `Done'=`) {
		t.Errorf("Send_S0 must stop at the schedule cut:\n%s", send0)
	}
	wake0, wake1 := tlaOperator(t, model, "Wake_S0"), tlaOperator(t, model, "Wake_S1")
	assertTLACompactContains(t, wake0, `Sent' = TRUE`, `sf_wake' = sf_wake \cup {"Resume"}`, `cont' = cont \cup {"Wake_S1"}`)
	assertTLACompactContains(t, wake1, `"Wake_S1" \in cont`, `~(Ready)`)
	if strings.Contains(compactTLA(wake1), `sf_wake'=`) {
		t.Errorf("Wake_S1 must preserve the queued wake after its guard fails:\n%s", wake1)
	}
	result := requireFormalTLC(t, opts)
	if result.DistinctStates < 10 {
		t.Fatalf("committed pre-cut state and queued environment updates must remain reachable, got %d states", result.DistinctStates)
	}
}

const initDefaultsFormalActor = `package sample

import spec "github.com/lonegunmanb/nerv/internal/actorspec"

type Domain interface { IsActorDomain() }
type Control struct {
    //tla:seq
    //tla:bound 2
    //tla:default []string{"s1"}
    Queue []string
    //tla:bound 2
    //tla:default pending
    Status string
    //tla:bound 2
    Tick int
}

//nerv:actor Sample
type Sample struct { spec.Ctx; business Domain; ctrl Control }

//nerv:rpc
func (s *Sample) CheckDefaults() {
    s.Require(spec.SeqLen(s.ctrl.Queue) == 1)
    s.Require(spec.SeqHead(s.ctrl.Queue) == "s1")
    s.Require(s.ctrl.Status == "pending")
    s.ctrl.Tick = 2
}

//nerv:rpc
func (s *Sample) Touch() { s.ctrl.Tick = 1 }
`

func TestSpecGen_Formal_InitDefaults(t *testing.T) {
	opts := generatedFormalModel(t, initDefaultsFormalActor)
	model := string(readGoGenFile(t, opts.TLAPath))
	assertTLACompactContains(t, tlaOperator(t, model, "Init"),
		`Queue = <<"s1">>`, `Status = "pending"`)
	assertTLACompactContains(t, tlaOperator(t, model, "TypeOK"),
		`Queue \in Seq({"", "s1", "s2"})`, `Len(Queue) <= 2`,
		`Status \in {"", "pending", "s1", "s2"}`)
	result := requireFormalTLC(t, opts)
	if result.DistinctStates != 3 {
		t.Fatalf("Init defaults must be observable by CheckDefaults, got %d states; want 3", result.DistinctStates)
	}
	invalid := strings.Replace(initDefaultsFormalActor, `//tla:default []string{"s1"}`, `//tla:default []string{"pending"}`, 1)
	ir := loadTLAFixture(t, newSpecFixture(t, invalid))
	if tla, cfg, err := specgen.GenerateTLA(ir); err == nil || len(tla) != 0 || len(cfg) != 0 {
		t.Fatalf("out-of-domain collection default must fail before emitting a model; err=%v", err)
	} else if !strings.Contains(err.Error(), "outside string domain") {
		t.Fatalf("unexpected out-of-domain default diagnostic: %v", err)
	}
}

func TestSpecGen_Formal_ImportedAndStandardModuleNameCollisions(t *testing.T) {
	fieldCollision := strings.Replace(minimalActor, "Ready bool", "//tla:bound 2\n    Len int\n    Ready bool", 1) + basicAction
	ir := loadTLAFixture(t, newSpecFixture(t, fieldCollision))
	if tla, cfg, err := specgen.GenerateTLA(ir); err == nil || len(tla) != 0 || len(cfg) != 0 {
		t.Fatalf("bounded Len field must fail generation before emitting a model; err=%v", err)
	} else if !strings.Contains(err.Error(), "Len") || !strings.Contains(err.Error(), "reserved or imported") {
		t.Fatalf("unexpected Len collision diagnostic: %v", err)
	}
	moduleCollision := strings.NewReplacer(
		"//nerv:actor Sample", "//nerv:actor Sequences",
		"type Sample struct", "type Sequences struct",
		"func (s *Sample)", "func (s *Sequences)",
	).Replace(minimalActor + basicAction)
	moduleIR, err := specgen.LoadAndValidate(newSpecFixture(t, moduleCollision))
	if err != nil {
		t.Fatalf("validate Sequences actor fixture: %v", err)
	}
	if tla, cfg, err := specgen.GenerateTLA(moduleIR); err == nil || len(tla) != 0 || len(cfg) != 0 {
		t.Fatalf("actor named Sequences must fail generation before emitting a model; err=%v", err)
	} else if !strings.Contains(err.Error(), "Sequences") || !strings.Contains(err.Error(), "standard TLA+ module") {
		t.Fatalf("unexpected Sequences collision diagnostic: %v", err)
	}
}

func TestSpecGen_Formal_NonEffectContinuationOwnership(t *testing.T) {
	opts := generatedFormalModel(t, nonEffectContinuationOwnershipActor)
	model := string(readGoGenFile(t, opts.TLAPath))
	assertCFGEntries(t, string(readGoGenFile(t, opts.CFGPath)),
		"INVARIANT TypeOK", "INVARIANT AtMostOneUpdatePending")
	update0, update1 := tlaOperator(t, model, "Update_S0"), tlaOperator(t, model, "Update_S1")
	assertTLACompactContains(t, update0,
		`~("Update_S1" \in cont)`, `Started' = (Started + 1)`, `cont' = cont \cup {"Update_S1"}`)
	assertTLACompactContains(t, update1,
		`"Update_S1" \in cont`, `Ready' = req_Update_Enabled`, `Completed' = (Completed + 1)`,
		`cont' = cont \ {"Update_S1"}`)
	chain0 := tlaOperator(t, model, "Chain_S0")
	assertTLACompactContains(t, chain0, `~("Chain_S1" \in cont)`, `inflight /= "Chain_S1"`)
	for _, name := range []string{"Touch", "RunWake"} {
		body := tlaOperator(t, model, name)
		if strings.Contains(compactTLA(body), "Update_S1") {
			t.Errorf("%s must remain enabled while Update_S1 is pending:\n%s", name, body)
		}
	}
	result := requireFormalTLC(t, opts)
	if result.DistinctStates < 5 {
		t.Fatalf("ownership-guarded continuations and unrelated actions must be reachable, got %d states", result.DistinctStates)
	}
}

func TestSpecGen_Formal_EffectResultAcrossReminderCut(t *testing.T) {
	opts := generatedFormalModel(t, effectPayloadReminderCutActor)
	model := string(readGoGenFile(t, opts.TLAPath))
	assertTLACompactContains(t, tlaOperator(t, model, "Fetch_S0"),
		`inflight = "NONE"`, `~("Fetch_S2" \in cont)`, `inflight' = "Fetch_S0"`)
	fetch1 := tlaOperator(t, model, "Fetch_S1")
	assertTLACompactContains(t, fetch1,
		`\E res_Fetch_S1_err \in {"NONE", "ERR"}`,
		`\E res_Fetch_S1_val_reply \in {"", "s1", "s2"}`,
		`res_Fetch_S1_reply' = res_Fetch_S1_val_reply`,
		`reminders' = reminders \cup {"retry"}`,
		`cont' = cont \cup {"Fetch_S2"}`,
		`inflight' = "NONE"`,
	)
	assertTLAEffectErrorBranchesClean(t, fetch1)
	assertTLACompactContains(t, tlaOperator(t, model, "Fetch_S2"),
		`"Fetch_S2" \in cont`, `Saved' = res_Fetch_S1_reply`, `cont' = cont \ {"Fetch_S2"}`)
	result := requireFormalTLC(t, opts)
	if result.DistinctStates < 5 {
		t.Fatalf("payload across reminder cut must reach TLC, got %d states", result.DistinctStates)
	}
}
