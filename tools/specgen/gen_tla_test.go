package specgen_test

import (
	"bytes"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"strings"
	"testing"

	"github.com/lonegunmanb/nerv/tools/specgen"
	"github.com/lonegunmanb/nerv/tools/tla2tools"
)

const pendingTLARenderer = "specgen: TLA generation pending implementation in next worker"

const oneShotEmitActor = `package sample

import spec "github.com/lonegunmanb/nerv/internal/actorspec"

type Domain interface { IsActorDomain() }
type Control struct { Sent bool }

//nerv:actor Sample
//nerv:ack_reminder ack_retry
type Sample struct {
    spec.Ctx
    business Domain
    ctrl Control
}

//nerv:rpc
func (s *Sample) Publish() {
    s.Require(!s.ctrl.Sent)
    s.ctrl.Sent = true
    s.Emit("actor_to_self", "sample", "id", "Publish", "id", "id")
}
`

func TestGenerateTLA_DeterministicAndMappings(t *testing.T) {
	// Use enum collection elements and map keys so their domains are explicit.
	source := strings.NewReplacer(
		"Count uint16", "Count uint16\n    //tla:bound 2\n    Tenant string",
		"Seen []string", "Seen []Outcome",
		"Queue []string", "Queue []Outcome",
		"Labels map[string]Outcome", "Labels map[Outcome]Outcome",
		"&s.ctrl.Seen, id", "&s.ctrl.Seen, Accepted",
		"&s.ctrl.Labels, id", "&s.ctrl.Labels, Accepted",
		"s.remote.Send(id)\n    s.Require(s.ctrl.Ready)", `s.remote.Send(id)
    s.Require(s.ctrl.Ready && id != "")`,
		"spec.SeqAppend(s.ctrl.Queue, id)", "spec.SeqAppend(s.ctrl.Queue, Accepted)",
	).Replace(positiveActor) + `
//tla:liveness
func (s *Sample) ReadyLeadsToDrain() bool { return spec.Implies(s.ctrl.Ready, spec.OutboxEmpty()) }
`
	path := newSpecFixture(t, source)
	writeFixture(t, filepath.Join(filepath.Dir(path), "api", "wire.go"), fixtureWire)
	model, cfg := renderTLARepeatably(t, loadTLAFixture(t, path))
	assertTLADomains(t, model)
	assertTLAStageMapping(t, model)
	assertTLAProperties(t, model, cfg)
}

func assertTLADomains(t *testing.T, model string) {
	t.Helper()
	const enum = `(?:"accepted","deferred"|"deferred","accepted")`
	typeOK := tlaOperator(t, model, "TypeOK")
	assertTLAPatterns(t, typeOK,
		`Ready\\inBOOLEAN\b`, `Count\\in0\.\.5\b`, `Tenant\\in\{"","s1","s2"\}`,
		`Phase\\in\{`+enum+`\}`, `Seen\\inSUBSET\{`+enum+`\}`, `Cardinality\(Seen\)<=2\b`,
		`Queue\\inSeq\(\{`+enum+`\}\)`, `Len\(Queue\)<=3\b`,
		`Labels\\in\[\{`+enum+`\}->\{"(?:NONE|accepted|deferred)","(?:NONE|accepted|deferred)","(?:NONE|accepted|deferred)"\}\]`,
		`Labels\\in\[[^\]]*->\{[^}]*"NONE"`, `Labels\\in\[[^\]]*->\{[^}]*"accepted"`, `Labels\\in\[[^\]]*->\{[^}]*"deferred"`,
		`outbox\\inSeq\(`, `Len\(outbox\)<=2\b`, `inflight\\in\{[^}]*"NONE"[^}]*\}`, `inflight\\in\{[^}]*"Run_S0"[^}]*\}`)
	init := tlaOperator(t, model, "Init")
	assertTLAPatterns(t, init,
		`Ready=TRUE\b`, `Count=0\b`, `Tenant=""`, `Seen=\{\}`, `Queue=<<>>`,
		`Labels=\[\w+\\in\{`+enum+`\}\|->"NONE"\]`,
		`outbox=<<>>`, `reminders=\{\}`, `sf_wake=\{\}`, `inflight="NONE"`, `pin_Run_id=""`)
	if strings.Contains(compactTLA(init), "Seq(") {
		t.Errorf("Init must not enumerate infinite Seq: %s", init)
	}
}

func assertTLAStageMapping(t *testing.T, model string) {
	t.Helper()
	const updateLabel = `Labels'=\[LabelsEXCEPT!\["accepted"\]=`
	assertTLAPatterns(t, tlaOperator(t, model, "Run_S0"),
		`"accepted"\\in\{[^}]*"accepted"[^}]*\}`, updateLabel+`"accepted"\]`, updateLabel+`"NONE"\]`,
		outboxCapacityGuard, outboxAppend, addAckReminder, `inflight'="Run_S0"`, `pin_Run_id'=\w+`)
	assertTLAPatterns(t, tlaOperator(t, model, "Run_S1"),
		`inflight="Run_S0"`, `inflight'="NONE"`, `pin_Run_id(?:#|/=)""`, `pin_Run_id'=""`,
		`sf_wake'=sf_wake\\cup\{"Resume"\}`)
	assertTLAPatterns(t, tlaOperator(t, model, "RunWake"), consumeResumeWake)
}

const (
	outboxCapacityGuard = `Len\(outbox\)<2\b`
	outboxAppend        = `outbox'=Append\(outbox,`
	addAckReminder      = `reminders'=reminders\\cup\{"ack_retry"\}`
	drainsFormula       = `\[\]<>\(Len\(outbox\)=0\)`
	consumeResumeWake   = `sf_wake'=sf_wake\\\{"Resume"\}`
	clearAckOnLast      = `reminders'=IFLen\(Tail\(outbox\)\)=0THENreminders\\\{"ack_retry"\}ELSEreminders(?:$|/\\|\\/|====|\\\*)`
	consumeRetry        = `reminders'=reminders\\\{"retry"\}`
)

func assertTLAProperties(t *testing.T, model, cfg string) {
	t.Helper()
	assertTLAPatterns(t, tlaOperator(t, model, "WithinLimit"), `Cardinality\(Seen\)<=2\b`)
	assertTLAPatterns(t, tlaOperator(t, model, "OutboxAckReminderInvariant"), `Len\(outbox\)>0=>"ack_retry"\\inreminders\b`)
	assertTLAPatterns(t, tlaOperator(t, model, "Drains"), drainsFormula)
	assertTLAPatterns(t, tlaOperator(t, model, "ReadyLeadsToDrain"), `Ready\)?~>\(?Len\(outbox\)=0\b`)
	assertTLAPatterns(t, tlaOperator(t, model, "Spec"), `WF_vars\(DeliverOutboxHead\)`, `WF_vars\(RunWake\)`,
		`WF_vars\(FireReminder\)`, `WF_vars\(Run_S1\)`)
	assertCFGEntries(t, cfg, "SPECIFICATION Spec", "INVARIANT TypeOK", "INVARIANT OutboxAckReminderInvariant",
		"INVARIANT WithinLimit", "PROPERTY Drains", "PROPERTY ReadyLeadsToDrain")
}

func TestSpecgenTLA_CLI(t *testing.T) {
	path := newSpecFixture(t, minimalActor+basicAction)
	loadTLAFixture(t, path)
	root := tlaModuleRoot(t)
	bin := buildTLATool(t, root, "specgen", "./tools/specgen/cmd/specgen")
	dir := filepath.Join(t.TempDir(), "generated models")
	assertTLAPathAbsent(t, dir)
	args := []string{"--spec", path, "--tla-out", dir}
	out, err := invokeSpecgenCLI(t.Context(), bin, args...)
	if isTLAProcessFailure(err) && strings.TrimSpace(string(out)) == pendingTLARenderer {
		assertTLAPathAbsent(t, dir)
		t.Skip("pending implementation in next worker")
	}
	if err != nil {
		t.Fatalf("generate TLA-only output: %v\n%s", err, out)
	}
	tlaPath, cfgPath := filepath.Join(dir, "Sample.tla"), filepath.Join(dir, "Sample.cfg")
	model, cfg := readGoGenFile(t, tlaPath), readGoGenFile(t, cfgPath)
	if len(bytes.TrimSpace(model)) == 0 || len(bytes.TrimSpace(cfg)) == 0 {
		t.Fatal("generation wrote an empty Sample.tla or Sample.cfg")
	}
	check := func() ([]byte, error) { return invokeSpecgenCLI(t.Context(), bin, append(args, "--check")...) }
	if out, err := check(); err != nil {
		t.Fatalf("clean --check: %v\n%s", err, out)
	}
	edited := string(cfg) + "\nINVARIANT ManualEdit\n"
	writeFixture(t, cfgPath, edited)
	out, err = check()
	assertTLADrift(t, out, err, cfgPath)
	if string(readGoGenFile(t, cfgPath)) != edited || !bytes.Equal(readGoGenFile(t, tlaPath), model) {
		t.Fatal("CFG drift check changed an output file")
	}

	writeFixture(t, cfgPath, string(cfg))
	if err := os.Remove(tlaPath); err != nil {
		t.Fatal(err)
	}
	out, err = check()
	assertTLADrift(t, out, err, tlaPath)
	assertTLAPathAbsent(t, tlaPath)
	if !bytes.Equal(readGoGenFile(t, cfgPath), cfg) {
		t.Fatal("missing TLA check changed the sibling CFG")
	}
}

func TestVerifyTLA_NoActors(t *testing.T) {
	const script = "./scripts/verify-tla.go"
	root := tlaModuleRoot(t)
	vet := exec.CommandContext(t.Context(), "go", "vet", script)
	vet.Dir, vet.Env = root, goCodegenEnv()
	if out, err := vet.CombinedOutput(); err != nil {
		t.Fatalf("vet %s: %v\n%s", script, err, out)
	}
	bin := buildTLATool(t, root, "verify-tla", script)
	repo := t.TempDir()
	writeFixture(t, filepath.Join(repo, "go.mod"), "module github.com/lonegunmanb/nerv\n\ngo 1.27\n")
	writeFixture(t, filepath.Join(repo, "contracts", "actors", "README.txt"), "No actor specs here.\n")
	jar := filepath.Join(repo, "tools", "tla", "tla2tools.jar")
	assertTLAPathAbsent(t, jar)
	cmd := exec.CommandContext(t.Context(), bin)
	cmd.Dir = repo
	// Point any accidental TLC setup at a missing preinstalled JAR so it fails offline.
	cmd.Env = append(cmd.Environ(), tla2tools.PathEnvVar+"="+jar, "NERV_FORCE_TLA=", "PATH="+repo)
	const message = "verify-tla: no actor specs under contracts/actors; skipping"
	if out, err := cmd.CombinedOutput(); err != nil || strings.TrimSpace(string(out)) != message {
		t.Fatalf("empty-checkout verifier: %v; output = %q, want %q", err, out, message)
	}
	assertTLAPathAbsent(t, jar)
}

func TestGenTLA_Adversarial(t *testing.T) {
	// Probe 1: FireReminder consumes retry without clearing the pending ACK.
	// Probe 2: At cap 2, delivery stays enabled; only Emit is blocked.
	// Probe 3: Compare raw bytes and assert independent clauses for both transitions.
	// Probe 4: TestSpecgenTLA_CLI verifies drift failures leave both paths unchanged.
	// Probe 5: TestSpecgenTLA_CLI exercises the built binary, real argv, and disk.
	source := oneShotEmitActor + `
//nerv:rpc
func (s *Sample) ArmRetry() {
    s.Require(s.ctrl.Sent)
    s.ScheduleReminder("retry", 17)
}

//nerv:rpc
//nerv:trigger=wake
//nerv:reminder=retry
func (s *Sample) Retry() { s.ctrl.Sent = false }
`
	model, _ := renderTLARepeatably(t, loadTLAFixture(t, newSpecFixture(t, source)))
	publish := tlaOperator(t, model, "Publish_S0")
	assertTLAPatterns(t, publish, outboxCapacityGuard, outboxAppend, addAckReminder)
	modelWithoutPublish := strings.Replace(model, publish, "", 1)
	if regexp.MustCompile(`Len\(outbox\)<`).MatchString(compactTLA(modelWithoutPublish)) {
		t.Error("non-emitting actions must not be blocked by a full outbox")
	}
	assertTLAPatterns(t, tlaOperator(t, model, "DeliverOutboxHead"),
		`Len\(outbox\)>0\b`, `outbox'=Tail\(outbox\)`,
		clearAckOnLast)
	fire := tlaOperator(t, model, "FireReminder")
	assertTLAPatterns(t, fire, `"retry"\\inreminders\b`, consumeRetry)
	if strings.Contains(fire, `"ack_retry"`) {
		t.Errorf("FireReminder must not consume the ACK: %s", fire)
	}
}

func TestGenTLA_SetDifferenceOracles(t *testing.T) {
	cases := []struct {
		name, pattern, clause string
		want                  bool
	}{
		{"remove Resume wake", consumeResumeWake, `sf_wake' = sf_wake \ {"Resume"}`, true},
		{"remove wrong wake", consumeResumeWake, `sf_wake' = sf_wake \ {"Run"}`, false},
		{"remove ACK on final delivery", clearAckOnLast, `reminders' = IF Len(Tail(outbox)) = 0
    THEN reminders \ {"ack_retry"} ELSE reminders
    /\ UNCHANGED sf_wake`, true},
		{"remove ACK on nonfinal delivery", clearAckOnLast, `reminders' = IF Len(Tail(outbox)) = 0
    THEN reminders ELSE reminders \ {"ack_retry"}`, false},
		{"remove ACK on every delivery", clearAckOnLast, `reminders' = IF Len(Tail(outbox)) = 0
    THEN reminders \ {"ack_retry"} ELSE reminders \ {"ack_retry"}`, false},
		{"remove retry reminder", consumeRetry, `reminders' = reminders \ {"retry"}`, true},
		{"remove ACK instead of retry", consumeRetry, `reminders' = reminders \ {"ack_retry"}`, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := matchesTLAPattern(tc.clause, tc.pattern); got != tc.want {
				t.Errorf("match %q against %s = %t, want %t", tc.clause, tc.pattern, got, tc.want)
			}
		})
	}
}

func loadTLAFixture(t *testing.T, path string) *specgen.ActorSpecIR {
	t.Helper()
	ir, err := specgen.LoadAndValidate(path)
	if err != nil || ir == nil {
		t.Fatalf("validate actor fixture %q: IR = %v, error = %v", path, ir, err)
	}
	if ir.ActorName != "Sample" || len(ir.Actions) == 0 {
		t.Fatalf("expected Sample with at least one action, got %+v", ir)
	}
	return ir
}

func requireTLARender(t *testing.T, model, cfg []byte, err error) {
	t.Helper()
	if err != nil && err.Error() == pendingTLARenderer && len(model) == 0 && len(cfg) == 0 {
		t.Skip("pending implementation in next worker")
	}
	if err != nil || len(model) == 0 || len(cfg) == 0 {
		t.Fatalf("GenerateTLA: TLA/CFG lengths = %d/%d, error = %v", len(model), len(cfg), err)
	}
}

func renderTLARepeatably(t *testing.T, ir *specgen.ActorSpecIR) (string, string) {
	t.Helper()
	tla1, cfg1, err1 := specgen.GenerateTLA(ir)
	// Snapshot the first result in case a second render reuses a backing buffer.
	tla1, cfg1 = bytes.Clone(tla1), bytes.Clone(cfg1)
	tla2, cfg2, err2 := specgen.GenerateTLA(ir)
	if (err1 == nil) != (err2 == nil) || (err1 != nil && err1.Error() != err2.Error()) {
		t.Fatalf("repeat GenerateTLA: %v (first error: %v)", err2, err1)
	}
	if !bytes.Equal(tla1, tla2) || !bytes.Equal(cfg1, cfg2) {
		t.Fatal("repeat GenerateTLA produced different TLA or CFG bytes")
	}
	requireTLARender(t, tla1, cfg1, err1)
	for _, data := range [][]byte{tla1, cfg1} {
		if bytes.ContainsRune(data, '\r') || !bytes.HasSuffix(data, []byte("\n")) {
			t.Errorf("expected canonical LF output including final newline: %q", data)
		}
	}
	return string(tla1), string(cfg1)
}

var tlaDefinition = regexp.MustCompile(`(?m)^[A-Za-z][A-Za-z0-9_]*(?:[ \t]*\([^\n]*\))?[ \t]*==`)

func tlaOperator(t *testing.T, model, name string) string {
	t.Helper()
	definitions := tlaDefinition.FindAllStringIndex(model, -1)
	for i, loc := range definitions {
		header := strings.TrimRight(model[loc[0]:loc[1]-2], " \t")
		id, _, _ := strings.Cut(header, "(")
		if strings.TrimSpace(id) == name || strings.TrimSpace(id)+"_S0" == name {
			end := len(model)
			if i+1 < len(definitions) {
				end = definitions[i+1][0]
			}
			return model[loc[1]:end]
		}
	}
	t.Fatalf("missing TLA+ operator %s:\n%s", name, model)
	return ""
}

func compactTLA(text string) string { return strings.Join(strings.Fields(text), "") }

func matchesTLAPattern(text, pattern string) bool {
	return regexp.MustCompile(pattern).MatchString(compactTLA(text))
}

func assertTLAPatterns(t *testing.T, text string, patterns ...string) {
	t.Helper()
	for _, pattern := range patterns {
		if !matchesTLAPattern(text, pattern) {
			t.Errorf("missing TLA+ clause matching %s in:\n%s", pattern, text)
		}
	}
}

func assertCFGEntries(t *testing.T, cfg string, entries ...string) {
	t.Helper()
	counts := make(map[string]int)
	for line := range strings.SplitSeq(cfg, "\n") {
		counts[strings.Join(strings.Fields(line), " ")]++
	}
	for _, entry := range entries {
		if counts[entry] != 1 {
			t.Errorf("want one %q entry, got %d in:\n%s", entry, counts[entry], cfg)
		}
	}
}

func tlaModuleRoot(t *testing.T) string {
	t.Helper()
	root, err := filepath.Abs("../..")
	if err != nil {
		t.Fatal(err)
	}
	return root
}

func buildTLATool(t *testing.T, root, name, target string) string {
	t.Helper()
	bin := filepath.Join(t.TempDir(), name)
	if runtime.GOOS == "windows" {
		bin += ".exe"
	}
	cmd := exec.CommandContext(t.Context(), "go", "build", "-o", bin, target)
	cmd.Dir, cmd.Env = root, goCodegenEnv()
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("build %s: %v\n%s", target, err, out)
	}
	return bin
}

func isTLAProcessFailure(err error) bool {
	var exitErr *exec.ExitError
	return errors.As(err, &exitErr) && exitErr.ExitCode() > 0
}

func assertTLADrift(t *testing.T, out []byte, err error, path string) {
	t.Helper()
	if !isTLAProcessFailure(err) || !bytes.Contains(out, []byte(filepath.Base(path))) {
		t.Fatalf("--check must fail and name %s: err = %v; output = %q", path, err, out)
	}
}

func assertTLAPathAbsent(t *testing.T, path string) {
	t.Helper()
	if _, err := os.Lstat(path); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("want %q absent; stat error = %v", path, err)
	}
}
