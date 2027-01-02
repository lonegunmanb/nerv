package specgen_test

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/lonegunmanb/nerv/internal/tlcrunner"
	"github.com/lonegunmanb/nerv/tools/specgen"
	"github.com/lonegunmanb/nerv/tools/tla2tools"
)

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

func TestVerifyTLA_Phase1OfflineLoadFailsWithoutNetworkOrTLC(t *testing.T) {
	root := tlaModuleRoot(t)
	bin := buildTLATool(t, root, "verify-tla", "./scripts/verify-tla.go")
	repo := tempVerifyRepo(t, `package sample

import (
    spec "github.com/lonegunmanb/nerv/internal/actorspec"
    _ "example.com/uncached"
)

type Domain interface { IsActorDomain() }
type Control struct { Ready bool }

//nerv:actor Sample
type Sample struct { spec.Ctx; business Domain; ctrl Control }

//nerv:rpc
func (s *Sample) Run() { s.ctrl.Ready = true }
`)
	goMod := fmt.Sprintf(`module github.com/lonegunmanb/nerv/offlinecheck

go 1.27.3

require (
    github.com/lonegunmanb/nerv v0.0.0
    example.com/uncached v1.0.0
)

replace github.com/lonegunmanb/nerv => %q
`, filepath.ToSlash(root))
	writeFixture(t, filepath.Join(repo, "go.mod"), goMod)

	proxyURL, proxyRequests := newCountingHTTPProxy(t, "offline test proxy must not be called")
	tlcURL, tlcRequests := newCountingHTTPProxy(t, "TLC must not be attempted")

	jar := filepath.Join(repo, "tools", "tla", "tla2tools.jar")
	cmd := exec.CommandContext(t.Context(), bin)
	cmd.Dir = repo
	cmd.Env = append(cmd.Environ(),
		"GOPROXY="+proxyURL,
		"GOSUMDB=off",
		"GOMODCACHE="+filepath.Join(t.TempDir(), "modcache"),
		"NERV_TLA2TOOLS_URL="+tlcURL,
		tla2tools.PathEnvVar+"="+jar,
		"NERV_FORCE_TLA=",
		"CGO_ENABLED=0",
		"PATH="+filepath.Dir(mustLookPath(t, "go")),
	)
	out, err := cmd.CombinedOutput()
	if !isTLAProcessFailure(err) {
		t.Fatalf("uncached dependency must fail verification offline: err=%v, output=%s", err, out)
	}
	if got := proxyRequests.Load(); got != 0 {
		t.Fatalf("Phase 1 contacted the module proxy %d time(s): %s", got, out)
	}
	if got := tlcRequests.Load(); got != 0 {
		t.Fatalf("offline Phase 1 failure reached TLC %d time(s): %s", got, out)
	}
	if !bytes.Contains(out, []byte("phase 1 offline dependency load failed")) {
		t.Fatalf("missing Phase 1 dependency diagnostic:\n%s", out)
	}
	if bytes.Contains(out, []byte("tla2tools")) || bytes.Contains(out, []byte("java")) {
		t.Fatalf("Phase 1 failure must not attempt TLC/JVM:\n%s", out)
	}
	assertTLAPathAbsent(t, jar)
}

func TestVerifyTLA_CacheHitUsesLocalInputsAndSkipsTLC(t *testing.T) {
	root := tlaModuleRoot(t)
	bin := buildTLATool(t, root, "verify-tla", "./scripts/verify-tla.go")
	source := minimalActor + basicAction
	model, cfg := renderTLARepeatably(t, loadTLAFixture(t, newSpecFixture(t, source)))
	repo := tempVerifyRepo(t, source)
	goMod := fmt.Sprintf(`module github.com/lonegunmanb/nerv/cachehit

go 1.27.3

require github.com/lonegunmanb/nerv v0.0.0

replace github.com/lonegunmanb/nerv => %q
`, filepath.ToSlash(root))
	writeFixture(t, filepath.Join(repo, "go.mod"), goMod)
	generatedDir := filepath.Join(repo, "verification", "tla", "generated")
	writeFixture(t, filepath.Join(generatedDir, "Sample.tla"), model)
	writeFixture(t, filepath.Join(generatedDir, "Sample.cfg"), cfg)
	lock := tlcrunner.ProofLock{
		Version: 1,
		Models: map[string]tlcrunner.ProofLockEntry{
			"Sample": {
				Fingerprint:    tlcrunner.ComputeFingerprint([]byte(model), []byte(cfg), tla2tools.PinnedSHA256, false),
				DistinctStates: 2,
				VerifiedAt:     "2026-12-29T00:00:00Z",
			},
		},
	}
	lockBytes, err := json.MarshalIndent(lock, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	writeFixture(t, filepath.Join(generatedDir, "proofs.lock.json"), string(lockBytes)+"\n")

	proxyURL, proxyRequests := newCountingHTTPProxy(t, "offline cache hit must not call the module proxy")
	tlcURL, tlcRequests := newCountingHTTPProxy(t, "cache hit must not run TLC")

	jar := filepath.Join(repo, "tools", "tla", "tla2tools.jar")
	cmd := exec.CommandContext(t.Context(), bin)
	cmd.Dir = repo
	cmd.Env = append(cmd.Environ(),
		"GOPROXY="+proxyURL,
		"GOSUMDB=off",
		"GOMODCACHE="+filepath.Join(t.TempDir(), "modcache"),
		"NERV_TLA2TOOLS_URL="+tlcURL,
		tla2tools.PathEnvVar+"="+jar,
		"NERV_FORCE_TLA=",
		"CGO_ENABLED=0",
		"PATH="+filepath.Dir(mustLookPath(t, "go")),
	)
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("cached local model must verify offline: %v\n%s", err, out)
	}
	if strings.TrimSpace(string(out)) != "Sample: CACHED (0s)" {
		t.Fatalf("unexpected cache-hit output: %q", out)
	}
	if got := proxyRequests.Load(); got != 0 {
		t.Fatalf("cache-hit Phase 1 contacted the module proxy %d time(s)", got)
	}
	if got := tlcRequests.Load(); got != 0 {
		t.Fatalf("cache hit reached TLC %d time(s)", got)
	}
	assertTLAPathAbsent(t, jar)
}

func TestVerifyTLA_LiteralBracketDirectoryIsNotAGlob(t *testing.T) {
	root := tlaModuleRoot(t)
	bin := buildTLATool(t, root, "verify-tla", "./scripts/verify-tla.go")
	repo := filepath.Join(t.TempDir(), "nerv[stage]")
	writeFixture(t, filepath.Join(repo, "contracts", "actors", "sample_spec.go"), minimalActor+basicAction)
	goMod := fmt.Sprintf(`module github.com/lonegunmanb/nerv/bracketcheck

go 1.27.3

require github.com/lonegunmanb/nerv v0.0.0

replace github.com/lonegunmanb/nerv => %q
`, filepath.ToSlash(root))
	writeFixture(t, filepath.Join(repo, "go.mod"), goMod)
	generated := filepath.Join(repo, "verification", "tla", "generated", "Sample.tla")

	cmd := exec.CommandContext(t.Context(), bin)
	cmd.Dir = repo
	cmd.Env = append(cmd.Environ(),
		"GOPROXY=off",
		"GOSUMDB=off",
		"GOMODCACHE="+filepath.Join(t.TempDir(), "modcache"),
		"NERV_FORCE_TLA=",
		"CGO_ENABLED=0",
		"PATH="+filepath.Dir(mustLookPath(t, "go")),
	)
	out, err := cmd.CombinedOutput()
	if !isTLAProcessFailure(err) {
		t.Fatalf("bracketed checkout with a missing generated model must fail: %v\n%s", err, out)
	}
	if bytes.Contains(out, []byte("verify-tla: no actor specs under contracts/actors; skipping")) {
		t.Fatalf("literal [stage] directory was misreported as having no actors:\n%s", out)
	}
	if !bytes.Contains(out, []byte("Sample.tla")) {
		t.Fatalf("drift failure must identify the missing Sample.tla:\n%s", out)
	}
	assertTLAPathAbsent(t, generated)
}

func tempVerifyRepo(t *testing.T, actorSource string) string {
	t.Helper()
	repo := t.TempDir()
	writeFixture(t, filepath.Join(repo, "contracts", "actors", "sample_spec.go"), actorSource)
	return repo
}

func mustLookPath(t *testing.T, name string) string {
	t.Helper()
	path, err := exec.LookPath(name)
	if err != nil {
		t.Fatalf("look up %s: %v", name, err)
	}
	return path
}

func newCountingHTTPProxy(t *testing.T, message string) (string, *atomic.Int32) {
	t.Helper()
	var count atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		count.Add(1)
		http.Error(w, message, http.StatusForbidden)
	}))
	t.Cleanup(server.Close)
	return server.URL, &count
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
	typeOK := tlaOperator(t, model, "TypeOK")
	assertTLAPatterns(t, publish, outboxCapacityGuard, outboxAppend, addAckReminder)
	modelWithoutPublish := strings.Replace(model, publish, "", 1)
	modelWithoutPublish = strings.Replace(modelWithoutPublish, typeOK, "", 1)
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

func assertTLACompactContains(t *testing.T, text string, wants ...string) {
	t.Helper()
	got := compactTLA(text)
	for _, want := range wants {
		if !strings.Contains(got, compactTLA(want)) {
			t.Errorf("missing compact TLA+ clause %q in:\n%s", want, text)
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

var (
	tlaToolCacheMu  sync.Mutex
	tlaToolCache    = map[string]string{}
	tlaToolCacheDir string
)

func TestMain(m *testing.M) {
	code := m.Run()
	if tlaToolCacheDir != "" {
		_ = os.RemoveAll(tlaToolCacheDir)
	}
	os.Exit(code)
}

func buildTLATool(t *testing.T, root, name, target string) string {
	t.Helper()
	key := root + "\x00" + name + "\x00" + target
	tlaToolCacheMu.Lock()
	defer tlaToolCacheMu.Unlock()
	if bin, ok := tlaToolCache[key]; ok {
		return bin
	}
	if tlaToolCacheDir == "" {
		dir, err := os.MkdirTemp("", "nerv-tla-tools-*")
		if err != nil {
			t.Fatalf("create TLA tool cache dir: %v", err)
		}
		tlaToolCacheDir = dir
	}
	bin := filepath.Join(tlaToolCacheDir, fmt.Sprintf("%s-%d", name, len(tlaToolCache)))
	if runtime.GOOS == "windows" {
		bin += ".exe"
	}
	cmd := exec.CommandContext(t.Context(), "go", "build", "-o", bin, target)
	cmd.Dir, cmd.Env = root, goCodegenEnv()
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("build %s: %v\n%s", target, err, out)
	}
	tlaToolCache[key] = bin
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

const boundedBuiltinsActor = `package sample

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
    First string
    //tla:bound 2
    Count int
    Ready bool
}

//nerv:actor Sample
type Sample struct {
    spec.Ctx
    business Domain
    ctrl Control
}

//nerv:rpc
func (s *Sample) CheckHas() {
    s.Require(spec.SetHas(s.ctrl.Seen, "s1"))
    s.Require(spec.SetHas(s.ctrl.Queue, "s1"))
    s.Require(spec.SeqHas(s.ctrl.Queue, "s1"))
}

//nerv:rpc
func (s *Sample) CheckEmpty() {
    s.Require(!spec.SetHas(s.ctrl.Seen, "s1"))
    s.Require(spec.SetPeek(s.ctrl.Seen) == "")
    s.Require(spec.SetLen(s.ctrl.Seen) == 0)
    s.Require(!spec.SetHas(s.ctrl.Queue, "s1"))
    s.Require(!spec.SeqHas(s.ctrl.Queue, "s1"))
    s.Require(spec.SeqHead(s.ctrl.Queue) == "")
    s.Require(spec.SeqLen(spec.SeqTail(s.ctrl.Queue)) == 0)
    s.Require(spec.SetLen(s.ctrl.Queue) == 0)
    s.Require(spec.MapGet(s.ctrl.Labels, "s1") == 0)
}

//nerv:rpc
func (s *Sample) UpdateBuiltins() {
    s.ctrl.Picked = spec.SetPeek(s.ctrl.Seen)
    s.ctrl.First = spec.SeqHead(s.ctrl.Queue)
    s.ctrl.Queue = spec.SeqTail(s.ctrl.Queue)
    s.ctrl.Queue = spec.SeqPrepend("s1", s.ctrl.Queue)
    s.ctrl.Queue = spec.SeqRemove(s.ctrl.Queue, "s1")
    s.ctrl.Count = spec.MapGet(s.ctrl.Labels, "s1")
}
`

const boundedBuiltinsLinearActor = `package sample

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
    s.ctrl.Queue = spec.SeqAppend(s.ctrl.Queue, "s1")
    s.ctrl.Step = 2
}

//nerv:rpc
func (s *Sample) NonEmptyChecks() {
    s.Require(s.ctrl.Step == 2)
    s.Require(spec.SetHas(s.ctrl.Seen, "s1"))
    s.Require(spec.SetPeek(s.ctrl.Seen) == "s1")
    s.Require(spec.SetLen(s.ctrl.Seen) == 1)
    s.Require(spec.SetHas(s.ctrl.Queue, "s1"))
    s.Require(spec.SeqHas(s.ctrl.Queue, "s1"))
    s.Require(spec.SeqHead(s.ctrl.Queue) == "s1")
    s.Require(spec.SeqLen(s.ctrl.Queue) == 2)
    s.Require(spec.SeqLen(spec.SeqTail(s.ctrl.Queue)) == 1)
    s.Require(spec.MapGet(s.ctrl.Labels, "s1") == 2)
    s.Require(spec.MapGet(s.ctrl.Labels, "s2") == 0)
    s.ctrl.Picked = spec.SetPeek(s.ctrl.Seen)
    s.ctrl.Queue = spec.SeqRemove(s.ctrl.Queue, "s1")
    s.ctrl.Step = 3
}

//nerv:rpc
func (s *Sample) AfterRemove() {
    s.Require(s.ctrl.Step == 3)
    s.Require(spec.SeqLen(s.ctrl.Queue) == 1)
    s.Require(spec.SeqHead(s.ctrl.Queue) == "s1")
    s.Require(s.ctrl.Picked == "s1")
    s.ctrl.Queue = spec.SeqTail(s.ctrl.Queue)
    s.ctrl.Step = 4
}

//nerv:rpc
func (s *Sample) AfterTail() {
    s.Require(s.ctrl.Step == 4)
    s.Require(spec.SeqLen(s.ctrl.Queue) == 0)
    s.Require(spec.SeqHead(s.ctrl.Queue) == "")
    s.Require(!spec.SetHas(s.ctrl.Queue, "s1"))
    s.ctrl.Step = 5
}

//nerv:rpc
func (s *Sample) Done() {
    s.Require(s.ctrl.Step == 5)
    s.ctrl.Step = 5
}
`

const effectsRPCAndWakeActor = `package sample

import spec "github.com/lonegunmanb/nerv/internal/actorspec"

type Domain interface { IsActorDomain() }
type Effects interface { IsActorEffects(); Call(string) (string, error) }
type Control struct { Ready bool }

//nerv:actor Sample
type Sample struct { spec.Ctx; business Domain; remote Effects; ctrl Control }

//nerv:rpc
func (s *Sample) Start() { s.WakeSelf("Resume", "go") }

//nerv:rpc
func (s *Sample) Run() {
    reply, err := s.remote.Call("run")
    s.Require(err == nil && reply != "")
    s.ctrl.Ready = true
}

//nerv:rpc
//nerv:trigger=wake
func (s *Sample) Resume() {
    reply, err := s.remote.Call("resume")
    s.Require(err == nil && reply != "")
    s.ctrl.Ready = true
}
`

const wakeReminderEffectsActor = `package sample

import spec "github.com/lonegunmanb/nerv/internal/actorspec"

type Domain interface { IsActorDomain() }
type Effects interface { IsActorEffects(); Notify(string) }
type Control struct { Ready bool }

//nerv:actor Sample
type Sample struct { spec.Ctx; business Domain; remote Effects; ctrl Control }

//nerv:rpc
func (s *Sample) Start() { s.WakeSelf("Resume", "go") }

//nerv:rpc
//nerv:trigger=wake
func (s *Sample) Resume() {
    s.remote.Notify("resume")
    s.ctrl.Ready = true
}

//nerv:rpc
func (s *Sample) Arm() { s.ScheduleReminder("retry", 5) }

//nerv:rpc
//nerv:trigger=wake
//nerv:reminder=retry
func (s *Sample) Retry() {
    s.remote.Notify("retry")
    s.ctrl.Ready = true
}

//tla:liveness
func (s *Sample) EventuallyEmpty() bool { return spec.Implies(s.ctrl.Ready, spec.OutboxEmpty()) }
`

const pinZeroActor = `package sample

import spec "github.com/lonegunmanb/nerv/internal/actorspec"

type Domain interface { IsActorDomain() }
type Effects interface { IsActorEffects(); Notify(string) }
type Control struct {
    Ready bool
    //tla:bound 5
    Count int
    //tla:bound 3
    Step int
}

//nerv:actor Sample
type Sample struct { spec.Ctx; business Domain; remote Effects; ctrl Control }

//nerv:rpc
func (s *Sample) PinCount() {
    s.Require(s.ctrl.Step == 0)
    value := spec.PinID(s.ctrl.Count)
    s.remote.Notify("count")
    s.ctrl.Count = value
    s.ctrl.Step = 1
}

//nerv:rpc
func (s *Sample) PinReady() {
    s.Require(s.ctrl.Step == 1)
    flag := spec.PinID(s.ctrl.Ready)
    s.remote.Notify("ready")
    s.ctrl.Ready = flag
    s.ctrl.Step = 2
}

//nerv:rpc
func (s *Sample) PinNext() {
    s.Require(s.ctrl.Step == 2)
    next := spec.PinID(s.ctrl.Count + 1)
    s.remote.Notify("next")
    s.ctrl.Count = next
    s.ctrl.Step = 3
}

//nerv:rpc
func (s *Sample) Done() {
    s.Require(s.ctrl.Step == 3)
    s.ctrl.Step = 3
}
`

const effectOwnershipActor = `package sample

import spec "github.com/lonegunmanb/nerv/internal/actorspec"

type Domain interface { IsActorDomain() }
type Effects interface { IsActorEffects(); Notify(string) }
type Control struct { Ready bool; Done bool }

//nerv:actor Sample
type Sample struct { spec.Ctx; business Domain; remote Effects; ctrl Control }

//nerv:rpc
func (s *Sample) A() {
    s.Require(!s.ctrl.Ready)
    s.remote.Notify("a")
    s.ctrl.Done = true
}

//nerv:rpc
func (s *Sample) B() {
    s.Require(!s.ctrl.Done)
    s.remote.Notify("b")
    s.ctrl.Ready = true
}

//nerv:rpc
func (s *Sample) Arm() {
    s.Require(!s.ctrl.Done)
    s.ScheduleReminder("retry", 5)
}

//nerv:rpc
//nerv:trigger=wake
//nerv:reminder=retry
func (s *Sample) Tick() { s.ctrl.Ready = true }

//nerv:rpc
func (s *Sample) Terminal() { s.remote.Notify("end") }
`

func TestGenTLA_BoundedBuiltinsRenderResolvedHelpers(t *testing.T) {
	model, _ := renderTLARepeatably(t, loadTLAFixture(t, newSpecFixture(t, boundedBuiltinsActor)))
	if strings.Contains(model, "SetHas(") {
		t.Fatalf("SetHas must be lowered rather than emitted as an unresolved operator:\n%s", model)
	}
	for _, name := range []string{"SetPeek", "SeqHas", "SeqHead", "SeqTail", "SeqPrepend", "SeqRemove", "MapGet"} {
		_ = tlaOperator(t, model, name)
	}
	checkHas := tlaOperator(t, model, "CheckHas")
	assertTLACompactContains(t, checkHas,
		`("s1" \in Seen)`,
		`(\E i \in 1..Len(Queue) : Queue[i] = "s1")`,
		`SeqHas(Queue, "s1")`,
	)
	checkEmpty := tlaOperator(t, model, "CheckEmpty")
	assertTLACompactContains(t, checkEmpty,
		`SetPeek(Seen, <<"", "s1", "s2">>, "")`,
		`Cardinality(Seen) = 0`,
		`SeqHead(Queue, "")`, `SeqTail(Queue)`,
		`Len(Queue) = 0`, `MapGet(Labels, "s1", 0, 0) = 0`,
	)
	update := tlaOperator(t, model, "UpdateBuiltins")
	assertTLACompactContains(t, update,
		`Picked' = SetPeek(Seen, <<"", "s1", "s2">>, "")`,
		`First' = SeqHead(Queue, "")`,
		`Queue' = SeqRemove((SeqPrepend("s1", (SeqTail(Queue)))), "s1")`,
		`Count' = MapGet(Labels, "s1", 0, 0)`,
	)
	linear, _ := renderTLARepeatably(t, loadTLAFixture(t, newSpecFixture(t, boundedBuiltinsLinearActor)))
	for _, name := range []string{"SetPeek", "SeqHas", "SeqHead", "SeqTail", "SeqPrepend", "SeqRemove", "MapGet"} {
		_ = tlaOperator(t, linear, name)
	}
	if strings.Contains(linear, "SetHas(") {
		t.Fatalf("all SetHas forms must lower to membership expressions:\n%s", linear)
	}
}

func TestGenTLA_EffectsBindTypedResultsAndErrors(t *testing.T) {
	model, _ := renderTLARepeatably(t, loadTLAFixture(t, newSpecFixture(t, effectsRPCAndWakeActor)))
	for _, action := range []string{"Run", "Resume"} {
		body := tlaOperator(t, model, action+"_S1")
		assertTLACompactContains(t, body,
			`\E res_`+action+`_S1_err \in {"NONE", "ERR"} :`,
			`\E res_`+action+`_S1_val_reply \in {"", "s1"} :`,
			`res_`+action+`_S1_err = "NONE"`,
			`res_`+action+`_S1_val_reply /= ""`,
			`inflight = "`+action+`_S0"`,
			`Ready' = TRUE`, `inflight' = "NONE"`,
		)
		if !strings.Contains(body, `~(res_`+action+`_S1_err = "NONE")`) {
			t.Errorf("%s_S1 lacks an error path:\n%s", action, body)
		}
		if got := strings.Count(body, "Ready' = TRUE"); got != 1 {
			t.Errorf("%s_S1 must set Ready only on success, got %d assignments:\n%s", action, got, body)
		}
	}
	next := tlaOperator(t, model, "Next")
	assertTLACompactContains(t, next, `Run_S1`, `Resume_S1`)
	assertTLACompactContains(t, tlaOperator(t, model, "RunWake"),
		`"Resume" \in sf_wake`, `sf_wake' = sf_wake \ {"Resume"}`, `inflight' = "Resume_S0"`,
	)
}

func TestGenTLA_WakeAndReminderStageEffectsBeforeReady(t *testing.T) {
	model, _ := renderTLARepeatably(t, loadTLAFixture(t, newSpecFixture(t, wakeReminderEffectsActor)))
	for _, tc := range []struct {
		operator, token, continuation, dispatch string
	}{
		{"RunWake", `"Resume" \in sf_wake`, "Resume_S1", `sf_wake' = sf_wake \ {"Resume"}`},
		{"FireReminder", `"retry" \in reminders`, "Retry_S1", `reminders' = reminders \ {"retry"}`},
	} {
		body := tlaOperator(t, model, tc.operator)
		assertTLACompactContains(t, body, tc.token, tc.dispatch, `inflight = "NONE"`, `inflight' = "`+strings.TrimSuffix(tc.continuation, "_S1")+`_S0"`)
		if strings.Contains(body, "Ready' = TRUE") {
			t.Errorf("%s must not set Ready before the Effects continuation:\n%s", tc.operator, body)
		}
		cont := tlaOperator(t, model, tc.continuation)
		assertTLACompactContains(t, cont, `inflight = "`+strings.TrimSuffix(tc.continuation, "_S1")+`_S0"`, `Ready' = TRUE`, `inflight' = "NONE"`)
	}
	next := tlaOperator(t, model, "Next")
	assertTLACompactContains(t, next, `Resume_S1`, `Retry_S1`, `RunWake`, `FireReminder`)
	spec := tlaOperator(t, model, "Spec")
	assertTLACompactContains(t, spec, `WF_vars(RunWake)`, `WF_vars(FireReminder)`, `WF_vars(Resume_S1)`, `WF_vars(Retry_S1)`)
}

func TestGenTLA_TimeoutPureReturnTailOmitted(t *testing.T) {
	model, _ := renderTLARepeatably(t, loadTLAFixture(t, newSpecFixture(t, timeoutContractFixture)))
	if strings.Contains(model, "Arm_S1") {
		t.Fatalf("pure DomainResp return stage must not emit a TLA+ continuation:\n%s", model)
	}
	assertTLACompactContains(t, tlaOperator(t, model, "Arm"), `reminders' = reminders \cup {"timeout_due"}`)
	assertTLACompactContains(t, tlaOperator(t, model, "Next"), `\/Arm`, `\/Nudge`, `\/RunWake`)
	assertTLACompactContains(t, tlaOperator(t, model, "Nudge"), `sf_wake' = sf_wake \cup {"Rearm"}`)
	assertTLACompactContains(t, tlaOperator(t, model, "Rearm"), `reminders' = reminders \cup {"timeout_due"}`)
	assertTLACompactContains(t, tlaOperator(t, model, "RunWake"), `"Rearm" \in sf_wake`, `reminders' = reminders \cup {"timeout_due"}`)
}

func TestGenTLA_PinsAllowZeroValuesAndNumericDomains(t *testing.T) {
	model, _ := renderTLARepeatably(t, loadTLAFixture(t, newSpecFixture(t, pinZeroActor)))
	init := tlaOperator(t, model, "Init")
	assertTLACompactContains(t, init,
		`pin_PinCount_value = 0`, `pin_PinReady_flag = FALSE`, `pin_PinNext_next = 0`,
	)
	typeOK := tlaOperator(t, model, "TypeOK")
	assertTLACompactContains(t, typeOK,
		`pin_PinCount_value \in 0..5`, `pin_PinReady_flag \in BOOLEAN`, `pin_PinNext_next \in 0..6`,
	)
	for _, tc := range []struct {
		operator, guard, assignment, cleared string
	}{
		{"PinCount_S1", `inflight="PinCount_S0"`, `Count'=pin_PinCount_value`, `pin_PinCount_value'=0`},
		{"PinReady_S1", `inflight="PinReady_S0"`, `Ready'=pin_PinReady_flag`, `pin_PinReady_flag'=FALSE`},
		{"PinNext_S1", `inflight="PinNext_S0"`, `Count'=pin_PinNext_next`, `pin_PinNext_next'=0`},
	} {
		body := tlaOperator(t, model, tc.operator)
		assertTLACompactContains(t, body, tc.guard, tc.assignment, tc.cleared)
		if strings.Contains(body, "/= FALSE") || strings.Contains(body, "/= 0") {
			t.Errorf("%s must rely on inflight rather than sentinel inequality:\n%s", tc.operator, body)
		}
	}
}

func TestGenTLA_EffectOwnershipPreservesPendingWork(t *testing.T) {
	model, _ := renderTLARepeatably(t, loadTLAFixture(t, newSpecFixture(t, effectOwnershipActor)))
	a0, a1 := tlaOperator(t, model, "A_S0"), tlaOperator(t, model, "A_S1")
	b0 := tlaOperator(t, model, "B_S0")
	assertTLACompactContains(t, a0, `inflight = "NONE"`, `inflight' = "A_S0"`)
	assertTLACompactContains(t, b0, `inflight = "NONE"`, `inflight' = "B_S0"`)
	assertTLACompactContains(t, a1, `inflight = "A_S0"`, `Done' = TRUE`, `inflight' = "NONE"`)
	fire := tlaOperator(t, model, "FireReminder")
	assertTLACompactContains(t, fire, `"retry" \in reminders`, `reminders' = reminders \ {"retry"}`)
	if strings.Contains(fire, "inflight'") {
		t.Errorf("FireReminder must preserve a pending inflight slot:\n%s", fire)
	}
	term0, term1 := tlaOperator(t, model, "Terminal_S0"), tlaOperator(t, model, "Terminal_S1")
	assertTLACompactContains(t, term0, `inflight = "NONE"`, `inflight' = "Terminal_S0"`)
	assertTLACompactContains(t, term1, `inflight = "Terminal_S0"`, `inflight' = "NONE"`)
	assertTLACompactContains(t, tlaOperator(t, model, "Next"), `Terminal_S1`)
}

const requestAlternativesActor = `package sample

import spec "github.com/lonegunmanb/nerv/internal/actorspec"

type Domain interface { IsActorDomain() }
type Effects interface { IsActorEffects(); Notify(string) }
type Request struct { Enabled bool }
type Control struct { Ready bool }

//nerv:actor Sample
type Sample struct { spec.Ctx; business Domain; remote Effects; ctrl Control }

//nerv:rpc
func (s *Sample) Direct(req Request) { s.ctrl.Ready = req.Enabled }

//nerv:rpc
func (s *Sample) Branch(req Request) {
    if req.Enabled {
        s.ctrl.Ready = true
    } else {
        s.ctrl.Ready = false
    }
}

//nerv:rpc
func (s *Sample) AcrossCut(req Request) {
    s.remote.Notify("x")
    s.ctrl.Ready = req.Enabled
}
`

func TestGenTLA_RequestFieldsUseTypedAlternativesAndPersistAcrossCuts(t *testing.T) {
	model, _ := renderTLARepeatably(t, loadTLAFixture(t, newSpecFixture(t, requestAlternativesActor)))
	direct := tlaOperator(t, model, "Direct")
	assertTLACompactContains(t, direct, `\E req_Direct_Enabled_v \in BOOLEAN`, `Ready' = req_Direct_Enabled_v`)
	branch := tlaOperator(t, model, "Branch")
	assertTLACompactContains(t, branch, `\E req_Branch_Enabled_v \in BOOLEAN`, `req_Branch_Enabled_v`, `Ready' = TRUE`, `Ready' = FALSE`)
	s0, s1 := tlaOperator(t, model, "AcrossCut_S0"), tlaOperator(t, model, "AcrossCut_S1")
	assertTLACompactContains(t, s0, `\E req_AcrossCut_Enabled_v \in BOOLEAN`, `req_AcrossCut_Enabled' = req_AcrossCut_Enabled_v`, `inflight' = "AcrossCut_S0"`)
	assertTLACompactContains(t, s1, `inflight = "AcrossCut_S0"`, `Ready' = req_AcrossCut_Enabled`, `inflight' = "NONE"`)
	if strings.Contains(model, `Ready' = "s1"`) || strings.Contains(compactTLA(model), `Ready'="s1"`) {
		t.Fatalf("boolean control was assigned a string representative:\n%s", model)
	}
}

const branchScopeActor = `package sample

import spec "github.com/lonegunmanb/nerv/internal/actorspec"

type Outcome string
const (
    Accepted Outcome = "accepted"
    Deferred Outcome = "deferred"
)
type Domain interface { IsActorDomain(); Decide() Outcome }
type Request struct { Enabled bool }
type Control struct { Ready bool; Other bool }

//nerv:actor Sample
type Sample struct { spec.Ctx; business Domain; ctrl Control }

//nerv:rpc
func (s *Sample) ShadowIf(req Request) {
    ready := s.ctrl.Ready
    if req.Enabled {
        ready := true
        s.ctrl.Other = ready
    }
    s.ctrl.Ready = ready
}

//nerv:rpc
func (s *Sample) ShadowSwitch() {
    ready := s.ctrl.Ready
    switch spec.Eval(s.business.Decide()) {
    case Accepted:
        ready := true
        s.ctrl.Other = ready
    case Deferred:
        s.ctrl.Other = false
    }
    s.ctrl.Ready = ready
}

//tla:invariant
func (s *Sample) ReadyRemainsFalse() bool { return !s.ctrl.Ready }
`

func TestGenTLA_BranchLocalsDoNotLeakAfterScopeExit(t *testing.T) {
	model, _ := renderTLARepeatably(t, loadTLAFixture(t, newSpecFixture(t, branchScopeActor)))
	for _, name := range []string{"ShadowIf", "ShadowSwitch"} {
		body := tlaOperator(t, model, name)
		if !strings.Contains(compactTLA(body), `Other'=TRUE`) {
			t.Errorf("%s must retain the branch state update:\n%s", name, body)
		}
		if strings.Contains(compactTLA(body), `Ready'=`) {
			t.Errorf("%s leaked a shadowed branch local into Ready:\n%s", name, body)
		}
	}
}

const nonEffectCutActor = `package sample

import spec "github.com/lonegunmanb/nerv/internal/actorspec"

type Domain interface { IsActorDomain() }
type Control struct { Ready bool; Sent bool; Done bool }

//nerv:actor Sample
type Sample struct { spec.Ctx; business Domain; ctrl Control }

//nerv:rpc
func (s *Sample) Send() {
    s.ctrl.Sent = true
    s.ScheduleReminder("retry", 5)
    s.Require(s.ctrl.Ready)
    s.ctrl.Done = true
}

//nerv:rpc
func (s *Sample) Wake() {
    s.ctrl.Sent = true
    s.WakeSelf("Resume", "go")
    s.Require(s.ctrl.Ready)
    s.ctrl.Done = true
}

//nerv:rpc
//nerv:trigger=wake
//nerv:reminder=retry
func (s *Sample) Resume() { s.ctrl.Ready = true }
`

func TestGenTLA_NonEffectCutsCommitBeforeLaterGuardFails(t *testing.T) {
	model, _ := renderTLARepeatably(t, loadTLAFixture(t, newSpecFixture(t, nonEffectCutActor)))
	send0, send1 := tlaOperator(t, model, "Send_S0"), tlaOperator(t, model, "Send_S1")
	assertTLACompactContains(t, send0, `Sent' = TRUE`, `reminders' = reminders \cup {"retry"}`, `cont' = cont \cup {"Send_S1"}`)
	assertTLACompactContains(t, send1, `"Send_S1" \in cont`, `~(Ready)`, `Done' = TRUE`)
	if strings.Contains(compactTLA(send0), `Done'=`) {
		t.Errorf("Send_S0 must stop at the schedule cut:\n%s", send0)
	}
	if !strings.Contains(compactTLA(send1), `~(Ready)`) {
		t.Errorf("Send_S1 must contain the guarded failing continuation:\n%s", send1)
	}
	wake0, wake1 := tlaOperator(t, model, "Wake_S0"), tlaOperator(t, model, "Wake_S1")
	assertTLACompactContains(t, wake0, `Sent' = TRUE`, `sf_wake' = sf_wake \cup {"Resume"}`, `cont' = cont \cup {"Wake_S1"}`)
	assertTLACompactContains(t, wake1, `"Wake_S1" \in cont`, `~(Ready)`)
	if strings.Contains(compactTLA(wake1), `sf_wake'=`) {
		t.Errorf("Wake_S1 must preserve the queued wake after its guard fails:\n%s", wake1)
	}
}

const initDefaultsActor = `package sample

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
func (s *Sample) Touch() { s.ctrl.Tick = 1 }
`

func TestGenTLA_HonorsInitDefaultsAndRejectsOutOfDomainCollections(t *testing.T) {
	model, _ := renderTLARepeatably(t, loadTLAFixture(t, newSpecFixture(t, initDefaultsActor)))
	init := tlaOperator(t, model, "Init")
	assertTLACompactContains(t, init, `Queue = <<"s1">>`, `Status = "pending"`)
	typeOK := tlaOperator(t, model, "TypeOK")
	assertTLACompactContains(t, typeOK,
		`Queue \in Seq({"", "s1", "s2"})`, `Len(Queue) <= 2`,
		`Status \in {"", "pending", "s1", "s2"}`,
	)
	invalid := strings.Replace(initDefaultsActor, `//tla:default []string{"s1"}`, `//tla:default []string{"pending"}`, 1)
	ir := loadTLAFixture(t, newSpecFixture(t, invalid))
	if tla, cfg, err := specgen.GenerateTLA(ir); err == nil || len(tla) != 0 || len(cfg) != 0 {
		t.Fatalf("out-of-domain collection default must fail before writing a model; err=%v", err)
	} else if !strings.Contains(err.Error(), "outside string domain") {
		t.Fatalf("unexpected out-of-domain diagnostic: %v", err)
	}
}

func TestGenTLA_RejectsImportedAndStandardModuleNameCollisions(t *testing.T) {
	fieldCollision := strings.Replace(minimalActor, "Ready bool", "//tla:bound 2\n    Len int\n    Ready bool", 1) + basicAction
	ir := loadTLAFixture(t, newSpecFixture(t, fieldCollision))
	if tla, cfg, err := specgen.GenerateTLA(ir); err == nil || len(tla) != 0 || len(cfg) != 0 {
		t.Fatalf("control field Len must be rejected before emitting a model; err=%v", err)
	} else if !strings.Contains(err.Error(), "Len") || !strings.Contains(err.Error(), "reserved or imported") {
		t.Fatalf("unexpected Len collision diagnostic: %v", err)
	}
	moduleCollision := strings.NewReplacer(
		"//nerv:actor Sample", "//nerv:actor Sequences",
		"type Sample struct", "type Sequences struct",
		"func (s *Sample)", "func (s *Sequences)",
	).Replace(minimalActor + basicAction)
	modulePath := newSpecFixture(t, moduleCollision)
	ir, err := specgen.LoadAndValidate(modulePath)
	if err != nil {
		t.Fatalf("validate Sequences actor fixture: %v", err)
	}
	if tla, cfg, err := specgen.GenerateTLA(ir); err == nil || len(tla) != 0 || len(cfg) != 0 {
		t.Fatalf("actor named Sequences must be rejected before emitting a model; err=%v", err)
	} else if !strings.Contains(err.Error(), "Sequences") || !strings.Contains(err.Error(), "standard TLA+ module") {
		t.Fatalf("unexpected Sequences collision diagnostic: %v", err)
	}
}

const nonEffectContinuationOwnershipActor = `package sample

import spec "github.com/lonegunmanb/nerv/internal/actorspec"

type Domain interface { IsActorDomain() }
type Effects interface { IsActorEffects(); Notify(string) }
type Request struct { Enabled bool }
type Control struct {
    Ready bool
    Touched bool
    Resumed bool
    //tla:bound 2
    Started int
    //tla:bound 2
    Completed int
}

//nerv:actor Sample
type Sample struct { spec.Ctx; business Domain; remote Effects; ctrl Control }

//nerv:rpc
func (s *Sample) Update(req Request) {
    s.ctrl.Started = s.ctrl.Started + 1
    s.WakeSelf("Resume", "go")
    s.ctrl.Ready = req.Enabled
    s.ctrl.Completed = s.ctrl.Completed + 1
}

//nerv:rpc
func (s *Sample) Chain() {
    s.WakeSelf("Resume", "go")
    s.remote.Notify("chain")
    s.ctrl.Touched = true
}

//nerv:rpc
func (s *Sample) Touch() {
    s.ctrl.Touched = true
}

//nerv:rpc
//nerv:trigger=wake
func (s *Sample) Resume() {
    s.ctrl.Resumed = true
}

//tla:invariant
func (s *Sample) AtMostOneUpdatePending() bool {
    return s.ctrl.Started <= s.ctrl.Completed + 1
}
`

const effectPayloadReminderCutActor = `package sample

import spec "github.com/lonegunmanb/nerv/internal/actorspec"

type Domain interface { IsActorDomain() }
type Effects interface { IsActorEffects(); Call() (string, error) }
type Control struct {
    //tla:bound 2
    Saved string
}

//nerv:actor Sample
type Sample struct { spec.Ctx; business Domain; remote Effects; ctrl Control }

//nerv:rpc
func (s *Sample) Fetch() {
    reply, err := s.remote.Call()
    s.Require(err == nil)
    s.ScheduleReminder("retry", 5)
    s.ctrl.Saved = reply
}

//nerv:rpc
//nerv:trigger=wake
//nerv:reminder=retry
func (s *Sample) Retry() {}
`

func TestGenTLA_NonEffectContinuationOwnershipGuardsPendingInvocation(t *testing.T) {
	model, _ := renderTLARepeatably(t, loadTLAFixture(t, newSpecFixture(t, nonEffectContinuationOwnershipActor)))
	update0, update1 := tlaOperator(t, model, "Update_S0"), tlaOperator(t, model, "Update_S1")
	assertTLACompactContains(t, update0,
		`~("Update_S1" \in cont)`,
		`req_Update_Enabled' = req_Update_Enabled_v`,
		`cont' = cont \cup {"Update_S1"}`,
	)
	assertTLACompactContains(t, update1,
		`"Update_S1" \in cont`,
		`Ready' = req_Update_Enabled`,
		`cont' = cont \ {"Update_S1"}`,
	)
	chain0 := tlaOperator(t, model, "Chain_S0")
	assertTLACompactContains(t, chain0, `~("Chain_S1" \in cont)`, `inflight /= "Chain_S1"`)
	for _, name := range []string{"Touch", "RunWake"} {
		body := tlaOperator(t, model, name)
		if strings.Contains(compactTLA(body), "Update_S1") {
			t.Errorf("%s must remain enabled while Update_S1 is pending:\n%s", name, body)
		}
	}
	assertTLACompactContains(t, tlaOperator(t, model, "RunWake"),
		`"Resume" \in sf_wake`, `sf_wake' = sf_wake \ {"Resume"}`)
}

func TestGenTLA_EffectsResultSurvivesReminderCutWithCleanErrorPath(t *testing.T) {
	model, _ := renderTLARepeatably(t, loadTLAFixture(t, newSpecFixture(t, effectPayloadReminderCutActor)))
	declared := 0
	for _, name := range tlaVariableNames(t, model) {
		if name == "res_Fetch_S1_reply" {
			declared++
		}
	}
	if declared != 1 {
		t.Fatalf("res_Fetch_S1_reply must be declared exactly once, got %d:\n%s", declared, model)
	}
	assertTLACompactContains(t, tlaOperator(t, model, "Fetch_S0"),
		`inflight = "NONE"`, `~("Fetch_S2" \in cont)`, `inflight' = "Fetch_S0"`)
	fetch1 := tlaOperator(t, model, "Fetch_S1")
	assertTLACompactContains(t, fetch1,
		`\E res_Fetch_S1_val_reply \in {"", "s1", "s2"}`,
		`res_Fetch_S1_reply' = res_Fetch_S1_val_reply`,
		`reminders' = reminders \cup {"retry"}`,
		`cont' = cont \cup {"Fetch_S2"}`,
	)
	assertTLAEffectErrorBranchesClean(t, fetch1)
	assertTLACompactContains(t, tlaOperator(t, model, "Fetch_S2"),
		`"Fetch_S2" \in cont`, `Saved' = res_Fetch_S1_reply`, `cont' = cont \ {"Fetch_S2"}`)
}

func tlaVariableNames(t *testing.T, model string) []string {
	t.Helper()
	for _, line := range strings.Split(model, "\n") {
		if strings.HasPrefix(line, "VARIABLES ") {
			return strings.Split(strings.TrimPrefix(line, "VARIABLES "), ", ")
		}
	}
	t.Fatalf("model has no VARIABLES declaration:\n%s", model)
	return nil
}

func assertTLAEffectErrorBranchesClean(t *testing.T, operatorBody string) {
	t.Helper()
	found := false
	for _, branch := range strings.Split(operatorBody, `\/ (`) {
		compact := compactTLA(branch)
		if !strings.Contains(compact, `~(res_Fetch_S1_err="NONE")`) {
			continue
		}
		found = true
		if strings.Contains(compact, "res_Fetch_S1_val_reply") {
			t.Errorf("error branch must not reference the result payload:\n%s", branch)
		}
		for _, forbidden := range []string{`Saved'=`, `reminders'=`, `cont'=`} {
			if strings.Contains(compact, forbidden) {
				t.Errorf("error branch must not apply %s:\n%s", forbidden, branch)
			}
		}
		assertTLACompactContains(t, branch,
			`inflight = "Fetch_S0"`, `inflight' = "NONE"`, `res_Fetch_S1_reply' = ""`)
	}
	if !found {
		t.Fatalf("no Effects error branch found in:\n%s", operatorBody)
	}
}
