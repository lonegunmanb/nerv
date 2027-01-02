package specgen_test

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/lonegunmanb/nerv/internal/actorrt"
	"github.com/lonegunmanb/nerv/tools/specgen"
	"golang.org/x/tools/go/packages"
)

const fixtureModule = "github.com/lonegunmanb/nerv/specgenfixture"

const fixtureWire = `package wire

type Request struct { ID string; Enabled bool; Reply Reply }
type Reply struct { OK bool }
type Effects interface { IsActorEffects(); Send(string) }
`

const minimalActor = `package sample

import spec "github.com/lonegunmanb/nerv/internal/actorspec"

type Outcome string
const (
    Accepted Outcome = "accepted"
    Deferred Outcome = "deferred"
)

type Domain interface { IsActorDomain(); Decide() Outcome }
type Effects interface { IsActorEffects(); Send(string) }
type Control struct {
    Ready bool
}

//nerv:actor Sample
type Sample struct {
    spec.Ctx
    business Domain
    remote Effects
    ctrl Control
}
`

const basicAction = `
//nerv:rpc
func (s *Sample) Run() {
    s.ctrl.Ready = true
}
`

const positiveActor = `package sample

import (
    spec "github.com/lonegunmanb/nerv/internal/actorspec"
    dto "github.com/lonegunmanb/nerv/specgenfixture/api"
)

type Outcome string
const (
    Accepted Outcome = "accepted"
    Deferred Outcome = "deferred"
)

type Domain interface {
    IsActorDomain()
    Decide(string) Outcome
    WithReply(string) (Outcome, dto.Reply)
}

type Control struct {
    //tla:default true
    Ready bool
    Phase Outcome
    //tla:bound 5
    Count uint16
    //tla:set
    //tla:bound 2
    Seen []string
    //tla:seq
    //tla:bound 3
    Queue []string
    //tla:bound 4
    Labels map[string]Outcome
    private []string
}

//nerv:actor Sample
//nerv:actor_type sample_worker
//nerv:ack_reminder ack_retry
type Sample struct {
    spec.Ctx
    business Domain
    remote dto.Effects
    ctrl Control
}

//nerv:rpc
func (s *Sample) Run(req dto.Request) (dto.Reply, error) {
    s.SingleFlight()
    s.Require(req.Enabled)
    id := spec.PinID(req.ID)
    switch spec.Eval(s.business.Decide(id)) {
    case Accepted:
        s.BranchRequire(s.ctrl.Ready)
        spec.SetAdd(&s.ctrl.Seen, id)
        spec.MapSet(&s.ctrl.Labels, id, Accepted)
    case Deferred:
        spec.SetDel(&s.ctrl.Seen, id)
        spec.MapDel(&s.ctrl.Labels, id)
    }
    switch spec.EvalResp(s.business.WithReply(id)) {
    case Accepted:
        s.ctrl.Phase = Accepted
    case Deferred:
        return spec.DomainResp[dto.Reply](), nil
    }
    s.Emit("actor_to_self", "sample_worker", id, "Resume", "id", id)
    s.remote.Send(id)
    s.Require(s.ctrl.Ready)
    s.ctrl.Queue = spec.SeqAppend(s.ctrl.Queue, id)
    s.WakeSelf("Resume", "recheck")
    s.ScheduleReminder("retry", 17)
    s.CancelReminder("retry")
    return req.Reply, nil
}

//nerv:rpc
//nerv:trigger=wake
func (s *Sample) Resume() { s.ctrl.Ready = false }

//nerv:rpc
//nerv:trigger=wake
//nerv:reminder=retry
func (s *Sample) Retry() { s.ctrl.Ready = true }

//tla:invariant
func (s *Sample) WithinLimit() bool { return spec.SetLen(s.ctrl.Seen) <= 2 }

//tla:liveness
func (s *Sample) Drains() bool { return spec.OutboxEmpty() }
`

func writeFixture(t *testing.T, path, source string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(source), 0o600); err != nil {
		t.Fatal(err)
	}
}

func newSpecFixture(t *testing.T, source string) string {
	t.Helper()
	root, err := filepath.Abs("../..")
	if err != nil {
		t.Fatal(err)
	}
	dir := filepath.Join(t.TempDir(), "fixture with spaces")
	mod := fmt.Sprintf("module %s\n\ngo 1.27.3\n\nrequire github.com/lonegunmanb/nerv v0.0.0\nreplace github.com/lonegunmanb/nerv => %q\n", fixtureModule, filepath.ToSlash(root))
	writeFixture(t, filepath.Join(dir, "go.mod"), mod)
	path := filepath.Join(dir, "sample_spec.go")
	writeFixture(t, path, source)
	return path
}

func fixtureGoErrors(t *testing.T, path string) []packages.Error {
	t.Helper()
	cfg := &packages.Config{
		Mode: packages.NeedName | packages.NeedTypes | packages.NeedSyntax,
		Dir:  filepath.Dir(path),
		Env:  append(os.Environ(), "GOWORK=off", "GOPACKAGESDRIVER=off"),
	}
	pkgs, err := packages.Load(cfg, ".")
	if err != nil || len(pkgs) != 1 {
		t.Fatalf("fixture package load: got %d packages, err=%v", len(pkgs), err)
	}
	return pkgs[0].Errors
}

func requireFixtureCompiles(t *testing.T, path string) {
	t.Helper()
	if errs := fixtureGoErrors(t, path); len(errs) != 0 {
		t.Fatalf("fixture must be valid Go independently of specgen: %v", errs)
	}
}

func TestSpecParser_StageCuts(t *testing.T) {
	t.Setenv("GOWORK", "off")
	path := newSpecFixture(t, positiveActor)
	writeFixture(t, filepath.Join(filepath.Dir(path), "api", "wire.go"), fixtureWire)
	ir, err := specgen.LoadAndValidate(path)
	if err != nil || ir == nil {
		t.Fatalf("LoadAndValidate(%q) = %v, %v", path, ir, err)
	}
	assertActorMetadata(t, ir, path)
	assertControlFields(t, ir.ControlFields)
	assertRunStages(t, findAction(t, ir, "Run"))
}

func findAction(t *testing.T, ir *specgen.ActorSpecIR, name string) specgen.ActionIR {
	t.Helper()
	for _, action := range ir.Actions {
		if action.Name == name {
			return action
		}
	}
	t.Fatalf("action %q missing from %+v", name, ir.Actions)
	return specgen.ActionIR{}
}

func wireType(name string) specgen.TypeRef {
	return specgen.TypeRef{PkgPath: fixtureModule + "/api", PkgName: "wire", Name: name}
}

func assertActorMetadata(t *testing.T, ir *specgen.ActorSpecIR, path string) {
	t.Helper()
	if ir.PackageName != "sample" || ir.PackagePath != fixtureModule || filepath.Clean(ir.SourceFile) != filepath.Clean(path) ||
		ir.ActorName != "Sample" || ir.ActorType != "sample_worker" || ir.AckReminderName != "ack_retry" {
		t.Errorf("actor metadata = %+v, source path = %q", ir, path)
	}
	if ir.DomainType.Name != "Domain" || ir.DomainType.PkgPath != "" || ir.ControlType.Name != "Control" ||
		ir.ControlType.PkgPath != "" || ir.EffectsType != wireType("Effects") {
		t.Errorf("domain/control/effects refs = %+v / %+v / %+v", ir.DomainType, ir.ControlType, ir.EffectsType)
	}
	if len(ir.Actions) != 3 {
		t.Fatalf("got %d actions, want Run, Resume, Retry", len(ir.Actions))
	}
	for name, reminder := range map[string]string{"Resume": "", "Retry": "retry"} {
		action := findAction(t, ir, name)
		if action.Trigger != specgen.TriggerWake || action.ReminderName != reminder || action.ReqType != (specgen.TypeRef{}) {
			t.Errorf("wake action %s = %+v; want reminder %q and no request type", name, action, reminder)
		}
	}
	if len(ir.Invariants) != 1 || ir.Invariants[0].Name != "WithinLimit" || len(ir.Liveness) != 1 || ir.Liveness[0].Name != "Drains" {
		t.Errorf("invariants/liveness = %+v / %+v", ir.Invariants, ir.Liveness)
	}
	assertOutcomeEnum(t, ir.Enums)
}

func assertOutcomeEnum(t *testing.T, enums []specgen.EnumIR) {
	t.Helper()
	if len(enums) != 1 || enums[0].Type.Name != "Outcome" || enums[0].Type.PkgPath != "" || len(enums[0].Values) != 2 {
		t.Fatalf("enums = %+v; want Outcome with two local values", enums)
	}
	want := map[string]string{"Accepted": "accepted", "Deferred": "deferred"}
	for _, v := range enums[0].Values {
		literal := v.Literal
		if decoded, err := strconv.Unquote(literal); err == nil {
			literal = decoded
		}
		if expected, ok := want[v.Name]; !ok || literal != expected {
			t.Errorf("unexpected or duplicate enum value: %+v", v)
		}
		delete(want, v.Name)
	}
}

func assertControlFields(t *testing.T, fields []specgen.FieldIR) {
	t.Helper()
	type shape struct {
		kind                          specgen.FieldKind
		bound                         int
		scalar, elem, key, defaultVal string
	}
	want := map[string]shape{
		"Ready":  {kind: specgen.FieldScalar, scalar: "bool", defaultVal: "true"},
		"Phase":  {kind: specgen.FieldScalar, scalar: "Outcome"},
		"Count":  {kind: specgen.FieldScalar, bound: 5, scalar: "uint16", defaultVal: "0"},
		"Seen":   {kind: specgen.FieldSet, bound: 2, elem: "string"},
		"Queue":  {kind: specgen.FieldSeq, bound: 3, elem: "string"},
		"Labels": {kind: specgen.FieldMap, bound: 4, elem: "Outcome", key: "string"},
	}
	for _, field := range fields {
		expected, ok := want[field.Name]
		if !ok {
			t.Errorf("unexpected or duplicate field: %+v", field)
			continue
		}
		delete(want, field.Name)
		if field.Kind != expected.kind || field.Bound != expected.bound || field.ElemType.Name != expected.elem ||
			field.KeyType.Name != expected.key || (expected.scalar != "" && (field.GoType.Name != expected.scalar || field.GoType.PkgPath != "")) ||
			(expected.defaultVal != "" && field.DefaultVal != expected.defaultVal) {
			t.Errorf("field %s = %+v, want shape %+v", field.Name, field, expected)
		}
	}
	if len(want) != 0 {
		t.Errorf("missing control fields: %+v", want)
	}
}

func assertRunStages(t *testing.T, action specgen.ActionIR) {
	t.Helper()
	if !action.SingleFlight || action.Trigger != specgen.TriggerRPC || action.ReqType != wireType("Request") || action.RespType != wireType("Reply") {
		t.Errorf("Run metadata = %+v", action)
	}
	reasons := []specgen.CutReason{specgen.CutEffectsCall, specgen.CutWakeSelf, specgen.CutScheduleReminder, specgen.CutCancelReminder, specgen.CutEndOfTurn}
	cuts := []specgen.StmtKind{specgen.StmtEffectsCall, specgen.StmtWakeSelf, specgen.StmtScheduleReminder, specgen.StmtCancelReminder}
	bodies := [][]specgen.StmtKind{
		{specgen.StmtRequire, specgen.StmtLocalVar, specgen.StmtDomainEvalSwitch, specgen.StmtDomainEvalSwitch, specgen.StmtEmit},
		{specgen.StmtRequire, specgen.StmtAssignCtrl}, nil, nil, {specgen.StmtReturn},
	}
	if len(action.Stages) != len(reasons) {
		t.Fatalf("Run stages = %+v; want %d", action.Stages, len(reasons))
	}
	for i, stage := range action.Stages {
		if stage.Index != i || stage.CutReason != reasons[i] {
			t.Errorf("stage %d index/reason = %d/%v; want %d/%v", i, stage.Index, stage.CutReason, i, reasons[i])
		}
		if i < len(cuts) && (stage.CutStmt == nil || stage.CutStmt.Kind != cuts[i]) {
			t.Fatalf("stage %d cut = %+v; want %v", i, stage.CutStmt, cuts[i])
		}
		if i == len(cuts) && stage.CutStmt != nil {
			t.Errorf("end of turn has a cut statement: %+v", stage.CutStmt)
		}
		assertStmtKinds(t, stage.Stmts, bodies[i]...)
	}
	stages := action.Stages
	assertNamedExpr(t, "stage 0 guard", stages[0].Stmts[0].Cond, specgen.ExprReqField, "Enabled")
	assertNamedExpr(t, "stage 1 guard", stages[1].Stmts[0].Cond, specgen.ExprCtrlField, "Ready")
	send := stages[0].CutStmt
	if send.EffectsMethod != "Send" || stages[1].CutStmt.TargetMethod != "Resume" || stages[1].CutStmt.Reason != "recheck" ||
		stages[2].CutStmt.ReminderName != "retry" || stages[2].CutStmt.TTL.Kind != specgen.ExprLitInt || stages[2].CutStmt.TTL.IntVal != 17 ||
		stages[3].CutStmt.ReminderName != "retry" {
		t.Errorf("cut payloads = %+v / %+v / %+v / %+v", stages[0].CutStmt, stages[1].CutStmt, stages[2].CutStmt, stages[3].CutStmt)
	}
	if send.HasError || send.VarName != "" {
		t.Errorf("void Send cut = %+v; want no captured result or error", send)
	}
	if len(send.Args) != 1 {
		t.Errorf("Send arguments = %+v; want exactly one argument (local id)", send.Args)
	} else {
		assertNamedExpr(t, "Send argument", send.Args[0], specgen.ExprLocalVar, "id")
	}
	assertRunBody(t, stages[0].Stmts)
	queue := stages[1].Stmts[1]
	if queue.Field != "Queue" || queue.Value.Kind != specgen.ExprCall || queue.Value.FuncName != "SeqAppend" ||
		len(queue.Value.Args) != 2 || queue.Value.Args[1].Kind != specgen.ExprLocalVar || queue.Value.Args[1].Name != "id" {
		t.Errorf("Queue update lost its pinned argument: %+v", queue)
	}
}

func assertStmtKinds(t *testing.T, stmts []specgen.StmtIR, want ...specgen.StmtKind) {
	t.Helper()
	got := make([]specgen.StmtKind, 0, len(stmts))
	for _, stmt := range stmts {
		got = append(got, stmt.Kind)
	}
	if !slices.Equal(got, want) {
		t.Fatalf("statement kinds = %v; want %v", got, want)
	}
}

func assertNamedExpr(t *testing.T, where string, expr specgen.ExprIR, kind specgen.ExprKind, name string) {
	t.Helper()
	if expr.Kind != kind || expr.Name != name {
		t.Errorf("%s = %+v; want kind %v and name %q", where, expr, kind, name)
	}
}

func assertRunBody(t *testing.T, stmts []specgen.StmtIR) {
	t.Helper()
	pin, decide, reply, emit := stmts[1], stmts[2], stmts[3], stmts[4]
	if !pin.IsPinned || pin.VarName != "id" {
		t.Errorf("pinned local = %+v", pin)
	}
	if decide.DomainMethod != "Decide" || decide.HasResp || decide.ResultEnumType.Name != "Outcome" {
		t.Errorf("Eval switch = %+v", decide)
	}
	if reply.DomainMethod != "WithReply" || !reply.HasResp || reply.ResultEnumType.Name != "Outcome" {
		t.Errorf("EvalResp switch = %+v", reply)
	}
	for _, stmt := range []specgen.StmtIR{decide, reply} {
		if len(stmt.Cases) != 2 || !slices.Equal(stmt.Cases[0].EnumValues, []string{"Accepted"}) ||
			!slices.Equal(stmt.Cases[1].EnumValues, []string{"Deferred"}) || stmt.Cases[0].IsDefault || stmt.Cases[1].IsDefault {
			t.Fatalf("%s cases = %+v; want Accepted and Deferred", stmt.DomainMethod, stmt.Cases)
		}
	}
	assertStmtKinds(t, decide.Cases[0].Body, specgen.StmtBranchRequire, specgen.StmtSetAdd, specgen.StmtMapSet)
	assertStmtKinds(t, decide.Cases[1].Body, specgen.StmtSetDel, specgen.StmtMapDel)
	mapDel := decide.Cases[1].Body[1]
	if mapDel.Field != "Labels" {
		t.Errorf("Deferred MapDel field = %q; want Labels", mapDel.Field)
	}
	assertNamedExpr(t, "Deferred MapDel key", mapDel.Key, specgen.ExprLocalVar, "id")
	assertStmtKinds(t, reply.Cases[0].Body, specgen.StmtAssignCtrl)
	assertStmtKinds(t, reply.Cases[1].Body, specgen.StmtReturn)
	if resp := reply.Cases[1].Body[0].Resp; resp.Kind != specgen.ExprDomainResp || resp.TypeArg != wireType("Reply") {
		t.Errorf("DomainResp = %+v", resp)
	}
	if emit.Boundary != "actor_to_self" || emit.TargetActor != "sample_worker" || emit.TargetMethod != "Resume" ||
		emit.TargetID.Kind != specgen.ExprLocalVar || emit.TargetID.Name != "id" || len(emit.KV) != 1 ||
		emit.KV[0].Key != "id" || emit.KV[0].Value.Kind != specgen.ExprLocalVar || emit.KV[0].Value.Name != "id" {
		t.Errorf("Emit = %+v", emit)
	}
}

func actionSource(body string) string {
	return minimalActor + "\n//nerv:rpc\nfunc (s *Sample) Run() {\n" + body + "\n}\n"
}

func replaceField(decl string) string {
	return strings.Replace(minimalActor, "    Ready bool", decl, 1) + basicAction
}

func TestSpecParser_ActorLayout(t *testing.T) {
	t.Setenv("GOWORK", "off")
	baseline := actionSource("")
	cases := []struct{ name, oldField, newField, wantError string }{
		{"missing embedding", "    spec.Ctx\n", "", "ctx"},
		{"missing business handle", "    business Domain\n", "", "domain"},
		{"duplicate business handles", "    business Domain\n", "    business Domain\n    secondDomain Domain\n", "domain"},
		{"duplicate remote handles", "    remote Effects\n", "    remote Effects\n    secondEffects Effects\n", "effects"},
		{"scalar control state", "    ctrl Control\n", "    ctrl bool\n", "ctrl"},
		{"optional remote handle", "    remote Effects\n", "", ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			if !strings.Contains(baseline, tc.oldField) {
				t.Fatalf("layout fixture is missing %q", tc.oldField)
			}
			source := strings.Replace(baseline, tc.oldField, tc.newField, 1)
			if tc.wantError == "ctx" {
				// The embedded field was the only use of the import.
				source = strings.Replace(source, `import spec "github.com/lonegunmanb/nerv/internal/actorspec"`, "", 1)
			}
			path := newSpecFixture(t, source)
			ir, err := specgen.LoadAndValidate(path)
			if tc.wantError != "" {
				if err == nil || !strings.Contains(strings.ToLower(err.Error()), tc.wantError) {
					t.Fatalf("LoadAndValidate error = %v; want a layout diagnostic identifying %s", err, tc.wantError)
				}
				return
			}
			if err != nil || ir == nil {
				t.Fatalf("LoadAndValidate(%q) = %v, %v; want a valid actor without Effects", path, ir, err)
			}
			if ir.EffectsType != (specgen.TypeRef{}) {
				t.Errorf("EffectsType = %+v; want zero TypeRef", ir.EffectsType)
			}
		})
	}
}

const ifBranchGuard = `if s.ctrl.Ready { s.BranchRequire(true); s.ctrl.Ready = false }`

func TestSpecParser_IfBranchRequire(t *testing.T) {
	t.Setenv("GOWORK", "off")
	path := newSpecFixture(t, actionSource(ifBranchGuard))
	ir, err := specgen.LoadAndValidate(path)
	if err != nil || ir == nil {
		t.Fatalf("LoadAndValidate(%q) = %v, %v", path, ir, err)
	}
	stages := findAction(t, ir, "Run").Stages
	if len(stages) != 1 {
		t.Fatalf("Run stages = %+v; want one stage", stages)
	}
	assertStmtKinds(t, stages[0].Stmts, specgen.StmtIf)
	assertStmtKinds(t, stages[0].Stmts[0].Then, specgen.StmtBranchRequire, specgen.StmtAssignCtrl)
}

func TestSpecParser_EffectsCallCaptureAndError(t *testing.T) {
	t.Setenv("GOWORK", "off")
	source := `package sample

import spec "github.com/lonegunmanb/nerv/internal/actorspec"

type Domain interface { IsActorDomain(); Decide() bool }
type Effects interface { IsActorEffects(); Call(string) (string, error) }
type Control struct { Ready bool }

//nerv:actor Sample
type Sample struct {
    spec.Ctx
    business Domain
    remote Effects
    ctrl Control
}

//nerv:rpc
func (s *Sample) Run() {
    reply, err := s.remote.Call("job")
    s.Require(err == nil && reply != "")
    s.ctrl.Ready = true
}
`
	ir, err := specgen.LoadAndValidate(newSpecFixture(t, source))
	if err != nil || ir == nil {
		t.Fatalf("LoadAndValidate() = %v, %v", ir, err)
	}
	stages := findAction(t, ir, "Run").Stages
	if len(stages) != 2 || stages[0].CutReason != specgen.CutEffectsCall || stages[0].CutStmt == nil {
		t.Fatalf("effects stages = %+v; want captured cut followed by one stage", stages)
	}
	cut := stages[0].CutStmt
	if cut.Kind != specgen.StmtEffectsCall || cut.EffectsMethod != "Call" || cut.VarName != "reply" || !cut.HasError ||
		len(cut.Args) != 1 || cut.Args[0].Kind != specgen.ExprLitString || cut.Args[0].StrVal != "job" {
		t.Errorf("effects cut = %+v; want reply capture with error result", cut)
	}
	assertStmtKinds(t, stages[1].Stmts, specgen.StmtRequire, specgen.StmtAssignCtrl)
	if cond := stages[1].Stmts[0].Cond; cond.Kind != specgen.ExprBinary || cond.Op != "&&" {
		t.Errorf("post-effects guard = %+v; want combined error/result condition", cond)
	}
}

func TestSpecParser_NegativeMatrix(t *testing.T) {
	t.Setenv("GOWORK", "off")
	cases := []struct{ name, code, source string }{
		{"go statement", "SPEC001", actionSource(`go s.Require(true)`)},
		{"unbounded loop", "SPEC001", actionSource(`for { s.ctrl.Ready = true }`)},
		{"closure expression", "SPEC001", actionSource(`s.ctrl.Ready = (func() bool { return true })()`)},
		{"non whitelist package call", "SPEC001", strings.Replace(actionSource(`s.Require(text.Contains("ab", "a"))`), `import spec`, "import text \"strings\"\nimport spec", 1)},
		{"unrecognized actorspec form", "SPEC001", actionSource(`s.Require(spec.Eval(1) == 1)`)},
		{"unsupported property body", "SPEC001", minimalActor + basicAction + "\n//tla:invariant\nfunc (s *Sample) Bad() bool { s.ctrl.Ready = true; return s.ctrl.Ready }\n"},
		{"non-bool property return", "SPEC001", minimalActor + basicAction + "\n//tla:liveness\nfunc (s *Sample) Bad() int { return 1 }\n"},
		{"unbounded string", "SPEC002", replaceField("    Ready bool\n    Name string")},
		{"unbounded integer", "SPEC002", replaceField("    Ready bool\n    Count int32")},
		{"zero bound set", "SPEC002", replaceField("    Ready bool\n    //tla:set\n    //tla:bound 0\n    Members []string")},
		{"unbounded seq", "SPEC002", replaceField("    Ready bool\n    //tla:seq\n    Steps []string")},
		{"unbounded map", "SPEC002", replaceField("    Ready bool\n    Index map[string]bool")},
		{"incomplete switch", "SPEC003", actionSource(`switch spec.Eval(s.business.Decide()) { case Accepted: s.ctrl.Ready = true }`)},
		{"empty enum branch", "SPEC003", actionSource(`switch spec.Eval(s.business.Decide()) { case Accepted: s.ctrl.Ready = true; case Deferred: }`)},
		{"empty default branch", "SPEC003", actionSource(`switch spec.Eval(s.business.Decide()) { case Accepted: s.ctrl.Ready = true; default: }`)},
		{"branch with only a guard", "SPEC003", actionSource(`switch spec.Eval(s.business.Decide()) { case Accepted: s.BranchRequire(true); default: s.ctrl.Ready = true }`)},
		{"late single flight", "SPEC004", actionSource(`s.ctrl.Ready = true; s.SingleFlight()`)},
		{"unpinned across effects", "SPEC004", actionSource(`s.SingleFlight(); id := "job"; s.remote.Send(id); s.Require(id == "job"); s.ctrl.Ready = true`)},
		{"missing post effects guard", "SPEC004", actionSource(`s.SingleFlight(); s.remote.Send("job"); s.ctrl.Ready = true`)},
		{"unknown wake target", "SPEC005", actionSource(`s.WakeSelf("Missing", "rescan")`)},
		{"empty schedule name", "SPEC005", actionSource(`s.ScheduleReminder("", 1)`)},
		{"empty cancel name", "SPEC005", actionSource(`s.CancelReminder("")`)},
		{"default ack reminder", "SPEC005", actionSource(fmt.Sprintf("s.ScheduleReminder(%q, 1)", actorrt.DefaultAckReminderName))},
		{"custom ack reminder", "SPEC005", strings.Replace(actionSource(`s.CancelReminder("custom_ack")`), "//nerv:actor Sample", "//nerv:actor Sample\n//nerv:ack_reminder custom_ack", 1)},
		{"late require", "SPEC006", actionSource(`s.ctrl.Ready = true; s.Require(s.ctrl.Ready)`)},
		{"top level branch guard", "SPEC006", actionSource(`s.BranchRequire(s.ctrl.Ready)`)},
		{"require in if branch", "SPEC006", actionSource(strings.Replace(ifBranchGuard, "BranchRequire", "Require", 1))},
		{"require in eval case", "SPEC006", actionSource(`switch spec.Eval(s.business.Decide()) { case Accepted: s.Require(true); s.ctrl.Ready = true; default: return }`)},
		{"nested effects cut", "SPEC006", actionSource(`if s.ctrl.Ready { s.remote.Send("job") }`)},
		{"nested wake cut", "SPEC006", actionSource(`if s.ctrl.Ready { s.WakeSelf("Run", "again") }`)},
		{"nested schedule cut", "SPEC006", actionSource(`switch spec.Eval(s.business.Decide()) { case Accepted: s.ctrl.Ready = true; s.ScheduleReminder("retry", 1); default: return }`)},
		{"nested cancel cut", "SPEC006", actionSource(`switch spec.Eval(s.business.Decide()) { case Accepted: return; default: s.ctrl.Ready = false; s.CancelReminder("retry") }`)},
		{"no actor", "SPEC007", strings.Replace(minimalActor+basicAction, "//nerv:actor Sample\n", "", 1)},
		{"two actors", "SPEC007", minimalActor + basicAction + "\n//nerv:actor Other\ntype Other struct { spec.Ctx; business Domain; ctrl Control }\n"},
		{"no rpc", "SPEC007", minimalActor},
		{"orphan wake action", "SPEC007", minimalActor + basicAction + "\n//nerv:rpc\n//nerv:trigger=wake\nfunc (s *Sample) Orphan() { s.ctrl.Ready = false }\n"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			path := newSpecFixture(t, tc.source)
			_, err := specgen.LoadAndValidate(path)
			assertDiagnostics(t, err, path, tc.code)
		})
	}
}

func assertDiagnostics(t *testing.T, err error, path string, want ...string) []specgen.Diagnostic {
	t.Helper()
	var validation *specgen.ValidationError
	if !errors.As(err, &validation) || validation == nil || len(validation.Diagnostics) == 0 {
		t.Fatalf("error = %v; want *specgen.ValidationError with codes %v", err, want)
	}
	got := make(map[string]bool)
	for _, d := range validation.Diagnostics {
		got[d.Code] = true
		if filepath.Base(d.Pos.File) != filepath.Base(path) || d.Pos.Line < 1 || d.Pos.Col < 1 || strings.TrimSpace(d.Message) == "" {
			t.Errorf("diagnostic lacks a source location or message: %+v", d)
		}
	}
	if len(got) != len(want) {
		t.Errorf("diagnostic codes = %v; want %v; error: %v", got, want, err)
	}
	for _, code := range want {
		if !got[code] {
			t.Errorf("missing %s in %v", code, err)
		}
	}
	return validation.Diagnostics
}

func TestSpecParser_AggregatedDiagnostics(t *testing.T) {
	t.Setenv("GOWORK", "off")
	source := strings.Replace(actionSource(`
    go s.Require(true)
    s.WakeSelf("Missing", "rescan")
    `), "    Ready bool", "    Ready bool\n    Name string", 1)
	path := newSpecFixture(t, source)
	_, err := specgen.LoadAndValidate(path)
	diagnostics := assertDiagnostics(t, err, path, "SPEC001", "SPEC002", "SPEC005")
	if len(diagnostics) != 3 {
		t.Fatalf("diagnostic count = %d; want exactly one per violation: %v", len(diagnostics), err)
	}
	anchors := map[string]string{"SPEC001": "go s.Require(true)", "SPEC002": "Name string", "SPEC005": `s.WakeSelf("Missing"`}
	for _, d := range diagnostics {
		before, _, found := strings.Cut(source, anchors[d.Code])
		if !found || d.Pos.Line != strings.Count(before, "\n")+1 {
			t.Errorf("%s points to the wrong line: %+v", d.Code, d.Pos)
		}
		if !errors.Is(err, d) {
			t.Errorf("aggregate did not unwrap %v", d)
		}
	}
}

func TestValidateIR_DuplicateNames(t *testing.T) {
	pos := specgen.SourcePos{File: "sample_spec.go", Line: 1, Col: 1}
	cases := []struct {
		name      string
		duplicate func(*specgen.ActorSpecIR)
	}{
		{"actions", func(ir *specgen.ActorSpecIR) { ir.Actions = append(ir.Actions, ir.Actions[0]) }},
		{"control fields", func(ir *specgen.ActorSpecIR) { ir.ControlFields = append(ir.ControlFields, ir.ControlFields[0]) }},
		{"invariants", func(ir *specgen.ActorSpecIR) { ir.Invariants = append(ir.Invariants, ir.Invariants[0]) }},
		{"liveness", func(ir *specgen.ActorSpecIR) { ir.Liveness = append(ir.Liveness, ir.Liveness[0]) }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ir := validIR(pos)
			baselineErr := specgen.ValidateIR(ir)
			tc.duplicate(ir)
			err := specgen.ValidateIR(ir)
			if baselineErr != nil {
				t.Fatalf("valid baseline: %v", baselineErr)
			}
			assertDiagnostics(t, err, pos.File, "SPEC007")
		})
	}
}

func validIR(pos specgen.SourcePos) *specgen.ActorSpecIR {
	predicate := specgen.ExprIR{Kind: specgen.ExprLitBool, BoolVal: true, Pos: pos}
	return &specgen.ActorSpecIR{
		PackageName: "sample", PackagePath: fixtureModule, SourceFile: pos.File, ActorName: "Sample", ActorType: "sample",
		DomainType: specgen.TypeRef{Name: "Domain"}, ControlType: specgen.TypeRef{Name: "Control"},
		ControlFields: []specgen.FieldIR{{Name: "Ready", GoType: specgen.TypeRef{Name: "bool"}, Kind: specgen.FieldScalar, DefaultVal: "false", Pos: pos}},
		Actions: []specgen.ActionIR{{Name: "Run", Trigger: specgen.TriggerRPC, Pos: pos, Stages: []specgen.StageIR{{CutReason: specgen.CutEndOfTurn,
			Stmts: []specgen.StmtIR{{Kind: specgen.StmtAssignCtrl, Pos: pos, Field: "Ready", Value: predicate}},
		}}}},
		Invariants: []specgen.PropertyIR{{Name: "Safe", Expr: predicate, Pos: pos}},
		Liveness:   []specgen.PropertyIR{{Name: "Eventually", Expr: predicate, Pos: pos}},
	}
}

func TestValidationError_DiagnosticChain(t *testing.T) {
	t.Parallel()
	first := specgen.Diagnostic{Code: "SPEC002", Pos: specgen.SourcePos{File: "a_spec.go", Line: 7, Col: 2}, Message: "missing bound"}
	second := specgen.Diagnostic{Code: "SPEC006", Pos: specgen.SourcePos{File: "b_spec.go", Line: 13, Col: 5}, Message: "nested cut"}
	aggregate := &specgen.ValidationError{Diagnostics: []specgen.Diagnostic{first, second}}
	const firstLine = "a_spec.go:7:2: [SPEC002] missing bound"
	if got := first.Error(); got != firstLine {
		t.Errorf("Diagnostic.Error() = %q; want %q", got, firstLine)
	}
	if got, want := aggregate.Error(), firstLine+"\nb_spec.go:13:5: [SPEC006] nested cut"; got != want {
		t.Errorf("ValidationError.Error() = %q; want %q", got, want)
	}
	if got := aggregate.Unwrap(); !slices.Equal(got, []error{first, second}) {
		t.Errorf("Unwrap() = %v; want both diagnostics in order", got)
	}
	wrapped := fmt.Errorf("load spec: %w", aggregate)
	var foundAggregate *specgen.ValidationError
	var foundDiagnostic specgen.Diagnostic
	if !errors.As(wrapped, &foundAggregate) || foundAggregate != aggregate || !errors.As(wrapped, &foundDiagnostic) || foundDiagnostic != first || !errors.Is(wrapped, second) {
		t.Fatalf("diagnostic chain was not preserved: %v", wrapped)
	}
}

func TestSpecParser_Adversarial(t *testing.T) {
	// Probe 1: sibling parse, validate, and combined entrypoints run concurrently.
	// Probe 2: two modules reuse package, actor, field, action, and reminder names.
	// Probe 3: independent stage oracle survives mutating an earlier parse result.
	// Probe 4: a failed type check cannot poison a repaired file at the same path.
	// Probe 5: a real module load ignores ambient go.work and decodes literal bytes.
	t.Setenv("GOWORK", "off")
	t.Run("sibling entrypoints", probeSiblingEntrypoints)
	t.Run("colliding module identities", probeCollidingModules)
	t.Run("terminal cut and independent IR", probeTerminalCut)
	t.Run("failed load then repair", probeFailedLoad)
	t.Run("workspace override and escaped literal", probeWorkspaceOverride)
}

func probeSiblingEntrypoints(t *testing.T) {
	t.Helper()
	path := newSpecFixture(t, minimalActor+basicAction)
	requireFixtureCompiles(t, path)
	type result struct {
		ir  *specgen.ActorSpecIR
		err error
	}
	parsed, loaded := make(chan result, 1), make(chan result, 1)
	validated := make(chan error, 1)
	start := make(chan struct{})
	go func() {
		<-start
		ir, err := specgen.ParseSpecFile(path)
		parsed <- result{ir, err}
	}()
	go func() {
		<-start
		ir, err := specgen.LoadAndValidate(path)
		loaded <- result{ir, err}
	}()
	go func() {
		<-start
		validated <- specgen.ValidateIR(validIR(specgen.SourcePos{File: path, Line: 1, Col: 1}))
	}()
	close(start)
	a, b, err := <-parsed, <-loaded, <-validated
	if a.err != nil || b.err != nil || err != nil || a.ir == nil || b.ir == nil {
		t.Fatalf("concurrent ParseSpecFile / LoadAndValidate / ValidateIR: %v / %v / %v", a.err, b.err, err)
	}
	if a.ir.ActorName != "Sample" || len(a.ir.Actions) != 1 || a.ir.Actions[0].Name != "Run" || !reflect.DeepEqual(a.ir, b.ir) {
		t.Fatalf("sibling entrypoints disagree: ParseSpecFile=%+v, LoadAndValidate=%+v", a.ir, b.ir)
	}
}

func probeCollidingModules(t *testing.T) {
	t.Helper()
	source := strings.Replace(actionSource(`s.ScheduleReminder("Retry", 1)`), "    Ready bool", "    Ready bool\n    //tla:bound 2\n    Retry string", 1) + `
//nerv:rpc
//nerv:trigger=wake
//nerv:reminder=Retry
func (s *Sample) Retry() { s.ctrl.Ready = false }
`
	first := newSpecFixture(t, source)
	second := newSpecFixture(t, strings.Replace(source, "//tla:bound 2", "//tla:bound 7", 1))
	a, errA := specgen.LoadAndValidate(first)
	b, errB := specgen.LoadAndValidate(second)
	if errA != nil || errB != nil || a == nil || b == nil {
		t.Fatalf("colliding modules failed to load: %v / %v", errA, errB)
	}
	assertCollisionIR(t, a, first, 2)
	assertCollisionIR(t, b, second, 7)
}

func assertCollisionIR(t *testing.T, ir *specgen.ActorSpecIR, path string, bound int) {
	t.Helper()
	if ir.PackagePath != fixtureModule || ir.ActorName != "Sample" || filepath.Clean(ir.SourceFile) != filepath.Clean(path) {
		t.Fatalf("module identity leaked: %+v; want %q", ir, path)
	}
	idx := slices.IndexFunc(ir.ControlFields, func(f specgen.FieldIR) bool { return f.Name == "Retry" })
	if idx < 0 || ir.ControlFields[idx].Bound != bound {
		t.Errorf("fields = %+v; want Retry bound %d", ir.ControlFields, bound)
	}
	if action := findAction(t, ir, "Retry"); action.Trigger != specgen.TriggerWake || action.ReminderName != "Retry" {
		t.Errorf("Retry action lost its reminder: %+v", action)
	}
	assertTerminalCut(t, findAction(t, ir, "Run").Stages, specgen.CutScheduleReminder, specgen.StmtScheduleReminder)
	if cut := findAction(t, ir, "Run").Stages[0].CutStmt; cut.ReminderName != "Retry" {
		t.Errorf("Retry reminder lost from cut: %+v", cut)
	}
}

func assertTerminalCut(t *testing.T, stages []specgen.StageIR, reason specgen.CutReason, kind specgen.StmtKind, body ...specgen.StmtKind) {
	t.Helper()
	if len(stages) != 1 {
		t.Fatalf("terminal cut produced %d stages; want 1: %+v", len(stages), stages)
	}
	stage := stages[0]
	if stage.Index != 0 || stage.CutReason != reason || stage.CutStmt == nil || stage.CutStmt.Kind != kind {
		t.Fatalf("terminal cut = %+v, want stage 0, reason %v, statement %v", stage, reason, kind)
	}
	assertStmtKinds(t, stage.Stmts, body...)
}

const wakeAction = `
//nerv:rpc
//nerv:trigger=wake
func (s *Sample) Resume() { s.ctrl.Ready = false }
`

const timeoutContractFixture = `package sample

import (
    "time"
    spec "github.com/lonegunmanb/nerv/internal/actorspec"
)

const (
    dueReminder = "timeout_due"
    repeatTTL = time.Second
)

type Outcome string
const (
    Accepted Outcome = "accepted"
    Deferred Outcome = "deferred"
)

type Request struct { Enabled bool }
type Reply struct { OK bool }

type Domain interface {
    IsActorDomain()
    Eval(Request) (Outcome, Reply, error)
}

type Control struct { Ready bool }

//nerv:actor Sample
//nerv:actor_type sample
type Sample struct {
    spec.Ctx
    dom Domain
    ctrl Control
}

//nerv:rpc
func (s *Sample) Arm(req Request) (Reply, error) {
    s.Require(!s.ctrl.Ready)
    switch spec.EvalResp(s.dom.Eval(req)) {
    case Accepted:
        s.ctrl.Ready = true
    case Deferred:
        return spec.DomainResp[Reply](), nil
    }
    s.ScheduleReminder(dueReminder, repeatTTL)
    return spec.DomainResp[Reply](), nil
}

//nerv:rpc
func (s *Sample) Nudge() {
    s.WakeSelf("Rearm", "repeat")
}

//nerv:trigger=wake
func (s *Sample) Rearm() {
    s.ScheduleReminder(dueReminder, repeatTTL)
}
`

func TestSpecParser_TimeoutContractRegressions(t *testing.T) {
	t.Setenv("GOWORK", "off")
	path := newSpecFixture(t, timeoutContractFixture)
	requireFixtureCompiles(t, path)
	ir, err := specgen.LoadAndValidate(path)
	if err != nil {
		t.Fatal(err)
	}
	arm := findAction(t, ir, "Arm")
	if len(arm.Stages) != 2 || arm.Stages[0].CutReason != specgen.CutScheduleReminder {
		t.Fatalf("Arm stages = %+v, want cut stage plus pure DomainResp return", arm.Stages)
	}
	switchStmt := arm.Stages[0].Stmts[1]
	if switchStmt.Kind != specgen.StmtDomainEvalSwitch || len(switchStmt.Args) != 1 ||
		switchStmt.Args[0].Kind != specgen.ExprReqField || switchStmt.Args[0].Name != "" {
		t.Fatalf("bare request domain call = %+v", switchStmt)
	}
	cut := arm.Stages[0].CutStmt
	if cut == nil || cut.ReminderName != "timeout_due" || cut.TTL.Kind != specgen.ExprLitInt || cut.TTL.IntVal != int64(time.Second) {
		t.Fatalf("resolved reminder schedule = %+v", cut)
	}
	tail := arm.Stages[1]
	if tail.CutReason != specgen.CutEndOfTurn || len(tail.Stmts) != 1 || tail.Stmts[0].Kind != specgen.StmtReturn ||
		tail.Stmts[0].Resp.Kind != specgen.ExprDomainResp || tail.Stmts[0].Resp.TypeArg.Name != "Reply" {
		t.Fatalf("pure DomainResp tail = %+v", tail)
	}
	nudge := findAction(t, ir, "Nudge")
	if nudge.Stages[0].CutReason != specgen.CutWakeSelf || nudge.Stages[0].CutStmt.TargetMethod != "Rearm" {
		t.Fatalf("wake source = %+v", nudge.Stages[0])
	}
	rearm := findAction(t, ir, "Rearm")
	if rearm.Trigger != specgen.TriggerWake || len(rearm.Stages) != 1 ||
		rearm.Stages[0].CutReason != specgen.CutScheduleReminder || rearm.Stages[0].CutStmt.ReminderName != "timeout_due" {
		t.Fatalf("wake-only action = %+v", rearm)
	}
}

func probeTerminalCut(t *testing.T) {
	t.Helper()
	source := actionSource(`s.ctrl.Ready = true; s.WakeSelf("Resume", "terminal")`) + wakeAction + `
//nerv:rpc
func (s *Sample) Empty() {}
`
	path := newSpecFixture(t, source)
	first, err := specgen.ParseSpecFile(path)
	if err != nil || first == nil {
		t.Fatalf("ParseSpecFile: %v", err)
	}
	stages := findAction(t, first, "Run").Stages
	assertTerminalCut(t, stages, specgen.CutWakeSelf, specgen.StmtWakeSelf, specgen.StmtAssignCtrl)
	stages[0].CutStmt.TargetMethod = "Corrupted"
	stages[0].Stmts[0].Field = "Corrupted"
	next, err := specgen.LoadAndValidate(path)
	if err != nil || next == nil {
		t.Fatalf("reparse after mutating previous IR: %v", err)
	}
	stages = findAction(t, next, "Run").Stages
	assertTerminalCut(t, stages, specgen.CutWakeSelf, specgen.StmtWakeSelf, specgen.StmtAssignCtrl)
	if stages[0].CutStmt.TargetMethod != "Resume" || stages[0].Stmts[0].Field != "Ready" {
		t.Errorf("reparse reused mutated IR: cut=%+v body=%+v", stages[0].CutStmt, stages[0].Stmts)
	}
	empty := findAction(t, next, "Empty").Stages
	if len(empty) != 1 || empty[0].Index != 0 || empty[0].CutReason != specgen.CutEndOfTurn || empty[0].CutStmt != nil || len(empty[0].Stmts) != 0 {
		t.Errorf("empty turn = %+v; want one empty end-of-turn stage", empty)
	}
}

func probeFailedLoad(t *testing.T) {
	t.Helper()
	original := minimalActor + basicAction
	path := newSpecFixture(t, original)
	before, beforeErr := specgen.LoadAndValidate(path)
	writeFixture(t, path, strings.Replace(original, "s.ctrl.Ready = true", "s.ctrl.UnknownFlag = true", 1))
	_, badErr := specgen.ParseSpecFile(path)
	errs := fixtureGoErrors(t, path)
	if !slices.ContainsFunc(errs, func(e packages.Error) bool {
		return e.Kind == packages.TypeError && strings.Contains(e.Msg, "UnknownFlag")
	}) {
		t.Fatalf("fixture did not fail with the intended type error: %v", errs)
	}
	writeFixture(t, path, strings.Replace(original, " Run()", " Repaired()", 1))
	after, afterErr := specgen.LoadAndValidate(path)
	if badErr == nil || !strings.Contains(badErr.Error(), "UnknownFlag") {
		t.Errorf("type error = %v; want UnknownFlag diagnostic", badErr)
	}
	if beforeErr != nil || afterErr != nil || before == nil || after == nil {
		t.Fatalf("load before and after repair: %v / %v", beforeErr, afterErr)
	}
	if len(before.Actions) != 1 || before.Actions[0].Name != "Run" || len(after.Actions) != 1 || after.Actions[0].Name != "Repaired" {
		t.Errorf("actions before and after repair = %+v / %+v", before.Actions, after.Actions)
	}
}

func probeWorkspaceOverride(t *testing.T) {
	t.Helper()
	path := newSpecFixture(t, actionSource(`s.WakeSelf("Resume", "réessai\n雪")`)+wakeAction)
	work := filepath.Join(t.TempDir(), "missing.go.work")
	t.Setenv("GOWORK", work)
	ir, err := specgen.LoadAndValidate(path)
	if err != nil || ir == nil {
		t.Fatalf("module load should ignore external GOWORK: %v", err)
	}
	if got := os.Getenv("GOWORK"); got != work {
		t.Errorf("parser changed process GOWORK from %q to %q", work, got)
	}
	stages := findAction(t, ir, "Run").Stages
	assertTerminalCut(t, stages, specgen.CutWakeSelf, specgen.StmtWakeSelf)
	if got := stages[0].CutStmt.Reason; got != "réessai\n雪" {
		t.Errorf("decoded wake reason = %q; want newline and UTF-8 preserved", got)
	}
}

func TestSpecParser_LayoutAndDirectiveRegressions(t *testing.T) {
	t.Setenv("GOWORK", "off")
	t.Run("ctrl field must be a named struct", func(t *testing.T) {
		layouts := []struct{ name, fields string }{
			{"unrelated struct", "    state Control\n"},
			{"non-struct ctrl with state", "    ctrl bool\n    state Control\n"},
		}
		for _, tc := range layouts {
			t.Run(tc.name, func(t *testing.T) {
				source := strings.Replace(actionSource(""), "    ctrl Control\n", tc.fields, 1)
				path := newSpecFixture(t, source)
				_, err := specgen.LoadAndValidate(path)
				assertDiagnostics(t, err, path, "SPEC001")
			})
		}
	})
	t.Run("named ctrl wins over metadata struct", func(t *testing.T) {
		source := strings.Replace(actionSource(""), "    ctrl Control\n", "    ctrl Control\n    meta Metadata\n", 1) + `
type Metadata struct {
    //tla:bound 4
    Count int
}
`
		path := newSpecFixture(t, source)
		ir, err := specgen.LoadAndValidate(path)
		if err != nil {
			t.Fatal(err)
		}
		if ir.ControlType.Name != "Control" || len(ir.ControlFields) != 1 || ir.ControlFields[0].Name != "Ready" {
			t.Fatalf("control metadata = %+v / %+v; want Control with Ready only", ir.ControlType, ir.ControlFields)
		}
	})
	t.Run("actor handles use interface implementation", func(t *testing.T) {
		t.Run("wrong domain signature", func(t *testing.T) {
			source := strings.Replace(minimalActor+basicAction, "IsActorDomain();", "IsActorDomain(string);", 1)
			path := newSpecFixture(t, source)
			_, err := specgen.LoadAndValidate(path)
			assertDiagnostics(t, err, path, "SPEC001")
		})
		t.Run("wrong effects signature is ignored", func(t *testing.T) {
			source := strings.Replace(minimalActor+basicAction, "IsActorEffects();", "IsActorEffects() bool;", 1)
			ir, err := specgen.LoadAndValidate(newSpecFixture(t, source))
			if err != nil {
				t.Fatal(err)
			}
			if ir.EffectsType != (specgen.TypeRef{}) {
				t.Fatalf("EffectsType = %+v; want zero type for wrong marker signature", ir.EffectsType)
			}
		})
		t.Run("embedded domain handle", func(t *testing.T) {
			source := strings.Replace(actionSource(`switch spec.Eval(s.Domain.Decide()) { case Accepted: return; case Deferred: return }`), "business Domain", "Domain", 1)
			ir, err := specgen.LoadAndValidate(newSpecFixture(t, source))
			if err != nil {
				t.Fatal(err)
			}
			if ir.DomainType.Name != "Domain" || ir.Actions[0].Stages[0].Stmts[0].DomainMethod != "Decide" {
				t.Fatalf("embedded domain was not recorded: %+v / %+v", ir.DomainType, ir.Actions[0].Stages[0].Stmts)
			}
		})
	})
	t.Run("actor directive requires an explicit name", func(t *testing.T) {
		source := strings.Replace(minimalActor+basicAction, "//nerv:actor Sample", "//nerv:actor", 1)
		path := newSpecFixture(t, source)
		_, err := specgen.LoadAndValidate(path)
		diagnostics := assertDiagnostics(t, err, path, "SPEC001")
		line, col := anchorPosition(t, source, "//nerv:actor\n")
		if len(diagnostics) != 1 || diagnostics[0].Pos.Line != line || diagnostics[0].Pos.Col != col {
			t.Fatalf("bare actor diagnostic = %+v; want %s:%d:%d", diagnostics, path, line, col)
		}
		validIR, validErr := specgen.LoadAndValidate(newSpecFixture(t, minimalActor+basicAction))
		if validErr != nil {
			t.Fatal(validErr)
		}
		if validIR.ActorName != "Sample" {
			t.Fatalf("ActorName = %q; want Sample", validIR.ActorName)
		}
	})
}

func TestSpecParser_DependencyCompileErrors(t *testing.T) {
	t.Setenv("GOWORK", "off")
	source := strings.Replace(minimalActor+basicAction, "import spec", `import _ "github.com/lonegunmanb/nerv/specgenfixture/dep"`+"\nimport spec", 1)
	path := newSpecFixture(t, source)
	dep := filepath.Join(filepath.Dir(path), "dep", "dep.go")
	writeFixture(t, dep, "package dep\nfunc Bad() { _ = Missing }\n")
	_, err := specgen.LoadAndValidate(path)
	if err == nil || !strings.Contains(err.Error(), "Missing") {
		t.Fatalf("LoadAndValidate error = %v; want dependency error naming Missing", err)
	}
	writeFixture(t, dep, "package dep\nfunc Bad() { _ = 1 }\n")
	ir, err := specgen.LoadAndValidate(path)
	if err != nil || ir == nil {
		t.Fatalf("LoadAndValidate after repairing dependency = %v, %v; want valid IR", ir, err)
	}
}

func TestSpecParser_FieldMetadataAndBoundsRegressions(t *testing.T) {
	t.Setenv("GOWORK", "off")
	t.Run("inline ctrl field directives", func(t *testing.T) {
		inline := "    ctrl struct {\n        //tla:bound 8\n        //tla:default 2\n        Count int\n    }\n"
		source := strings.Replace(actionSource(""), "    ctrl Control\n", inline, 1)
		ir, err := specgen.LoadAndValidate(newSpecFixture(t, source))
		if err != nil {
			t.Fatal(err)
		}
		field := findControlField(t, ir.ControlFields, "Count")
		if field.Bound != 8 || field.DefaultVal != "2" {
			t.Fatalf("inline control field = %+v; want bound 8 and default 2", field)
		}
	})
	t.Run("aliased ctrl field directives", func(t *testing.T) {
		source := strings.Replace(minimalActor+basicAction, "    Ready bool", "    Ready bool\n    //tla:bound 8\n    Count int", 1)
		source = strings.Replace(source, "    ctrl Control\n", "    ctrl State\n", 1) + "\ntype State = Control\n"
		ir, err := specgen.LoadAndValidate(newSpecFixture(t, source))
		if err != nil {
			t.Fatal(err)
		}
		field := findControlField(t, ir.ControlFields, "Count")
		if field.Bound != 8 {
			t.Fatalf("aliased control field = %+v; want bound 8", field)
		}
	})
	t.Run("sibling control field diagnostic position", func(t *testing.T) {
		source := strings.Replace(minimalActor+basicAction, "type Control struct {\n    Ready bool\n}\n", "", 1)
		path := newSpecFixture(t, source)
		sibling := filepath.Join(filepath.Dir(path), "control.go")
		writeFixture(t, sibling, "package sample\n\ntype Control struct {\n    Ready bool\n    Count int\n}\n")
		_, err := specgen.LoadAndValidate(path)
		var validation *specgen.ValidationError
		if !errors.As(err, &validation) {
			t.Fatalf("error = %v; want *specgen.ValidationError", err)
		}
		for _, diagnostic := range validation.Diagnostics {
			if diagnostic.Code == "SPEC002" && filepath.Clean(diagnostic.Pos.File) == filepath.Clean(sibling) &&
				diagnostic.Pos.Line == 5 && diagnostic.Pos.Col == 5 {
				return
			}
		}
		t.Fatalf("want %s:5:5 [SPEC002], got %v", sibling, err)
	})
	t.Run("container field types and defaults", func(t *testing.T) {
		source := strings.Replace(minimalActor+basicAction, "    Ready bool", `    Ready bool
    //tla:bound 2
    Queue QueueIDs
    //tla:bound 2
    Labels map[string]bool
    //tla:bound 2
    //tla:default 3
    Count int`, 1) + "\ntype QueueIDs []string\n"
		ir, err := specgen.LoadAndValidate(newSpecFixture(t, source))
		if err != nil {
			t.Fatal(err)
		}
		queue := findControlField(t, ir.ControlFields, "Queue")
		if queue.Kind != specgen.FieldSeq || queue.GoType.Name != "QueueIDs" || queue.ElemType.Name != "string" ||
			queue.Bound != 2 || queue.DefaultVal != "nil" {
			t.Fatalf("Queue field = %+v", queue)
		}
		labels := findControlField(t, ir.ControlFields, "Labels")
		if labels.Kind != specgen.FieldMap || labels.KeyType.Name != "string" || labels.ElemType.Name != "bool" ||
			labels.Bound != 2 || labels.DefaultVal != "nil" {
			t.Fatalf("Labels field = %+v", labels)
		}
		count := findControlField(t, ir.ControlFields, "Count")
		if count.Bound != 2 || count.DefaultVal != "3" {
			t.Fatalf("explicit scalar default was not retained: %+v", count)
		}
	})
	t.Run("named bool and named string bounds", func(t *testing.T) {
		boolSource := strings.Replace(actionSource(""), "    Ready bool\n", "    Ready Enabled\n", 1) + "\ntype Enabled bool\n"
		ir, err := specgen.LoadAndValidate(newSpecFixture(t, boolSource))
		if err != nil {
			t.Fatal(err)
		}
		ready := findControlField(t, ir.ControlFields, "Ready")
		if ready.GoType.Name != "Enabled" || ready.Bound != 0 {
			t.Fatalf("named bool field = %+v; want Enabled without bound", ready)
		}
		stringSource := strings.Replace(actionSource(""), "    Ready bool\n", "    Ready Label\n", 1) + "\ntype Label string\n"
		path := newSpecFixture(t, stringSource)
		_, err = specgen.LoadAndValidate(path)
		assertDiagnostics(t, err, path, "SPEC002")
	})
}

func TestSpecParser_SwitchRegressions(t *testing.T) {
	t.Setenv("GOWORK", "off")
	t.Run("plain string switch requires default", func(t *testing.T) {
		source := strings.Replace(actionSource(`switch spec.Eval(s.business.Decide()) {}`), "Decide() Outcome", "Decide() string", 1)
		path := newSpecFixture(t, source)
		_, err := specgen.LoadAndValidate(path)
		assertDiagnostics(t, err, path, "SPEC003")
	})
	t.Run("plain string switch with default", func(t *testing.T) {
		source := strings.Replace(actionSource(`switch spec.Eval(s.business.Decide()) { default: return }`), "Decide() Outcome", "Decide() string", 1)
		if _, err := specgen.LoadAndValidate(newSpecFixture(t, source)); err != nil {
			t.Fatal(err)
		}
	})
	t.Run("imported enum coverage", func(t *testing.T) {
		source := strings.Replace(actionSource(`switch spec.Eval(s.business.Decide()) { case wire.Accepted: return }`), "import spec", `import wire "github.com/lonegunmanb/nerv/specgenfixture/api"`+"\nimport spec", 1)
		source = strings.Replace(source, "Decide() Outcome", "Decide() wire.Outcome", 1)
		path := newSpecFixture(t, source)
		writeFixture(t, filepath.Join(filepath.Dir(path), "api", "enum.go"), `package api
type Outcome string
const (Accepted Outcome = "accepted"; Deferred Outcome = "deferred")
`)
		_, err := specgen.LoadAndValidate(path)
		assertDiagnostics(t, err, path, "SPEC003")
	})
	t.Run("imported enum case binds by exact value", func(t *testing.T) {
		enumSource := `package api
type Outcome string
const (Selected Outcome = "selected"; Deferred Outcome = "deferred")
`
		build := func(declaration, label string) string {
			source := strings.Replace(actionSource(`switch spec.Eval(s.business.Decide()) { case `+label+`: s.ctrl.Ready = true; case wire.Deferred: s.ctrl.Ready = false }`), "import spec", `import wire "github.com/lonegunmanb/nerv/specgenfixture/api"`+"\nimport spec", 1)
			source = strings.Replace(source, "Decide() Outcome", "Decide() wire.Outcome", 1)
			if declaration == "" {
				return source
			}
			return source + "\n" + declaration + "\n"
		}
		invalidPath := newSpecFixture(t, build(`const Selected wire.Outcome = "rejected"`, "Selected"))
		writeFixture(t, filepath.Join(filepath.Dir(invalidPath), "api", "enum.go"), enumSource)
		requireFixtureCompiles(t, invalidPath)
		_, err := specgen.LoadAndValidate(invalidPath)
		var validation *specgen.ValidationError
		if !errors.As(err, &validation) || validation == nil {
			t.Fatalf("error = %v; want SPEC001 or SPEC003", err)
		}
		hasCaseDiagnostic := false
		for _, diagnostic := range validation.Diagnostics {
			hasCaseDiagnostic = hasCaseDiagnostic || diagnostic.Code == "SPEC001" || diagnostic.Code == "SPEC003"
		}
		if !hasCaseDiagnostic {
			t.Fatalf("diagnostics = %+v; want SPEC001 or SPEC003", validation.Diagnostics)
		}
		validPath := newSpecFixture(t, build("", "wire.Selected"))
		writeFixture(t, filepath.Join(filepath.Dir(validPath), "api", "enum.go"), enumSource)
		if _, err := specgen.LoadAndValidate(validPath); err != nil {
			t.Fatal(err)
		}
	})
	t.Run("equal-valued enum aliases count once", func(t *testing.T) {
		base := actionSource(`switch spec.Eval(s.business.Decide()) { case Accepted: return; case Deferred: return }`)
		base = strings.Replace(base, `Deferred Outcome = "deferred"`, `Deferred Outcome = "deferred"; LegacyAccepted = Accepted`, 1)
		for name, source := range map[string]string{
			"canonical cases": base,
			"alias case":      strings.Replace(base, "case Accepted:", "case LegacyAccepted:", 1),
		} {
			t.Run(name, func(t *testing.T) {
				if _, err := specgen.LoadAndValidate(newSpecFixture(t, source)); err != nil {
					t.Fatal(err)
				}
			})
		}
	})
	t.Run("enum case must bind to enum constant", func(t *testing.T) {
		source := actionSource(`Accepted := Deferred
switch spec.Eval(s.business.Decide()) { case Accepted: return; case Deferred: return }`)
		path := newSpecFixture(t, source)
		_, err := specgen.LoadAndValidate(path)
		diagnostics := assertDiagnostics(t, err, path, "SPEC001")
		line, col := anchorPosition(t, source, "case Accepted:")
		if len(diagnostics) != 1 || diagnostics[0].Pos.Line != line || diagnostics[0].Pos.Col != col+len("case ") {
			t.Fatalf("variable case diagnostic = %+v; want variable Accepted at %d:%d", diagnostics, line, col+len("case "))
		}
		valid := actionSource(`switch spec.Eval(s.business.Decide()) { case Accepted: return; case Deferred: return }`)
		if _, err := specgen.LoadAndValidate(newSpecFixture(t, valid)); err != nil {
			t.Fatalf("constant enum switch failed: %v", err)
		}
	})
	t.Run("malformed case preserves sibling diagnostics", func(t *testing.T) {
		source := actionSource(`switch spec.Eval(s.business.Decide()) {
case Accepted:
    go s.Require(true)
case Deferred:
    s.ctrl.Ready = true
    s.ScheduleReminder("retry", 1)
}`)
		path := newSpecFixture(t, source)
		requireFixtureCompiles(t, path)
		_, err := specgen.LoadAndValidate(path)
		diagnostics := assertDiagnostics(t, err, path, "SPEC001", "SPEC006")
		if len(diagnostics) != 2 {
			t.Fatalf("diagnostics = %+v; want SPEC001 and SPEC006", diagnostics)
		}
		anchors := map[string]string{
			"SPEC001": "go s.Require(true)",
			"SPEC006": `s.ScheduleReminder("retry", 1)`,
		}
		for _, diagnostic := range diagnostics {
			line, col := anchorPosition(t, source, anchors[diagnostic.Code])
			if diagnostic.Pos.Line != line || diagnostic.Pos.Col != col {
				t.Errorf("%s at %d:%d; want %d:%d: %s", diagnostic.Code, diagnostic.Pos.Line, diagnostic.Pos.Col, line, col, diagnostic.Message)
			}
		}
	})
	t.Run("invalid case label preserves sibling diagnostics", func(t *testing.T) {
		source := actionSource(`Accepted := Deferred
switch spec.Eval(s.business.Decide()) {
case Accepted:
    s.ctrl.Ready = true
case Deferred:
    s.ctrl.Ready = false
    s.ScheduleReminder("retry", 1)
}`)
		path := newSpecFixture(t, source)
		requireFixtureCompiles(t, path)
		_, err := specgen.LoadAndValidate(path)
		diagnostics := assertDiagnostics(t, err, path, "SPEC001", "SPEC006")
		if len(diagnostics) != 2 {
			t.Fatalf("diagnostics = %+v; want SPEC001 and SPEC006", diagnostics)
		}
		anchors := map[string]string{
			"SPEC001": "case Accepted:",
			"SPEC006": `s.ScheduleReminder("retry", 1)`,
		}
		for _, diagnostic := range diagnostics {
			line, col := anchorPosition(t, source, anchors[diagnostic.Code])
			if diagnostic.Code == "SPEC001" {
				col += len("case ")
			}
			if diagnostic.Pos.Line != line || diagnostic.Pos.Col != col {
				t.Errorf("%s at %d:%d; want %d:%d: %s", diagnostic.Code, diagnostic.Pos.Line, diagnostic.Pos.Col, line, col, diagnostic.Message)
			}
		}
	})
	t.Run("eval explicit arguments fail closed", func(t *testing.T) {
		for _, call := range []string{
			`spec.Eval(s.business.Decide(), (func() error { return nil })())`,
			`spec.EvalResp(s.business.Decide(), true)`,
		} {
			source := actionSource(`switch ` + call + ` { case Accepted: return; case Deferred: return }`)
			path := newSpecFixture(t, source)
			_, err := specgen.LoadAndValidate(path)
			assertDiagnostics(t, err, path, "SPEC001")
		}
	})
	t.Run("eval resp captures response and error", func(t *testing.T) {
		source := strings.Replace(actionSource(`switch spec.EvalResp(s.business.Decide()) { case Accepted: return; case Deferred: return }`), "Decide() Outcome", "Decide() (Outcome, bool, error)", 1)
		ir, err := specgen.LoadAndValidate(newSpecFixture(t, source))
		if err != nil {
			t.Fatal(err)
		}
		stmt := ir.Actions[0].Stages[0].Stmts[0]
		if stmt.Kind != specgen.StmtDomainEvalSwitch || !stmt.HasResp || !stmt.HasError || stmt.ResultEnumType.Name != "Outcome" {
			t.Fatalf("EvalResp statement = %+v", stmt)
		}
	})
	t.Run("domain response matches capture identity", func(t *testing.T) {
		loadPositiveIR(t)
		source := strings.Replace(positiveActor, "WithReply(string) (Outcome, dto.Reply)", "WithReply(string) (Outcome, *dto.Reply)", 1)
		path := newSpecFixture(t, source)
		writeFixture(t, filepath.Join(filepath.Dir(path), "api", "wire.go"), fixtureWire)
		requireFixtureCompiles(t, path)
		_, err := specgen.LoadAndValidate(path)
		diagnostics := assertDiagnostics(t, err, path, "SPEC001")
		line, col := anchorPosition(t, source, "spec.DomainResp[dto.Reply]()")
		if len(diagnostics) != 1 || diagnostics[0].Pos.Line != line || diagnostics[0].Pos.Col != col {
			t.Fatalf("DomainResp diagnostic = %+v; want %s:%d:%d", diagnostics, path, line, col)
		}
	})
	t.Run("domain response requires eval resp scope", func(t *testing.T) {
		source := minimalActor + `
//nerv:rpc
func (s *Sample) Run() (bool, error) { return spec.DomainResp[bool](), nil }
`
		path := newSpecFixture(t, source)
		_, err := specgen.LoadAndValidate(path)
		assertDiagnostics(t, err, path, "SPEC001")
		valid := strings.Replace(actionSource(`switch spec.EvalResp(s.business.Decide()) { case Accepted: return spec.DomainResp[bool](), nil; case Deferred: return spec.DomainResp[bool](), nil }
return false, nil`), "Decide() Outcome", "Decide() (Outcome, bool, error)", 1)
		valid = strings.Replace(valid, "func (s *Sample) Run() {", "func (s *Sample) Run() (bool, error) {", 1)
		ir, validErr := specgen.LoadAndValidate(newSpecFixture(t, valid))
		if validErr != nil {
			t.Fatal(validErr)
		}
		stmt := ir.Actions[0].Stages[0].Stmts[0]
		if !stmt.HasResp || !stmt.HasError || len(stmt.Cases) != 2 {
			t.Fatalf("EvalResp switch = %+v", stmt)
		}
		for _, c := range stmt.Cases {
			resp := c.Body[0].Resp
			if resp.Kind != specgen.ExprDomainResp || resp.TypeArg.Name != "bool" {
				t.Fatalf("DomainResp branch = %+v", c.Body)
			}
		}
	})
}

func TestSpecParser_BareRequestRestrictedToDomainArgs(t *testing.T) {
	t.Setenv("GOWORK", "off")
	t.Run("bare bool request rejected in guard", func(t *testing.T) {
		source := strings.Replace(timeoutContractFixture, "func (s *Sample) Nudge() {", "func (s *Sample) Nudge(req bool) {\n    s.Require(req)", 1)
		path := newSpecFixture(t, source)
		requireFixtureCompiles(t, path)
		_, err := specgen.LoadAndValidate(path)
		diags := assertDiagnostics(t, err, path, "SPEC001")
		if len(diags) != 1 || !strings.Contains(diags[0].Message, "bare request is only supported as a domain evaluation argument") {
			t.Fatalf("bare request diagnostics = %+v", diags)
		}
	})
	t.Run("struct request remains accepted by domain eval", func(t *testing.T) {
		path := newSpecFixture(t, timeoutContractFixture)
		requireFixtureCompiles(t, path)
		ir, err := specgen.LoadAndValidate(path)
		if err != nil {
			t.Fatal(err)
		}
		if _, _, err := specgen.GenerateTLA(ir); err != nil {
			t.Fatalf("GenerateTLA for struct domain request: %v", err)
		}
	})
}

func TestSpecParser_ExpressionAndSignatureRegressions(t *testing.T) {
	t.Setenv("GOWORK", "off")
	t.Run("explicit generic markers lower identically", func(t *testing.T) {
		baseline, baselinePath := loadPositiveIR(t)
		genericSource := strings.NewReplacer(
			"spec.PinID(", "spec.PinID[string](",
			"spec.SetAdd(", "spec.SetAdd[string](",
			"spec.MapDel(", "spec.MapDel[string, Outcome](",
			"spec.SetLen(", "spec.SetLen[string](",
			"spec.Eval(", "spec.Eval[Outcome](",
			"spec.EvalResp(", "spec.EvalResp[Outcome, dto.Reply](",
		).Replace(positiveActor)
		genericPath := newSpecFixture(t, genericSource)
		writeFixture(t, filepath.Join(filepath.Dir(genericPath), "api", "wire.go"), fixtureWire)
		generic, err := specgen.LoadAndValidate(genericPath)
		if err != nil {
			t.Fatal(err)
		}
		assertActorMetadata(t, baseline, baselinePath)
		assertRunStages(t, findAction(t, generic, "Run"))
		normalizeIRPositions(baseline)
		normalizeIRPositions(generic)
		if !reflect.DeepEqual(baseline, generic) {
			t.Fatalf("generic markers changed IR:\nwant %+v\ngot  %+v", baseline, generic)
		}
	})
	t.Run("expression bindings use go/types identity", func(t *testing.T) {
		t.Run("shadowed predeclared literal", func(t *testing.T) {
			ir, err := specgen.LoadAndValidate(newSpecFixture(t, actionSource(`true := false; s.ctrl.Ready = true`)))
			if err != nil {
				t.Fatal(err)
			}
			value := ir.Actions[0].Stages[0].Stmts[1].Value
			if value.Kind != specgen.ExprLocalVar || value.Name != "true" {
				t.Fatalf("shadowed literal lowered as %+v; want local variable", value)
			}
		})
		cases := []struct{ name, source string }{
			{"package global guard", actionSource(`s.Require(enabled); s.ctrl.Ready = true`) + "\nvar enabled bool\n"},
			{"foreign marker context", actionSource(`other.Require(false)`) + "\nvar other spec.Ctx\n"},
			{"private control field", strings.Replace(actionSource(`s.ctrl.hidden = true`), "    Ready bool", "    Ready bool\n    hidden bool", 1)},
			{"shadowed actor receiver", minimalActor + `
type Other struct { ctrl Control }
//nerv:rpc
func (s *Sample) Run(req struct{ Other Other }) {
    if s.ctrl.Ready { s := req.Other; s.ctrl.Ready = true }
}
`},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				path := newSpecFixture(t, tc.source)
				_, err := specgen.LoadAndValidate(path)
				assertDiagnostics(t, err, path, "SPEC001")
			})
		}
	})
	t.Run("channel receive is rejected", func(t *testing.T) {
		source := minimalActor + `
//nerv:rpc
func (s *Sample) Run(req struct{ Ready <-chan bool }) {
    s.Require(<-req.Ready)
}
`
		path := newSpecFixture(t, source)
		_, err := specgen.LoadAndValidate(path)
		diagnostics := assertDiagnostics(t, err, path, "SPEC001")
		line, col := anchorPosition(t, source, "<-req.Ready")
		if len(diagnostics) != 1 || diagnostics[0].Pos.Line != line || diagnostics[0].Pos.Col != col {
			t.Fatalf("receive diagnostic = %+v; want %s:%d:%d", diagnostics, path, line, col)
		}
	})
	t.Run("supported unary guard still parses", func(t *testing.T) {
		source := minimalActor + `
//nerv:rpc
func (s *Sample) Run(req struct{ Ready bool }) {
    s.Require(!req.Ready)
}
`
		ir, err := specgen.LoadAndValidate(newSpecFixture(t, source))
		if err != nil {
			t.Fatal(err)
		}
		cond := ir.Actions[0].Stages[0].Stmts[0].Cond
		if cond.Kind != specgen.ExprUnary || cond.Op != "!" || cond.Left == nil || cond.Left.Kind != specgen.ExprReqField {
			t.Fatalf("unary guard = %+v", cond)
		}
	})
	t.Run("action signatures and returns", func(t *testing.T) {
		invalid := []struct{ name, action string }{
			{"multiple inputs", `func (s *Sample) Run(first, second bool) { s.ctrl.Ready = second }`},
			{"non-error second result", `func (s *Sample) Run() (bool, bool) { return true, false }`},
			{"naked named return", `func (s *Sample) Run() (ok bool) { return }`},
		}
		for _, tc := range invalid {
			t.Run(tc.name, func(t *testing.T) {
				source := minimalActor + "\n//nerv:rpc\n" + tc.action + "\n"
				path := newSpecFixture(t, source)
				_, err := specgen.LoadAndValidate(path)
				assertDiagnostics(t, err, path, "SPEC001")
			})
		}
		source := minimalActor + `
//nerv:rpc
func (s *Sample) Run() (string, error) {
    s.ctrl.Ready = true
    return "ok", nil
}
`
		ir, err := specgen.LoadAndValidate(newSpecFixture(t, source))
		if err != nil {
			t.Fatal(err)
		}
		action := findAction(t, ir, "Run")
		stmts := action.Stages[0].Stmts
		ret := stmts[len(stmts)-1]
		if action.RespType.Name != "string" || action.ReqType != (specgen.TypeRef{}) || ret.Kind != specgen.StmtReturn ||
			ret.Resp.Kind != specgen.ExprLitString || ret.Resp.StrVal != "ok" || ret.Err.Kind != specgen.ExprLitNil {
			t.Fatalf("supported response/error action = %+v / %+v", action, ret)
		}
	})
}

func TestSpecParser_EffectsAndScopeRegressions(t *testing.T) {
	t.Setenv("GOWORK", "off")
	t.Run("branch local does not collide with pinned local", func(t *testing.T) {
		source := actionSource(`s.SingleFlight()
if s.ctrl.Ready { id := "old"; s.ctrl.Ready = id != "" }
s.remote.Send("first")
id := spec.PinID("new")
s.remote.Send(id)
s.Require(id == "new")
s.ctrl.Ready = false`)
		if _, err := specgen.LoadAndValidate(newSpecFixture(t, source)); err != nil {
			t.Fatal(err)
		}
	})
	t.Run("effects result crossing a later cut", func(t *testing.T) {
		source := strings.Replace(actionSource(`s.SingleFlight(); reply := s.remote.Read(); s.remote.Send("next"); s.Require(reply != ""); s.ctrl.Ready = true`), "Send(string)", "Send(string); Read() string", 1)
		path := newSpecFixture(t, source)
		_, err := specgen.LoadAndValidate(path)
		assertDiagnostics(t, err, path, "SPEC004")
	})
	t.Run("effects error capture names", func(t *testing.T) {
		custom := strings.Replace(actionSource(`reply, sendErr := s.remote.Send("job"); s.Require(sendErr == nil && reply != ""); s.ctrl.Ready = true`), "Send(string)", "Send(string) (string, error)", 1)
		path := newSpecFixture(t, custom)
		_, err := specgen.LoadAndValidate(path)
		assertDiagnostics(t, err, path, "SPEC001")
		standard := strings.Replace(actionSource(`reply, err := s.remote.Send("job"); s.Require(err == nil && reply != ""); s.ctrl.Ready = true`), "Send(string)", "Send(string) (string, error)", 1)
		ir, err := specgen.LoadAndValidate(newSpecFixture(t, standard))
		if err != nil {
			t.Fatal(err)
		}
		stages := findAction(t, ir, "Run").Stages
		if len(stages) < 2 || stages[0].CutStmt == nil || stages[0].CutStmt.VarName != "reply" || !stages[0].CutStmt.HasError {
			t.Fatalf("effects capture stages = %+v", stages)
		}
	})
	t.Run("variadic effects expansion", func(t *testing.T) {
		expanded := strings.Replace(minimalActor+`
//nerv:rpc
func (s *Sample) Run(req struct{ Names []string }) {
    s.remote.Send(req.Names...)
}
`, "Send(string)", "Send(...string)", 1)
		path := newSpecFixture(t, expanded)
		_, err := specgen.LoadAndValidate(path)
		assertDiagnostics(t, err, path, "SPEC001")
		explicit := strings.Replace(minimalActor+`
//nerv:rpc
func (s *Sample) Run() {
    s.remote.Send("a", "b")
}
`, "Send(string)", "Send(...string)", 1)
		ir, err := specgen.LoadAndValidate(newSpecFixture(t, explicit))
		if err != nil {
			t.Fatal(err)
		}
		cut := ir.Actions[0].Stages[0].CutStmt
		if cut == nil || cut.EffectsMethod != "Send" || len(cut.Args) != 2 ||
			cut.Args[0].StrVal != "a" || cut.Args[1].StrVal != "b" {
			t.Fatalf("explicit variadic call = %+v", cut)
		}
	})
}

func TestSpecParser_WakeAndStageShapeRegressions(t *testing.T) {
	t.Setenv("GOWORK", "off")
	t.Run("disconnected wake cycle is unreachable", func(t *testing.T) {
		source := minimalActor + basicAction + `
//nerv:rpc
//nerv:trigger=wake
func (s *Sample) First() { s.WakeSelf("Second", "retry") }
//nerv:rpc
//nerv:trigger=wake
func (s *Sample) Second() { s.WakeSelf("First", "retry") }
`
		path := newSpecFixture(t, source)
		_, err := specgen.LoadAndValidate(path)
		diagnostics := assertDiagnostics(t, err, path, "SPEC007")
		var foundFirst, foundSecond bool
		for _, diagnostic := range diagnostics {
			foundFirst = foundFirst || strings.Contains(diagnostic.Message, `"First"`)
			foundSecond = foundSecond || strings.Contains(diagnostic.Message, `"Second"`)
		}
		if len(diagnostics) != 2 || !foundFirst || !foundSecond {
			t.Fatalf("wake cycle diagnostics = %+v; want unreachable First and Second", diagnostics)
		}
	})
	t.Run("rpc wake makes cycle reachable", func(t *testing.T) {
		source := minimalActor + `
//nerv:rpc
func (s *Sample) Run() { s.WakeSelf("First", "start") }
//nerv:rpc
//nerv:trigger=wake
func (s *Sample) First() { s.WakeSelf("Second", "retry") }
//nerv:rpc
//nerv:trigger=wake
func (s *Sample) Second() { s.WakeSelf("First", "retry") }
`
		if _, err := specgen.LoadAndValidate(newSpecFixture(t, source)); err != nil {
			t.Fatal(err)
		}
	})
	t.Run("direct IR stage shape", func(t *testing.T) {
		path := newSpecFixture(t, actionSource(`s.remote.Send("job")`))
		ir, err := specgen.ParseSpecFile(path)
		if err != nil {
			t.Fatal(err)
		}
		stage := &ir.Actions[0].Stages[0]
		stage.Stmts = append(stage.Stmts, *stage.CutStmt)
		stage.CutStmt = nil
		stage.CutReason = specgen.CutEndOfTurn
		assertDiagnostics(t, specgen.ValidateIR(ir), path, "SPEC006")
		mismatchPath := newSpecFixture(t, actionSource(`s.remote.Send("job")`))
		mismatchIR, err := specgen.ParseSpecFile(mismatchPath)
		if err != nil {
			t.Fatal(err)
		}
		mismatchIR.Actions[0].Stages[0].CutReason = specgen.CutWakeSelf
		assertDiagnostics(t, specgen.ValidateIR(mismatchIR), mismatchPath, "SPEC006")
	})
}

func loadPositiveIR(t *testing.T) (*specgen.ActorSpecIR, string) {
	t.Helper()
	path := newSpecFixture(t, positiveActor)
	writeFixture(t, filepath.Join(filepath.Dir(path), "api", "wire.go"), fixtureWire)
	ir, err := specgen.LoadAndValidate(path)
	if err != nil {
		t.Fatal(err)
	}
	return ir, path
}

func findControlField(t *testing.T, fields []specgen.FieldIR, name string) specgen.FieldIR {
	t.Helper()
	for _, field := range fields {
		if field.Name == name {
			return field
		}
	}
	t.Fatalf("control field %q missing from %+v", name, fields)
	return specgen.FieldIR{}
}

func anchorPosition(t *testing.T, source, anchor string) (int, int) {
	t.Helper()
	index := strings.Index(source, anchor)
	if index < 0 {
		t.Fatalf("anchor %q missing from source", anchor)
	}
	line := strings.Count(source[:index], "\n") + 1
	return line, index - strings.LastIndex(source[:index], "\n")
}

func normalizeIRPositions(ir *specgen.ActorSpecIR) {
	ir.SourceFile = ""
	for i := range ir.ControlFields {
		ir.ControlFields[i].Pos = specgen.SourcePos{}
	}
	for i := range ir.Actions {
		action := &ir.Actions[i]
		action.Pos = specgen.SourcePos{}
		for j := range action.Stages {
			stage := &action.Stages[j]
			for k := range stage.Stmts {
				normalizeStmtPositions(&stage.Stmts[k])
			}
			if stage.CutStmt != nil {
				normalizeStmtPositions(stage.CutStmt)
			}
		}
	}
	for i := range ir.Invariants {
		normalizePropertyPositions(&ir.Invariants[i])
	}
	for i := range ir.Liveness {
		normalizePropertyPositions(&ir.Liveness[i])
	}
}

func normalizePropertyPositions(prop *specgen.PropertyIR) {
	prop.Pos = specgen.SourcePos{}
	normalizeExprPositions(&prop.Expr)
}

func normalizeStmtPositions(stmt *specgen.StmtIR) {
	stmt.Pos = specgen.SourcePos{}
	normalizeExprPositions(&stmt.Cond)
	normalizeExprPositions(&stmt.Value)
	normalizeExprPositions(&stmt.Key)
	normalizeExprPositions(&stmt.TTL)
	normalizeExprPositions(&stmt.TargetID)
	normalizeExprPositions(&stmt.Resp)
	normalizeExprPositions(&stmt.Err)
	for i := range stmt.Args {
		normalizeExprPositions(&stmt.Args[i])
	}
	for i := range stmt.KV {
		normalizeExprPositions(&stmt.KV[i].Value)
	}
	for i := range stmt.Then {
		normalizeStmtPositions(&stmt.Then[i])
	}
	for i := range stmt.Else {
		normalizeStmtPositions(&stmt.Else[i])
	}
	for i := range stmt.Cases {
		clause := &stmt.Cases[i]
		clause.Pos = specgen.SourcePos{}
		for j := range clause.Body {
			normalizeStmtPositions(&clause.Body[j])
		}
	}
}

func normalizeExprPositions(expr *specgen.ExprIR) {
	expr.Pos = specgen.SourcePos{}
	if expr.Left != nil {
		normalizeExprPositions(expr.Left)
	}
	if expr.Right != nil {
		normalizeExprPositions(expr.Right)
	}
	for i := range expr.Args {
		normalizeExprPositions(&expr.Args[i])
	}
}
