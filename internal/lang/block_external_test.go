package lang_test

import (
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/hashicorp/hcl/v2"
	"github.com/lonegunmanb/golden"
	"github.com/lonegunmanb/nerv/internal/lang"
	"github.com/lonegunmanb/nerv/internal/spi"
	"github.com/zclconf/go-cty/cty"
	"github.com/zclconf/go-cty/cty/function"
	"github.com/zclconf/go-cty/cty/function/stdlib"
)

const externalFilename = "external.nerv.hcl"

func externalAttr(name string, typ cty.Type) lang.AttrSchema {
	return lang.AttrSchema{Name: name, Type: typ, Required: true}
}

func externalSchema(kind lang.BlockKind, provider, typeName string, attrs ...lang.AttrSchema) lang.BlockSchema {
	out := lang.BlockSchema{Kind: kind, Provider: provider, TypeName: typeName,
		Execution: spi.ExecutionPureNetworkIO, Attributes: make(map[string]lang.AttrSchema)}
	for _, attr := range attrs {
		out.Attributes[attr.Name] = attr
	}
	return out
}

func externalRegistry(t *testing.T) *lang.SchemaRegistry {
	t.Helper()
	repo := externalAttr("repo", cty.String)
	issue := externalSchema(lang.KindSignal, "github", "github_issue_event", repo)
	issue.Outputs = map[string]cty.Type{"number": cty.Number, "title": cty.String}
	status := externalSchema(lang.KindSignal, "sofa", "sofa_run_event", lang.AttrSchema{Name: "run_id", Type: cty.String})
	status.Outputs = map[string]cty.Type{"status": cty.String}
	choice := externalSchema(lang.KindJudge, "typesafe", "typesafe_choice", externalAttr("text", cty.String),
		externalAttr("options", cty.List(cty.String)), externalAttr("criteria", cty.String))
	choice.OutputAnswers = map[string]lang.AnswerKind{"answer": lang.AnswerClass}
	draft := externalSchema(lang.KindTask, "github", "github_skill_draft", externalAttr("skill_file", cty.String),
		externalAttr("read_repo", cty.String), externalAttr("issue_number", cty.Number))
	draft.Execution, draft.MaxTimeout = spi.ExecutionComplexOffload, 120*time.Second
	comment := externalSchema(lang.KindReflex, "github", "github_issue_comment", repo,
		externalAttr("issue_number", cty.Number), externalAttr("body", cty.String))
	comment.Idempotency = spi.IdempotencyIdempotent
	merge := externalSchema(lang.KindReflex, "github", "github_merge_pr", repo,
		externalAttr("pr_number", cty.Number), externalAttr("expected_head_sha", cty.String),
		externalAttr("verify_labels", cty.List(cty.String)), externalAttr("merge_method", cty.String))
	merge.Idempotency = spi.IdempotencyReconcilable
	noul := externalSchema(lang.KindJudge, "typesafe", "typesafe_noul", externalAttr("text", cty.String),
		externalAttr("questions", cty.Map(cty.String)))
	bundle := externalSchema(lang.KindReflex, "nib", "nib_run_task", externalAttr("payload", cty.String))
	bundle.Execution, bundle.Idempotency = spi.ExecutionComplexOffload, spi.IdempotencyNonReplayable
	chain := externalSchema(lang.KindReflex, "sofa", "sofa_new_run", externalAttr("plan_file", cty.String),
		externalAttr("envs", cty.Map(cty.String)))
	chain.Idempotency = spi.IdempotencyIdempotent
	reg := lang.NewSchemaRegistry()
	for _, schema := range []lang.BlockSchema{issue, status, choice, draft, comment, merge, noul, bundle, chain} {
		registerExternalSchema(t, reg, schema)
	}
	return reg
}

func registerExternalSchema(t *testing.T, reg *lang.SchemaRegistry, schema lang.BlockSchema) {
	t.Helper()
	if err := reg.Register(schema); err != nil {
		t.Fatalf("register fixture schema %s/%s: %v", schema.Kind, schema.TypeName, err)
	}
}

func loadExternalFixture(t *testing.T, src string, wantBlocks int) (lang.LoadedConfig, []lang.ProviderBlock) {
	t.Helper()
	loaded, diags, err := lang.LoadSourceBytes(externalFilename, []byte(src))
	requireLoaded(t, diags, err)
	if len(loaded.Blocks) != wantBlocks {
		t.Fatalf("fixture loaded %d blocks, want %d", len(loaded.Blocks), wantBlocks)
	}
	providers, diags := lang.DecodeProviderBlocks(loaded.Blocks)
	if diags.HasErrors() {
		t.Fatalf("fixture provider diagnostics: %s", diags.Error())
	}
	return loaded, providers
}

// The external blocks below sample the triage, SLA, merge, EUV, and supplier
// examples in v2.3 §§5.1–5.5. The provider-free chain is exercised separately.
const externalExamples = `provider "github" { alias = "secondary" }

signal "github_issue_event" "incoming" {
  repo = "lonegunmanb/sofa"
}
signal "sofa_run_event" "run_status" {}

judge "typesafe_choice" "triage_kind" {
  on = signal.github_issue_event.incoming
  when = self.event.action == "opened"
  model = "jev-2026-11-03"
  text = "${self.event.title}\n\n${self.event.body}"
  options = ["bug_report", "question", "feature_request", "other"]
  criteria = file("./skills/triage-criteria/SKILL.md")
}
task "github_skill_draft" "draft_reply" {
  on = judge.typesafe_choice.triage_kind.completed
  when = local.triage_route != "needs_human"
  skill_file = local.handler_skills[local.triage_route]
  read_repo = "lonegunmanb/sofa"
  issue_number = self.event.number
  timeout = "90s"
}
reflex "github_issue_comment" "post_advice" {
  provider = provider.github.secondary
  on = task.github_skill_draft.draft_reply.succeeded
  repo = "lonegunmanb/sofa"
  issue_number = self.result.issue_number
  body = self.result.reply_markdown
  require {
    condition = gate.issue_tracker[self.result.issue_number].open
    unchanged = [gate.issue_tracker[self.result.issue_number].title, gate.issue_tracker[self.result.issue_number].body]
  }
}
reflex "github_issue_comment" "notify_sla_delay" {
  on = timeout.sofa_delivery_overdue.expired
  repo = "lonegunmanb/sofa"
  issue_number = gate.sofa_run_sla.issue_number
  body = "Run ${self.key} overdue"
  require {
    condition = gate.sofa_run_sla.in_progress
  }
}
reflex "github_merge_pr" "merge_non_critical" {
  on = rising(gate.pr_auto_merge.ready)
  repo = "lonegunmanb/sofa"
  pr_number = self.key
  expected_head_sha = gate.pr_auto_merge.head_sha
  verify_labels = ["非关键路径"]
  merge_method = "squash"
  require {
    condition = gate.pr_auto_merge.ready
    unchanged = [gate.pr_auto_merge.head_sha]
  }
}
judge "typesafe_noul" "euv_wire_eval" {
  on = signal.jin10_flash.wire
  text = self.event.content
  questions = { relates_to_euv_core = "Is this evidence about EUV optics?" }
}
reflex "nib_run_task" "generate_customs_bundle" {
  on = rising(gate.supplier_order.transit_blocked)
  payload = jsonencode({ image = "customs-packager:v1.4" })
  require {
    condition = gate.supplier_order.transit_blocked
    unchanged = [gate.supplier_order.carrier_status]
  }
}
`

type externalWant struct {
	address, provider, on, when, model string
	timeout                            time.Duration
	attrs                              map[string]string
	condition                          string
	unchanged                          []string
}

func externalExampleWants() []externalWant {
	return []externalWant{
		{address: "signal.github_issue_event.incoming", provider: "provider.github", attrs: map[string]string{"repo": `"lonegunmanb/sofa"`}},
		{address: "signal.sofa_run_event.run_status", provider: "provider.sofa"},
		{address: "judge.typesafe_choice.triage_kind", provider: "provider.typesafe", on: "signal.github_issue_event.incoming",
			when: `self.event.action == "opened"`, model: "jev-2026-11-03", attrs: map[string]string{
				"text": `"${self.event.title}\n\n${self.event.body}"`, "options": `["bug_report", "question", "feature_request", "other"]`,
				"criteria": `file("./skills/triage-criteria/SKILL.md")`}},
		{address: "task.github_skill_draft.draft_reply", provider: "provider.github", on: "judge.typesafe_choice.triage_kind.completed",
			when: `local.triage_route != "needs_human"`, timeout: 90 * time.Second, attrs: map[string]string{
				"skill_file": "local.handler_skills[local.triage_route]", "read_repo": `"lonegunmanb/sofa"`, "issue_number": "self.event.number"}},
		{address: "reflex.github_issue_comment.post_advice", provider: "provider.github.secondary", on: "task.github_skill_draft.draft_reply.succeeded",
			attrs:     map[string]string{"repo": `"lonegunmanb/sofa"`, "issue_number": "self.result.issue_number", "body": "self.result.reply_markdown"},
			condition: "gate.issue_tracker[self.result.issue_number].open",
			unchanged: []string{"gate.issue_tracker[self.result.issue_number].title", "gate.issue_tracker[self.result.issue_number].body"}},
		{address: "reflex.github_issue_comment.notify_sla_delay", provider: "provider.github", on: "timeout.sofa_delivery_overdue.expired",
			attrs:     map[string]string{"repo": `"lonegunmanb/sofa"`, "issue_number": "gate.sofa_run_sla.issue_number", "body": `"Run ${self.key} overdue"`},
			condition: "gate.sofa_run_sla.in_progress"},
		{address: "reflex.github_merge_pr.merge_non_critical", provider: "provider.github", on: "rising(gate.pr_auto_merge.ready)",
			attrs: map[string]string{"repo": `"lonegunmanb/sofa"`, "pr_number": "self.key", "expected_head_sha": "gate.pr_auto_merge.head_sha",
				"verify_labels": `["非关键路径"]`, "merge_method": `"squash"`},
			condition: "gate.pr_auto_merge.ready", unchanged: []string{"gate.pr_auto_merge.head_sha"}},
		{address: "judge.typesafe_noul.euv_wire_eval", provider: "provider.typesafe", on: "signal.jin10_flash.wire",
			attrs: map[string]string{"text": "self.event.content", "questions": `{ relates_to_euv_core = "Is this evidence about EUV optics?" }`}},
		{address: "reflex.nib_run_task.generate_customs_bundle", provider: "provider.nib", on: "rising(gate.supplier_order.transit_blocked)",
			attrs:     map[string]string{"payload": `jsonencode({ image = "customs-packager:v1.4" })`},
			condition: "gate.supplier_order.transit_blocked", unchanged: []string{"gate.supplier_order.carrier_status"}},
	}
}

func TestDecodeExternalBlocks_Examples(t *testing.T) {
	t.Parallel()
	loaded, providers := loadExternalFixture(t, externalExamples, 10)
	reg := externalRegistry(t)
	if len(providers) != 1 || providers[0].Address() != "provider.github.secondary" {
		t.Fatalf("fixture provider binding: %v", providers)
	}
	for _, fixture := range []struct {
		index int
		attr  string
	}{{3, "criteria"}, {9, "payload"}} {
		expr := loaded.Blocks[fixture.index].Attributes()[fixture.attr].Expr
		if _, exprDiags := expr.Value(nil); len(expr.Variables()) != 0 || !exprDiags.HasErrors() {
			t.Fatalf("fixture %s must call a function without variables and fail without an evaluation context", fixture.attr)
		}
	}
	got, diags := lang.DecodeExternalBlocks(loaded.Blocks, providers, reg)
	assertExternalResults(t, loaded, reg, got, diags, externalExampleWants())
	assertDeferredExternalValues(t, got)
}

func TestDecodeExternalBlocks_MixedInput(t *testing.T) {
	t.Parallel()
	const source = `locals { waiting = true }
timeout "overdue" {
  while = local.waiting
  after = "5m"
}
` + validIssue
	loaded, providers := loadExternalFixture(t, source, 3)
	findExternalFixtureBlock(t, loaded.Blocks, []string{"local", "", "waiting"})
	findExternalFixtureBlock(t, loaded.Blocks, []string{"timeout", "overdue"})
	findExternalFixtureBlock(t, loaded.Blocks, []string{"signal", "github_issue_event", "incoming"})
	reg := externalRegistry(t)
	got, diags := lang.DecodeExternalBlocks(loaded.Blocks, providers, reg)
	assertExternalResults(t, loaded, reg, got, diags, []externalWant{
		{address: "signal.github_issue_event.incoming", provider: "provider.github", attrs: map[string]string{"repo": `"demo/repo"`}},
	})
}

func TestDecodeExternalBlocks_SignalExecutionMetadata(t *testing.T) {
	t.Parallel()
	const source = validIssue + "\n" + `signal "fixture_sdk_event" "incoming" {}`
	loaded, providers := loadExternalFixture(t, source, 2)
	reg := externalRegistry(t)
	sdk := externalSchema(lang.KindSignal, "fixture", "fixture_sdk_event")
	sdk.Execution = spi.ExecutionComplexOffload
	sdk.Outputs = map[string]cty.Type{"count": cty.Number}
	registerExternalSchema(t, reg, sdk)
	got, diags := lang.DecodeExternalBlocks(loaded.Blocks, providers, reg)
	if diags.HasErrors() {
		t.Fatalf("unexpected external diagnostics: %s", diags.Error())
	}
	byAddress := indexExternalResults(t, got)
	if len(byAddress) != 2 {
		t.Fatalf("decoded %d external blocks, want 2", len(byAddress))
	}
	for _, want := range []struct {
		address   string
		execution spi.ExecutionClass
		outputs   map[string]cty.Type
	}{
		{"signal.github_issue_event.incoming", spi.ExecutionPureNetworkIO, map[string]cty.Type{"number": cty.Number, "title": cty.String}},
		{"signal.fixture_sdk_event.incoming", spi.ExecutionComplexOffload, map[string]cty.Type{"count": cty.Number}},
	} {
		block, ok := byAddress[want.address]
		if !ok || block.Schema.Execution != want.execution || !reflect.DeepEqual(block.Schema.Outputs, want.outputs) {
			t.Errorf("%s: present = %t, execution = %q, outputs = %#v; want %q, %#v",
				want.address, ok, block.Schema.Execution, block.Schema.Outputs, want.execution, want.outputs)
		}
	}
}

func assertDeferredExternalValues(t *testing.T, got lang.ExternalBlocks) {
	t.Helper()
	byAddress := indexExternalResults(t, got)
	file := function.New(&function.Spec{
		Params: []function.Parameter{{Name: "path", Type: cty.String}},
		Type:   function.StaticReturnType(cty.String),
		Impl: func(args []cty.Value, _ cty.Type) (cty.Value, error) {
			return cty.StringVal("fixture:" + args[0].AsString()), nil
		},
	})
	ctx := &hcl.EvalContext{
		Functions: map[string]function.Function{"file": file, "jsonencode": stdlib.JSONEncodeFunc},
		Variables: map[string]cty.Value{"self": cty.ObjectVal(map[string]cty.Value{
			"event": cty.ObjectVal(map[string]cty.Value{"number": cty.NumberIntVal(42)}),
		})},
	}
	for _, tc := range []struct {
		expr hcl.Expression
		want cty.Value
	}{
		{byAddress["judge.typesafe_choice.triage_kind"].Attrs["criteria"], cty.StringVal("fixture:./skills/triage-criteria/SKILL.md")},
		{byAddress["reflex.nib_run_task.generate_customs_bundle"].Attrs["payload"], cty.StringVal(`{"image":"customs-packager:v1.4"}`)},
		{byAddress["task.github_skill_draft.draft_reply"].Attrs["issue_number"], cty.NumberIntVal(42)},
	} {
		val, diags := tc.expr.Value(ctx)
		if diags.HasErrors() || !val.RawEquals(tc.want) {
			t.Errorf("deferred expression evaluated to %v, want %v; %v", val, tc.want, diags)
		}
	}
}

func assertExternalResults(t *testing.T, loaded lang.LoadedConfig, reg *lang.SchemaRegistry, blocks lang.ExternalBlocks, diags hcl.Diagnostics, wants []externalWant) {
	t.Helper()
	if diags.HasErrors() {
		t.Fatalf("unexpected external diagnostics: %s", diags.Error())
	}
	byAddress := indexExternalResults(t, blocks)
	if len(byAddress) != len(wants) {
		t.Fatalf("decoded %d external blocks, want %d: %v", len(byAddress), len(wants), byAddress)
	}
	for _, want := range wants {
		got, ok := byAddress[want.address]
		if !ok {
			t.Fatalf("missing external address %q", want.address)
		}
		id := strings.Split(want.address, ".")
		if string(got.Kind) != id[0] || got.TypeName != id[1] || got.Name != id[2] || got.Provider != want.provider {
			t.Errorf("%s: got identity %q/%q/%q, provider %q; want provider %q", want.address, got.Kind, got.TypeName, got.Name, got.Provider, want.provider)
		}
		parsed := findExternalFixtureBlock(t, loaded.Blocks, id)
		schema, ok := reg.Lookup(lang.BlockKind(id[0]), id[1])
		if !ok || !reflect.DeepEqual(got.Schema, schema) {
			t.Errorf("%s: schema = %#v, want %#v", want.address, got.Schema, schema)
		}
		if got.Range != parsed.Range() {
			t.Errorf("%s: range = %#v, want %#v", want.address, got.Range, parsed.Range())
		}
		assertExternalFields(t, loaded, got, parsed, want)
	}
}

func indexExternalResults(t *testing.T, got lang.ExternalBlocks) map[string]lang.ExternalBlock {
	t.Helper()
	result := make(map[string]lang.ExternalBlock)
	for _, group := range []struct {
		kind   lang.BlockKind
		blocks []lang.ExternalBlock
	}{{lang.KindSignal, got.Signals}, {lang.KindJudge, got.Judges}, {lang.KindTask, got.Tasks}, {lang.KindReflex, got.Reflexes}} {
		for _, b := range group.blocks {
			if b.Kind != group.kind {
				t.Fatalf("%s stored in %s group, want %s", b.Address(), group.kind, b.Kind)
			}
			if _, exists := result[b.Address()]; exists {
				t.Fatalf("duplicate decoded address %q", b.Address())
			}
			result[b.Address()] = b
		}
	}
	return result
}

func findExternalFixtureBlock(t *testing.T, blocks []*golden.HclBlock, id []string) *golden.HclBlock {
	t.Helper()
	for _, b := range blocks {
		if b.Type == id[0] && slices.Equal(b.Labels, id[1:]) {
			return b
		}
	}
	t.Fatalf("no fixture block for %v", id)
	return nil
}

func assertExternalFields(t *testing.T, loaded lang.LoadedConfig, got lang.ExternalBlock, parsed *golden.HclBlock, want externalWant) {
	t.Helper()
	assertExternalExpression(t, loaded, want.address+" on", got.OnExpr, want.on)
	assertExternalExpression(t, loaded, want.address+" when", got.WhenExpr, want.when)
	if got.Model != want.model || got.Timeout != want.timeout || got.TimeoutSet != (want.timeout != 0) {
		t.Errorf("%s: model = %q, timeout = %v (set: %t); want %q, %v (set: %t)",
			want.address, got.Model, got.Timeout, got.TimeoutSet, want.model, want.timeout, want.timeout != 0)
	}
	assertExternalMetaRange(t, parsed.Attributes()["model"], got.ModelRange)
	assertExternalMetaRange(t, parsed.Attributes()["timeout"], got.TimeoutRange)
	if len(got.Attrs) != len(want.attrs) {
		t.Errorf("%s: got business attributes %v, want %v", want.address, got.Attrs, want.attrs)
	}
	for name, expr := range want.attrs {
		assertExternalExpression(t, loaded, want.address+" "+name, got.Attrs[name], expr)
	}
	assertExternalRequire(t, loaded, got.Require, parsed, want)
}

func assertExternalMetaRange(t *testing.T, attr *golden.HclAttribute, got hcl.Range) {
	t.Helper()
	if attr == nil {
		if got != (hcl.Range{}) {
			t.Errorf("no metadata attribute, got range %#v", got)
		}
		return
	}
	if got != attr.Expr.Range() && got != attr.SrcRange {
		t.Errorf("metadata range %#v, want attribute or expression range for %q", got, attr.Name)
	}
}

func assertExternalRequire(t *testing.T, loaded lang.LoadedConfig, got *lang.RequireSpec, parsed *golden.HclBlock, want externalWant) {
	t.Helper()
	if want.condition == "" && len(want.unchanged) == 0 {
		if got != nil {
			t.Errorf("%s: unexpected require: %#v", want.address, got)
		}
		return
	}
	if got == nil {
		t.Fatalf("%s: require is missing", want.address)
	}
	for _, b := range parsed.NestedBlocks() {
		if b.Type == "require" && got.Range != b.Range() {
			t.Errorf("%s: require range = %#v, want %#v", want.address, got.Range, b.Range())
		}
	}
	assertExternalExpression(t, loaded, want.address+" require.condition", got.Condition, want.condition)
	if len(got.Unchanged) != len(want.unchanged) {
		t.Fatalf("%s: got %d unchanged entries, want %d", want.address, len(got.Unchanged), len(want.unchanged))
	}
	for i, expected := range want.unchanged {
		assertExternalExpression(t, loaded, want.address+" require.unchanged", got.Unchanged[i], expected)
	}
}

func assertExternalExpression(t *testing.T, loaded lang.LoadedConfig, field string, got hcl.Expression, want string) {
	t.Helper()
	if want == "" && got == nil {
		return
	}
	if got == nil || want == "" {
		t.Fatalf("%s: got expression %v, want %q", field, got, want)
	}
	r := got.Range()
	for _, f := range loaded.Files {
		if r.Filename == f.Path && r.Start.Byte >= 0 && r.End.Byte <= len(f.Source) && r.Start.Byte < r.End.Byte {
			if text := string(f.Source[r.Start.Byte:r.End.Byte]); text != want {
				t.Errorf("%s: got expression %q, want %q", field, text, want)
			}
			return
		}
	}
	t.Errorf("%s: no expression source at %#v", field, r)
}

const (
	validIssue = `signal "github_issue_event" "incoming" { repo = "demo/repo" }`
	validRepo  = `repo = "demo/repo"`
	draftAttrs = `on = signal.github_issue_event.incoming
skill_file = "./skills/draft/SKILL.md"
read_repo = "demo/repo"
issue_number = 7
`
	commentAttrs = `on = signal.github_issue_event.incoming
repo = "demo/repo"
issue_number = self.event.number
body = "reply"
`
	judgeAttrs = `on = signal.github_issue_event.incoming
text = self.event.title
options = ["question", "other"]
criteria = "criteria"
`
)

func externalBody(kindAndLabels, body string) string {
	return kindAndLabels + " {\n" + body + "\n}\n"
}

type externalRejection struct {
	name, source string
	blocks       int
	message      []string
}

func TestDecodeExternalBlocks_SchemaRejections(t *testing.T) {
	t.Parallel()
	const issue = `signal "github_issue_event" "incoming"`
	const judge = `judge "typesafe_choice" "triage"`
	const draft = `task "github_skill_draft" "draft"`
	const comment = `reflex "github_issue_comment" "post"`
	tests := []externalRejection{
		{"unregistered type", `signal "github_unregistered" "event" {}`, 1, []string{`unknown signal type "github_unregistered"`}},
		{"missing required", issue + " {}", 1, []string{"missing required attribute", "repo"}},
		{"required null", issue + " { repo = null }", 1, []string{"repo"}},
		{"incompatible literal type", issue + ` { repo = ["owner", "repo"] }`, 1, []string{"repo"}},
		{"judge missing criteria", externalBody(judge, strings.Replace(judgeAttrs, `criteria = "criteria"`, "", 1)), 1, []string{"missing required attribute", "criteria"}},
		{"task issue number is a tuple", externalBody(draft, strings.Replace(draftAttrs, `issue_number = 7`, `issue_number = [7]`, 1)), 1, []string{"issue_number"}},
		{"reflex required body is null", externalBody(comment, strings.Replace(commentAttrs, `body = "reply"`, `body = null`, 1)), 1, []string{"body"}},
		{"unknown attribute", externalBody(issue, validRepo+"\nreop = true"), 1, []string{"unknown attribute", "reop"}},
		{"undeclared params", externalBody(comment, commentAttrs+"params = { a = 1 }"), 1, []string{"unknown attribute", "params"}},
		{"dynamic is not a required attribute", externalBody(issue, `dynamic "repo" {
  for_each = ["demo/repo"]
  content { value = repo.value }
}`), 1, []string{"missing required attribute", "repo"}},
	}
	runExternalRejections(t, tests, nil)
	t.Run("nil registry", func(t *testing.T) {
		t.Parallel()
		loaded, providers := loadExternalFixture(t, validIssue, 1)
		_, diags := lang.DecodeExternalBlocks(loaded.Blocks, providers, nil)
		if !diags.HasErrors() {
			t.Fatal("missing error for nil schema registry")
		}
	})
}

func TestDecodeExternalBlocks_OptionalStaticNullTypeCheck(t *testing.T) {
	t.Parallel()
	reg := lang.NewSchemaRegistry()
	registerExternalSchema(t, reg, externalSchema(lang.KindSignal, "sofa", "sofa_run_event",
		lang.AttrSchema{Name: "run_id", Type: cty.String}))
	tests := []struct {
		name         string
		expr         string
		wantRejected bool
	}{
		{name: "incompatible tuple null", expr: `true ? null : ["run-207"]`, wantRejected: true},
		{name: "literal null", expr: `null`},
		{name: "conditional string null", expr: `true ? null : "run-207"`},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			source := `signal "sofa_run_event" "watch" { run_id = ` + tc.expr + ` }`
			loaded, providers := loadExternalFixture(t, source, 1)
			got, diags := lang.DecodeExternalBlocks(loaded.Blocks, providers, reg)
			if tc.wantRejected {
				if len(got.Signals) != 0 {
					t.Fatalf("decoded %d signals for %s, want none", len(got.Signals), tc.expr)
				}
				assertExternalDiagnostic(t, diags, loaded.Files[0], "incompatible", "run_id")
				return
			}
			if diags.HasErrors() || len(got.Signals) != 1 {
				t.Fatalf("decode %s: got %d signals with diagnostics %v; want one clean signal", tc.expr, len(got.Signals), diags)
			}
		})
	}
}

func TestDecodeExternalBlocks_ProviderRejections(t *testing.T) {
	t.Parallel()
	const issue = `signal "github_issue_event" "incoming"`
	const differentAlias = "different alias of same provider"
	source := func(provider string) string { return externalBody(issue, validRepo+"\nprovider = "+provider) }
	tests := []externalRejection{
		{"cross provider default", source("provider.sofa"), 1, []string{"provider"}},
		{"index traversal", source("provider.github[0]"), 1, []string{"provider"}},
		{"string index is not an alias", `provider "github" { alias = "secondary" }` + "\n" + source(`provider.github["secondary"]`), 2, []string{"provider"}},
		{"wrong root", source("local.github"), 1, []string{"provider"}},
		{"one segment", source("provider"), 1, []string{"provider"}},
		{"four segments", source("provider.github.secondary.extra"), 1, []string{"provider"}},
		{"string literal", source(`"provider.github"`), 1, []string{"provider"}},
		{"alias without provider blocks", source("provider.github.secondary"), 1, []string{"provider", "secondary"}},
		{differentAlias, `provider "github" { alias = "primary" }
` + source("provider.github.secondary"), 2, []string{"provider", "secondary"}},
		{"alias exists only under other provider", `provider "sofa" { alias = "secondary" }` + "\n" + source("provider.github.secondary"), 2, []string{"provider", "secondary"}},
		{"cross provider alias", `provider "sofa" { alias = "secondary" }` + "\n" + source("provider.sofa.secondary"), 2, []string{"provider"}},
	}
	runExternalRejections(t, tests, map[string]externalFixtureCheck{
		differentAlias: func(t *testing.T, _ lang.LoadedConfig, providers []lang.ProviderBlock) {
			if len(providers) != 1 || providers[0].Address() != "provider.github.primary" {
				t.Fatalf("fixture providers = %v, want only provider.github.primary", providers)
			}
		},
	})
}

func TestDecodeExternalBlocks_MetadataRejections(t *testing.T) {
	t.Parallel()
	const issue = `signal "github_issue_event" "incoming"`
	const judge = `judge "typesafe_choice" "triage"`
	const draft = `task "github_skill_draft" "draft"`
	const comment = `reflex "github_issue_comment" "post"`
	const conditionalModel = "constant conditional model"
	withoutOn := func(body string) string { _, rest, _ := strings.Cut(body, "\n"); return rest }
	tests := []externalRejection{
		{"no labels", `signal { repo = "demo/repo" }`, 1, nil},
		{"one label", `signal "github_issue_event" { repo = "demo/repo" }`, 1, nil},
		{"three labels", `signal "github_issue_event" "incoming" "extra" { repo = "demo/repo" }`, 1, nil},
		{"blank type label", `signal "  " "incoming" { repo = "demo/repo" }`, 1, nil},
		{"blank name label", `signal "github_issue_event" "  " { repo = "demo/repo" }`, 1, nil},
		{"signal on", externalBody(issue, validRepo+"\non = self.event"), 1, []string{"on"}},
		{"signal when", externalBody(issue, validRepo+"\nwhen = false"), 1, []string{"when"}},
		{"signal nested block", externalBody(issue, validRepo+"\nunexpected {}"), 1, []string{"unexpected"}},
		{"judge no on", externalBody(judge, withoutOn(judgeAttrs)), 1, []string{"on"}},
		{"task no on", externalBody(draft, withoutOn(draftAttrs)), 1, []string{"on"}},
		{"reflex no on", externalBody(comment, withoutOn(commentAttrs)), 1, []string{"on"}},
		{"judge nested block", externalBody(judge, judgeAttrs+"unexpected {}"), 1, []string{"unexpected"}},
		{"task nested block", externalBody(draft, draftAttrs+"unexpected {}"), 1, []string{"unexpected"}},
		{"reflex nested block", externalBody(comment, commentAttrs+"unexpected {}"), 1, []string{"unexpected"}},
		{"blank model", externalBody(judge, judgeAttrs+`model = " "`), 1, []string{"model"}},
		{"computed model", externalBody(judge, judgeAttrs+`model = local.model`), 1, []string{"model"}},
		{conditionalModel, externalBody(judge, judgeAttrs+`model = true ? "pinned-a" : "pinned-b"`), 1, []string{"model"}},
		{"non-string model", externalBody(judge, judgeAttrs+`model = 123`), 1, []string{"model"}},
		{"negative timeout", externalBody(draft, draftAttrs+`timeout = "-5s"`), 1, []string{"timeout"}},
		{"zero timeout", externalBody(draft, draftAttrs+`timeout = "0s"`), 1, []string{"timeout"}},
		{"blank timeout", externalBody(draft, draftAttrs+`timeout = " "`), 1, []string{"timeout"}},
		{"invalid timeout", externalBody(draft, draftAttrs+`timeout = "bad"`), 1, []string{"timeout"}},
		{"computed timeout", externalBody(draft, draftAttrs+`timeout = true ? "5s" : "10s"`), 1, []string{"timeout"}},
	}
	runExternalRejections(t, tests, map[string]externalFixtureCheck{
		conditionalModel: externalConstantCheck("", "model", cty.StringVal("pinned-a")),
	})
}

func TestDecodeExternalBlocks_RequireRejections(t *testing.T) {
	t.Parallel()
	const conditionalUnchanged = "constant conditional unchanged"
	body := func(require string) string {
		return externalBody(`reflex "github_issue_comment" "post"`, commentAttrs+require)
	}
	tests := []externalRejection{
		{"empty require", body(`require {}`), 1, []string{"require"}},
		{"two require blocks", body("require { condition = true }\nrequire { unchanged = [self.event.number] }"), 1, []string{"require"}},
		{"labeled require", body(`require "extra" { condition = true }`), 1, []string{"require"}},
		{"unknown require attribute", body("require {\ncondition = true\nextra = true\n}"), 1, []string{"extra"}},
		{"unknown require block", body("require {\ncondition = true\nextra {}\n}"), 1, []string{"extra"}},
		{"non-list unchanged", body(`require { unchanged = "not-a-list" }`), 1, []string{"unchanged"}},
		{"computed unchanged", body(`require { unchanged = local.fields }`), 1, []string{"unchanged"}},
		{conditionalUnchanged, body(`require { unchanged = true ? [1] : [2] }`), 1, []string{"unchanged"}},
		{"empty unchanged even with condition", body("require {\ncondition = true\nunchanged = []\n}"), 1, []string{"unchanged"}},
	}
	runExternalRejections(t, tests, map[string]externalFixtureCheck{
		conditionalUnchanged: externalConstantCheck("require", "unchanged", cty.TupleVal([]cty.Value{cty.NumberIntVal(1)})),
	})
}

type externalFixtureCheck func(*testing.T, lang.LoadedConfig, []lang.ProviderBlock)

func externalConstantCheck(nested, name string, want cty.Value) externalFixtureCheck {
	return func(t *testing.T, loaded lang.LoadedConfig, _ []lang.ProviderBlock) {
		t.Helper()
		block := loaded.Blocks[0]
		if nested != "" {
			block = findExternalFixtureBlock(t, block.NestedBlocks(), []string{nested})
		}
		attr := block.Attributes()[name]
		if attr == nil {
			t.Fatalf("missing fixture attribute %q", name)
		}
		got, diags := attr.Expr.Value(nil)
		if diags.HasErrors() || !got.RawEquals(want) {
			t.Fatalf("fixture %q evaluated without context to %#v (%v), want %#v", name, got, diags, want)
		}
	}
}

func runExternalRejections(t *testing.T, tests []externalRejection, checks map[string]externalFixtureCheck) {
	t.Helper()
	reg := externalRegistry(t)
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			loaded, providers := loadExternalFixture(t, tc.source, tc.blocks)
			if check := checks[tc.name]; check != nil {
				check(t, loaded, providers)
			}
			_, diags := lang.DecodeExternalBlocks(loaded.Blocks, providers, reg)
			assertExternalDiagnostic(t, diags, loaded.Files[0], tc.message...)
		})
	}
}

func assertExternalDiagnostic(t *testing.T, diags hcl.Diagnostics, file lang.SourceFile, terms ...string) {
	t.Helper()
	for _, d := range diags {
		if d.Severity != hcl.DiagError || d.Subject == nil || d.Subject.Filename != file.Path ||
			d.Subject.Start.Byte < 0 || d.Subject.Start.Byte >= len(file.Source) || d.Subject.End.Byte > len(file.Source) {
			continue
		}
		message := strings.ToLower(d.Summary + " " + d.Detail)
		if !slices.ContainsFunc(terms, func(term string) bool { return !strings.Contains(message, term) }) {
			return
		}
	}
	t.Fatalf("want a source-located error containing %q in %s; got %v", terms, file.Path, diags)
}

func TestDecodeExternalBlocks_GoldenMetadataAndTimeoutBoundary(t *testing.T) {
	t.Parallel()
	const src = `signal "github_issue_event" "incoming" {
  repo = "demo/repo"
  for_each = toset(["partition-a"])
  depends_on = [signal.sofa_run_event.before]
  precondition {
    condition = true
    error_message = "must be ready"
  }
  dynamic "configuration" {
    for_each = []
    content { value = configuration.value }
  }
}
reflex "github_issue_comment" "post" {
  on = signal.github_issue_event.incoming
  repo = "demo/repo"
  issue_number = "42"
  body = "hello"
  require {
    for_each = toset(["partition-a"])
    depends_on = [signal.github_issue_event.incoming]
    precondition {
      condition = true
      error_message = "must be ready"
    }
    dynamic "configuration" {
      for_each = []
      content { value = configuration.value }
    }
    unchanged = [self.event.number]
  }
}
signal "sofa_run_event" "unfiltered" { run_id = null }
reflex "fixture_action" "with_typed_params" {
  on = signal.sofa_run_event.unfiltered
  params = { count = 1 }
}
`
	full := src + externalBody(`task "github_skill_draft" "long"`, draftAttrs+`timeout = "121s"`) +
		externalBody(`task "github_skill_draft" "unset"`, draftAttrs)
	loaded, providers := loadExternalFixture(t, full, 6)
	reg := externalRegistry(t)
	action := externalSchema(lang.KindReflex, "fixture", "fixture_action", externalAttr("params", cty.Object(map[string]cty.Type{"count": cty.Number})))
	action.Idempotency = spi.IdempotencyIdempotent
	registerExternalSchema(t, reg, action)
	if len(providers) != 0 || len(loaded.Blocks[0].NestedBlocks()) != 2 || len(loaded.Blocks[1].NestedBlocks()[0].NestedBlocks()) != 2 {
		t.Fatal("fixture must carry Golden meta blocks at both nesting levels without provider declarations")
	}
	got, diags := lang.DecodeExternalBlocks(loaded.Blocks, providers, reg)
	draftBusiness := map[string]string{"skill_file": `"./skills/draft/SKILL.md"`, "read_repo": `"demo/repo"`, "issue_number": "7"}
	assertExternalResults(t, loaded, reg, got, diags, []externalWant{
		{address: "signal.github_issue_event.incoming", provider: "provider.github", attrs: map[string]string{"repo": `"demo/repo"`}},
		{address: "reflex.github_issue_comment.post", provider: "provider.github", on: "signal.github_issue_event.incoming",
			attrs: map[string]string{"repo": `"demo/repo"`, "issue_number": `"42"`, "body": `"hello"`}, unchanged: []string{"self.event.number"}},
		{address: "signal.sofa_run_event.unfiltered", provider: "provider.sofa", attrs: map[string]string{"run_id": "null"}},
		{address: "reflex.fixture_action.with_typed_params", provider: "provider.fixture", on: "signal.sofa_run_event.unfiltered",
			attrs: map[string]string{"params": `{ count = 1 }`}},
		{address: "task.github_skill_draft.long", provider: "provider.github", on: "signal.github_issue_event.incoming", timeout: 121 * time.Second, attrs: draftBusiness},
		{address: "task.github_skill_draft.unset", provider: "provider.github", on: "signal.github_issue_event.incoming", attrs: draftBusiness},
	})
}

func TestExternalSignal_PollIntervalAndReflexSecretCredential(t *testing.T) {
	t.Parallel()
	reg := externalRegistry(t)
	comment := externalSchema(lang.KindReflex, "github", "github_fixture_action", externalAttr("repo", cty.String),
		externalAttr("issue_number", cty.Number), externalAttr("body", cty.String), externalAttr("token_ref", cty.String))
	comment.Idempotency = spi.IdempotencyIdempotent
	registerExternalSchema(t, reg, comment)
	src := `signal "github_issue_event" "incoming" {
  repo = "demo/repo"
  poll_interval = "37ms"
}
reflex "github_fixture_action" "reply" {
  on = signal.github_issue_event.incoming
  repo = "demo/repo"
  issue_number = self.event.number
  body = "ack"
  token_ref = secret.github_pat.ref
}`
	loaded, providers := loadExternalFixture(t, src, 2)
	ext, diags := lang.DecodeExternalBlocks(loaded.Blocks, providers, reg)
	if diags.HasErrors() || len(ext.Signals) != 1 || ext.Signals[0].PollInterval != 37*time.Millisecond || !ext.Signals[0].PollIntervalSet {
		t.Fatalf("decoded poll interval = %+v, diagnostics=%s", ext.Signals, diags)
	}
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "factory.nerv.hcl"), []byte(src), 0o600); err != nil {
		t.Fatal(err)
	}
	plan, planDiags, err := lang.CompileDir(t.Context(), dir, reg, lang.ValidateOptions{})
	if err != nil || planDiags.HasErrors() || plan == nil || len(plan.Signals) != 1 || plan.Signals[0].PollIntervalNS != int64(37*time.Millisecond) {
		t.Fatalf("compile signal poll interval and reflex secret reference: plan=%+v diagnostics=%s err=%v", plan, planDiags, err)
	}
}

func TestExternalBlocks_Adversarial(t *testing.T) {
	// Probe 1: sibling decoders and registry reads interleave with decoding and a sibling registration.
	// Probe 2: identical name/type labels across kinds coexist; the same address across files fails.
	// Probe 3: source expressions and literal values are independent oracles; schema snapshots survive reload.
	// Probe 4: failed validation cannot alter input or registry state or poison a corrected replay.
	// Probe 5: v2.3 §5.6 uses the real directory loader, header seam, and implicit/explicit default binding.
	t.Parallel()
	t.Run("sibling decoders and schema snapshot", adversarialExternalSiblings)
	t.Run("shared labels and duplicate address across files", adversarialExternalAddresses)
	t.Run("literal rejection and corrected replay", adversarialExternalReplay)
	t.Run("provider-free chain from disk", adversarialExternalChain)
}

func adversarialExternalSiblings(t *testing.T) {
	t.Parallel()
	const src = `nerv {}
provider "github" { alias = "secondary" }
signal "github_issue_event" "incoming" {
  provider = provider.github.secondary
  repo = "demo/repo"
  for_each = ["fixture"]
}
`
	loaded, providers := loadExternalFixture(t, src, 3)
	reg := externalRegistry(t)
	before, found := reg.Lookup(lang.KindSignal, "github_issue_event")
	if !found || len(providers) != 1 || providers[0].Address() != "provider.github.secondary" {
		t.Fatal("fixture requires the GitHub signal schema and explicit alias")
	}
	var got lang.ExternalBlocks
	var diags hcl.Diagnostics
	var workers sync.WaitGroup
	workers.Go(func() { got, diags = lang.DecodeExternalBlocks(loaded.Blocks, providers, reg) })
	head, headDiags := lang.DecodeNervBlocks(loaded.Blocks)
	peers, peerDiags := lang.DecodeProviderBlocks(loaded.Blocks)
	dag, headers := lang.PartitionHeaderBlocks(loaded.Blocks)
	cloned, clonedFound := reg.Clone().Lookup(lang.KindSignal, "github_issue_event")
	sibling := externalSchema(lang.KindSignal, "github", "github_other_event")
	regErr := reg.Register(sibling)
	workers.Wait()
	if regErr != nil || !clonedFound || !reflect.DeepEqual(cloned, before) {
		t.Fatalf("fixture registry operations failed: %v; cloned schema = %#v", regErr, cloned)
	}
	if head == nil || headDiags.HasErrors() || peerDiags.HasErrors() || !reflect.DeepEqual(providers, peers) || len(dag) != 1 || len(headers) != 2 {
		t.Fatalf("sibling operations changed: head=%v (%v), providers=%v (%v), DAG=%v, headers=%v",
			head, headDiags, peers, peerDiags, dag, headers)
	}
	assertExternalSiblingsSnapshot(t, src, loaded, providers, reg, got, diags)
}

func assertExternalSiblingsSnapshot(t *testing.T, src string, loaded lang.LoadedConfig, providers []lang.ProviderBlock, reg *lang.SchemaRegistry, got lang.ExternalBlocks, diags hcl.Diagnostics) {
	t.Helper()
	want := []externalWant{{address: "signal.github_issue_event.incoming", provider: "provider.github.secondary", attrs: map[string]string{"repo": `"demo/repo"`}}}
	assertExternalResults(t, loaded, reg, got, diags, want)
	attrs := loaded.Blocks[2].Attributes()
	if len(attrs) != 3 || attrs["provider"] == nil || attrs["for_each"] == nil || attrs["repo"] == nil {
		t.Fatalf("decoder modified caller's source attributes: %v", attrs)
	}
	// Change the returned maps and reload the same HCL with the original registry.
	got.Signals[0].Schema.Outputs["number"] = cty.Bool
	delete(got.Signals[0].Schema.Attributes, "repo")
	fresh, freshProviders := loadExternalFixture(t, src, 3)
	again, againDiags := lang.DecodeExternalBlocks(fresh.Blocks, freshProviders, reg)
	assertExternalResults(t, fresh, reg, again, againDiags, want)
	if again.Signals[0].Schema.Attributes["repo"].Name != "repo" || !again.Signals[0].Schema.Outputs["number"].Equals(cty.Number) {
		t.Fatal("a returned schema mutation changed a later decode")
	}
	sameInput, sameInputDiags := lang.DecodeExternalBlocks(loaded.Blocks, providers, reg)
	assertExternalResults(t, loaded, reg, sameInput, sameInputDiags, want)
}

func adversarialExternalAddresses(t *testing.T) {
	t.Parallel()
	const first = `signal "github_issue_comment" "共有" { repo = "demo/repo" }
reflex "github_issue_comment" "共有" {
  on = signal.github_issue_comment.共有
  repo = "demo/repo"
  issue_number = 7
  body = "reply"
}
signal "github_issue_event" "共有" { repo = "demo/repo" }
`
	dir := t.TempDir()
	writeSource(t, dir, "a.nerv.hcl", first)
	reg := externalRegistry(t)
	registerExternalSchema(t, reg, externalSchema(lang.KindSignal, "github", "github_issue_comment", externalAttr("repo", cty.String)))
	valid, parseDiags, err := lang.LoadDirectory(t.Context(), dir)
	requireLoaded(t, parseDiags, err)
	if len(valid.Blocks) != 3 {
		t.Fatalf("fixture should load three distinct addresses, got %d blocks", len(valid.Blocks))
	}
	got, diags := lang.DecodeExternalBlocks(valid.Blocks, nil, reg)
	duplicate := writeSource(t, dir, "b.nerv.hcl", `signal "github_issue_comment" "共有" { repo = "other/repo" }`)
	invalid, parseDiags, err := lang.LoadDirectory(t.Context(), dir)
	requireLoaded(t, parseDiags, err)
	if len(invalid.Blocks) != 4 {
		t.Fatalf("duplicate fixture should load four blocks, got %d", len(invalid.Blocks))
	}
	partial, duplicateDiags := lang.DecodeExternalBlocks(invalid.Blocks, nil, reg)
	assertExternalDiagnostic(t, duplicateDiags, duplicate, "duplicate", "signal.github_issue_comment.共有")
	indexExternalResults(t, partial)
	assertExternalResults(t, valid, reg, got, diags, []externalWant{
		{address: "signal.github_issue_comment.共有", provider: "provider.github", attrs: map[string]string{"repo": `"demo/repo"`}},
		{address: "signal.github_issue_event.共有", provider: "provider.github", attrs: map[string]string{"repo": `"demo/repo"`}},
		{address: "reflex.github_issue_comment.共有", provider: "provider.github", on: "signal.github_issue_comment.共有",
			attrs: map[string]string{"repo": `"demo/repo"`, "issue_number": "7", "body": `"reply"`}},
	})
}

func adversarialExternalReplay(t *testing.T) {
	t.Parallel()
	const bad = `signal "github_issue_event" "incoming" { repo = ["not-a-string"] }`
	invalid, providers := loadExternalFixture(t, bad, 1)
	fixed, _ := loadExternalFixture(t, validIssue, 1)
	reg := externalRegistry(t)
	before, ok := reg.Lookup(lang.KindSignal, "github_issue_event")
	if !ok {
		t.Fatal("fixture schema is missing")
	}
	invalidExpr := invalid.Blocks[0].Attributes()["repo"].Expr
	literal, evalDiags := invalidExpr.Value(nil)
	if evalDiags.HasErrors() || !literal.RawEquals(cty.TupleVal([]cty.Value{cty.StringVal("not-a-string")})) {
		t.Fatalf("invalid fixture is not the expected static tuple: %v; %v", literal, evalDiags)
	}
	_, badDiags := lang.DecodeExternalBlocks(invalid.Blocks, providers, reg)
	got, goodDiags := lang.DecodeExternalBlocks(fixed.Blocks, providers, reg)
	assertExternalDiagnostic(t, badDiags, invalid.Files[0], "repo")
	after, ok := reg.Lookup(lang.KindSignal, "github_issue_event")
	if !ok || !reflect.DeepEqual(before, after) {
		t.Fatalf("schema changed after rejection: before %#v, after %#v", before, after)
	}
	attr := invalid.Blocks[0].Attributes()["repo"]
	if attr == nil || attr.Expr != invalidExpr {
		t.Fatal("rejected block lost its original repo expression")
	}
	assertExternalResults(t, fixed, reg, got, goodDiags, []externalWant{
		{address: "signal.github_issue_event.incoming", provider: "provider.github", attrs: map[string]string{"repo": `"demo/repo"`}},
	})
}

func adversarialExternalChain(t *testing.T) {
	t.Parallel()
	const src = `nerv {
  retire "chained_ok" { on = reflex.sofa_new_run.start_slice_208.succeeded }
}
signal "sofa_run_event" "watch_207" { run_id = "run-207" }
reflex "sofa_new_run" "start_slice_208" {
  provider = provider.sofa
  on = signal.sofa_run_event.watch_207
  when = self.event.status == "SUCCEEDED"
  plan_file = "./plans/slice-208.sofaplan"
  envs = { UPSTREAM_RUN_ID = self.event.run_id }
}
`
	dir := t.TempDir()
	writeSource(t, dir, "chain.nerv.hcl", src)
	loaded, parseDiags, err := lang.LoadDirectory(t.Context(), dir)
	requireLoaded(t, parseDiags, err)
	dag, headers := lang.PartitionHeaderBlocks(loaded.Blocks)
	nerv, headDiags := lang.DecodeNervBlocks(headers)
	providers, providerDiags := lang.DecodeProviderBlocks(headers)
	if len(dag) != 2 || nerv == nil || len(nerv.RetireRules) != 1 || len(providers) != 0 || headDiags.HasErrors() || providerDiags.HasErrors() {
		t.Fatalf("provider-free chain fixture failed header assembly: %v; %v", headDiags, providerDiags)
	}
	reg := externalRegistry(t)
	got, diags := lang.DecodeExternalBlocks(dag, providers, reg)
	assertExternalResults(t, loaded, reg, got, diags, []externalWant{
		{address: "signal.sofa_run_event.watch_207", provider: "provider.sofa", attrs: map[string]string{"run_id": `"run-207"`}},
		{address: "reflex.sofa_new_run.start_slice_208", provider: "provider.sofa", on: "signal.sofa_run_event.watch_207",
			when: `self.event.status == "SUCCEEDED"`, attrs: map[string]string{"plan_file": `"./plans/slice-208.sofaplan"`, "envs": `{ UPSTREAM_RUN_ID = self.event.run_id }`}},
	})
}
