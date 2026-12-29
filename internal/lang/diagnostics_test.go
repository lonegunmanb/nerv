package lang_test

import (
	"fmt"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/hashicorp/hcl/v2"
	"github.com/lonegunmanb/nerv/internal/lang"
	"github.com/lonegunmanb/nerv/internal/spi"
	"github.com/zclconf/go-cty/cty"
)

const diagnosticsFilename = "diagnostics.nerv.hcl"

func loadDiagnosticsHCL(t *testing.T, src string) lang.LoadedConfig {
	t.Helper()
	loaded, diags, err := lang.LoadSourceBytes(diagnosticsFilename, []byte(src))
	requireLoaded(t, diags, err)
	if len(loaded.Blocks) == 0 {
		t.Fatal("diagnostics fixture decoded no HCL blocks")
	}
	return loaded
}

// Validate fixture assembly with the existing public decoders, independently
// of the new validation entry point and the static gates under test.
func decodeDiagnosticsFixture(t *testing.T, loaded lang.LoadedConfig, reg *lang.SchemaRegistry) lang.ValidatedModule {
	t.Helper()
	nerv, diags := lang.DecodeNervBlocks(loaded.Blocks)
	requireKernelClean(t, diags)
	providers, diags := lang.DecodeProviderBlocks(loaded.Blocks)
	requireKernelClean(t, diags)
	ext, diags := lang.DecodeExternalBlocks(loaded.Blocks, providers, reg)
	requireKernelClean(t, diags)
	kernel, diags := lang.DecodeKernelBlocks(loaded.Blocks)
	requireKernelClean(t, diags)
	locals, diags := lang.DecodeLocals(loaded.Blocks)
	requireKernelClean(t, diags)
	return lang.ValidatedModule{Loaded: loaded, Nerv: nerv, Providers: providers, External: ext, Kernel: kernel, Locals: locals}
}

func diagnosticsSchema(kind lang.BlockKind, provider, name string, outputs map[string]cty.Type, attrs ...lang.AttrSchema) lang.BlockSchema {
	schema := externalSchema(kind, provider, name, attrs...)
	schema.Outputs = outputs
	return schema
}

func diagnosticsRegistry(t *testing.T) *lang.SchemaRegistry {
	t.Helper()
	reg := lang.NewSchemaRegistry()
	repo := externalAttr("repo", cty.String)
	merge := externalSchema(lang.KindReflex, "github", "github_merge_pr", repo,
		externalAttr("pr_number", cty.Number), externalAttr("expected_head_sha", cty.String),
		externalAttr("verify_labels", cty.List(cty.String)), externalAttr("merge_method", cty.String))
	merge.Idempotency = spi.IdempotencyReconcilable
	chain := externalSchema(lang.KindReflex, "sofa", "sofa_new_run",
		externalAttr("plan_file", cty.String), externalAttr("envs", cty.Map(cty.String)))
	chain.Idempotency = spi.IdempotencyIdempotent
	for _, schema := range []lang.BlockSchema{merge, chain,
		diagnosticsSchema(lang.KindSignal, "github", "github_pr_state", map[string]cty.Type{
			"pr_number": cty.Number, "updated_at_seq": cty.Number, "head_sha": cty.String,
			"state": cty.String, "labels": cty.List(cty.String),
		}, repo),
		diagnosticsSchema(lang.KindSignal, "github", "github_checks_rollup", map[string]cty.Type{
			"pr_number": cty.Number, "check_eval_seq": cty.Number, "head_sha": cty.String, "all_required_passed": cty.Bool,
		}, repo),
		diagnosticsSchema(lang.KindSignal, "github", "github_pr_review", map[string]cty.Type{
			"pr_number": cty.Number, "submitted_at_seq": cty.Number, "commit_sha": cty.String, "verdict": cty.String,
		}, repo, externalAttr("reviewer", cty.String)),
		diagnosticsSchema(lang.KindSignal, "sofa", "sofa_run_event", map[string]cty.Type{
			"status": cty.String, "run_id": cty.String,
		}, externalAttr("run_id", cty.String)),
	} {
		registerExternalSchema(t, reg, schema)
	}
	registerDiagnosticsGateSchemas(t, reg)
	return reg
}

func registerDiagnosticsGateSchemas(t *testing.T, reg *lang.SchemaRegistry) {
	t.Helper()
	event := diagnosticsSchema(lang.KindSignal, "fixture", "fixture_event", map[string]cty.Type{
		"id": cty.String, "title": cty.String, "seq": cty.Number, "ready": cty.Bool, "head_sha": cty.String,
	}, lang.AttrSchema{Name: "label", Type: cty.String},
		lang.AttrSchema{Name: "auth", Type: cty.String, SecretRef: true})
	collector := externalSchema(lang.KindSignal, "fixture", "fixture_sandbox")
	collector.Execution = spi.ExecutionComplexOffload
	judge := externalSchema(lang.KindJudge, "typesafe", "typesafe_local_ml",
		lang.AttrSchema{Name: "criteria", Type: cty.String})
	judge.Execution = spi.ExecutionComplexOffload
	task := externalSchema(lang.KindTask, "fixture", "fixture_read")
	task.Execution, task.MaxTimeout = spi.ExecutionComplexOffload, 120*time.Second
	reflex := externalSchema(lang.KindReflex, "nib", "nib_run_task",
		lang.AttrSchema{Name: "secret_refs", Type: cty.DynamicPseudoType, SecretRef: true})
	reflex.Execution, reflex.Idempotency = spi.ExecutionComplexOffload, spi.IdempotencyNonReplayable
	for _, schema := range []lang.BlockSchema{event, collector, judge, task, reflex} {
		registerExternalSchema(t, reg, schema)
	}
}

const diagnosticsPR = `
provider "github" {}
signal "github_pr_state" "pr" { repo = "lonegunmanb/sofa" }
signal "github_checks_rollup" "ci" { repo = "lonegunmanb/sofa" }
signal "github_pr_review" "agent_rev" {
  repo     = "lonegunmanb/sofa"
  reviewer = "sofa-independent-reviewer"
}
` + prAutoMergeHCL + `
reflex "github_merge_pr" "merge_non_critical" {
  on = rising(gate.pr_auto_merge.ready)
  require {
    condition = gate.pr_auto_merge.ready
    unchanged = [gate.pr_auto_merge.head_sha]
  }
  repo              = "lonegunmanb/sofa"
  pr_number         = self.key
  expected_head_sha = gate.pr_auto_merge.head_sha
  verify_labels     = ["非关键路径"]
  merge_method      = "squash"
}
`

const diagnosticsChain = `nerv {
  retire "chained_ok" { on = reflex.sofa_new_run.start_slice_208.succeeded }
  retire "upstream_aborted" {
    on   = signal.sofa_run_event.watch_207
    when = contains(["FAILED", "CANCELED", "DELETED"], self.event.status)
  }
}
signal "sofa_run_event" "watch_207" { run_id = "run-207" }
reflex "sofa_new_run" "start_slice_208" {
  on        = signal.sofa_run_event.watch_207
  when      = self.event.status == "SUCCEEDED"
  plan_file = "./plans/slice-208.sofaplan"
  envs      = { UPSTREAM_RUN_ID = self.event.run_id }
}
`

const diagnosticsEvent = `signal "fixture_event" "incoming" { label = "task-123" }` + "\n"

const diagnosticsReadTask = `task "fixture_read" "read" {
  on = signal.fixture_event.incoming
  timeout = "90s"
}
`

const diagnosticsJudge = `judge "typesafe_local_ml" "classify" {
  on = signal.fixture_event.incoming
  criteria = file("./skills/criteria/SKILL.md")
}
`

const diagnosticsLockedProvider = `provider "typesafe" { model = "jev-2026-11-03" }` + "\n"

const diagnosticsOffload = `reflex "nib_run_task" "bundle" {
  on = signal.fixture_event.incoming
  secret_refs = [{ name = "customs_token", source = "CUSTOMS_API_KEY", scope = "redact_only" }]
}
`

func TestValidateModule_Examples(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, src string
		nib       bool
		counts    [6]int // signals, judges, tasks, reflexes, gates, retire rules
	}{
		{"v2.3 section 5.3 PR auto merge", diagnosticsPR, false, [6]int{3, 0, 0, 1, 1, 0}},
		{"v2.3 section 5.6 watch and retire", diagnosticsChain, false, [6]int{1, 0, 0, 1, 0, 2}},
		{"ordinary hyphenated strings", diagnosticsEvent + `locals { storage = "disk-full" }`, false, [6]int{1, 0, 0, 0, 0, 0}},
		{"nib offload and inherited model", diagnosticsEvent + diagnosticsLockedProvider + diagnosticsReadTask + diagnosticsJudge + diagnosticsOffload, true, [6]int{1, 1, 1, 1, 0, 0}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			loaded := loadDiagnosticsHCL(t, tc.src)
			reg := diagnosticsRegistry(t)
			baseline := decodeDiagnosticsFixture(t, loaded, reg)
			assertDiagnosticsModule(t, baseline, loaded, tc.counts)
			sym, ds := lang.BuildSymbolTable(baseline.External, baseline.Kernel, baseline.Locals)
			requireKernelClean(t, ds)
			requireKernelClean(t, lang.CheckTypeAndAnswerGates(sym, baseline.Nerv, baseline.External, baseline.Kernel, baseline.Locals))
			got, diags := lang.ValidateModule(loaded, reg, lang.ValidateOptions{NibEnabled: tc.nib})
			requireKernelClean(t, diags)
			assertDiagnosticsModule(t, got, loaded, tc.counts)
			if got.Symbols == nil || len(got.Providers) != len(baseline.Providers) || len(got.Locals) != len(baseline.Locals) {
				t.Fatal("validation did not return the symbols, providers and locals for the valid module")
			}
		})
	}
}

func assertDiagnosticsModule(t *testing.T, mod lang.ValidatedModule, loaded lang.LoadedConfig, want [6]int) {
	t.Helper()
	got := [6]int{len(mod.External.Signals), len(mod.External.Judges), len(mod.External.Tasks), len(mod.External.Reflexes), len(mod.Kernel.Gates), 0}
	if mod.Nerv != nil {
		got[5] = len(mod.Nerv.RetireRules)
	}
	if got != want || !reflect.DeepEqual(mod.Loaded.Files, loaded.Files) {
		t.Fatalf("decoded counts for signals/judges/tasks/reflexes/gates/retire rules = %v, want %v; files = %v", got, want, mod.Loaded.Files)
	}
}

type diagnosticsGateCase struct {
	name, src, code string
	literal         string // when set, the diagnostic must point to this string literal
	nib             bool
	wantsAdapter    bool
}

func TestCheckStaticGates_Model(t *testing.T) {
	t.Parallel()
	cases := []diagnosticsGateCase{
		{name: "floating judge despite pinned provider", src: diagnosticsLockedProvider + strings.Replace(diagnosticsJudge, "  criteria", `  model = "foo-preview"`+"\n  criteria", 1), code: "[NERV001]", nib: true},
		{name: "declared provider without model", src: `provider "typesafe" {}` + "\n" + diagnosticsJudge, code: "[NERV001]", nib: true},
		{name: "undeclared provider", src: diagnosticsJudge, code: "[NERV001]", nib: true},
		{name: "judge pins its own model", src: strings.Replace(diagnosticsJudge, "  criteria", `  model = "jev-2026-11-03"`+"\n  criteria", 1), nib: true},
		{name: "judge criteria file is allowed", src: diagnosticsLockedProvider + diagnosticsJudge, nib: true},
	}
	for _, alias := range []string{"latest", "jev-latest", "JEV@LATEST", "jev:latest", "jev-nightly", "jev-canary", "jev-preview", "jev-2026-*", "*"} {
		cases = append(cases, diagnosticsGateCase{name: "provider alias " + alias, src: fmt.Sprintf(`provider "typesafe" { model = %q }`, alias), code: "[NERV001]"})
	}
	runDiagnosticsGateCases(t, cases)
}

func diagnosticsGateSource(merge, derived string) string {
	return fmt.Sprintf(`gate "aggregate" {
  key_by = string
  on "sync" {
    from = signal.fixture_event.incoming
    key  = self.event.id
    when = self.event.ready
  }
  on "pr" {
    from = signal.fixture_event.incoming
    key  = self.event.id
  }
  on "ci" {
    from = signal.fixture_event.incoming
    key  = self.event.id
  }
  merge   { title = %s }
  derived { ready = %s }
  gc {
    when     = !ready
    idle_for = "7d"
  }
}
`, merge, derived)
}

const diagnosticsNeuron = `neuron "learn" {
  key_by    = string
  threshold = 1.0
  decay     = "2h"
  input "note" {
    from         = signal.fixture_event.incoming
    key          = self.event.id
    score        = 0.5
    when         = self.event.ready
    evidence_key = self.event.title
  }
  emit "raise" { headline = self.event.title }
}
`

func TestCheckStaticGates_Purity(t *testing.T) {
	t.Parallel()
	gate := diagnosticsGateSource("max(on.sync.seq)", "title > 0")
	cases := []diagnosticsGateCase{
		{name: "gate derived", src: diagnosticsGateSource("max(on.sync.seq)", `length(timestamp()) > 0`)},
		{name: "gate merge", src: diagnosticsGateSource(`max(length(env("NERV_TEST")))`, "title > 0")},
		{name: "gate on key", src: strings.Replace(gate, "key  = self.event.id", `key  = tostring(NOW())`, 1)},
		{name: "gate on when", src: strings.Replace(gate, "when = self.event.ready", `when = length(random_pet()) > 0`, 1)},
		{name: "gate GC", src: strings.Replace(gate, "when     = !ready", `when     = length(http_get("example.invalid")) > 0`, 1)},
		{name: "timeout while", src: `timeout "overdue" {
  while = length(uuid()) > 0
  after = "1s"
}`},
		{name: "neuron input key", src: strings.Replace(diagnosticsNeuron, "key          = self.event.id", `key          = tostring(time_now())`, 1)},
		{name: "neuron input score", src: strings.Replace(diagnosticsNeuron, "score        = 0.5", `score        = length(file("a"))`, 1)},
		{name: "neuron input when", src: strings.Replace(diagnosticsNeuron, "when         = self.event.ready", `when         = length(fileset(".", "*")) > 0`, 1)},
		{name: "neuron evidence key", src: strings.Replace(diagnosticsNeuron, "evidence_key = self.event.title", `evidence_key = tostring(uuidv4())`, 1)},
		{name: "neuron emit attrs", src: strings.Replace(diagnosticsNeuron, "headline = self.event.title", `headline = upper(templatefile("a", {}))`, 1)},
		{name: "locals template interpolation", src: `locals { headline = "prefix ${upper(file("a"))}" }`},
		{name: "locals for expression", src: `locals { x = [for item in ["a"] : upper(filebase64(item))] }`},
		{name: "locals object value", src: `locals { x = { created = tostring(plantimestamp()) } }`},
	}
	for i := range cases {
		cases[i].src = diagnosticsEvent + cases[i].src
		cases[i].code = "[NERV004]"
	}
	runDiagnosticsGateCases(t, cases)
}

func TestCheckStaticGates_Offload(t *testing.T) {
	t.Parallel()
	runDiagnosticsGateCases(t, []diagnosticsGateCase{
		{name: "121 second task with adapter", src: strings.Replace(diagnosticsReadTask, `"90s"`, `"121s"`, 1), code: "[NERV005]", nib: true},
		{name: "120 second task with adapter", src: strings.Replace(diagnosticsReadTask, `"90s"`, `"120s"`, 1), nib: true},
		{name: "90 second task without adapter", src: diagnosticsReadTask, code: "[NERV005]", wantsAdapter: true},
		{name: "local ML judge without adapter", src: diagnosticsLockedProvider + diagnosticsJudge, code: "[NERV005]", wantsAdapter: true},
		{name: "nib reflex without adapter", src: diagnosticsOffload, code: "[NERV005]", wantsAdapter: true},
		{name: "sandbox signal without adapter", src: `signal "fixture_sandbox" "incoming" {}`, code: "[NERV005]", wantsAdapter: true},
		{name: "network signal without adapter", src: diagnosticsEvent},
	})
}

func TestValidateModule_PartialOffloadDiagnostics(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, src string
		nib       bool
		want      []string
		absent    []string
	}{
		{
			name: "task in local mode",
			src:  `task "fixture_read" "broken" { timeout = "121s" }`,
			want: []string{"Missing on expression", "[NERV005] Nib adapter required", "[NERV005] Task timeout exceeds 120s"},
		},
		{
			name:   "task in adapter mode",
			src:    `task "fixture_read" "broken" { timeout = "121s" }`,
			nib:    true,
			want:   []string{"Missing on expression", "[NERV005] Task timeout exceeds 120s"},
			absent: []string{"[NERV005] Nib adapter required"},
		},
		{
			name: "offload reflex in local mode",
			src:  `reflex "nib_run_task" "broken" {}`,
			want: []string{"Missing on expression", "[NERV005] Nib adapter required"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			_, diags := lang.ValidateModule(loadDiagnosticsHCL(t, tc.src), diagnosticsRegistry(t), lang.ValidateOptions{NibEnabled: tc.nib})
			for _, summary := range tc.want {
				if got := countDiagnosticSummary(diags, summary); got != 1 {
					t.Errorf("summary %q appeared %d times, want 1: %s", summary, got, lang.FormatDiagnostics(diags))
				}
			}
			for _, summary := range tc.absent {
				if got := countDiagnosticSummary(diags, summary); got != 0 {
					t.Errorf("summary %q appeared %d times, want 0: %s", summary, got, lang.FormatDiagnostics(diags))
				}
			}
		})
	}
}

func countDiagnosticSummary(diags hcl.Diagnostics, summary string) int {
	count := 0
	for _, diag := range diags {
		if diag != nil && diag.Summary == summary {
			count++
		}
	}
	return count
}

func TestCheckStaticGates_TaskSchemaTimeout(t *testing.T) {
	t.Parallel()
	// A registry rejects this schema up front. Exercise the public gate
	// directly on a decoded task with deliberately inconsistent metadata.
	source := strings.Replace(diagnosticsReadTask, `  timeout = "90s"`+"\n", "", 1)
	mod := decodeDiagnosticsFixture(t, loadDiagnosticsHCL(t, source), diagnosticsRegistry(t))
	if len(mod.External.Tasks) != 1 || mod.External.Tasks[0].TimeoutSet {
		t.Fatal("fixture did not decode one task with an omitted timeout")
	}
	mod.External.Tasks[0].Schema.MaxTimeout = 121 * time.Second
	diags := lang.CheckStaticGates(mod, lang.ValidateOptions{NibEnabled: true})
	requireDiagnosticsGate(t, diags, "[NERV005]", false)
}

func diagnosticsCredential(name, value string) string {
	return fmt.Sprintf(`provider "github" { %s = %s }`, name, value)
}

func TestCheckStaticGates_Credentials(t *testing.T) {
	t.Parallel()
	cases := []diagnosticsGateCase{
		{name: "plain credential", src: diagnosticsCredential("token_ref", `"plain"`)},
		{name: "extra traversal step", src: diagnosticsCredential("token_ref", `secret.foo.bar`)},
		{name: "index traversal", src: diagnosticsCredential("token_ref", `secret["foo"]`)},
		{name: "template interpolation", src: diagnosticsCredential("token_ref", `"prefix ${secret.foo}"`)},
		{name: "schema marked external field", src: `signal "fixture_event" "incoming" { auth = "plain" }`},
		{name: "structured reference extra key", src: strings.Replace(diagnosticsOffload, `scope = "redact_only"`, `token = "raw"`, 1)},
		{name: "structured reference blank source", src: strings.Replace(diagnosticsOffload, `source = "CUSTOMS_API_KEY"`, `source = " "`, 1)},
		{name: "bearer embedded in provider attribute", src: diagnosticsCredential("header", `"Bearer ghp_123456"`)},
		{name: "marker in locals", src: `locals { k = "ghp_123" }`},
		{name: "marker in a variable default", src: `variable "auth" { default = "Bearer ghp_fixture" }`, literal: "Bearer ghp_fixture"},
		{name: "marker in a reflex require condition", src: strings.Replace(diagnosticsPR,
			`condition = gate.pr_auto_merge.ready`, `condition = gate.pr_auto_merge.ready && (gate.pr_auto_merge.head_sha != "ghp_fixture")`, 1), literal: "ghp_fixture"},
		{name: "marker in templated literal chunk", src: `locals { k = "${"prefix"}: github_pat_example" }`},
		{name: "marker in an external nested object", src: strings.Replace(diagnosticsChain, `UPSTREAM_RUN_ID = self.event.run_id`, `UPSTREAM_RUN_ID = "some AKIAexample marker"`, 1)},
		{name: "marker in kernel expression", src: diagnosticsGateSource(`max(1)`, `title == "-----BEGIN EXAMPLE-----"`)},
		{name: "sk credential shape", src: `locals { k = "sk-abcdef1234567890" }`},
	}
	for i := range cases {
		cases[i].code = "[NERV006]"
		cases[i].nib = true
	}
	cases = append(cases,
		diagnosticsGateCase{name: "reference root allowed", src: diagnosticsCredential("TOKEN", `secret.foo`)},
		diagnosticsGateCase{name: "reference suffix allowed", src: diagnosticsCredential("token_ref", `secret.foo.ref`)},
		diagnosticsGateCase{name: "schema marked reference allowed", src: `signal "fixture_event" "incoming" { auth = secret.foo.ref }`},
		diagnosticsGateCase{name: "structured allowlist", src: diagnosticsOffload, nib: true},
		diagnosticsGateCase{name: "embedded sk is not a prefix boundary", src: `locals { k = "task-abcdef1234567890" }`},
	)
	runDiagnosticsGateCases(t, cases)
}

func TestCheckStaticGates_ProviderCredentialKeys(t *testing.T) {
	t.Parallel()
	for _, key := range []string{"client_secret", "db_PASSWORD", "credential_value", "Api_Key", "github_pat", "auth_ref"} {
		t.Run(key, func(t *testing.T) {
			t.Parallel()
			runDiagnosticsGateCases(t, []diagnosticsGateCase{
				{name: "opaque literal", src: diagnosticsCredential(key, `"opaque fixture value"`), code: "[NERV006]"},
				{name: "secret traversal", src: diagnosticsCredential(key, `secret.fixture.ref`)},
			})
		})
	}
}

func TestCheckStaticGates_StructuredCredentialFields(t *testing.T) {
	t.Parallel()
	const fields = `name = "customs_token", source = "CUSTOMS_API_KEY"`
	before, after, ok := strings.Cut(diagnosticsOffload, `{ `+fields+`, scope = "redact_only" }`)
	if !ok {
		t.Fatal("fixture is missing the scoped secret reference being replaced")
	}
	for _, tc := range []struct{ name, second, code string }{
		{"missing name", `{ source = "AUDIT_KEY" }`, "[NERV006]"},
		{"blank name", `{ name = " ", source = "AUDIT_KEY" }`, "[NERV006]"},
		{"missing source", `{ name = "audit" }`, "[NERV006]"},
		{"dynamic name", `{ name = local.name, source = "AUDIT_KEY" }`, "[NERV006]"},
		{"dynamic source", `{ name = "audit", source = local.name }`, "[NERV006]"},
		{"two valid references", `{ name = "audit", source = "AUDIT_KEY" }`, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			src := diagnosticsEvent + `locals { name = "fixture" }` + "\n" + before + `{ ` + fields + ` }, ` + tc.second + after
			checkDiagnosticsGateCase(t, diagnosticsGateCase{src: src, code: tc.code, nib: true})
		})
	}
}

func TestValidateModule_SecretRefScope(t *testing.T) {
	t.Parallel()
	const local = `locals { secret_scope = "redact_only" }` + "\n"
	for _, tc := range []struct {
		name, src, code string
	}{
		{"literal scope", diagnosticsEvent + diagnosticsOffload, ""},
		{"omitted scope", diagnosticsEvent + strings.Replace(diagnosticsOffload, `, scope = "redact_only"`, "", 1), ""},
		{"dynamic scope", diagnosticsEvent + local + strings.Replace(diagnosticsOffload, `scope = "redact_only"`, `scope = local.secret_scope`, 1), "[NERV006]"},
		{"parenthesized dynamic scope", diagnosticsEvent + local + strings.Replace(diagnosticsOffload, `scope = "redact_only"`, `scope = (local.secret_scope)`, 1), "[NERV006]"},
		{"blank scope", diagnosticsEvent + strings.Replace(diagnosticsOffload, `scope = "redact_only"`, `scope = " "`, 1), "[NERV006]"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			_, diags := lang.ValidateModule(loadDiagnosticsHCL(t, tc.src), diagnosticsRegistry(t), lang.ValidateOptions{NibEnabled: true})
			requireDiagnosticsGate(t, diags, tc.code, false)
		})
	}
}

func TestValidateModule_SecretRefParentheses(t *testing.T) {
	t.Parallel()
	grouped := diagnosticsEvent + strings.Replace(diagnosticsOffload,
		`name = "customs_token", source = "CUSTOMS_API_KEY"`,
		`name = ("customs_token"), source = (("CUSTOMS_API_KEY"))`, 1)
	_, diags := lang.ValidateModule(loadDiagnosticsHCL(t, grouped), diagnosticsRegistry(t), lang.ValidateOptions{NibEnabled: true})
	requireKernelClean(t, diags)

	for _, tc := range []struct {
		name, fields, locals string
	}{
		{"parenthesized blank name", `name = (" "), source = "CUSTOMS_API_KEY"`, ""},
		{"parenthesized local source", `name = "customs_token", source = (local.api_key)`, `locals { api_key = "fixture" }` + "\n"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			src := diagnosticsEvent + tc.locals + strings.Replace(diagnosticsOffload,
				`name = "customs_token", source = "CUSTOMS_API_KEY"`, tc.fields, 1)
			_, diags := lang.ValidateModule(loadDiagnosticsHCL(t, src), diagnosticsRegistry(t), lang.ValidateOptions{NibEnabled: true})
			requireDiagnosticsGate(t, diags, "[NERV006]", false)
		})
	}
}

func TestCheckStaticGates_DecodedSecretMarkerScan(t *testing.T) {
	t.Parallel()
	providerLoaded := loadDiagnosticsHCL(t, `provider "github" { header = "Bearer ghp_fixture" }`)
	providers, diags := lang.DecodeProviderBlocks(providerLoaded.Blocks)
	requireKernelClean(t, diags)
	decodedOnly := lang.CheckStaticGates(lang.ValidatedModule{Providers: providers}, lang.ValidateOptions{})
	requireDiagnosticsGate(t, decodedOnly, "[NERV006]", false)
	withLoaded := lang.CheckStaticGates(lang.ValidatedModule{Loaded: providerLoaded, Providers: providers}, lang.ValidateOptions{})
	requireDiagnosticsGate(t, withLoaded, "[NERV006]", false)

	signalLoaded := loadDiagnosticsHCL(t, `signal "fixture_event" "incoming" { label = "Bearer ghp_fixture" }`)
	signalProviders, diags := lang.DecodeProviderBlocks(signalLoaded.Blocks)
	requireKernelClean(t, diags)
	ext, diags := lang.DecodeExternalBlocks(signalLoaded.Blocks, signalProviders, diagnosticsRegistry(t))
	requireKernelClean(t, diags)
	extOnly := lang.CheckStaticGates(lang.ValidatedModule{External: ext}, lang.ValidateOptions{})
	requireDiagnosticsGate(t, extOnly, "[NERV006]", false)
	extWithLoaded := lang.CheckStaticGates(lang.ValidatedModule{Loaded: signalLoaded, Providers: signalProviders, External: ext}, lang.ValidateOptions{})
	requireDiagnosticsGate(t, extWithLoaded, "[NERV006]", false)
}

func TestValidateModule_SecretDiagnosticOverlap(t *testing.T) {
	t.Parallel()
	_, diags := lang.ValidateModule(loadDiagnosticsHCL(t, `provider "github" { token = "ghp_fixture" }`), diagnosticsRegistry(t), lang.ValidateOptions{})
	requireDiagnosticsGate(t, diags, "[NERV006]", false)

	src := `provider "github" {
  token  = "ghp_fixture"
  header = "Bearer ghp_other"
}`
	_, diags = lang.ValidateModule(loadDiagnosticsHCL(t, src), diagnosticsRegistry(t), lang.ValidateOptions{})
	if len(diags) != 2 {
		t.Fatalf("diagnostics = %v, want one [NERV006] per field", diags)
	}
	for i, diag := range diags {
		if diag.Severity != hcl.DiagError || !strings.HasPrefix(diag.Summary, "[NERV006]") {
			t.Fatalf("diagnostic %d = %v, want [NERV006]", i, diag)
		}
	}
	if diags[0].Subject == nil || diags[1].Subject == nil || *diags[0].Subject == *diags[1].Subject {
		t.Fatalf("expected distinct diagnostic locations, got %v and %v", diags[0].Subject, diags[1].Subject)
	}
}

func TestCheckStaticGates_Merge(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct{ name, expr, code string }{
		{"bare overwrite", "on.sync.title", "[NERV007]"},
		{"conditional overwrite", `on.sync.ready ? on.sync.title : ""`, "[NERV007]"},
		{"unknown function", "coalesce(on.sync.title)", "[NERV007]"},
		{"zero arguments", "max()", "[NERV007]"},
		{"expanded empty tuple for latest", "latest_by_revision(on.sync.seq, []...)", "[NERV007]"},
		{"expanded three arguments for latest", "latest_by_revision(on.sync.seq, [on.sync.title, on.sync.head_sha]...)", "[NERV007]"},
		{"expanded empty tuple for max", "max([]...)", "[NERV007]"},
		{"expanded cross slot latest", "latest_by_revision([on.pr.seq, on.ci.head_sha]...)", "[NERV007]"},
		{"expanded static tuple for latest", "latest_by_revision([on.sync.seq, on.sync.title]...)", ""},
		{"expanded static tuple for max", "max([on.sync.seq, on.sync.title]...)", ""},
		{"unverifiable expansion", "max(local.items...)", "[NERV007]"},
		{"plain latest", "latest_by_revision(on.sync.seq, on.sync.title)", ""},
		{"one argument to latest", "latest_by_revision(on.sync.seq)", "[NERV007]"},
		{"three arguments to latest", "latest_by_revision(on.sync.seq, on.sync.title, 0)", "[NERV007]"},
		{"constant revision", "latest_by_revision(1, on.sync.title)", "[NERV007]"},
		{"cross slot payload", "latest_by_revision(on.pr.seq, on.ci.head_sha)", "[NERV007]"},
		{"cross slot revision", "latest_by_revision(on.pr.seq + on.ci.seq, on.pr.title)", "[NERV007]"},
		{"nested cross slot payload", "latest_by_revision(on.pr.seq, on.pr.ready ? on.pr.title : on.ci.title)", "[NERV007]"},
		{"repeated references to the same slot", "latest_by_revision(on.pr.seq + on.pr.seq, on.pr.ready ? on.pr.title : on.pr.head_sha)", ""},
		{"constant payload", `latest_by_revision(on.pr.seq, "OPEN")`, ""},
		{"parenthesized same slot predicate", `((latest_by_revision(on.sync.seq, on.sync.title == "OPEN")))`, ""},
		{"max time", "max_time(on.sync.seq)", ""},
		{"min time", "min_time(on.sync.seq)", ""},
		{"maximum", "max(on.sync.seq)", ""},
		{"minimum", "min(on.sync.seq)", ""},
		{"union", "set_union([on.sync.title])", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			checkDiagnosticsGateCase(t, diagnosticsGateCase{src: diagnosticsGateSource(tc.expr, "true"), code: tc.code})
		})
	}
}

func runDiagnosticsGateCases(t *testing.T, cases []diagnosticsGateCase) {
	t.Helper()
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			checkDiagnosticsGateCase(t, tc)
		})
	}
}

func checkDiagnosticsGateCase(t *testing.T, tc diagnosticsGateCase) {
	t.Helper()
	loaded := loadDiagnosticsHCL(t, tc.src)
	mod := decodeDiagnosticsFixture(t, loaded, diagnosticsRegistry(t))
	var literalStart int
	if tc.literal != "" {
		quoted := fmt.Sprintf("%q", tc.literal)
		if strings.Count(tc.src, quoted) != 1 {
			t.Fatalf("fixture must contain exactly one %s literal", quoted)
		}
		literalStart = strings.Index(tc.src, quoted)
	}
	diags := lang.CheckStaticGates(mod, lang.ValidateOptions{NibEnabled: tc.nib})
	requireDiagnosticsGate(t, diags, tc.code, tc.wantsAdapter)
	if tc.literal != "" {
		subject := diags[0].Subject
		literalEnd := literalStart + len(tc.literal) + 2
		// HCL ranges for the literal node and the quoted expression differ by the quotes.
		if subject == nil || ((subject.Start.Byte != literalStart || subject.End.Byte != literalEnd) &&
			(subject.Start.Byte != literalStart+1 || subject.End.Byte != literalEnd-1)) {
			t.Errorf("%s subject = %v, want the %q literal", tc.code, subject, tc.literal)
		}
	}
}

func requireDiagnosticsGate(t *testing.T, diags hcl.Diagnostics, code string, wantsAdapter bool) {
	t.Helper()
	if code == "" {
		requireKernelClean(t, diags)
		return
	}
	if len(diags) != 1 || diags[0].Severity != hcl.DiagError || !strings.HasPrefix(diags[0].Summary, code) {
		t.Fatalf("diagnostics = %v, want exactly one %s error", diags, code)
	}
	diag := diags[0]
	if diag.Subject == nil || diag.Subject.Filename != diagnosticsFilename || diag.Subject.Start.Line < 1 {
		t.Errorf("%s subject = %v, want a source location in %s", code, diag.Subject, diagnosticsFilename)
	}
	if wantsAdapter && !strings.Contains(strings.ToLower(diag.Summary+" "+diag.Detail), "nib adapter") {
		t.Errorf("diagnostic does not explain the required adapter (%v): %v", spi.ErrNibRequired, diag)
	}
}

func TestValidateModule_TypeAndAnswerGates(t *testing.T) {
	t.Parallel()
	src := `provider "fixture" { model = "jev-latest" }` + "\n" + functionsBase + `
reflex "fixture_act" "invalid_state_trigger" { on = gate.pr.ready }
reflex "fixture_act" "invalid_answer" {
  on = judge.fixture_classify.answers.completed
  when = self.result.prob
}
`
	loaded := loadDiagnosticsHCL(t, src)
	reg := functionsRegistry(t)
	mod := decodeDiagnosticsFixture(t, loaded, reg)
	if len(mod.Providers) != 1 || mod.Providers[0].Model != "jev-latest" {
		t.Fatal("fixture did not decode the floating provider model")
	}
	sym, buildDiags := lang.BuildSymbolTable(mod.External, mod.Kernel, mod.Locals)
	if !buildDiags.HasErrors() {
		t.Fatal("fixture did not reproduce a symbol builder error")
	}
	typeDiags := lang.CheckTypeAndAnswerGates(sym, mod.Nerv, mod.External, mod.Kernel, mod.Locals)
	for _, code := range []string{"[NERV002]", "[NERV003]"} {
		if !slices.ContainsFunc(typeDiags, func(d *hcl.Diagnostic) bool { return strings.HasPrefix(d.Summary, code) }) {
			t.Fatalf("predecessor fixture is missing %s in %v", code, typeDiags)
		}
	}
	baseline := slices.Concat(buildDiags, typeDiags)
	for _, d := range baseline {
		if d.Subject == nil || d.Subject.Filename != diagnosticsFilename || d.Subject.Start.Line <= 1 {
			t.Fatalf("predecessor diagnostic must follow the provider on line 1: %v", d)
		}
	}
	// Byte offsets give source order within this single synthetic file.
	slices.SortFunc(baseline, func(a, b *hcl.Diagnostic) int {
		if diff := a.Subject.Start.Byte - b.Subject.Start.Byte; diff != 0 {
			return diff
		}
		return strings.Compare(a.Summary, b.Summary)
	})
	got, diags := lang.ValidateModule(loaded, reg, lang.ValidateOptions{})
	if got.Symbols == nil || len(diags) != len(baseline)+1 {
		t.Fatalf("unified validation diagnostics = %v, want [NERV001] and %v with a symbol table", diags, baseline)
	}
	requireDiagnosticsGate(t, diags[:1], "[NERV001]", false)
	if diags[0].Subject == nil || diags[0].Subject.Start.Line != 1 {
		t.Errorf("[NERV001] subject = %v, want the first-line provider", diags[0].Subject)
	}
	if !reflect.DeepEqual(diags[1:], baseline) {
		t.Errorf("predecessor diagnostics in order = %v, want %v", diags[1:], baseline)
	}
}

func TestStaticGates_Adversarial(t *testing.T) {
	// Probe 1: sibling decoders and validations reuse the same loaded HCL across option changes.
	// Probe 2: identical provider alias, signal, gate, merge slot and local names keep separate meanings.
	// Probe 3: formatter output has an independent exact oracle, including a missing subject and ties.
	// Probe 4: partial failures retain static errors, suppress cascades and leave a later valid load usable.
	// Probe 5: two real .nerv.hcl files cross the loader and compiler boundary with default options.
	t.Parallel()
	t.Run("sibling decoders and option changes", diagnosticsSiblingProbe)
	t.Run("same name in separate scopes", diagnosticsCollisionProbe)
	t.Run("formatting order and defensive copy", diagnosticsFormatProbe)
	t.Run("partial decode and recovery", diagnosticsPartialProbe)
	t.Run("directory loader and top level blocks", diagnosticsDirectoryProbe)
}

func diagnosticsSiblingProbe(t *testing.T) {
	t.Parallel()
	loaded := loadDiagnosticsHCL(t, diagnosticsEvent+diagnosticsReadTask)
	reg := diagnosticsRegistry(t)
	first := decodeDiagnosticsFixture(t, loaded, reg)
	if len(first.External.Tasks) != 1 || first.External.Tasks[0].Timeout != 90*time.Second {
		t.Fatal("fixture must decode a single task under the hard timeout")
	}
	rejected := lang.CheckStaticGates(first, lang.ValidateOptions{})
	_, enabled := lang.ValidateModule(loaded, reg, lang.ValidateOptions{NibEnabled: true})
	later := decodeDiagnosticsFixture(t, loaded, reg)
	for _, task := range later.External.Tasks {
		if task.Timeout != 90*time.Second || task.OnExpr == nil {
			t.Fatal("validation changed the source seen by a sibling decoder")
		}
	}
	_, disabled := lang.ValidateModule(loaded, reg, lang.ValidateOptions{})
	requireDiagnosticsGate(t, rejected, "[NERV005]", true)
	requireKernelClean(t, enabled)
	requireDiagnosticsGate(t, disabled, "[NERV005]", true)
	if !reflect.DeepEqual(first, later) {
		t.Fatal("validation changed the sibling decoders' view of the module")
	}
}

func diagnosticsCollisionProbe(t *testing.T) {
	t.Parallel()
	const providers = `provider "typesafe" {}
provider "typesafe" {
  alias = "incoming"
  model = "jev-2026-11-03"
}
locals { incoming = "disk-full" }
`
	gate := strings.NewReplacer(`gate "aggregate"`, `gate "incoming"`, `on "sync"`, `on "incoming"`,
		`merge   { title`, `merge   { incoming`).Replace(diagnosticsGateSource("latest_by_revision(on.incoming.seq, on.incoming.title)", "true"))
	alternate := strings.Replace(diagnosticsJudge, "  criteria", "  provider = provider.typesafe.incoming\n  criteria", 1)
	load := func(judge string) lang.ValidatedModule {
		t.Helper()
		loaded := loadDiagnosticsHCL(t, providers+diagnosticsEvent+gate+judge)
		return decodeDiagnosticsFixture(t, loaded, diagnosticsRegistry(t))
	}
	bound, unbound := load(alternate), load(diagnosticsJudge)
	if len(bound.Providers) != 2 || len(bound.External.Judges) != 1 || len(unbound.External.Judges) != 1 ||
		bound.External.Judges[0].Provider != "provider.typesafe.incoming" || unbound.External.Judges[0].Provider != "provider.typesafe" {
		t.Fatal("fixture did not decode the distinct provider bindings")
	}
	opts := lang.ValidateOptions{NibEnabled: true}
	good, bad := lang.CheckStaticGates(bound, opts), lang.CheckStaticGates(unbound, opts)
	requireKernelClean(t, good)
	requireDiagnosticsGate(t, bad, "[NERV001]", false)
	if *bad[0].Subject != unbound.External.Judges[0].Range {
		t.Errorf("missing locked model subject = %v, want judge range %v", bad[0].Subject, unbound.External.Judges[0].Range)
	}
}

func diagnosticsFormatProbe(t *testing.T) {
	t.Parallel()
	located := func(file string, line, col int, summary, detail string) *hcl.Diagnostic {
		return &hcl.Diagnostic{Severity: hcl.DiagError, Summary: summary, Detail: detail,
			Subject: &hcl.Range{Filename: file, Start: hcl.Pos{Line: line, Column: col}}}
	}
	input := hcl.Diagnostics{
		located("z.nerv.hcl", 1, 1, "Last file", "file"),
		located("a.nerv.hcl", 4, 7, "Zebra", "second summary"),
		{Severity: hcl.DiagError, Summary: "Missing registry", Detail: "no location available"},
		located("a.nerv.hcl", 2, 9, "Earlier line", "line"),
		located("a.nerv.hcl", 4, 7, "Alpha", "first summary"),
		located("a.nerv.hcl", 4, 2, "Earlier column", "column"),
	}
	const want = `<unknown>:0:0: Missing registry: no location available
a.nerv.hcl:2:9: Earlier line: line
a.nerv.hcl:4:2: Earlier column: column
a.nerv.hcl:4:7: Alpha: first summary
a.nerv.hcl:4:7: Zebra: second summary
z.nerv.hcl:1:1: Last file: file`
	before := slices.Clone(input)
	got := lang.FormatDiagnostics(input)
	if !slices.Equal(input, before) {
		t.Fatal("formatter sorted the caller's diagnostic slice in place")
	}
	if strings.TrimSuffix(got, "\n") != want {
		t.Fatalf("formatted diagnostics:\n%s\nwant:\n%s", got, want)
	}
	shuffled := slices.Clone(before)
	for range len(input) {
		shuffled = append(shuffled[1:], shuffled[0])
		original := slices.Clone(shuffled)
		if out := lang.FormatDiagnostics(shuffled); out != got || !slices.Equal(shuffled, original) {
			t.Fatalf("formatting a rotated input changed the output or caller's order: %q", out)
		}
	}
}

func diagnosticsPartialProbe(t *testing.T) {
	t.Parallel()
	const bad = `task "fixture_read" "broken" {}
locals {
  zeta = uuid()
  alpha = timestamp()
}
provider "typesafe" { model = "jev-latest" }
`
	loaded := loadDiagnosticsHCL(t, bad+diagnosticsGateSource("max(on.sync.seq)", "true"))
	reg := diagnosticsRegistry(t)
	opts := lang.ValidateOptions{NibEnabled: true}
	providers, ds := lang.DecodeProviderBlocks(loaded.Blocks)
	requireKernelClean(t, ds)
	for _, tc := range []struct {
		registry *lang.SchemaRegistry
		summary  string
	}{{nil, "Missing schema registry"}, {reg, "Missing on expression"}} {
		ext, baseline := lang.DecodeExternalBlocks(loaded.Blocks, providers, tc.registry)
		if len(ext.Tasks) != 0 || len(baseline) != 1 || baseline[0].Summary != tc.summary {
			t.Fatalf("fixture did not reproduce %q in the external decoder: %v", tc.summary, baseline)
		}
	}
	withoutRegistry, noRegDiags := lang.ValidateModule(loaded, nil, opts)
	withoutOn, noOnDiags := lang.ValidateModule(loaded, reg, opts)
	recovered, recoveredDiags := lang.ValidateModule(loadDiagnosticsHCL(t, diagnosticsEvent+diagnosticsReadTask), reg, opts)
	assertDiagnosticsPartial(t, withoutRegistry, noRegDiags, "Missing schema registry")
	assertDiagnosticsPartial(t, withoutOn, noOnDiags, "Missing on expression")
	requireKernelClean(t, recoveredDiags)
	if recovered.Symbols == nil || len(recovered.External.Tasks) != 1 {
		t.Fatal("valid load after partial failure did not build task symbols")
	}
	for range 12 {
		_, again := lang.ValidateModule(loaded, nil, opts)
		if !reflect.DeepEqual(again, noRegDiags) {
			t.Fatalf("partial diagnostics changed across identical runs: %v vs %v", again, noRegDiags)
		}
	}
}

func assertDiagnosticsPartial(t *testing.T, mod lang.ValidatedModule, diags hcl.Diagnostics, decodeSummary string) {
	t.Helper()
	if mod.Symbols != nil || len(mod.Kernel.Gates) != 1 || len(mod.Locals) != 2 || len(mod.Providers) != 1 {
		t.Fatal("partial validation must keep successfully decoded blocks and skip symbol assembly")
	}
	want := []string{decodeSummary, "[NERV004]", "[NERV004]", "[NERV001]"}
	if len(diags) != len(want) {
		t.Fatalf("partial diagnostics = %v, want %v without cascading type errors", diags, want)
	}
	for i, prefix := range want {
		if diags[i].Severity != hcl.DiagError || !strings.HasPrefix(diags[i].Summary, prefix) {
			t.Fatalf("partial diagnostic %d = %v, want error %q in source order", i, diags[i], prefix)
		}
	}
	if diags[1].Subject == nil || diags[1].Subject.Start.Line != 3 || diags[2].Subject == nil || diags[2].Subject.Start.Line != 4 {
		t.Fatalf("the two local diagnostics must be sorted by source line, got %v and %v", diags[1], diags[2])
	}
}

func TestValidateModule_UnknownBlockPartial(t *testing.T) {
	t.Parallel()
	const src = `mystery "unsupported" {}
reflex "fixture_act" "broken" { on = signal.fixture_event.missing }
provider "fixture" { model = "jev-latest" }
`
	loaded := loadDiagnosticsHCL(t, src)
	reg := functionsRegistry(t)
	baseline := decodeDiagnosticsFixture(t, loaded, reg)
	if len(loaded.Blocks) != 3 || loaded.Blocks[0].Type != "mystery" ||
		len(baseline.External.Reflexes) != 1 || len(baseline.Providers) != 1 || baseline.Providers[0].Model != "jev-latest" {
		t.Fatal("fixture must load the unknown block and decode the reflex and floating provider")
	}
	sym, buildDiags := lang.BuildSymbolTable(baseline.External, baseline.Kernel, baseline.Locals)
	if !slices.ContainsFunc(buildDiags, func(d *hcl.Diagnostic) bool {
		return d.Severity == hcl.DiagError && d.Summary == "Invalid trigger expression" &&
			strings.Contains(d.Detail, `unknown signal "signal.fixture_event.missing"`)
	}) {
		t.Fatalf("fixture did not reproduce the unresolved signal in the symbol builder: %v", buildDiags)
	}
	typeDiags := lang.CheckTypeAndAnswerGates(sym, baseline.Nerv, baseline.External, baseline.Kernel, baseline.Locals)
	if !slices.ContainsFunc(typeDiags, func(d *hcl.Diagnostic) bool {
		return strings.HasPrefix(d.Summary, "[NERV002]") && strings.Contains(d.Detail, "signal.fixture_event.missing")
	}) {
		t.Fatalf("fixture did not reproduce the unresolved signal in the type gate: %v", typeDiags)
	}
	mod, diags := lang.ValidateModule(loaded, reg, lang.ValidateOptions{})
	if mod.Symbols != nil || len(diags) != 2 {
		t.Fatalf("unknown block yielded symbols = %t and diagnostics = %v, want no symbols and only two errors", mod.Symbols != nil, diags)
	}
	unknown := diags[0]
	if unknown.Severity != hcl.DiagError || unknown.Subject == nil || unknown.Subject.Filename != diagnosticsFilename ||
		unknown.Subject.Start.Line != 1 || !strings.Contains(unknown.Summary+" "+unknown.Detail, "mystery") {
		t.Errorf("first diagnostic = %v, want a located error identifying mystery", unknown)
	}
	requireDiagnosticsGate(t, diags[1:], "[NERV001]", false)
	if diags[1].Subject == nil || diags[1].Subject.Start.Line != 3 {
		t.Errorf("[NERV001] subject = %v, want the provider on line 3", diags[1].Subject)
	}
}

func diagnosticsDirectoryProbe(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	writeSource(t, dir, "z.nerv.hcl", diagnosticsChain)
	writeSource(t, dir, "a.nerv.hcl", `variable "scope" { default = "demo" }
locals {
  label  = "task-123"
  status = "disk-full"
}
`)
	loaded, ds, err := lang.LoadDirectory(t.Context(), dir)
	requireLoaded(t, ds, err)
	reg := diagnosticsRegistry(t)
	baseline := decodeDiagnosticsFixture(t, loaded, reg)
	if len(loaded.Files) != 2 || len(baseline.Locals) != 2 || baseline.Nerv == nil || len(baseline.Nerv.RetireRules) != 2 {
		t.Fatal("directory fixture did not decode two files, both normalized locals and both retire rules")
	}
	mod, clean := lang.ValidateModule(loaded, reg, lang.ValidateOptions{})
	unknown := loadDiagnosticsHCL(t, `mystery "unsupported" {}`)
	_, rejected := lang.ValidateModule(unknown, reg, lang.ValidateOptions{})
	requireKernelClean(t, clean)
	assertDiagnosticsModule(t, mod, loaded, [6]int{1, 0, 0, 1, 0, 2})
	if len(mod.Locals) != 2 || mod.Symbols == nil {
		t.Fatal("directory validation did not preserve locals or assemble symbols")
	}
	if len(rejected) != 1 || rejected[0].Severity != hcl.DiagError || rejected[0].Subject == nil ||
		rejected[0].Subject.Filename != diagnosticsFilename || !strings.Contains(rejected[0].Summary+" "+rejected[0].Detail, "mystery") {
		t.Fatalf("unknown block diagnostics = %v, want one located error identifying mystery", rejected)
	}
}

func TestCheckStaticGates_MissingDecodedExpressions(t *testing.T) {
	t.Parallel()
	src := diagnosticsEvent + diagnosticsOffload + `locals { impure = uuid() }`
	mod := decodeDiagnosticsFixture(t, loadDiagnosticsHCL(t, src), diagnosticsRegistry(t))
	if len(mod.External.Reflexes) != 1 || mod.External.Reflexes[0].OnExpr == nil || mod.Locals["impure"] == nil {
		t.Fatal("fixture did not decode the trigger and the real impure expression")
	}
	mod.External.Reflexes[0].OnExpr = nil
	mod.External.Reflexes[0].Attrs["secret_refs"] = nil
	mod.Locals["absent"] = nil
	mod.Kernel = lang.KernelBlocks{
		Gates:    []lang.GateBlock{{OnSlots: []lang.GateOnSlot{{}}, GC: &lang.GateGCSpec{}}},
		Timeouts: []lang.TimeoutBlock{{}},
		Neurons:  []lang.NeuronBlock{{Inputs: []lang.NeuronInput{{}}, Emits: []lang.NeuronEmit{{}}}},
	}
	diags := lang.CheckStaticGates(mod, lang.ValidateOptions{NibEnabled: true})
	requireDiagnosticsGate(t, diags, "[NERV004]", false)
}

func TestValidateModule_NilRegistrySubjectless(t *testing.T) {
	t.Parallel()
	loaded := loadDiagnosticsHCL(t, diagnosticsEvent)
	mod, diags := lang.ValidateModule(loaded, nil, lang.ValidateOptions{})
	if mod.Symbols != nil {
		t.Fatal("nil registry must skip symbol table assembly")
	}
	if len(diags) != 1 || diags[0].Subject != nil || !strings.HasPrefix(diags[0].Summary, "Missing schema registry") {
		t.Fatalf("nil registry diagnostics = %v, want one subjectless Missing schema registry error", diags)
	}
	before := slices.Clone(diags)
	formatted := lang.FormatDiagnostics(diags)
	if !strings.HasPrefix(formatted, "<unknown>:0:0: Missing schema registry:") {
		t.Fatalf("formatted diagnostics = %q, want <unknown>:0:0 prefix", formatted)
	}
	if !slices.Equal(diags, before) {
		t.Fatal("FormatDiagnostics mutated the caller's diagnostics slice")
	}
	for range 8 {
		_, again := lang.ValidateModule(loaded, nil, lang.ValidateOptions{})
		if !reflect.DeepEqual(again, diags) || lang.FormatDiagnostics(again) != formatted {
			t.Fatalf("nil registry diagnostics changed across runs: %v vs %v", again, diags)
		}
	}

	withModel := loadDiagnosticsHCL(t, `provider "typesafe" { model = "jev-latest" }`+"\n"+diagnosticsEvent)
	otherMod, otherDiags := lang.ValidateModule(withModel, nil, lang.ValidateOptions{})
	if otherMod.Symbols != nil ||
		!slices.ContainsFunc(otherDiags, func(d *hcl.Diagnostic) bool {
			return d.Subject == nil && strings.HasPrefix(d.Summary, "Missing schema registry")
		}) ||
		!slices.ContainsFunc(otherDiags, func(d *hcl.Diagnostic) bool {
			return strings.HasPrefix(d.Summary, "[NERV001]")
		}) {
		t.Fatalf("nil registry lost static findings or built symbols: %v", otherDiags)
	}
}
