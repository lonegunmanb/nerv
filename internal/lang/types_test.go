package lang_test

import (
	"os"
	"slices"
	"strings"
	"testing"

	"github.com/hashicorp/hcl/v2"
	"github.com/hashicorp/hcl/v2/hclsyntax"
	"github.com/hashicorp/hcl/v2/hclwrite"
	"github.com/lonegunmanb/golden"
	"github.com/lonegunmanb/nerv/internal/lang"
	"github.com/lonegunmanb/nerv/internal/spi"
	"github.com/zclconf/go-cty/cty"
)

const typesFilename = "types.nerv.hcl"

// Set NERV_RUN_PENDING_LANG_TYPES_TESTS=1 to exercise the assertions while
// implementing Slice 013a.
func skipPendingLangTypes(t *testing.T) {
	t.Helper()
	if os.Getenv("NERV_RUN_PENDING_LANG_TYPES_TESTS") != "1" {
		t.Skip("pending implementation in next worker")
	}
}

func TestDecodeLocals_MergesNormalizedFiles(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	a := writeSource(t, dir, "a.nerv.hcl", "locals { number = 7 }\n")
	b := writeSource(t, dir, "b.nerv.hcl", `locals { name = "issue" }
variable "ignored" {}
`)
	loaded, ds, err := lang.LoadDirectory(t.Context(), dir)
	requireLoaded(t, ds, err)
	requireBlock(t, loaded.Blocks, 0, "local", "", "number")
	requireBlock(t, loaded.Blocks, 1, "local", "", "name")
	requireBlock(t, loaded.Blocks, 2, "variable", "", "ignored")

	got, ds := lang.DecodeLocals(loaded.Blocks)
	// PENDING_IMPL: all local expressions retain their value and original source range.
	skipPendingLangTypes(t)
	requireKernelClean(t, ds)
	if len(got) != 2 {
		t.Fatalf("local names = %v, want number and name", got)
	}
	requireExpression(t, got["number"], a.Path, string(a.Source), "7")
	requireExpressionValue(t, got["number"], cty.NumberIntVal(7))
	requireExpression(t, got["name"], b.Path, string(b.Source), `"issue"`)
	requireExpressionValue(t, got["name"], cty.StringVal("issue"))
}

func TestDecodeLocals_DuplicateAcrossFiles(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	writeSource(t, dir, "a.nerv.hcl", "locals { shared = 1 }\n")
	duplicate := writeSource(t, dir, "b.nerv.hcl", "locals { shared = 2 }\n")
	loaded, ds, err := lang.LoadDirectory(t.Context(), dir)
	requireLoaded(t, ds, err)
	requireBlock(t, loaded.Blocks, 0, "local", "", "shared")
	requireBlock(t, loaded.Blocks, 1, "local", "", "shared")

	_, ds = lang.DecodeLocals(loaded.Blocks)
	// PENDING_IMPL: the duplicate local is rejected at its declaration in the second file.
	skipPendingLangTypes(t)
	requireTypeDiagnostic(t, ds, duplicate.Path, "duplicate", "shared")
}

func TestDecodeLocals_RawBlocks(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct{ name, src, wantError string }{
		{"unlabeled", "locals { value = 19 }", ""},
		{"label", `locals "unexpected" { value = 19 }`, "label"},
		{"nested", "locals {\n  value = 19\n  nested {}\n}", "nested"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			block := rawLocalsBlock(t, tc.src)
			got, ds := lang.DecodeLocals([]*golden.HclBlock{block})
			// PENDING_IMPL: raw locals accept attributes and reject labels and nested blocks.
			skipPendingLangTypes(t)
			if tc.wantError != "" {
				requireTypeDiagnostic(t, ds, typesFilename, tc.wantError)
				return
			}
			requireKernelClean(t, ds)
			if len(got) != 1 {
				t.Fatalf("local names = %v, want only value", got)
			}
			requireExpression(t, got["value"], typesFilename, tc.src, "19")
		})
	}
}

func rawLocalsBlock(t *testing.T, src string) *golden.HclBlock {
	t.Helper()
	parsed, ds := hclsyntax.ParseConfig([]byte(src), typesFilename, hcl.InitialPos)
	requireKernelClean(t, ds)
	written, ds := hclwrite.ParseConfig([]byte(src), typesFilename, hcl.InitialPos)
	requireKernelClean(t, ds)
	body, ok := parsed.Body.(*hclsyntax.Body)
	if !ok || len(body.Blocks) != 1 || body.Blocks[0].Type != "locals" || len(written.Body().Blocks()) != 1 {
		t.Fatal("fixture must contain one raw locals block")
	}
	// Golden's normalizer drops labels and children on locals. Preserve the raw
	// parser input to exercise the raw-block contract of DecodeLocals.
	return golden.NewHclBlock(body.Blocks[0], written.Body().Blocks()[0], nil)
}

func requireTypeDiagnostic(t *testing.T, ds hcl.Diagnostics, path string, terms ...string) {
	t.Helper()
	for _, d := range ds {
		if d.Severity != hcl.DiagError || d.Subject == nil || d.Subject.Filename != path || d.Subject.Start.Line < 1 || d.Subject.End.Byte <= d.Subject.Start.Byte {
			continue
		}
		text := strings.ToLower(d.Summary + " " + d.Detail)
		if slices.IndexFunc(terms, func(term string) bool { return !strings.Contains(text, term) }) == -1 {
			return
		}
	}
	t.Fatalf("want a positioned error mentioning %q in %s, got %v", terms, path, ds)
}

const typesExternals = `
signal "fixture_input" "zulu" {}
signal "fixture_input" "alpha" {}
judge "fixture_classifier" "alpha" {
  on = signal.fixture_input.alpha
  prompts = {
    needs_review = "Does this need review?"
    "révision-雪" = "Is this a revision?"
  }
}
judge "fixture_classifier" "keyed" {
  on = timeout.sofa_delivery_overdue.expired
  prompts = { ready = "Is it ready?" }
}
task "fixture_draft" "alpha" { on = judge.fixture_classifier.alpha.completed }
task "fixture_draft" "keyed" { on = judge.fixture_classifier.keyed.completed }
reflex "fixture_notify" "alpha" { on = task.fixture_draft.keyed.succeeded }
`

const typesKernel = `
gate "issue_tracker" {
  key_by = number
  on "sync" {
    from = signal.fixture_input.alpha
    key = self.event.number
  }
  on "judged" {
    from = judge.fixture_classifier.alpha.completed
    key = self.event.number
  }
  merge {
    latest_number = max(on.sync.number)
  }
  derived {
    open = is_open && latest_number > 0
    is_open = latest_number != null
  }
  gc {
    when = !open
    idle_for = "14d"
  }
}
gate "sofa_run_sla" {
  key_by = string
  on "status" {
    from = signal.fixture_input.zulu
    key = self.event.run_id
  }
  merge { issue_number = max(on.status.number) }
  derived { in_progress = issue_number > 0 }
}
timeout "sofa_delivery_overdue" {
  while = gate.sofa_run_sla.in_progress
  after = "2h"
}
neuron "news" {
  key_by = number
  decay = "24h"
  threshold = 1
  input "signal" {
    from = signal.fixture_input.alpha
    key = self.event.number
    score = 1
  }
  emit "notice" { headline = "news" }
}
`

func typesRegistry(t *testing.T) *lang.SchemaRegistry {
	t.Helper()
	reg := lang.NewSchemaRegistry()
	signal := externalSchema(lang.KindSignal, "fixture", "fixture_input")
	signal.Outputs = map[string]cty.Type{"number": cty.Number, "run_id": cty.String}
	registerExternalSchema(t, reg, signal)
	judge := externalSchema(lang.KindJudge, "fixture", "fixture_classifier", externalAttr("prompts", cty.DynamicPseudoType))
	judge.Outputs = map[string]cty.Type{"answer": cty.String, "confidence": cty.Number}
	judge.OutputAnswers = map[string]lang.AnswerKind{"answer": lang.AnswerClass, "confidence": lang.AnswerScore}
	judge.DynamicAnswerAttr = "prompts"
	judge.DynamicAnswerKind = lang.AnswerProb
	registerExternalSchema(t, reg, judge)
	task := externalSchema(lang.KindTask, "fixture", "fixture_draft")
	task.Execution = spi.ExecutionComplexOffload
	task.Outputs = map[string]cty.Type{"issue_number": cty.Number}
	registerExternalSchema(t, reg, task)
	reflex := externalSchema(lang.KindReflex, "fixture", "fixture_notify")
	reflex.Idempotency = spi.IdempotencyIdempotent
	reflex.Outputs = map[string]cty.Type{"run_id": cty.String}
	registerExternalSchema(t, reg, reflex)
	return reg
}

func typesFixture(t *testing.T, src string) (lang.ExternalBlocks, lang.KernelBlocks) {
	t.Helper()
	loaded, ds, err := lang.LoadSourceBytes(typesFilename, []byte(src))
	requireLoaded(t, ds, err)
	ext, ds := lang.DecodeExternalBlocks(loaded.Blocks, nil, typesRegistry(t))
	requireKernelClean(t, ds)
	kern, ds := lang.DecodeKernelBlocks(loaded.Blocks)
	requireKernelClean(t, ds)
	return ext, kern
}

func typesExpr(t *testing.T, expr string) hcl.Expression {
	t.Helper()
	return parseFixtureExpression(t, typesFilename, expr, hcl.InitialPos)
}

func typesSymbols(t *testing.T, locals map[string]hcl.Expression) *lang.SymbolTable {
	t.Helper()
	ext, kern := typesFixture(t, typesExternals+typesKernel)
	requireKernelCounts(t, kern, 2, 1, 1)
	if len(ext.Signals) != 2 || len(ext.Judges) != 2 || len(ext.Tasks) != 2 || len(ext.Reflexes) != 1 {
		t.Fatal("fixture decoders did not produce all external triggers")
	}
	sym, ds := lang.BuildSymbolTable(ext, kern, locals)
	requireKernelClean(t, ds)
	return sym
}

const (
	typesSignal  = "signal.fixture_input.alpha"
	typesJudge   = "judge.fixture_classifier.alpha.completed"
	typesTask    = "task.fixture_draft.alpha.succeeded"
	typesReflex  = "reflex.fixture_notify.alpha.succeeded"
	typesTimeout = "timeout.sofa_delivery_overdue.expired"
	typesNeuron  = `neuron.news.fired["notice"]`
)

type inferTypeCase struct {
	name       string
	expr       string
	life       lang.LifecycleKind
	typ        cty.Type
	answer     lang.AnswerKind
	errorTerms []string
}

func TestInferExpr_TriggerScopes(t *testing.T) {
	t.Parallel()
	sym := typesSymbols(t, nil)
	for _, group := range []struct {
		name, trigger string
		cases         []inferTypeCase
	}{
		{"signal", typesSignal, []inferTypeCase{
			{name: "event", expr: "self.event.number", life: lang.LifecycleEvent, typ: cty.Number},
			{name: "no_key", expr: "self.key", errorTerms: []string{"key"}},
			{name: "no_result", expr: "self.result.number", errorTerms: []string{"result"}},
			{name: "explicit_gate", expr: "gate.issue_tracker[self.event.number].open", life: lang.LifecycleState, typ: cty.Bool},
			{name: "no_implicit_gate", expr: "gate.issue_tracker.open", errorTerms: []string{"issue_tracker"}},
		}},
		{"judge_completed", typesJudge, []inferTypeCase{
			{name: "upstream_event", expr: "self.event.number", life: lang.LifecycleEvent, typ: cty.Number},
			{name: "dynamic_result", expr: "self.result.needs_review", life: lang.LifecycleResult, answer: lang.AnswerProb},
			{name: "static_result", expr: "self.result.answer", life: lang.LifecycleResult, typ: cty.String, answer: lang.AnswerClass},
			{name: "unknown_question", expr: "self.result.missing_question", errorTerms: []string{"missing_question"}},
			{name: "no_key", expr: "self.key", errorTerms: []string{"key"}},
			{name: "no_implicit_gate", expr: "gate.issue_tracker.open", errorTerms: []string{"issue_tracker"}},
		}},
		{"task_succeeded", typesTask, []inferTypeCase{
			{name: "upstream_event", expr: "self.event.number", life: lang.LifecycleEvent, typ: cty.Number},
			{name: "task_output", expr: "self.result.issue_number", life: lang.LifecycleResult, typ: cty.Number},
			{name: "unbound_gate", expr: "gate.issue_tracker.open", errorTerms: []string{"issue_tracker"}},
			{name: "indexed_gate", expr: "gate.issue_tracker[self.result.issue_number].open", life: lang.LifecycleState, typ: cty.Bool},
		}},
		{"reflex_succeeded", typesReflex, []inferTypeCase{
			{name: "receipt", expr: "self.event.run_id", life: lang.LifecycleEvent, typ: cty.String},
			{name: "inherited_key", expr: "self.key", typ: cty.String},
			{name: "inherited_gate", expr: "gate.sofa_run_sla.issue_number", life: lang.LifecycleState, typ: cty.Number},
			{name: "no_result", expr: "self.result.run_id", errorTerms: []string{"result"}},
		}},
		{"gate_edge", "rising(gate.issue_tracker.open)", []inferTypeCase{
			{name: "key", expr: "self.key", typ: cty.Number},
			{name: "bound_gate", expr: "gate.issue_tracker.open", life: lang.LifecycleState, typ: cty.Bool},
			{name: "other_gate_requires_index", expr: "gate.sofa_run_sla.issue_number", errorTerms: []string{"sofa_run_sla"}},
			{name: "other_gate_with_index", expr: `gate.sofa_run_sla["run"].issue_number`, life: lang.LifecycleState, typ: cty.Number},
			{name: "no_result", expr: "self.result.open", errorTerms: []string{"result"}},
		}},
		{"timeout_expired", typesTimeout, []inferTypeCase{
			{name: "key", expr: "self.key", typ: cty.String},
			{name: "bound_gate", expr: "gate.sofa_run_sla.issue_number", life: lang.LifecycleState, typ: cty.Number},
			{name: "elapsed", expr: "self.event.elapsed", life: lang.LifecycleEvent, typ: cty.String},
			{name: "other_gate_requires_index", expr: "gate.issue_tracker.open", errorTerms: []string{"issue_tracker"}},
			{name: "no_result", expr: "self.result.elapsed", errorTerms: []string{"result"}},
		}},
		{"neuron_fired", typesNeuron, []inferTypeCase{
			{name: "key", expr: "self.key", typ: cty.Number},
			{name: "emit_payload", expr: "self.event.headline", life: lang.LifecycleEvent, typ: cty.String},
			{name: "no_result", expr: "self.result.headline", errorTerms: []string{"result"}},
			{name: "no_implicit_gate", expr: "gate.issue_tracker.open", errorTerms: []string{"issue_tracker"}},
			{name: "indexed_gate", expr: "gate.issue_tracker[self.key].open", life: lang.LifecycleState, typ: cty.Bool},
		}},
	} {
		t.Run(group.name, func(t *testing.T) {
			t.Parallel()
			runInferTypeCases(t, sym, lang.EvalScope{On: typesExpr(t, group.trigger)}, group.cases)
		})
	}
}

func runInferTypeCases(t *testing.T, sym *lang.SymbolTable, scope lang.EvalScope, cases []inferTypeCase) {
	t.Helper()
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got, ds := lang.InferExpr(sym, scope, typesExpr(t, tc.expr))
			// PENDING_IMPL: inference resolves only the bindings available in this scope.
			skipPendingLangTypes(t)
			if len(tc.errorTerms) != 0 {
				requireTypeDiagnostic(t, ds, typesFilename, tc.errorTerms...)
				return
			}
			requireKernelClean(t, ds)
			requireStaticType(t, got, tc.life, tc.typ, tc.answer)
		})
	}
}

func requireStaticType(t *testing.T, got lang.StaticType, life lang.LifecycleKind, typ cty.Type, answer lang.AnswerKind) {
	t.Helper()
	if (life != "" && got.Lifecycle != life) || (typ != cty.NilType && !typ.Equals(got.CtyType)) || got.Answer != answer {
		t.Errorf("static type = {%s, %#v, %s}, want {%s, %#v, %s}; empty lifecycle or nil cty type is unconstrained",
			got.Lifecycle, got.CtyType, got.Answer, life, typ, answer)
	}
}

func TestInferExpr_GateSections(t *testing.T) {
	t.Parallel()
	sym := typesSymbols(t, nil)
	for _, group := range []struct {
		section string
		cases   []inferTypeCase
	}{
		{"merge", []inferTypeCase{
			{name: "event_slot", expr: "on.sync.number", life: lang.LifecycleEvent, typ: cty.Number},
			{name: "result_slot", expr: "on.judged.confidence", life: lang.LifecycleResult, typ: cty.Number, answer: lang.AnswerScore},
			{name: "unknown_slot", expr: "on.missing.number", errorTerms: []string{"missing"}},
			{name: "bare_signal", expr: typesSignal + ".number", errorTerms: []string{"signal"}},
		}},
		{"derived", []inferTypeCase{
			{name: "merge_slot", expr: "latest_number", life: lang.LifecycleState, typ: cty.Number},
			{name: "forward_pin", expr: "is_open", life: lang.LifecycleState, typ: cty.Bool},
			{name: "no_self", expr: "self.event.number", errorTerms: []string{"self"}},
			{name: "no_on", expr: "on.sync.number", errorTerms: []string{"on"}},
		}},
		{"gc.when", []inferTypeCase{
			{name: "merge_slot", expr: "latest_number", life: lang.LifecycleState, typ: cty.Number},
			{name: "derived_pin", expr: "open", life: lang.LifecycleState, typ: cty.Bool},
			{name: "no_self", expr: "self.key", errorTerms: []string{"self"}},
			{name: "no_on", expr: "on.sync.number", errorTerms: []string{"on"}},
		}},
	} {
		t.Run(group.section, func(t *testing.T) {
			t.Parallel()
			runInferTypeCases(t, sym, lang.EvalScope{Gate: "issue_tracker", Section: group.section}, group.cases)
		})
	}
}

func TestInferExpr_InheritedJudgeAndTaskBindings(t *testing.T) {
	t.Parallel()
	sym := typesSymbols(t, nil)
	for _, trigger := range []string{"judge.fixture_classifier.keyed.completed", "task.fixture_draft.keyed.succeeded"} {
		t.Run(trigger, func(t *testing.T) {
			t.Parallel()
			runInferTypeCases(t, sym, lang.EvalScope{On: typesExpr(t, trigger)}, []inferTypeCase{
				{name: "key", expr: "self.key", typ: cty.String},
				{name: "upstream_event", expr: "self.event.elapsed", life: lang.LifecycleEvent, typ: cty.String},
				{name: "own_gate", expr: "gate.sofa_run_sla.issue_number", life: lang.LifecycleState, typ: cty.Number},
				{name: "other_gate", expr: "gate.issue_tracker.open", errorTerms: []string{"issue_tracker"}},
			})
		})
	}
}

func TestInferExpr_AddressingAndFunctions(t *testing.T) {
	t.Parallel()
	sym := typesSymbols(t, nil)
	runInferTypeCases(t, sym, lang.EvalScope{On: typesExpr(t, typesTimeout)}, []inferTypeCase{
		{name: "legacy_gate_path", expr: "gate.sofa_run_sla.on_true.in_progress", errorTerms: []string{"on_true", "rising("}},
		{name: "unknown_root", expr: "erya.story[self.key].retracted", errorTerms: []string{"erya"}},
		{name: "missing_emit", expr: `neuron.news.fired["missing"]`, errorTerms: []string{"missing"}},
		{name: "number_literal", expr: "42", life: lang.LifecycleScalar, typ: cty.Number},
		{name: "contains", expr: `contains(["open"], "open")`, typ: cty.Bool},
		{name: "can_regex", expr: `can(regex("^open", self.event.elapsed))`, typ: cty.Bool},
		{name: "file_type_only", expr: `file("./does-not-exist.nerv-fixture")`, typ: cty.String},
		{name: "jsonencode", expr: `jsonencode({ elapsed = self.event.elapsed })`, typ: cty.String},
		{name: "latest_by_revision", expr: `latest_by_revision(7, self.event.elapsed)`, typ: cty.String},
		{name: "rising", expr: "rising(gate.sofa_run_sla.in_progress)", life: lang.LifecycleEvent},
		{name: "falling", expr: "falling(gate.sofa_run_sla.in_progress)", life: lang.LifecycleEvent},
		{name: "changed", expr: "changed(gate.sofa_run_sla.issue_number)", life: lang.LifecycleEvent},
		{name: "unpack_prob", expr: "prob_above(judge.fixture_classifier.alpha.needs_review, 0.8)", life: lang.LifecycleScalar, typ: cty.Bool},
		{name: "unpack_score", expr: "score_above(judge.fixture_classifier.alpha.confidence, 2)", life: lang.LifecycleScalar, typ: cty.Bool},
	})
}

func TestBuildSymbolTable_RejectsDependencyErrors(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, old, replacement, errorTerm string
	}{
		{"derived_cycle", "is_open = latest_number != null", "is_open = open", "cycle"},
		{"two_unindexed_gates", "while = gate.sofa_run_sla.in_progress", "while = gate.sofa_run_sla.in_progress && gate.issue_tracker.open", "gate"},
		{"computed_answer_key", "needs_review =", "(local.question) =", "key"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			src := strings.Replace(typesExternals+typesKernel, tc.old, tc.replacement, 1)
			if src == typesExternals+typesKernel {
				t.Fatalf("fixture did not contain %q", tc.old)
			}
			ext, kern := typesFixture(t, src)
			// The computed key is resolvable via a local but is not a static object key.
			locals := map[string]hcl.Expression{"question": typesExpr(t, `"needs_review"`)}
			_, ds := lang.BuildSymbolTable(ext, kern, locals)
			// PENDING_IMPL: invalid dependency graphs and nonliteral answer keys are rejected.
			skipPendingLangTypes(t)
			requireTypeDiagnostic(t, ds, typesFilename, tc.errorTerm)
		})
	}
	t.Run("locals_cycle", func(t *testing.T) {
		t.Parallel()
		locals := map[string]hcl.Expression{
			"first":  typesExpr(t, "local.second + 1"),
			"second": typesExpr(t, "local.first + 1"),
		}
		_, ds := lang.BuildSymbolTable(lang.ExternalBlocks{}, lang.KernelBlocks{}, locals)
		// PENDING_IMPL: local cycles produce a positioned diagnostic without recursing indefinitely.
		skipPendingLangTypes(t)
		requireTypeDiagnostic(t, ds, typesFilename, "cycle")
	})
}

func TestLangTypes_Adversarial(t *testing.T) {
	// Probe 1: scope_switch interleaves inference for sibling trigger scopes on the same symbol table.
	// Probe 2: shared_names resolves the same raw name in signal, judge, task, reflex and local namespaces.
	// Probe 3: sorted_unique_taint compares dependencies against independent literal addresses through two locals.
	// Probe 4: failed_build_then_retry rebuilds with the same decoded blocks after a cyclic local fails.
	// Probe 5: parsed_unicode_answer resolves a quoted Unicode key through the real HCL and schema decoders.
	t.Parallel()
	t.Run("scope_switch", typesAdversarialScopeSwitch)
	t.Run("shared_names", typesAdversarialSharedNames)
	t.Run("sorted_unique_taint", typesAdversarialTaint)
	t.Run("failed_build_then_retry", typesAdversarialRetry)
	t.Run("parsed_unicode_answer", typesAdversarialUnicode)
}

func typesAdversarialScopeSwitch(t *testing.T) {
	t.Parallel()
	sym := typesSymbols(t, nil)
	gate := typesExpr(t, "gate.sofa_run_sla.issue_number")
	bound := lang.EvalScope{On: typesExpr(t, typesTimeout)}
	unbound := lang.EvalScope{On: typesExpr(t, typesSignal)}
	before, beforeDS := lang.InferExpr(sym, bound, gate)
	_, unboundDS := lang.InferExpr(sym, unbound, gate)
	after, afterDS := lang.InferExpr(sym, bound, gate)
	// PENDING_IMPL: scope changes cannot reuse or invalidate another scope's gate binding.
	skipPendingLangTypes(t)
	requireKernelClean(t, beforeDS)
	requireStaticType(t, before, lang.LifecycleState, cty.Number, lang.AnswerNone)
	requireTypeDiagnostic(t, unboundDS, typesFilename, "sofa_run_sla")
	requireKernelClean(t, afterDS)
	requireStaticType(t, after, lang.LifecycleState, cty.Number, lang.AnswerNone)
}

func typesAdversarialSharedNames(t *testing.T) {
	t.Parallel()
	sym := typesSymbols(t, map[string]hcl.Expression{"alpha": typesExpr(t, `"local"`)})
	runInferTypeCases(t, sym, lang.EvalScope{}, []inferTypeCase{
		{name: "signal", expr: typesSignal + ".number", life: lang.LifecycleEvent, typ: cty.Number},
		{name: "judge", expr: typesJudge, life: lang.LifecycleEvent},
		{name: "task", expr: typesTask, life: lang.LifecycleEvent},
		{name: "reflex", expr: typesReflex, life: lang.LifecycleEvent},
		{name: "local", expr: "local.alpha", life: lang.LifecycleScalar, typ: cty.String},
	})
}

func typesAdversarialTaint(t *testing.T) {
	t.Parallel()
	locals := map[string]hcl.Expression{
		"zulu":     typesExpr(t, "signal.fixture_input.zulu.number"),
		"alpha":    typesExpr(t, "signal.fixture_input.alpha.number"),
		"combined": typesExpr(t, "local.zulu + local.alpha + local.zulu"),
		"capsule":  typesExpr(t, "local.original"),
		"original": typesExpr(t, "judge.fixture_classifier.alpha.needs_review"),
	}
	sym := typesSymbols(t, locals)
	for _, tc := range []struct {
		name, expr string
		life       lang.LifecycleKind
		typ        cty.Type
		answer     lang.AnswerKind
		sources    []string
	}{
		{"direct_signal", typesSignal + ".number", lang.LifecycleEvent, cty.Number, lang.AnswerNone, []string{typesSignal}},
		{"numeric_aliases", "local.combined", "", cty.Number, lang.AnswerNone, []string{typesSignal, "signal.fixture_input.zulu"}},
		{"answer_aliases", "local.capsule", lang.LifecycleResult, cty.NilType, lang.AnswerProb, []string{typesSignal}},
		{"unpacked_answer", "prob_above(local.capsule, 0.8)", lang.LifecycleScalar, cty.Bool, lang.AnswerNone, []string{typesSignal}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got, ds := lang.InferExpr(sym, lang.EvalScope{}, typesExpr(t, tc.expr))
			// PENDING_IMPL: the source set and answer family survive aliases; unpacking removes only the answer kind.
			skipPendingLangTypes(t)
			requireKernelClean(t, ds)
			requireStaticType(t, got, tc.life, tc.typ, tc.answer)
			if !slices.Equal(got.SourceSignals, tc.sources) {
				t.Errorf("source signals = %q, want %q", got.SourceSignals, tc.sources)
			}
		})
	}
}

func typesAdversarialRetry(t *testing.T) {
	t.Parallel()
	ext, kern := typesFixture(t, typesExternals+typesKernel)
	loop := typesExpr(t, "local.retry")
	_, dsBad := lang.BuildSymbolTable(ext, kern, map[string]hcl.Expression{"retry": loop})
	sym, dsGood := lang.BuildSymbolTable(ext, kern, map[string]hcl.Expression{"retry": typesExpr(t, "17")})
	got, dsExpr := lang.InferExpr(sym, lang.EvalScope{}, loop)
	// PENDING_IMPL: a failed cyclic build does not pollute a subsequent build using the same decoded blocks.
	skipPendingLangTypes(t)
	requireTypeDiagnostic(t, dsBad, typesFilename, "cycle")
	requireKernelClean(t, dsGood)
	requireKernelClean(t, dsExpr)
	requireStaticType(t, got, lang.LifecycleScalar, cty.Number, lang.AnswerNone)
}

func typesAdversarialUnicode(t *testing.T) {
	t.Parallel()
	ext, kern := typesFixture(t, typesExternals+typesKernel)
	sym, ds := lang.BuildSymbolTable(ext, kern, nil)
	requireKernelClean(t, ds)
	runInferTypeCases(t, sym, lang.EvalScope{On: ext.Tasks[0].OnExpr}, []inferTypeCase{
		{name: "unicode_key", expr: `self.result["révision-\u96ea"]`, life: lang.LifecycleResult, answer: lang.AnswerProb},
		{name: "different_key", expr: `self.result["révision-x"]`, errorTerms: []string{"révision-x"}},
	})
}
