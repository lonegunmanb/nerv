package lang_test

import (
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/hashicorp/hcl/v2"
	"github.com/lonegunmanb/nerv/internal/lang"
	"github.com/lonegunmanb/nerv/internal/spi"
	"github.com/zclconf/go-cty/cty"
	"github.com/zclconf/go-cty/cty/function"
)

const (
	functionsFilename = "functions.nerv.hcl"
	signalA           = "signal.fixture_a.x"
	signalB           = "signal.fixture_b.x"
	judgeAnswer       = "judge.fixture_classify.answers."
	nerv002           = "[NERV002]"
	nerv003           = "[NERV003]"
)

func TestOverrideFunctions(t *testing.T) {
	t.Parallel()
	overrides := lang.OverrideFunctions()
	cfg := lang.NewBaseConfig(t.Context(), ".", overrides)
	funcs := cfg.EmptyEvalContext().Functions
	if _, ok := funcs["jsonencode"]; !ok {
		t.Fatal("golden evaluation context lost its standard functions")
	}
	cases := []struct {
		name string
		args []cty.Type
		want cty.Type
	}{
		{"rising", []cty.Type{cty.Bool}, cty.Bool},
		{"falling", []cty.Type{cty.Bool}, cty.Bool},
		{"changed", []cty.Type{cty.String}, cty.String},
		{"prob_above", []cty.Type{cty.NilType, cty.Number}, cty.Bool},
		{"band_noul", []cty.Type{cty.NilType, cty.Number, cty.Number}, cty.String},
		{"match_answer", []cty.Type{cty.NilType, cty.EmptyObject, cty.Object(map[string]cty.Type{
			"uncertain": cty.String, "yes": cty.Number, "no": cty.EmptyObject,
		})}, cty.DynamicPseudoType},
		{"score_above", []cty.Type{cty.NilType, cty.Number}, cty.Bool},
	}
	if len(overrides) != len(cases) {
		t.Errorf("got %d overrides, want %d", len(overrides), len(cases))
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			registered, ok := overrides[tc.name]
			if !ok || registered == (function.Function{}) || funcs[tc.name] != registered {
				t.Fatalf("%s is missing from overrides or the golden evaluation context", tc.name)
			}
			requireBuiltinSignature(t, tc.name, registered, tc.args, tc.want)
			if tc.name == "changed" {
				for _, input := range []cty.Type{cty.Number, cty.Object(map[string]cty.Type{"revision": cty.Number})} {
					requireBuiltinSignature(t, tc.name, registered, []cty.Type{input}, input)
				}
			}
		})
	}
}

func TestOverrideFunctions_Runtime(t *testing.T) {
	t.Parallel()
	overrides := lang.OverrideFunctions()
	call := func(t *testing.T, name string, args ...cty.Value) cty.Value {
		t.Helper()
		got, err := overrides[name].Call(args)
		if err != nil {
			t.Fatalf("%s(%v) returned error: %v", name, args, err)
		}
		return got
	}
	cases := []struct {
		name string
		args []cty.Value
		want cty.Value
	}{
		{"rising", []cty.Value{cty.True}, cty.True},
		{"falling", []cty.Value{cty.False}, cty.False},
		{"changed", []cty.Value{cty.StringVal("abc")}, cty.StringVal("abc")},
		{"changed", []cty.Value{cty.NullVal(cty.String)}, cty.NullVal(cty.String)},
		{"prob_above", []cty.Value{cty.NumberFloatVal(0.8), cty.NumberFloatVal(0.7)}, cty.True},
		{"prob_above", []cty.Value{cty.NumberFloatVal(0.5), cty.NumberFloatVal(0.7)}, cty.False},
		{"band_noul", []cty.Value{cty.NumberFloatVal(0.2), cty.NumberFloatVal(0.3), cty.NumberFloatVal(0.7)}, cty.StringVal("no")},
		{"band_noul", []cty.Value{cty.NumberFloatVal(0.5), cty.NumberFloatVal(0.3), cty.NumberFloatVal(0.7)}, cty.StringVal("uncertain")},
		{"band_noul", []cty.Value{cty.NumberFloatVal(0.8), cty.NumberFloatVal(0.3), cty.NumberFloatVal(0.7)}, cty.StringVal("yes")},
		{"score_above", []cty.Value{cty.NumberFloatVal(2), cty.NumberFloatVal(1.5)}, cty.True},
		{"score_above", []cty.Value{cty.NumberFloatVal(-2), cty.NumberFloatVal(1.5)}, cty.False},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			if got := call(t, tc.name, tc.args...); !got.RawEquals(tc.want) {
				t.Errorf("%s(%v) = %#v, want %#v", tc.name, tc.args, got, tc.want)
			}
		})
	}
	casesValue := cty.ObjectVal(map[string]cty.Value{
		"uncertain": cty.StringVal("review"),
		"accepted":  cty.StringVal("yes"),
	})
	opts := cty.ObjectVal(map[string]cty.Value{"min_prob": cty.NumberFloatVal(0.7)})
	matchCases := []struct {
		name string
		args []cty.Value
		want cty.Value
	}{
		{"class_match", []cty.Value{cty.StringVal("accepted"), cty.EmptyObjectVal, casesValue}, cty.StringVal("yes")},
		{"class_fallback", []cty.Value{cty.StringVal("other"), cty.EmptyObjectVal, casesValue}, cty.StringVal("review")},
		{"min_prob_fallback", []cty.Value{cty.ObjectVal(map[string]cty.Value{
			"class": cty.StringVal("accepted"), "prob": cty.NumberFloatVal(0.5),
		}), opts, casesValue}, cty.StringVal("review")},
		{"min_prob_pass", []cty.Value{cty.ObjectVal(map[string]cty.Value{
			"class": cty.StringVal("accepted"), "prob": cty.NumberFloatVal(0.9),
		}), opts, casesValue}, cty.StringVal("yes")},
	}
	for _, tc := range matchCases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			if got := call(t, "match_answer", tc.args...); !got.RawEquals(tc.want) {
				t.Errorf("match_answer(%v) = %#v, want %#v", tc.args, got, tc.want)
			}
		})
	}
}

func requireBuiltinSignature(t *testing.T, name string, fn function.Function, args []cty.Type, want cty.Type) {
	t.Helper()
	params := fn.Params()
	if len(params) != len(args) || fn.VarParam() != nil {
		t.Fatalf("%s has %d fixed parameters and variadic parameter %v; want %d fixed parameters", name, len(params), fn.VarParam(), len(args))
	}
	if name == "match_answer" && !params[2].Type.Equals(cty.DynamicPseudoType) {
		t.Errorf("match_answer cases parameter must accept objects of any shape, got %s", params[2].Type.FriendlyName())
	}
	actualArgs := slices.Clone(args)
	// The slice leaves the runtime cty encoding of Answer values unspecified.
	if actualArgs[0] == cty.NilType {
		actualArgs[0] = params[0].Type
		if actualArgs[0].Equals(cty.DynamicPseudoType) {
			actualArgs[0] = cty.EmptyObject
		}
	}
	got, err := fn.ReturnType(actualArgs)
	if err != nil || !got.Equals(want) {
		t.Errorf("%s(%v) return type = %#v, err = %v; want %#v", name, actualArgs, got, err, want)
	}
}

const functionsBase = `
signal "fixture_a" "x" {}
signal "fixture_b" "x" {}
judge "fixture_classify" "answers" { on = signal.fixture_a.x }
gate "pr" {
  key_by = string
  on "sync" {
    from = signal.fixture_a.x
    key  = self.event.id
  }
  merge {
    head_sha = latest_by_revision(on.sync.rev, on.sync.head_sha)
  }
  derived { ready = head_sha != "" }
}
gate "pr_auto_merge" {
  key_by = string
  on "sync" {
    from = signal.fixture_a.x
    key  = self.event.id
  }
  merge { revision = max(on.sync.rev) }
  derived { ready = revision > 0 }
}
`

func functionsRegistry(t *testing.T) *lang.SchemaRegistry {
	t.Helper()
	reg := lang.NewSchemaRegistry()
	for _, typ := range []string{"fixture_a", "fixture_b", "fixture_carrier", "fixture_warehouse", "fixture_extra"} {
		sig := externalSchema(lang.KindSignal, "fixture", typ)
		sig.Outputs = map[string]cty.Type{
			"id": cty.String, "head_sha": cty.String, "rev": cty.Number, "ready": cty.Bool,
			"artifact_ref": cty.List(cty.String),
		}
		registerExternalSchema(t, reg, sig)
	}
	judge := externalSchema(lang.KindJudge, "fixture", "fixture_classify")
	judge.Outputs = map[string]cty.Type{"prob": cty.Number, "class": cty.String, "score": cty.Number, "label": cty.String}
	judge.OutputAnswers = map[string]lang.AnswerKind{"prob": lang.AnswerProb, "class": lang.AnswerClass, "score": lang.AnswerScore}
	registerExternalSchema(t, reg, judge)
	task := externalSchema(lang.KindTask, "fixture", "fixture_read")
	task.Execution = spi.ExecutionComplexOffload
	registerExternalSchema(t, reg, task)
	reflex := externalSchema(lang.KindReflex, "fixture", "fixture_act")
	reflex.Idempotency = spi.IdempotencyIdempotent
	for _, name := range []string{"payload", "alpha", "zulu"} {
		reflex.Attributes[name] = lang.AttrSchema{Name: name, Type: cty.DynamicPseudoType}
	}
	registerExternalSchema(t, reg, reflex)
	return reg
}

type functionsFixture struct {
	sym    *lang.SymbolTable
	nerv   *lang.NervBlock
	ext    lang.ExternalBlocks
	kern   lang.KernelBlocks
	locals map[string]hcl.Expression
}

func loadFunctionsFixture(t *testing.T, src, symbolError string) functionsFixture {
	t.Helper()
	loaded, ds, err := lang.LoadSourceBytes(functionsFilename, []byte(functionsBase+src))
	requireLoaded(t, ds, err)
	nerv, ds := lang.DecodeNervBlocks(loaded.Blocks)
	requireKernelClean(t, ds)
	ext, ds := lang.DecodeExternalBlocks(loaded.Blocks, nil, functionsRegistry(t))
	requireKernelClean(t, ds)
	kern, ds := lang.DecodeKernelBlocks(loaded.Blocks)
	requireKernelClean(t, ds)
	locals, ds := lang.DecodeLocals(loaded.Blocks)
	requireKernelClean(t, ds)
	sym, ds := lang.BuildSymbolTable(ext, kern, locals)
	if sym == nil || len(ext.Signals) < 2 || len(kern.Gates) < 2 {
		t.Fatal("fixture did not build its base symbols")
	}
	if symbolError == "" {
		requireKernelClean(t, ds)
	} else if len(ds) != 1 || ds[0].Severity != hcl.DiagError || ds[0].Summary != symbolError {
		t.Fatalf("symbol builder diagnostics = %v, want one %q error", ds, symbolError)
	}
	return functionsFixture{sym: sym, nerv: nerv, ext: ext, kern: kern, locals: locals}
}

func (f functionsFixture) check() hcl.Diagnostics {
	return lang.CheckTypeAndAnswerGates(f.sym, f.nerv, f.ext, f.kern, f.locals)
}

func reflexFunctionsSource(on, body string) string {
	return fmt.Sprintf("\nreflex \"fixture_act\" \"check\" {\n  on = %s\n%s\n}\n", on, body)
}

func requireGateCode(t *testing.T, ds hcl.Diagnostics, code string) {
	t.Helper()
	if len(ds) == 0 {
		t.Fatalf("expected a %s error, got no diagnostics", code)
	}
	for _, d := range ds {
		if d == nil || d.Severity != hcl.DiagError || !strings.HasPrefix(d.Summary, code) {
			t.Fatalf("expected only %s errors, got %v", code, ds)
		}
	}
}

type gateCase struct {
	name, src, symbolError string
}

func runGateCases(t *testing.T, cases []gateCase, code string) {
	t.Helper()
	for _, tc := range cases {
		runGateCase(t, tc, code, "")
	}
}

func runGateCase(t *testing.T, tc gateCase, code, subject string) {
	t.Helper()
	t.Run(tc.name, func(t *testing.T) {
		t.Parallel()
		var target hcl.Range
		if subject != "" {
			target = functionsSubjectRange(t, functionsBase+tc.src, subject)
		}
		ds := loadFunctionsFixture(t, tc.src, tc.symbolError).check()
		if code == "" {
			requireKernelClean(t, ds)
			return
		}
		requireGateCode(t, ds, code)
		if subject != "" && !hasGateDiagnosticIn(ds, target) {
			t.Errorf("expected %s at %q, got %v", code, subject, ds)
		}
	})
}

func functionsSubjectRange(t *testing.T, src, subject string) hcl.Range {
	t.Helper()
	before, after, ok := strings.Cut(src, subject)
	if !ok || strings.Contains(after, subject) {
		t.Fatalf("diagnostic subject %q must occur exactly once in the fixture", subject)
	}
	return hcl.Range{Filename: functionsFilename, Start: hcl.Pos{Byte: len(before)}, End: hcl.Pos{Byte: len(src) - len(after)}}
}

func runGatePair(t *testing.T, name, good, bad, code, subject string) {
	t.Helper()
	t.Run(name, func(t *testing.T) {
		t.Parallel()
		runGateCase(t, gateCase{name: "valid", src: good}, "", "")
		runGateCase(t, gateCase{name: "invalid", src: bad}, code, subject)
	})
}

func TestLangGates002003_Valid(t *testing.T) {
	t.Parallel()
	runGateCases(t, []gateCase{
		{name: "rising", src: reflexFunctionsSource("rising(gate.pr_auto_merge.ready)", "")},
		{name: "falling", src: reflexFunctionsSource("falling(gate.pr.ready)", `
  require {
    condition = gate.pr.ready
    unchanged = [gate.pr.head_sha]
  }`)},
		{name: "changed_string", src: reflexFunctionsSource("changed(gate.pr.head_sha)", "")},
		{name: "changed_number", src: reflexFunctionsSource("changed(gate.pr_auto_merge.revision)", "")},
		{name: "probability_endpoints_and_same_signal", src: reflexFunctionsSource(signalA,
			"  when = prob_above("+judgeAnswer+"prob, 0) || prob_above("+judgeAnswer+"prob, 1)")},
		{name: "band_endpoints", src: reflexFunctionsSource(signalA,
			"  payload = band_noul("+judgeAnswer+"prob, 0, 1)")},
		{name: "classification_heterogeneous_cases", src: matchAnswerFunctionsSource("{ min_prob = 1.0 }")},
		{name: "finite_score_outside_probability_interval", src: reflexFunctionsSource(signalA,
			"  when = score_above("+judgeAnswer+"score, -2)")},
		{name: "capsule_local_alias_is_legal_until_unpacked", src: `
locals {
  score_alias = judge.fixture_classify.answers.score
  score_alias_again = local.score_alias
}
` + reflexFunctionsSource(signalA, "  when = score_above(local.score_alias_again, 2)")},
		{name: "supplier_order_four_slot_merge", src: supplierOrderFunctionsSource},
		{name: "supplier_order_derived_and_downstream", src: supplierOrderDerivedFunctionsSource},
	}, "")
}

const supplierOrderFunctionsSource = `
signal "fixture_carrier" "feed" {}
signal "fixture_warehouse" "feed" {}
gate "supplier_order" {
  key_by = string
  on "delay_mail" {
    from = signal.fixture_a.x
    key  = self.event.id
  }
  on "reship_mail" {
    from = signal.fixture_b.x
    key  = self.event.id
  }
  on "carrier_track" {
    from = signal.fixture_carrier.feed
    key  = self.event.id
  }
  on "warehouse_grn" {
    from = signal.fixture_warehouse.feed
    key  = self.event.id
  }
  merge {
    evidence_refs = set_union(
      on.delay_mail.artifact_ref,
      on.reship_mail.artifact_ref,
      on.carrier_track.artifact_ref,
      on.warehouse_grn.artifact_ref,
    )
  }
  derived { ready = true }
}
`

const supplierOrderDerivedFunctionsSource = `
signal "fixture_carrier" "feed" {}
signal "fixture_warehouse" "feed" {}
gate "supplier_order" {
  key_by = string
  on "delay_mail" {
    from = signal.fixture_a.x
    key  = self.event.id
  }
  on "reship_mail" {
    from = signal.fixture_b.x
    key  = self.event.id
  }
  on "carrier_track" {
    from = signal.fixture_carrier.feed
    key  = self.event.id
  }
  on "warehouse_grn" {
    from = signal.fixture_warehouse.feed
    key  = self.event.id
  }
  merge {
    delay_at       = max_time(on.delay_mail.head_sha)
    reship_at      = max_time(on.reship_mail.head_sha)
    waybill_at     = max_time(on.carrier_track.head_sha)
    receipt_at     = max_time(on.warehouse_grn.head_sha)
    carrier_status = latest_by_revision(on.carrier_track.rev, on.carrier_track.head_sha)
    evidence_refs  = set_union(
      on.delay_mail.artifact_ref,
      on.reship_mail.artifact_ref,
      on.carrier_track.artifact_ref,
      on.warehouse_grn.artifact_ref,
    )
  }
  derived {
    latest_incident_at = max_time(delay_at, reship_at)
    is_open            = latest_incident_at != null && (receipt_at == null || receipt_at < latest_incident_at)
    has_reship_waybill = reship_at != null && waybill_at != null && waybill_at >= reship_at
    awaiting_waybill   = is_open && reship_at != null && !has_reship_waybill
    transit_blocked    = is_open && carrier_status == "exception"
    resolved           = latest_incident_at != null && receipt_at != null && receipt_at >= latest_incident_at
  }
  gc {
    when     = resolved
    idle_for = "30d"
  }
}
timeout "missing_waybill" {
  while = gate.supplier_order.awaiting_waybill
  after = "24h"
}
reflex "fixture_act" "supplier_followup" {
  on = rising(gate.supplier_order.transit_blocked)
  payload = {
    order    = self.key
    evidence = gate.supplier_order.evidence_refs
  }
  require {
    condition = gate.supplier_order.transit_blocked
    unchanged = [gate.supplier_order.carrier_status, gate.supplier_order.receipt_at]
  }
}
reflex "fixture_act" "missing_waybill_alert" {
  on = timeout.missing_waybill.expired
  payload = {
    order    = self.key
    evidence = gate.supplier_order.evidence_refs
  }
  require {
    condition = gate.supplier_order.awaiting_waybill
    unchanged = [gate.supplier_order.waybill_at, gate.supplier_order.receipt_at]
  }
}
`

func TestLangGates002Lifecycle(t *testing.T) {
	t.Parallel()
	const triggerError = "Invalid trigger expression"
	runGateCases(t, []gateCase{
		{"reflex_state_on", reflexFunctionsSource("gate.pr.ready", ""), triggerError},
		{"reflex_local_on", `
locals { authorized = signal.fixture_a.x.rev > 0 }
` + reflexFunctionsSource("local.authorized", ""), triggerError},
		{"judge_state_on", `judge "fixture_classify" "bad" { on = gate.pr.ready }`, triggerError},
		{"task_state_on", `task "fixture_read" "bad" { on = gate.pr.ready }`, triggerError},
		{name: "retire_state_on", src: `
nerv {
  retire "done" { on = gate.pr.ready }
}`},
		{"gate_state_from", `
gate "bad_input" {
  key_by = string
  on "wrong" {
    from = gate.pr.ready
    key  = "id"
  }
  merge { revision = max(1) }
  derived { ready = revision > 0 }
}`, triggerError},
		{"neuron_state_from", `
neuron "bad_input" {
  key_by    = string
  decay     = "24h"
  threshold = 1
  input "wrong" {
    from  = gate.pr.ready
    key   = "id"
    score = 1
  }
  emit "fired" { headline = "notice" }
}`, triggerError},
		{"event_while", functionsWhile(signalA), "Unbound timeout gate"},
		{"signal_local_while", `
locals { from_signal = signal.fixture_a.x.rev > 0 }
` + functionsWhile("local.from_signal"), "Unbound timeout gate"},
		{name: "signal_local_in_bound_while", src: `
locals { from_signal = signal.fixture_a.x.rev > 0 }
` + functionsWhile("gate.pr.ready && local.from_signal")},
		{name: "event_condition", src: reflexFunctionsSource(signalA, "  require { condition = "+signalA+" }")},
		{name: "signal_local_condition", src: `
locals { from_signal = signal.fixture_a.x.rev > 0 }
` + reflexFunctionsSource(signalA, "  require { condition = local.from_signal }")},
		{name: "event_gc_when", src: functionsGC(signalA)},
		{"rising_event", reflexFunctionsSource("rising("+signalA+")", ""), triggerError},
		{name: "rising_non_boolean_state", src: reflexFunctionsSource("rising(gate.pr.head_sha)", "")},
		{name: "falling_non_boolean_state", src: reflexFunctionsSource("falling(gate.pr.head_sha)", "")},
		{"falling_event", reflexFunctionsSource("falling("+signalA+")", ""), triggerError},
		{"changed_scalar", reflexFunctionsSource("changed(42)", ""), triggerError},
		{name: "non_state_unchanged", src: reflexFunctionsSource(signalA,
			"  require { unchanged = ["+signalA+".id] }")},
	}, nerv002)
}

func TestLangGates002LifecycleControls(t *testing.T) {
	t.Parallel()
	const eventWhile = "rising(gate.pr.ready)"
	runGatePair(t, "bound_timeout", functionsWhile("gate.pr.ready"), functionsWhile(eventWhile), nerv002, eventWhile)

	const eventEntry = signalA + ".id"
	unchanged := func(last string) string {
		return reflexFunctionsSource("rising(gate.pr.ready)", "  require { unchanged = [gate.pr.head_sha, "+last+"] }")
	}
	runGatePair(t, "second_unchanged_entry", unchanged("gate.pr.ready"), unchanged(eventEntry), nerv002, eventEntry)

	const eventField = "self.event.ready"
	const eventEdge = "rising(" + eventField + ")"
	runGatePair(t, "edge_call_in_when",
		reflexFunctionsSource(signalA, "  when = "+eventField),
		reflexFunctionsSource(signalA, "  when = "+eventEdge), nerv002, eventEdge)

	runGateCases(t, []gateCase{
		{name: "gate_gc_state", src: functionsGC("ready")},
		{name: "task_event_on", src: `task "fixture_read" "read" { on = signal.fixture_a.x }`},
		{name: "retire_event_on", src: `
nerv {
  retire "done" { on = signal.fixture_a.x }
}`},
		{name: "neuron_event_from", src: `
neuron "event_input" {
  key_by    = string
  decay     = "24h"
  threshold = 1
  input "sample" {
    from  = signal.fixture_a.x
    key   = self.event.id
    score = 1
  }
  emit "fired" { headline = "notice" }
}`},
	}, "")
}

func functionsGC(expr string) string {
	return fmt.Sprintf(`
gate "cleanup" {
  key_by = string
  on "sync" {
    from = signal.fixture_a.x
    key = self.event.id
  }
  merge { rev = max(on.sync.rev) }
  derived { ready = rev > 0 }
  gc {
    when = %s
    idle_for = "7d"
  }
}`, expr)
}

func functionsWhile(expr string) string {
	return fmt.Sprintf("\ntimeout \"hold\" {\n  while = %s\n  after = \"1h\"\n}\n", expr)
}

func TestLangGates002CrossSignal(t *testing.T) {
	t.Parallel()
	runGateCases(t, []gateCase{
		{name: "direct_expression", src: reflexFunctionsSource(signalA,
			"  when = "+signalA+".rev == "+signalB+".rev")},
		{name: "local_expression", src: `
locals {
  from_a = signal.fixture_a.x.rev
  from_b = signal.fixture_b.x.rev
  combined = local.from_a == local.from_b
}
` + reflexFunctionsSource(signalA, "  when = local.combined")},
		{name: "on_and_when_union", src: `
locals { from_signal_b = signal.fixture_b.x.rev > 0 }
` + reflexFunctionsSource(signalA, "  when = local.from_signal_b")},
		{name: "on_and_business_attribute_union", src: reflexFunctionsSource(signalA,
			"  payload = "+signalB+".id")},
	}, nerv002)
}

const crossSignalComparison = signalA + ".rev == " + signalB + ".rev"

func functionsLocalComparison(expr string) string {
	return fmt.Sprintf(`
locals { same_revision = %s }
`, expr)
}

func TestLangGates002CrossSignalExpressions(t *testing.T) {
	t.Parallel()
	const sameSignalComparison = signalA + ".rev == " + signalA + ".rev"
	runGatePair(t, "unconsumed_local",
		functionsLocalComparison(sameSignalComparison), functionsLocalComparison(crossSignalComparison), nerv002, crossSignalComparison)

	derived := func(expr string) string {
		return fmt.Sprintf(`
gate "compare" {
  key_by = string
  on "feed" {
    from = signal.fixture_a.x
    key  = self.event.id
  }
  merge { revision = max(on.feed.rev) }
  derived { same_revision = %s }
}
`, expr)
	}
	runGatePair(t, "unconsumed_derived_pin",
		derived(sameSignalComparison), derived(crossSignalComparison), nerv002, crossSignalComparison)

	derivedWithRawSignal := func(expr string) string {
		return fmt.Sprintf(`
gate "compare_raw" {
  key_by = string
  on "feed" {
    from = signal.fixture_a.x
    key  = self.event.id
  }
  merge { revision = max(on.feed.rev) }
  derived { same_revision = %s }
}
`, expr)
	}
	runGatePair(t, "derived_merge_pin_plus_raw_signal",
		derivedWithRawSignal("revision == "+signalA+".rev"),
		derivedWithRawSignal("revision == "+signalB+".rev"), nerv002, "revision == "+signalB+".rev")
}

func TestLangGates002CrossSignalOwners(t *testing.T) {
	t.Parallel()
	const onAndWhen = `
    on   = signal.fixture_a.x
    when = signal.fixture_b.x.rev > 0
`
	runGateCases(t, []gateCase{
		{name: "judge", src: `judge "fixture_classify" "cross" {` + onAndWhen + `}`},
		{name: "task", src: `task "fixture_read" "cross" {` + onAndWhen + `}`},
		{name: "retire", src: `
nerv {
  retire "cross" {` + onAndWhen + `  }
}`},
		{name: "gate_on", src: `
gate "cross" {
  key_by = string
  on "feed" {
    from = signal.fixture_a.x
    key  = signal.fixture_b.x.id
  }
  merge { revision = max(on.feed.rev) }
  derived { ready = revision > 0 }
}`},
		{name: "neuron_input", src: `
neuron "cross" {
  key_by    = string
  decay     = "24h"
  threshold = 1
  input "feed" {
    from  = signal.fixture_a.x
    key   = self.event.id
    score = signal.fixture_b.x.rev
  }
  emit "fired" { headline = "notice" }
}`},
		{name: "signal_local_gc_when", src: `
locals { from_signal = signal.fixture_a.x.rev > 0 }
gate "cleanup" {
  key_by = string
  on "sync" {
    from = signal.fixture_a.x
    key  = self.event.id
  }
  merge { rev = max(on.sync.rev) }
  derived { ready = rev > 0 }
  gc {
    when     = local.from_signal
    idle_for = "7d"
  }
}`},
	}, nerv002)
}

func TestLangGates003CapsuleEscape(t *testing.T) {
	t.Parallel()
	runGateCases(t, []gateCase{
		{name: "prob_in_when", src: reflexFunctionsSource(signalA, "  when = "+judgeAnswer+"prob")},
		{name: "prob_in_require_condition", src: reflexFunctionsSource(signalA,
			"  require { condition = "+judgeAnswer+"prob }")},
		{name: "class_in_comparison", src: reflexFunctionsSource(signalA,
			`  when = `+judgeAnswer+`class == "accepted"`)},
		{name: "class_in_interpolation", src: reflexFunctionsSource(signalA,
			`  payload = "class: ${`+judgeAnswer+`class}"`)},
		{name: "score_in_arithmetic", src: reflexFunctionsSource(signalA,
			"  payload = "+judgeAnswer+"score + 1")},
		{name: "score_in_action_object", src: reflexFunctionsSource(signalA,
			"  payload = { input = ["+judgeAnswer+"score] }")},
		{name: "self_result_capsule", src: reflexFunctionsSource(judgeAnswer+"completed", "  when = self.result.prob")},
		{name: "prob_local_in_logic", src: capsuleLocals + reflexFunctionsSource(signalA, "  when = !local.prob_alias")},
		{name: "class_local_in_action", src: capsuleLocals + reflexFunctionsSource(signalA, "  payload = local.class_alias")},
		{name: "score_chained_local_in_arithmetic", src: capsuleLocals + reflexFunctionsSource(signalA,
			"  payload = local.score_chain * 2")},
		{name: "wrong_capsule_argument_position", src: reflexFunctionsSource(signalA,
			`  payload = match_answer(`+judgeAnswer+`class, {}, { uncertain = `+judgeAnswer+`class, yes = "yes" })`)},
		{name: "dynamic_answer_index", src: reflexFunctionsSource(signalA,
			"  when = judge.fixture_classify.answers[self.event.id]")},
		{name: "static_answer_index", src: reflexFunctionsSource(signalA,
			`  when = judge.fixture_classify.answers["prob"]`)},
		{name: "dynamic_self_result_index", src: reflexFunctionsSource(judgeAnswer+"completed",
			"  when = self.result[self.event.id]")},
		{name: "static_self_result_index", src: reflexFunctionsSource(judgeAnswer+"completed",
			`  when = self.result["prob"]`)},
		{name: "local_answers_static_index", src: localAnswersAlias + reflexFunctionsSource(signalA,
			`  when = local.answers["prob"]`)},
		{name: "local_answers_dynamic_index", src: localAnswersAlias + reflexFunctionsSource(signalA,
			"  when = local.answers[self.event.id]")},
	}, nerv003)
}

const capsuleLocals = `
locals {
  prob_alias  = judge.fixture_classify.answers.prob
  class_alias = judge.fixture_classify.answers.class
  score_alias = judge.fixture_classify.answers.score
  score_chain = local.score_alias
}
`

const localAnswersAlias = `
locals { answers = judge.fixture_classify.answers }
`

func TestLangGates003CapsuleScopes(t *testing.T) {
	t.Parallel()
	const prob = "prob_above(" + judgeAnswer + "prob, 0.5)"
	const class = "prob_above(" + judgeAnswer + "class, 0.5)"
	consumer := reflexFunctionsSource(signalA, "  when = local.verdict")
	verdict := func(expr string) string {
		return fmt.Sprintf("\nlocals { verdict = %s }\n", expr) + consumer
	}
	runGatePair(t, "local_unpack", verdict(prob), verdict(class), nerv003, class)

	const rawScore = "on.judged.score"
	merge := func(value string) string {
		return fmt.Sprintf(`
gate "judged_scores" {
  key_by = string
  on "judged" {
    from = judge.fixture_classify.answers.completed
    key  = self.event.id
  }
  merge { score = latest_by_revision(on.judged.rev, %s) }
  derived { ready = true }
}
`, value)
	}
	runGatePair(t, "merge_capsule", merge("on.judged.rev"), merge(rawScore), nerv003, rawScore)
}

func TestLangGates003MatchMinProb(t *testing.T) {
	t.Parallel()
	const quoted = `"0.7"`
	runGatePair(t, "optional_min_prob", matchAnswerFunctionsSource("{}"),
		matchAnswerFunctionsSource("{ min_prob = "+quoted+" }"), nerv003, "")
	runGateCase(t, gateCase{name: "numeric_zero", src: matchAnswerFunctionsSource("{ min_prob = 0 }")}, "", "")
	runGateCase(t, gateCase{name: "numeric_fraction", src: matchAnswerFunctionsSource("{ min_prob = 0.7 }")}, "", "")

	localOpts := func(opts string) string {
		return "\nlocals { match_opts = " + opts + " }\n" + reflexFunctionsSource(signalA,
			`  payload = match_answer(`+judgeAnswer+`class, local.match_opts, { "uncertain" = {}, yes = 1, no = "deny" })`)
	}
	runGatePair(t, "local_opts", localOpts("{ min_prob = 0.7 }"), localOpts("{ min_prob = 1.2 }"), nerv003, "")
}

func matchAnswerFunctionsSource(opts string) string {
	return reflexFunctionsSource(signalA, `  payload = match_answer(`+judgeAnswer+`class, `+opts+`, { "uncertain" = {}, yes = 1, no = "deny" })`)
}

func TestLangGates003UnpackValidation(t *testing.T) {
	t.Parallel()
	const (
		prob  = judgeAnswer + "prob"
		class = judgeAnswer + "class"
		score = judgeAnswer + "score"
		cases = `{ uncertain = "review", accepted = "yes" }`
	)
	tests := []struct{ name, expr, prelude string }{
		{"prob_above_class", "prob_above(" + class + ", 0.5)", ""},
		{"prob_above_score", "prob_above(" + score + ", 0.5)", ""},
		{"prob_above_scalar", "prob_above(0.7, 0.5)", ""},
		{"prob_threshold_below_zero", "prob_above(" + prob + ", -0.1)", ""},
		{"prob_threshold_above_one", "prob_above(" + prob + ", 1.1)", ""},
		{"prob_threshold_string", `prob_above(` + prob + `, "0.5")`, ""},
		{"prob_threshold_dynamic", "prob_above(" + prob + ", self.event.rev)", ""},
		{"prob_threshold_nan", "prob_above(" + prob + ", 0 / 0)", ""},
		{"band_noul_class", "band_noul(" + class + ", 0, 1)", ""},
		{"band_noul_score", "band_noul(" + score + ", 0, 1)", ""},
		{"band_equal_bounds", "band_noul(" + prob + ", 0.5, 0.5)", ""},
		{"band_reversed_bounds", "band_noul(" + prob + ", 0.8, 0.2)", ""},
		{"band_low_below_zero", "band_noul(" + prob + ", -0.1, 0.5)", ""},
		{"band_high_above_one", "band_noul(" + prob + ", 0.5, 1.2)", ""},
		{"band_dynamic_bound", "band_noul(" + prob + ", 0.5, self.event.rev)", ""},
		{"band_nan_bound", "band_noul(" + prob + ", 0 / 0, 1)", ""},
		{"match_answer_prob", "match_answer(" + prob + ", {}, " + cases + ")", ""},
		{"match_answer_score", "match_answer(" + score + ", {}, " + cases + ")", ""},
		{"match_missing_uncertain", `match_answer(` + class + `, {}, { accepted = "yes" })`, ""},
		{"match_cases_local", "match_answer(" + class + ", {}, local.routes)", "locals { routes = " + cases + " }\n"},
		{"match_computed_uncertain_key", `match_answer(` + class + `, {}, { (local.key) = "review" })`,
			`locals { key = "uncertain" }` + "\n"},
		{"match_opts_not_object", "match_answer(" + class + ", [], " + cases + ")", ""},
		{"match_opts_local_not_object", "match_answer(" + class + ", local.match_opts, " + cases + ")", "locals { match_opts = [] }\n"},
		{"match_min_prob_above_one", "match_answer(" + class + ", { min_prob = 1.2 }, " + cases + ")", ""},
		{"match_min_prob_below_zero", "match_answer(" + class + ", { min_prob = -0.1 }, " + cases + ")", ""},
		{"match_min_prob_dynamic", "match_answer(" + class + ", { min_prob = self.event.rev }, " + cases + ")", ""},
		{"match_min_prob_nan", "match_answer(" + class + ", { min_prob = 0 / 0 }, " + cases + ")", ""},
		{"dynamic_answer_index_unpack", "prob_above(judge.fixture_classify.answers[self.event.id], 0.5)", ""},
		{"score_above_prob", "score_above(" + prob + ", 0.5)", ""},
		{"score_above_class", "score_above(" + class + ", 0.5)", ""},
		{"score_threshold_nonfinite", "score_above(" + score + ", 1 / 0)", ""},
		{"score_threshold_nan", "score_above(" + score + ", 0 / 0)", ""},
		{"score_threshold_dynamic", "score_above(" + score + ", self.event.rev)", ""},
		{"score_threshold_nonnumeric", `score_above(` + score + `, "2")`, ""},
	}
	fixtures := make([]gateCase, 0, len(tests))
	for _, tc := range tests {
		fixtures = append(fixtures, gateCase{name: tc.name, src: tc.prelude + reflexFunctionsSource(signalA, "  payload = "+tc.expr)})
	}
	runGateCases(t, fixtures, nerv003)
}

func TestLangGates002003_Adversarial(t *testing.T) {
	// Probe 1: sibling_configs interleaves map mutations with existing and new golden contexts.
	// Probe 2: colliding_signal_names separates equal names in distinct signal namespaces.
	// Probe 3: diagnostic_order checks every offending field and stable output after block reordering.
	// Probe 4: recheck_after_error switches between equivalent addresses in independent modules.
	// Probe 5: merge_exemption_boundary parses real HCL and tests both sides of the merge exemption.
	t.Parallel()
	t.Run("sibling_configs", testFunctionsSiblingConfigs)
	t.Run("colliding_signal_names", testFunctionsCollidingSignalNames)
	t.Run("diagnostic_order", testFunctionsDiagnosticOrder)
	t.Run("recheck_after_error", testFunctionsRecheckAfterError)
	t.Run("merge_exemption_boundary", testFunctionsMergeExemptionBoundary)
}

func testFunctionsSiblingConfigs(t *testing.T) {
	t.Parallel()
	first, second := lang.OverrideFunctions(), lang.OverrideFunctions()
	cfg := lang.NewBaseConfig(t.Context(), ".", first)
	baseline := cfg.EmptyEvalContext().Functions
	delete(first, "changed")
	first["probe_only"] = baseline["changed"]
	for label, funcs := range map[string]map[string]function.Function{
		"sibling": second, "new": lang.OverrideFunctions(), "golden": cfg.EmptyEvalContext().Functions,
	} {
		if fn, ok := funcs["changed"]; !ok || fn == (function.Function{}) {
			t.Errorf("%s registry lost changed after mutating another map", label)
		}
		if _, ok := funcs["probe_only"]; ok {
			t.Errorf("%s registry gained the caller-only entry", label)
		}
	}
}

func testFunctionsCollidingSignalNames(t *testing.T) {
	t.Parallel()
	bad := loadFunctionsFixture(t, `
locals { x = signal.fixture_b.x.rev > 0 }
`+reflexFunctionsSource(signalA, "  when = local.x"), "")
	good := loadFunctionsFixture(t, `
locals { x = signal.fixture_a.x.rev > 0 }
`+reflexFunctionsSource(signalA, "  when = local.x"), "")
	badType, ds := lang.InferExpr(bad.sym, lang.EvalScope{}, bad.locals["x"])
	requireKernelClean(t, ds)
	if !slices.Equal(badType.SourceSignals, []string{signalB}) {
		t.Fatalf("local.x sources = %v, want %s", badType.SourceSignals, signalB)
	}
	badDS, goodDS := bad.check(), good.check()
	requireGateCode(t, badDS, nerv002)
	requireKernelClean(t, goodDS)
}

func testFunctionsDiagnosticOrder(t *testing.T) {
	t.Parallel()
	f := loadFunctionsFixture(t, `
reflex "fixture_act" "zulu" {
  on    = signal.fixture_a.x
  zulu  = judge.fixture_classify.answers.score
  alpha = judge.fixture_classify.answers.class
}
reflex "fixture_act" "alpha" {
  on      = signal.fixture_a.x
  payload = judge.fixture_classify.answers.prob
}
`, "")
	if len(f.ext.Reflexes) != 2 {
		t.Fatalf("fixture has %d reflexes, want two", len(f.ext.Reflexes))
	}
	first := f.check()
	f.ext.Reflexes = slices.Clone(f.ext.Reflexes)
	slices.Reverse(f.ext.Reflexes)
	reordered := f.check()
	requireGateCode(t, first, nerv003)
	requireGateCode(t, reordered, nerv003)
	for _, block := range f.ext.Reflexes {
		for name, expr := range block.Attrs {
			if !hasGateDiagnosticIn(first, expr.Range()) {
				t.Errorf("missing %s diagnostic on %s.%s", nerv003, block.Address(), name)
			}
		}
	}
	want := functionsDiagnosticKeys(first)
	for range 12 {
		if got := functionsDiagnosticKeys(f.check()); !slices.Equal(got, want) {
			t.Fatalf("diagnostics changed after reordering or repeating a check:\ngot  %q\nwant %q", got, want)
		}
	}
	if got := functionsDiagnosticKeys(reordered); !slices.Equal(got, want) {
		t.Fatalf("first reordered check = %q, want %q", got, want)
	}
}

func hasGateDiagnosticIn(ds hcl.Diagnostics, r hcl.Range) bool {
	for _, d := range ds {
		s := d.Subject
		if s != nil && s.Filename == r.Filename && s.Start.Byte >= r.Start.Byte && s.End.Byte <= r.End.Byte {
			return true
		}
	}
	return false
}

func functionsDiagnosticKeys(ds hcl.Diagnostics) []string {
	keys := make([]string, 0, len(ds))
	for _, d := range ds {
		keys = append(keys, fmt.Sprintf("%v %q %q %#v", d.Severity, d.Summary, d.Detail, d.Subject))
	}
	return keys
}

func testFunctionsRecheckAfterError(t *testing.T) {
	t.Parallel()
	on := judgeAnswer + "completed"
	good := loadFunctionsFixture(t, reflexFunctionsSource(on, "  when = prob_above(self.result.prob, 0.8)"), "")
	bad := loadFunctionsFixture(t, reflexFunctionsSource(on, "  when = prob_above(self.result.class, 0.8)"), "")
	before, rejected, after := good.check(), bad.check(), good.check()
	requireKernelClean(t, before)
	requireGateCode(t, rejected, nerv003)
	requireKernelClean(t, after)
}

func testFunctionsMergeExemptionBoundary(t *testing.T) {
	t.Parallel()
	f := loadFunctionsFixture(t, supplierOrderFunctionsSource, "")
	var merge hcl.Expression
	for _, gate := range f.kern.Gates {
		if gate.Name == "supplier_order" {
			merge = gate.Merge["evidence_refs"]
		}
	}
	if merge == nil {
		t.Fatal("supplier_order evidence_refs did not reach the gate merge fixture")
	}
	typ, ds := lang.InferExpr(f.sym, lang.EvalScope{Gate: "supplier_order", Section: "merge"}, merge)
	requireKernelClean(t, ds)
	wantSources := []string{signalA, signalB, "signal.fixture_carrier.feed", "signal.fixture_warehouse.feed"}
	if !slices.Equal(typ.SourceSignals, wantSources) {
		t.Fatalf("merge sources = %v, want %v", typ.SourceSignals, wantSources)
	}
	crossSrc := supplierOrderFunctionsSource + functionsLocalComparison(crossSignalComparison)
	target := functionsSubjectRange(t, functionsBase+crossSrc, crossSignalComparison)
	withCrossSignal := loadFunctionsFixture(t, crossSrc, "")
	mergeDS, crossDS := f.check(), withCrossSignal.check()
	requireKernelClean(t, mergeDS)
	requireGateCode(t, crossDS, nerv002)
	if !hasGateDiagnosticIn(crossDS, target) {
		t.Errorf("expected %s for the local comparison, got %v", nerv002, crossDS)
	}
	for _, d := range crossDS {
		if d.Subject != nil && d.Subject.Start.Byte < len(functionsBase+supplierOrderFunctionsSource) {
			t.Errorf("diagnostic escaped the offending local: %v", d)
		}
	}
}

func TestLangGatesQCAnswerObjectEscapes(t *testing.T) {
	t.Parallel()
	runGateCases(t, []gateCase{
		{name: "self_result_json", src: reflexFunctionsSource(judgeAnswer+"completed", "  payload = jsonencode(self.result)")},
		{name: "local_alias_json", src: localAnswersAlias + reflexFunctionsSource(signalA, "  payload = jsonencode(local.answers)")},
	}, nerv003)
	runGateCase(t, gateCase{
		name: "unpacked_object_json",
		src:  reflexFunctionsSource(judgeAnswer+"completed", "  payload = jsonencode({ prob = prob_above(self.result.prob, 0.5) })"),
	}, "", "")
	runGateCases(t, []gateCase{
		{name: "ordinary_field_attr", src: reflexFunctionsSource(judgeAnswer+"completed", "  payload = jsonencode(self.result.label)")},
		{name: "ordinary_field_index", src: reflexFunctionsSource(judgeAnswer+"completed", `  payload = jsonencode(self.result["label"])`)},
		{name: "local_alias_ordinary_index", src: localAnswersAlias + reflexFunctionsSource(signalA, `  payload = jsonencode(local.answers["label"])`)},
	}, "")
}

func TestLangGatesQCNestedCapsuleEscapes(t *testing.T) {
	t.Parallel()
	const rawProb = judgeAnswer + "prob"
	runGateCases(t, []gateCase{
		{name: "selector_inside_unpack", src: reflexFunctionsSource(signalA,
			"  when = prob_above(latest_by_revision(self.event.rev, "+rawProb+"), 0.5)")},
		{name: "selector_inside_local", src: "\nlocals { picked = latest_by_revision(1, " + rawProb + ") }\n" +
			reflexFunctionsSource(signalA, "  when = prob_above(local.picked, 0.5)")},
		{name: "capsule_inside_projection", src: reflexFunctionsSource(signalA,
			"  when = prob_above(({ p = "+rawProb+" }).p, 0.5)")},
	}, nerv003)
	runGateCase(t, gateCase{name: "direct_alias_unpacked", src: "\nlocals { prob_alias = " + rawProb + " }\n" +
		reflexFunctionsSource(signalA, "  when = prob_above(local.prob_alias, 0.5)")}, "", "")
}

func TestLangGatesQCPersistentEventConversions(t *testing.T) {
	t.Parallel()
	runGateCases(t, []gateCase{
		{name: "timeout_tobool_event", src: functionsWhile("gate.pr.ready && tobool(signal.fixture_a.x.ready)")},
		{name: "gc_tobool_event", src: functionsGC("tobool(signal.fixture_a.x.ready)")},
		{name: "require_tobool_event", src: reflexFunctionsSource(signalA, "  require { condition = tobool(self.event.ready) }")},
	}, nerv002)
	runGateCases(t, []gateCase{
		{name: "timeout_tobool_bound_gate", src: functionsWhile("gate.pr.ready && tobool(gate.pr.ready)")},
		{name: "gc_tobool_bound_gate", src: functionsGC("tobool(ready)")},
		{name: "require_tobool_bound_gate", src: reflexFunctionsSource("rising(gate.pr.ready)", "  require { condition = tobool(gate.pr.ready) }")},
	}, "")
}

func TestLangGatesQCEdgeLoopScope(t *testing.T) {
	t.Parallel()
	runGatePair(t, "edge_loop_scope",
		reflexFunctionsSource(signalA, "  payload = [for flag in [true] : flag]"),
		reflexFunctionsSource(signalA, "  payload = [for flag in [true] : rising(flag)]"),
		nerv002, "rising(flag)")
}

func TestLangGatesQCFixedAritySpread(t *testing.T) {
	t.Parallel()
	runGatePair(t, "edge_spread",
		reflexFunctionsSource("rising(gate.pr.ready)", ""),
		reflexFunctionsSource("rising(gate.pr.ready...)", ""),
		nerv002, "rising(gate.pr.ready...)")
	unpack := func(spread string) string {
		return reflexFunctionsSource(signalA, "  payload = match_answer("+judgeAnswer+"class, {}, { uncertain = 0 }"+spread+")")
	}
	runGatePair(t, "unpack_spread", unpack(""), unpack("..."), nerv003, "")
}

func TestLangGatesQCMergePinProvenance(t *testing.T) {
	t.Parallel()
	runGateCase(t, gateCase{name: "merged_record_projections", src: `
gate "paired" {
  key_by = string
  on "left" {
    from = signal.fixture_a.x
    key  = self.event.id
  }
  on "right" {
    from = signal.fixture_b.x
    key  = self.event.id
  }
  merge {
    left_snapshot  = latest_by_revision(on.left.rev, { id = on.left.id })
    right_snapshot = latest_by_revision(on.right.rev, { id = on.right.id })
  }
  derived { ready = left_snapshot.id == right_snapshot.id }
}
`}, "", "")
	runGateCase(t, gateCase{name: "derived_raw_join", src: `
gate "direct_feeds" {
  key_by = string
  on "feed" {
    from = signal.fixture_a.x
    key  = self.event.id
  }
  merge { revision = max(on.feed.rev) }
  derived {
    left  = signal.fixture_a.x.rev
    right = signal.fixture_b.x.rev
    same  = left == right
  }
}
`}, nerv002, "left == right")
}

func TestLangGatesQCMergeReceiptProvenance(t *testing.T) {
	t.Parallel()
	runGateCase(t, gateCase{name: "task_and_reflex_receipts", src: supplierOrderDerivedFunctionsSource + `
signal "fixture_extra" "feed" {}
task "fixture_read" "supplier_lookup" {
  on = rising(gate.supplier_order.transit_blocked)
}
reflex "fixture_act" "after_lookup" {
  on = task.fixture_read.supplier_lookup.succeeded
}
reflex "fixture_act" "after_followup" {
  on = reflex.fixture_act.supplier_followup.succeeded
}
`}, "", "")
	runGateCase(t, gateCase{name: "receipt_with_raw_signal", src: supplierOrderDerivedFunctionsSource + `
signal "fixture_extra" "feed" {}
task "fixture_read" "supplier_lookup" {
  on = rising(gate.supplier_order.transit_blocked)
}
reflex "fixture_act" "after_lookup" {
  on      = task.fixture_read.supplier_lookup.succeeded
  payload = signal.fixture_extra.feed.id
}
`}, nerv002, "")
}

func TestLangGatesQCSignalAttributes(t *testing.T) {
	t.Parallel()
	const template = functionsBase + `
signal "fixture_configurable" "test" { filter = %s }
`
	cases := []struct {
		name string
		expr string
		code string
	}{
		{name: "cross_signal_join", expr: signalA + ".rev == " + signalB + ".rev", code: nerv002},
		{name: "raw_capsule", expr: judgeAnswer + "prob", code: nerv003},
		{name: "static_bool", expr: "true"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			reg := functionsRegistry(t)
			schema := externalSchema(lang.KindSignal, "fixture", "fixture_configurable")
			schema.Attributes["filter"] = lang.AttrSchema{Name: "filter", Type: cty.DynamicPseudoType}
			registerExternalSchema(t, reg, schema)
			loaded, ds, err := lang.LoadSourceBytes(functionsFilename, []byte(fmt.Sprintf(template, tc.expr)))
			requireLoaded(t, ds, err)
			ext, ds := lang.DecodeExternalBlocks(loaded.Blocks, nil, reg)
			requireKernelClean(t, ds)
			kern, ds := lang.DecodeKernelBlocks(loaded.Blocks)
			requireKernelClean(t, ds)
			sym, ds := lang.BuildSymbolTable(ext, kern, nil)
			requireKernelClean(t, ds)
			diags := lang.CheckTypeAndAnswerGates(sym, nil, ext, kern, nil)
			if tc.code == "" {
				requireKernelClean(t, diags)
				return
			}
			requireGateCode(t, diags, tc.code)
		})
	}
}

func TestLangGatesQCMatchOptsObject(t *testing.T) {
	t.Parallel()
	runGateCase(t, gateCase{
		name: "constant_conditional_opts",
		src:  matchAnswerFunctionsSource("true ? { min_prob = 0.7 } : { min_prob = 0.8 }"),
	}, "", "")
	runGateCase(t, gateCase{
		name: "constant_conditional_opts_out_of_range",
		src:  matchAnswerFunctionsSource("true ? { min_prob = 1.2 } : { min_prob = 0.8 }"),
	}, nerv003, "")
	runGateCase(t, gateCase{
		name: "conditional_cases_invalid",
		src: reflexFunctionsSource(signalA,
			`  payload = match_answer(`+judgeAnswer+`class, {}, true ? { uncertain = "review" } : { uncertain = "review" })`),
	}, nerv003, "")
}

func TestMatchAnswerMissingConfidence(t *testing.T) {
	t.Parallel()
	ctx := lang.NewBaseConfig(t.Context(), ".", lang.OverrideFunctions()).EmptyEvalContext()
	cases := cty.ObjectVal(map[string]cty.Value{
		"accepted":  cty.StringVal("send"),
		"uncertain": cty.StringVal("review"),
	})
	opts := cty.ObjectVal(map[string]cty.Value{"min_prob": cty.NumberFloatVal(0.7)})
	tests := []struct {
		name string
		args []cty.Value
		want cty.Value
	}{
		{"bare_string_missing_confidence", []cty.Value{cty.StringVal("accepted"), opts, cases}, cty.StringVal("review")},
		{"class_null_confidence", []cty.Value{cty.ObjectVal(map[string]cty.Value{
			"class": cty.StringVal("accepted"), "prob": cty.NullVal(cty.Number),
		}), opts, cases}, cty.StringVal("review")},
		{"class_unknown_confidence", []cty.Value{cty.ObjectVal(map[string]cty.Value{
			"class": cty.StringVal("accepted"), "prob": cty.UnknownVal(cty.Number),
		}), opts, cases}, cty.StringVal("review")},
		{"confidence_at_threshold", []cty.Value{cty.ObjectVal(map[string]cty.Value{
			"class": cty.StringVal("accepted"), "prob": cty.NumberFloatVal(0.7),
		}), opts, cases}, cty.StringVal("send")},
		{"confidence_above_threshold", []cty.Value{cty.ObjectVal(map[string]cty.Value{
			"class": cty.StringVal("accepted"), "prob": cty.NumberFloatVal(0.9),
		}), opts, cases}, cty.StringVal("send")},
		{"bare_string_without_min_prob", []cty.Value{cty.StringVal("accepted"), cty.EmptyObjectVal, cases}, cty.StringVal("send")},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got, err := ctx.Functions["match_answer"].Call(tc.args)
			if err != nil || !got.RawEquals(tc.want) {
				t.Fatalf("match_answer(%v) = %#v, %v; want %#v", tc.args, got, err, tc.want)
			}
		})
	}
}

func TestLangGatesQCStaticThresholds(t *testing.T) {
	t.Parallel()
	runGateCases(t, []gateCase{
		{name: "pure_numeric_function", src: reflexFunctionsSource(signalA,
			"  when = prob_above("+judgeAnswer+"prob, max(0.5, 0.7))")},
		{name: "constant_local", src: "\nlocals { min_confidence = 0.7 }\n" +
			reflexFunctionsSource(signalA, "  when = prob_above("+judgeAnswer+"prob, local.min_confidence)")},
		{name: "constant_local_expression", src: "\nlocals {\n  base = 0.7\n  min_confidence = max(0.5, local.base)\n}\n" +
			reflexFunctionsSource(signalA, "  when = prob_above("+judgeAnswer+"prob, local.min_confidence)")},
	}, "")
	runGateCases(t, []gateCase{
		{name: "runtime_derived_local", src: "\nlocals { min_confidence = " + signalA + ".rev }\n" +
			reflexFunctionsSource(signalA, "  when = prob_above("+judgeAnswer+"prob, local.min_confidence)")},
		{name: "out_of_range_constant", src: reflexFunctionsSource(signalA,
			"  when = prob_above("+judgeAnswer+"prob, 1.2)")},
		{name: "nonfinite_expression", src: reflexFunctionsSource(signalA,
			"  when = prob_above("+judgeAnswer+"prob, 0 / 0)")},
	}, nerv003)
}

func TestLangGatesQCRound2IndexedMergeProvenance(t *testing.T) {
	t.Parallel()
	runGateCase(t, gateCase{
		name: "indexed_merge_current_key",
		src: supplierOrderDerivedFunctionsSource + reflexFunctionsSource(
			"rising(gate.supplier_order.transit_blocked)",
			"  payload = gate.supplier_order[self.key].evidence_refs"),
	}, "", "")
	runGateCase(t, gateCase{
		name: "indexed_merge_unrelated_key",
		src: supplierOrderDerivedFunctionsSource + `
signal "fixture_extra" "feed" {}
` + reflexFunctionsSource(
			"rising(gate.supplier_order.transit_blocked)",
			"  payload = gate.supplier_order[signal.fixture_extra.feed.id].evidence_refs"),
	}, nerv002, "gate.supplier_order[signal.fixture_extra.feed.id].evidence_refs")
}

func TestLangGatesQCRound2DirectAnswerProjection(t *testing.T) {
	t.Parallel()
	runGateCases(t, []gateCase{
		{name: "parenthesized_projection", src: reflexFunctionsSource(judgeAnswer+"completed",
			"  when = prob_above((self.result).prob, 0.7)")},
		{name: "static_index_projection", src: reflexFunctionsSource(judgeAnswer+"completed",
			`  when = prob_above(self.result["prob"], 0.7)`)},
		{name: "static_template_index_projection", src: reflexFunctionsSource(judgeAnswer+"completed",
			`  when = prob_above(self.result["pr${"ob"}"], 0.7)`)},
		{name: "parenthesized_ordinary_field", src: reflexFunctionsSource(judgeAnswer+"completed",
			"  payload = jsonencode((self.result).label)")},
	}, "")
	runGateCases(t, []gateCase{
		{name: "selector_inside_unpack", src: reflexFunctionsSource(signalA,
			"  when = prob_above(latest_by_revision(self.event.rev, "+judgeAnswer+"prob), 0.5)")},
		{name: "inline_object_projection", src: reflexFunctionsSource(signalA,
			"  when = prob_above(({ p = "+judgeAnswer+"prob }).p, 0.5)")},
	}, nerv003)
}

func TestLangGatesQCRound2MatchOptsDynamicFields(t *testing.T) {
	t.Parallel()
	const localOptions = `
locals { routing = { min_prob = 0.7, revision = signal.fixture_a.x.rev } }
`
	runGateCases(t, []gateCase{
		{name: "literal_dynamic_revision", src: matchAnswerFunctionsSource("{ min_prob = 0.7, revision = self.event.rev }")},
		{name: "local_dynamic_revision", src: localOptions + matchAnswerFunctionsSource("local.routing")},
	}, "")
	runGateCases(t, []gateCase{
		{name: "literal_runtime_min_prob", src: matchAnswerFunctionsSource("{ min_prob = self.event.rev }")},
		{name: "local_runtime_min_prob", src: "\nlocals { routing = { min_prob = signal.fixture_a.x.rev } }\n" +
			matchAnswerFunctionsSource("local.routing")},
	}, nerv003)
}

func TestLangGatesQCRound3ConditionalMatchMinProb(t *testing.T) {
	t.Parallel()
	const runtimeOpts = `self.event.ready ? { min_prob = 0.7 } : { min_prob = 0.9 }`
	runGateCase(t, gateCase{
		name: "runtime_selected_min_prob",
		src:  matchAnswerFunctionsSource(runtimeOpts),
	}, nerv003, runtimeOpts)
	runGateCases(t, []gateCase{
		{name: "static_condition_selects_branch", src: matchAnswerFunctionsSource("true ? { min_prob = 0.7 } : { min_prob = 0.9 }")},
		{name: "fixed_min_prob_dynamic_revision", src: matchAnswerFunctionsSource("{ min_prob = 0.7, revision = self.event.rev }")},
		{name: "same_threshold_across_runtime_branches", src: matchAnswerFunctionsSource("self.event.ready ? { min_prob = 0.7 } : { min_prob = 0.7 }")},
		{name: "equivalent_threshold_expressions", src: matchAnswerFunctionsSource("self.event.ready ? { min_prob = max(0.5, 0.7) } : { min_prob = 0.7 }")},
		{name: "both_branches_omit_min_prob", src: matchAnswerFunctionsSource("self.event.ready ? { revision = self.event.rev } : { revision = self.event.rev }")},
	}, "")
	runGateCase(t, gateCase{
		name: "threshold_presence_differs",
		src:  matchAnswerFunctionsSource("self.event.ready ? { min_prob = 0.7 } : {}"),
	}, nerv003, "")
	localBranches := func(left, right string) string {
		return "\nlocals {\n  left = " + left + "\n  right = " + right + "\n}\n" +
			matchAnswerFunctionsSource("self.event.ready ? local.left : local.right")
	}
	runGateCase(t, gateCase{
		name: "local_alias_branches_differ",
		src:  localBranches("{ min_prob = 0.7 }", "{ min_prob = 0.9 }"),
	}, nerv003, "self.event.ready ? local.left : local.right")
	runGateCase(t, gateCase{
		name: "local_alias_branches_match",
		src:  localBranches("{ min_prob = 0.7 }", "{ min_prob = 0.7 }"),
	}, "", "")
}
