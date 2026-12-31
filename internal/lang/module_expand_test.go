package lang_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/hashicorp/hcl/v2"
	"github.com/hashicorp/hcl/v2/hclsyntax"
	"github.com/lonegunmanb/nerv/internal/lang"
	"github.com/lonegunmanb/nerv/internal/protocol"
	"github.com/lonegunmanb/nerv/internal/replay"
	"github.com/lonegunmanb/nerv/internal/runtime/engine"
	"github.com/lonegunmanb/nerv/internal/spi"
	"github.com/lonegunmanb/nerv/internal/store"
	"github.com/zclconf/go-cty/cty"
)

func TestModuleExpand_Adversarial(t *testing.T) {
	// Probe 1: NestedReplay and OtherPrimitives check address isolation, output rewrites, and replay.
	// Probe 2: ProvidersAndInputs checks default and mapped bindings and precise input rejection.
	// Probe 2: NestedProviderComposition and MangleCollision pin transitive provider mappings and injective flattening.
	// Probe 3: RecursionAndSources checks cycles, depth, scope, and directory and file containment.
	// Probe 4: StaticGates checks child secrets and tasks; LegacyArchive pins the old plan bytes.
	// Probe 5: SourceFilesAndSnapshot, CanonicalAliases, and SourceLimits check source identity, bounds, and JSON.
	t.Run("NestedReplay", testModuleNestedReplay)
	t.Run("FlatReplayControl", testModuleFlatReplayControl)
	t.Run("OtherPrimitives", testModuleOtherPrimitives)
	t.Run("ProvidersAndInputs", testModuleProvidersAndInputs)
	t.Run("NestedProviderComposition", testModuleNestedProviderComposition)
	t.Run("MangleCollision", testModuleMangleCollision)
	t.Run("RecursionAndSources", testModuleRecursionAndSources)
	t.Run("StaticGates", testModuleStaticGates)
	t.Run("LegacyArchive", testModuleLegacyArchive)
	t.Run("SourceFilesAndSnapshot", testModuleSourceFilesAndSnapshot)
	t.Run("SnapshotLineCount", testModuleSnapshotLineCount)
	t.Run("SourceLimits", testModuleSourceLimits)
	t.Run("CanonicalAliases", testModuleCanonicalAliases)
}

func moduleFixtureFile(t *testing.T, dir, path, content string) {
	t.Helper()
	path = filepath.FromSlash(path)
	parent := filepath.Join(dir, filepath.Dir(path))
	if err := os.MkdirAll(parent, 0o700); err != nil {
		t.Fatal(err)
	}
	writeSource(t, parent, filepath.Base(path), content)
	_, diags, err := lang.LoadSourceBytes(path, []byte(content))
	requireLoaded(t, diags, err)
}

func moduleRegistry(t *testing.T) *lang.SchemaRegistry {
	t.Helper()
	reg := diagnosticsRegistry(t)
	registerExternalSchema(t, reg, diagnosticsSchema(lang.KindSignal, "github", "github_module_event",
		map[string]cty.Type{"id": cty.String, "seq": cty.Number}, lang.AttrSchema{Name: "token", Type: cty.String, SecretRef: true}))
	notify := externalSchema(lang.KindReflex, "github", "github_module_notify", externalAttr("subject", cty.String))
	notify.Idempotency = spi.IdempotencyIdempotent
	registerExternalSchema(t, reg, notify)
	return reg
}

const moduleSignal = `signal "github_module_event" "incoming" {}` + "\n"
const moduleNotify = `reflex "github_module_notify" %q {
  on = rising(module.pr_guard[%q].merge_gate.ready)
  when = module.pr_guard[%q].weight * 2 == 8
  subject = module.pr_guard[%q].subject
}
`
const moduleGuard = `variable "key" {}
variable "value" {}
module "notify_helper" {
  source = "../notify_helper"
  for_each = { "org/repo" = "note" }
  subject = "${var.key}:${var.value}:${each.key}:${each.value}"
}
output "merge_gate" { value = module.notify_helper["org/repo"].merge_gate }
output "ready" { value = module.notify_helper["org/repo"].ready }
output "weight" { value = module.notify_helper["org/repo"].weight }
output "subject" { value = module.notify_helper["org/repo"].subject }
timeout "wait" {
  while = module.notify_helper["org/repo"].merge_gate.ready
  after = "1h"
}
`
const moduleHelper = moduleSignal + `variable "subject" {}
variable "score" { default = 2 }
locals { note = var.subject }
` + moduleGate + `output "merge_gate" { value = gate.check }
output "ready" { value = gate.check.ready }
output "weight" { value = var.score + 2 }
output "subject" { value = local.note }
`

const moduleGate = `gate "check" {
  key_by = string
  on "event" {
    from = signal.github_module_event.incoming
    key = self.event.id
  }
  merge { seq = max(on.event.seq) }
  derived { ready = seq >= 1 }
}
`

func testModuleNestedReplay(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	root := moduleSignal + `module "pr_guard" {
  source = "./pr_guard"
  for_each = toset(["a_b", "a-b"])
  key = each.key
  value = each.value
}
` + fmt.Sprintf(moduleNotify, "dash", "a-b", "a-b", "a-b") + strings.Replace(fmt.Sprintf(moduleNotify, "underscore", "a_b", "a_b", "a_b"), ".merge_gate.ready", ".ready", 1)
	moduleFixtureFile(t, dir, "root.nerv.hcl", root)
	moduleFixtureFile(t, dir, "pr_guard/main.nerv.hcl", moduleGuard)
	moduleFixtureFile(t, dir, "notify_helper/main.nerv.hcl", moduleHelper)
	reg := moduleRegistry(t)
	loaded, loadDiags, loadErr := lang.LoadDirectory(t.Context(), dir)
	requireLoaded(t, loadDiags, loadErr)
	mod, validation := lang.ValidateModule(loaded, reg, lang.ValidateOptions{})
	plan, diags, err := lang.CompileDir(t.Context(), dir, reg, lang.ValidateOptions{})
	checkModuleCompileResult(t, plan, diags, err)
	if mod.Loaded.BaseDir != loaded.BaseDir || validation.HasErrors() != diags.HasErrors() {
		t.Fatalf("validation and compilation disagree: %s vs %s", validation, diags)
	}
	requireKernelClean(t, validation)
	requireCompiledPlan(t, plan, diags, err)
	if len(mod.Loaded.Files) == 0 || len(mod.Loaded.Blocks) == 0 {
		t.Fatal("missing virtual flat HCL")
	}
	for _, f := range mod.Loaded.Files {
		if bytes.Contains(f.Source, []byte(`module "pr_guard"`)) || bytes.Contains(f.Source, []byte(`module "notify_helper"`)) {
			t.Fatalf("unexpanded source in validated files: %s", f.Path)
		}
	}
	if !slices.Equal(mod.ExpandedSourceFiles, plan.ExpandedSourceFiles) || len(mod.ExpandedSourceFiles) != 3 {
		t.Fatalf("validation lost original sources: %#v", mod.ExpandedSourceFiles)
	}
	for _, block := range mod.Loaded.Blocks {
		switch block.Type {
		case "module", "variable", "output":
			t.Fatalf("unexpanded block %q in virtual source", block.Type)
		}
	}
	if len(plan.Signals) != 3 || len(plan.Gates) != 2 || len(plan.Timeouts) != 2 || len(plan.Reflexes) != 2 || len(plan.Locals) != 2 {
		t.Fatalf("expanded node counts: %#v", plan)
	}
	for name := range plan.Locals {
		if !hclsyntax.ValidIdentifier(name) {
			t.Fatalf("invalid flattened local identifier %q", name)
		}
	}
	path := filepath.Join(t.TempDir(), "expanded.nervplan")
	requirePlanWrite(t, path, plan)
	plan, err = lang.LoadPlan(path)
	if err != nil {
		t.Fatal(err)
	}
	signals := make(map[string]lang.PlanExternalNode)
	for _, instance := range []struct{ key, reflex string }{{"a-b", "dash"}, {"a_b", "underscore"}} {
		signals[instance.key] = assertModuleInstance(t, plan, mod, instance.key, instance.reflex)
	}
	for _, keys := range [][]string{{"a-b"}, {"a_b"}, {"a_b", "a-b"}} {
		assertModuleReplay(t, plan, signals, keys)
	}
}

func assertModuleInstance(t *testing.T, plan *lang.CompiledPlan, mod lang.ValidatedModule, key, reflexName string) lang.PlanExternalNode {
	t.Helper()
	guardPath := fmt.Sprintf("module.pr_guard[%q]", key)
	helperPath := guardPath + `.module.notify_helper["org/repo"]`
	var signal lang.PlanExternalNode
	var gate lang.PlanGateNode
	var timer lang.PlanTimeoutNode
	var reflex lang.PlanExternalNode
	for _, n := range plan.Signals {
		if n.ModulePath == helperPath {
			signal = n
		}
	}
	for _, n := range plan.Gates {
		if n.ModulePath == helperPath {
			gate = n
		}
	}
	for _, n := range plan.Timeouts {
		if n.ModulePath == guardPath {
			timer = n
		}
	}
	for _, n := range plan.Reflexes {
		if n.Name == reflexName {
			reflex = n
		}
	}
	if reflex.Address != "reflex.github_module_notify."+reflexName || reflex.ModulePath != "" {
		t.Fatalf("root reflex changed: %#v", reflex)
	}
	for _, node := range []struct{ addr, prefix, path string }{
		{signal.Address, "signal.github_module_event.", helperPath}, {gate.Address, "gate.", helperPath}, {timer.Address, "timeout.", guardPath},
	} {
		label, ok := strings.CutPrefix(node.addr, node.prefix)
		if !ok || !hclsyntax.ValidIdentifier(label) || mod.ModulePaths[node.addr] != node.path {
			t.Fatalf("invalid flattened address or module path: %q -> %q, want prefix %q and path %q", node.addr, mod.ModulePaths[node.addr], node.prefix, node.path)
		}
	}
	if !strings.Contains(strings.Join(strings.Fields(reflex.WhenExpr), ""), "(2+2)*2") {
		t.Fatalf("compound output lost its parentheses: %q", reflex.WhenExpr)
	}
	if strings.Join(strings.Fields(reflex.OnExpr), "") != "rising("+gate.Address+".ready)" || strings.TrimSpace(timer.WhileExpr) != gate.Address+".ready" {
		t.Fatalf("outputs point to the wrong state: on=%q while=%q gate=%q", reflex.OnExpr, timer.WhileExpr, gate.Address)
	}
	requirePlanEdge(t, plan, lang.PlanEdge{From: signal.Address, To: gate.Address, Kind: "event"})
	requirePlanEdge(t, plan, lang.PlanEdge{From: gate.Address, To: reflex.Address, Kind: "event"})
	return signal
}

func moduleClock() time.Time { return time.Date(2026, time.January, 1, 0, 0, 0, 0, time.UTC) }

func assertModuleReplay(t *testing.T, plan *lang.CompiledPlan, signals map[string]lang.PlanExternalNode, keys []string) {
	t.Helper()
	var wire bytes.Buffer
	for _, key := range keys {
		signal := signals[key]
		id := "event-" + key
		evt := protocol.EventEnvelope{EventID: id, RootEventIDs: []string{id}, SignalType: signal.TypeName,
			SignalName: signal.Name, ResourceKey: "shared-resource", ObservedAt: moduleClock(), Payload: []byte(`{"id":"shared-resource","seq":1}`)}
		if err := evt.Validate(); err != nil {
			t.Fatal(err)
		}
		if err := json.NewEncoder(&wire).Encode(replay.StreamRecord{Kind: replay.RecordEvent, Event: &evt}); err != nil {
			t.Fatal(err)
		}
	}
	records, err := replay.LoadStream(&wire)
	if err != nil {
		t.Fatal(err)
	}
	harness, err := replay.NewReplayHarness(replay.ReplayConfig{Plan: plan, StartAt: moduleClock()})
	if err != nil {
		t.Fatal(err)
	}
	report, err := harness.Run(t.Context(), records)
	if err != nil || report.EventsProcessed != len(keys) || len(report.Actions) != len(keys) {
		t.Fatalf("replay %v: events=%d actions=%#v err=%v", keys, report.EventsProcessed, report.Actions, err)
	}
	var got, want []string
	for _, action := range report.Actions {
		var payload struct{ Subject string }
		if err := json.Unmarshal(action.PayloadJSON, &payload); err != nil {
			t.Fatal(err)
		}
		if action.Status != spi.ActionStatusSucceeded || action.IsReconcile {
			t.Fatalf("unexpected replay action: %#v", action)
		}
		got = append(got, payload.Subject)
	}
	for _, key := range keys {
		want = append(want, key+":"+key+":org/repo:note")
	}
	slices.Sort(got)
	slices.Sort(want)
	if !slices.Equal(got, want) {
		t.Fatalf("replay %v subjects = %q, want %q", keys, got, want)
	}
}

const moduleProviderRoot = `provider "github" {}
provider "github" { alias = "work" }
`
const moduleProviderChild = `variable "message" {}
signal "github_module_event" "incoming" { provider = provider.github }
reflex "github_module_notify" "notice" {
  on = signal.github_module_event.incoming
  subject = var.message
}
`

func testModuleProvidersAndInputs(t *testing.T) {
	t.Parallel()
	t.Run("default_and_override", func(t *testing.T) {
		dir := t.TempDir()
		moduleFixtureFile(t, dir, "root.nerv.hcl", moduleProviderRoot+`module "default" {
  source = "./child"
  message = "default message"
}
module "mapped" {
  source = "./child"
  message = "work message"
  providers = { github = provider.github.work }
}
`)
		moduleFixtureFile(t, dir, "child/main.nerv.hcl", moduleProviderChild)
		plan, diags, err := lang.CompileDir(t.Context(), dir, moduleRegistry(t), lang.ValidateOptions{})
		checkModuleCompileResult(t, plan, diags, err)
		requireCompiledPlan(t, plan, diags, err)
		if len(plan.Signals) != 2 || len(plan.Reflexes) != 2 {
			t.Fatalf("unexpected provider fixture nodes: %#v %#v", plan.Signals, plan.Reflexes)
		}
		for _, nodes := range [][]lang.PlanExternalNode{plan.Signals, plan.Reflexes} {
			got := map[string]string{}
			for _, node := range nodes {
				got[node.ModulePath] = node.Provider
			}
			if got["module.default"] != "provider.github" || got["module.mapped"] != "provider.github.work" {
				t.Fatalf("provider bindings = %v", got)
			}
		}
	})
	for _, row := range []struct {
		name, attrs string
		want        []string
	}{
		{"unknown_provider", "  message = \"ok\"\n  providers = { github = provider.github.missing }\n", []string{"provider.github.missing", "provider"}},
		{"missing_input", "", []string{"message", "required"}},
		{"unknown_input", "  message = \"ok\"\n  unexpected = true\n", []string{"unexpected", "unknown|undeclared|not declared"}},
	} {
		t.Run(row.name, func(t *testing.T) {
			dir := t.TempDir()
			moduleFixtureFile(t, dir, "root.nerv.hcl", moduleProviderRoot+"module \"example\" {\n  source = \"./child\"\n"+row.attrs+"}\n")
			moduleFixtureFile(t, dir, "child/main.nerv.hcl", moduleProviderChild)
			plan, diags, err := lang.CompileDir(t.Context(), dir, moduleRegistry(t), lang.ValidateOptions{})
			checkModuleCompileResult(t, plan, diags, err)
			assertModuleRejected(t, plan, diags, err, row.want...)
		})
	}
}

func testModuleNestedProviderComposition(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	root := moduleProviderRoot + `module "mapped_outer" {
  source = "./outer"
  providers = { github = provider.github.work }
}
module "unmapped_outer" {
  source = "./outer"
}
`
	outer := `module "inner_default" {
  source = "../inner"
  providers = { github = provider.github }
}
module "inner_alias" {
  source = "../inner"
  providers = { github = provider.github.work }
}
`
	inner := `signal "github_module_event" "incoming" {}
`
	moduleFixtureFile(t, dir, "root.nerv.hcl", root)
	moduleFixtureFile(t, dir, "outer/main.nerv.hcl", outer)
	moduleFixtureFile(t, dir, "inner/main.nerv.hcl", inner)
	plan, diags, err := lang.CompileDir(t.Context(), dir, moduleRegistry(t), lang.ValidateOptions{})
	checkModuleCompileResult(t, plan, diags, err)
	requireCompiledPlan(t, plan, diags, err)
	if len(plan.Signals) != 4 {
		t.Fatalf("unexpected nested provider signals: %#v", plan.Signals)
	}
	got := make(map[string]string, len(plan.Signals))
	for _, signal := range plan.Signals {
		got[signal.ModulePath] = signal.Provider
	}
	want := map[string]string{
		"module.mapped_outer.module.inner_default":   "provider.github.work",
		"module.mapped_outer.module.inner_alias":     "provider.github.work",
		"module.unmapped_outer.module.inner_default": "provider.github",
		"module.unmapped_outer.module.inner_alias":   "provider.github.work",
	}
	for path, provider := range want {
		if got[path] != provider {
			t.Fatalf("nested provider binding for %q = %q, want %q (all=%v)", path, got[path], provider, got)
		}
	}
}

func testModuleMangleCollision(t *testing.T) {
	t.Parallel()
	t.Run("key_alphabet", func(t *testing.T) {
		dir := t.TempDir()
		keys := []string{"a-b", "a_2d_b", "a_2d_b_"}
		root := `module "child" {
  source = "./child"
  for_each = toset(["a-b", "a_2d_b", "a_2d_b_"])
}
`
		moduleFixtureFile(t, dir, "root.nerv.hcl", root)
		moduleFixtureFile(t, dir, "child/main.nerv.hcl", moduleSignal)
		plan, diags, err := lang.CompileDir(t.Context(), dir, moduleRegistry(t), lang.ValidateOptions{})
		checkModuleCompileResult(t, plan, diags, err)
		requireCompiledPlan(t, plan, diags, err)
		assertDistinctModuleSignals(t, plan, keys)
	})
	t.Run("composition_boundary", func(t *testing.T) {
		dir := t.TempDir()
		root := `module "child" {
  source = "./child"
  for_each = toset(["_2d", ""])
}
`
		child := `signal "github_module_event" "5f-a" {}
signal "github_module_event" "a" {}
`
		moduleFixtureFile(t, dir, "root.nerv.hcl", root)
		moduleFixtureFile(t, dir, "child/main.nerv.hcl", child)
		plan, diags, err := lang.CompileDir(t.Context(), dir, moduleRegistry(t), lang.ValidateOptions{})
		checkModuleCompileResult(t, plan, diags, err)
		requireCompiledPlan(t, plan, diags, err)
		if len(plan.Signals) != 4 {
			t.Fatalf("colliding composition produced %d signals, want 4: %#v", len(plan.Signals), plan.Signals)
		}
		addresses := make(map[string]struct{}, len(plan.Signals))
		paths := make(map[string]struct{}, 2)
		for _, signal := range plan.Signals {
			if _, dup := addresses[signal.Address]; dup {
				t.Fatalf("duplicate signal address %q", signal.Address)
			}
			addresses[signal.Address] = struct{}{}
			paths[signal.ModulePath] = struct{}{}
			label, ok := strings.CutPrefix(signal.Address, "signal.github_module_event.")
			if !ok || !hclsyntax.ValidIdentifier(label) {
				t.Fatalf("invalid flattened address %q", signal.Address)
			}
		}
		if len(paths) != 2 {
			t.Fatalf("module paths = %v, want two for_each instances", paths)
		}
		for _, key := range []string{"", "_2d"} {
			want := fmt.Sprintf("module.child[%q]", key)
			if _, ok := paths[want]; !ok {
				t.Fatalf("missing module path %q in %v", want, paths)
			}
		}
	})
}

func assertDistinctModuleSignals(t *testing.T, plan *lang.CompiledPlan, keys []string) {
	t.Helper()
	if len(plan.Signals) != len(keys) {
		t.Fatalf("colliding keys produced %d signals, want %d: %#v", len(plan.Signals), len(keys), plan.Signals)
	}
	addresses := make(map[string]struct{}, len(keys))
	byPath := make(map[string]string, len(keys))
	for _, signal := range plan.Signals {
		if _, dup := addresses[signal.Address]; dup {
			t.Fatalf("duplicate signal address %q", signal.Address)
		}
		addresses[signal.Address] = struct{}{}
		if _, dup := byPath[signal.ModulePath]; dup {
			t.Fatalf("duplicate module path %q", signal.ModulePath)
		}
		byPath[signal.ModulePath] = signal.Address
	}
	for _, key := range keys {
		wantPath := fmt.Sprintf("module.child[%q]", key)
		address, ok := byPath[wantPath]
		if !ok {
			t.Fatalf("missing module path %q in %v", wantPath, byPath)
		}
		label, ok := strings.CutPrefix(address, "signal.github_module_event.")
		if !ok || !hclsyntax.ValidIdentifier(label) {
			t.Fatalf("invalid flattened address %q for key %q", address, key)
		}
	}
}

// Check the public compiler contract even while the expansion-specific outcome is pending.
func checkModuleCompileResult(t *testing.T, plan *lang.CompiledPlan, diags hcl.Diagnostics, err error) {
	t.Helper()
	if err != nil || (plan == nil) != diags.HasErrors() {
		t.Fatalf("inconsistent compiler result: plan=%v diagnostics=%s err=%v", plan, lang.FormatDiagnostics(diags), err)
	}
}

func assertModuleRejected(t *testing.T, plan *lang.CompiledPlan, diags hcl.Diagnostics, err error, fragments ...string) {
	t.Helper()
	if err != nil || plan != nil || !diags.HasErrors() {
		t.Fatalf("expected diagnostic and no plan: plan=%v diagnostics=%s err=%v", plan, lang.FormatDiagnostics(diags), err)
	}
	for _, diag := range diags {
		if diag == nil || diag.Severity != hcl.DiagError {
			continue
		}
		msg := strings.ToLower(diag.Summary + " " + diag.Detail)
		if slices.IndexFunc(fragments, func(group string) bool {
			return !slices.ContainsFunc(strings.Split(strings.ToLower(group), "|"), func(term string) bool {
				return strings.Contains(msg, term)
			})
		}) < 0 {
			return
		}
	}
	t.Fatalf("no error diagnostic matches %q: %s", fragments, lang.FormatDiagnostics(diags))
}

func moduleCall(name, source string) string {
	return fmt.Sprintf("module %q { source = %q }\n", name, source)
}

func testModuleRecursionAndSources(t *testing.T) {
	t.Parallel()
	t.Run("depth_four_and_five", testModuleDepth)
	t.Run("source_boundary", testModuleSourceBoundary)
	t.Run("injected_offline_resolver", testModuleInjectedResolver)
	t.Run("resolver_retry", testModuleResolverRetry)
	for _, row := range []struct {
		name, root string
		children   map[string]string
		want       []string
	}{
		{"canonical_cycle", moduleCall("a", "./a"), map[string]string{
			"a/main.nerv.hcl": moduleCall("b", "../b"), "b/main.nerv.hcl": moduleCall("back", "../b/../a"),
		}, []string{"circular module dependency"}},
		{"child_nerv", moduleCall("child", "./child"), map[string]string{"child/main.nerv.hcl": "nerv {}\n"}, []string{"nerv", "root|child|submodule"}},
		{"child_provider", moduleCall("child", "./child"), map[string]string{"child/main.nerv.hcl": `provider "github" {}` + "\n"}, []string{"provider", "root|child|submodule"}},
		{"root_output", `output "bad" { value = true }` + "\n", nil, []string{"output", "root|child|submodule"}},
		{"compound_output_tail", moduleCall("child", "./child") + `locals { bad = module.child.value.ready }` + "\n", map[string]string{
			"child/main.nerv.hcl": `output "value" { value = 1 + 2 }` + "\n",
		}, []string{"output", "traversal|attribute"}},
		{"duplicate_name", moduleCall("child", "./child") + moduleCall("child", "./child"), map[string]string{
			"child/main.nerv.hcl": moduleSignal,
		}, []string{"module", "duplicate|already"}},
		{"invalid_name", moduleCall("not valid", "./child"), nil, []string{"module", "identifier|label"}},
		{"missing_label", "module { source = \"./child\" }\n", nil, []string{"module", "label"}},
		{"extra_label", "module \"child\" \"extra\" { source = \"./child\" }\n", nil, []string{"module", "label"}},
		{"missing_source", "module \"child\" {}\n", nil, []string{"source", "required|missing"}},
		{"non_string_source", "module \"child\" { source = 42 }\n", nil, []string{"source", "string"}},
	} {
		t.Run(row.name, func(t *testing.T) {
			dir := t.TempDir()
			moduleFixtureFile(t, dir, "root.nerv.hcl", row.root)
			for path, body := range row.children {
				moduleFixtureFile(t, dir, path, body)
			}
			plan, diags, err := lang.CompileDir(t.Context(), dir, moduleRegistry(t), lang.ValidateOptions{})
			checkModuleCompileResult(t, plan, diags, err)
			assertModuleRejected(t, plan, diags, err, row.want...)
		})
	}
}

func testModuleDepth(t *testing.T) {
	for _, depth := range []int{4, 5} {
		t.Run(fmt.Sprint(depth), func(t *testing.T) {
			dir := t.TempDir()
			path := ""
			for layer := 0; layer < depth; layer++ {
				moduleFixtureFile(t, dir, path+"main.nerv.hcl", moduleCall("nested", "./next"))
				path += "next/"
			}
			moduleFixtureFile(t, dir, path+"main.nerv.hcl", moduleSignal)
			plan, diags, err := lang.CompileDir(t.Context(), dir, moduleRegistry(t), lang.ValidateOptions{})
			checkModuleCompileResult(t, plan, diags, err)
			if depth == 5 {
				assertModuleRejected(t, plan, diags, err, "depth|nesting", "4")
				return
			}
			requireCompiledPlan(t, plan, diags, err)
			if len(plan.Signals) != 1 || plan.Signals[0].ModulePath != "module.nested.module.nested.module.nested.module.nested" {
				t.Fatalf("unexpected depth-four expansion: %#v", plan.Signals)
			}
		})
	}
}

func testModuleSourceBoundary(t *testing.T) {
	for _, row := range []struct {
		name, source string
		want         []string
	}{
		{"parent_escape", "../outside_root", []string{"outside|escape|allowed root|allowedroot"}},
		{"sibling_prefix_escape", "../root-shared", []string{"outside|escape|out of bounds|out-of-bounds|within"}},
		{"symlink_escape", "./linked", []string{"outside|escape|allowed root|allowedroot"}},
		{"exact_boundary", "./", []string{"outside|within|escape|allowed root|allowedroot"}},
		{"absolute", "/etc/passwd", []string{"relative|absolute"}},
		{"windows_drive", `C:\modules\child`, []string{"relative|absolute"}},
		{"unc", `\\server\share`, []string{"relative|absolute"}},
		{"bare_relative", "child", []string{"relative|./"}},
		{"missing_source_files", "./empty", []string{".nerv.hcl|config files"}},
		{"remote_not_installed", "git::https://example.invalid/repo.git", []string{"not installed", "nerv init"}},
	} {
		t.Run(row.name, func(t *testing.T) {
			container := t.TempDir()
			dir := filepath.Join(container, "root")
			moduleFixtureFile(t, container, "outside_root/main.nerv.hcl", moduleSignal)
			if row.name == "sibling_prefix_escape" {
				moduleFixtureFile(t, container, "root-shared/main.nerv.hcl", moduleSignal)
			}
			moduleFixtureFile(t, dir, "main.nerv.hcl", moduleCall("child", row.source))
			moduleFixtureFile(t, dir, "child/main.nerv.hcl", moduleSignal)
			if err := os.Mkdir(filepath.Join(dir, "empty"), 0o700); err != nil {
				t.Fatal(err)
			}
			if row.name == "symlink_escape" {
				if err := os.Symlink(filepath.Join(container, "outside_root"), filepath.Join(dir, "linked")); err != nil {
					t.Fatalf("cannot create directory symlink: %v", err)
				}
			}
			resolver := lang.LocalModuleResolver{AllowedRoot: dir}
			_, resolveErr := resolver.Resolve(t.Context(), dir, row.source)
			plan, diags, err := lang.CompileDir(t.Context(), dir, moduleRegistry(t), lang.ValidateOptions{})
			checkModuleCompileResult(t, plan, diags, err)
			if resolveErr == nil {
				t.Fatalf("resolver accepted unsafe source %q", row.source)
			}
			assertModuleRejected(t, plan, diags, err, row.want...)
			if resolveErr == nil || (row.name == "remote_not_installed") != errors.Is(resolveErr, lang.ErrModuleNotInstalled) {
				t.Fatalf("unexpected resolver error for %q: %v", row.source, resolveErr)
			}
		})
	}
	t.Run("source_file_symlink_escape", testModuleSourceFileSymlink)
	t.Run("explicit_wider_allowed_root", func(t *testing.T) {
		container := t.TempDir()
		dir := filepath.Join(container, "root")
		moduleFixtureFile(t, container, "shared/main.nerv.hcl", moduleSignal)
		moduleFixtureFile(t, dir, "main.nerv.hcl", moduleCall("child", "../shared"))
		plan, diags, err := lang.CompileDir(t.Context(), dir, moduleRegistry(t), lang.ValidateOptions{ModuleResolver: lang.LocalModuleResolver{AllowedRoot: container}})
		checkModuleCompileResult(t, plan, diags, err)
		requireCompiledPlan(t, plan, diags, err)
		if len(plan.Signals) != 1 || plan.Signals[0].ModulePath != "module.child" {
			t.Fatalf("wrong expansion: %#v", plan.Signals)
		}
	})
}

func testModuleSourceFileSymlink(t *testing.T) {
	const outsideSignal = `signal "github_module_event" "outside" {}` + "\n"
	container := t.TempDir()
	dir := filepath.Join(container, "root")
	root := moduleCall("child", "./child")
	moduleFixtureFile(t, dir, "main.nerv.hcl", root)
	moduleFixtureFile(t, dir, "child/main.nerv.hcl", moduleSignal)
	moduleFixtureFile(t, container, "root-shared/outside.nerv.hcl", outsideSignal)
	reg := moduleRegistry(t)
	control, controlDiags, controlErr := lang.CompileDir(t.Context(), dir, reg, lang.ValidateOptions{})
	checkModuleCompileResult(t, control, controlDiags, controlErr)
	outside := filepath.Join(container, "root-shared", "outside.nerv.hcl")
	if err := os.Symlink(outside, filepath.Join(dir, "child", "linked.nerv.hcl")); err != nil {
		t.Fatalf("cannot create source file symlink: %v", err)
	}
	resolver := lang.LocalModuleResolver{AllowedRoot: dir}
	resolved, resolveErr := resolver.Resolve(t.Context(), dir, "./child")
	plan, diags, err := lang.CompileDir(t.Context(), dir, reg, lang.ValidateOptions{})
	checkModuleCompileResult(t, plan, diags, err)
	if resolveErr == nil && len(resolved.Files) == 0 {
		t.Fatal("successful resolution returned no source files")
	}
	requireCompiledPlan(t, control, controlDiags, controlErr)
	if resolveErr == nil && (len(resolved.Files) != 1 || filepath.Base(resolved.Files[0].Path) != "main.nerv.hcl" ||
		string(resolved.Files[0].Source) != moduleSignal) {
		t.Fatalf("resolver included source other than the regular child file: %#v", resolved.Files)
	}
	if diags.HasErrors() {
		return // The compiler rejected the link and returned no plan.
	}
	if resolveErr != nil {
		t.Fatalf("the compiler accepted a source that the local resolver rejected: %v", resolveErr)
	}
	archive := filepath.Join(t.TempDir(), "contained.nervplan")
	requirePlanWrite(t, archive, plan)
	persisted, err := lang.LoadPlan(archive)
	if err != nil {
		t.Fatal(err)
	}
	if len(persisted.Signals) != 1 || !slices.EqualFunc(persisted.Signals, control.Signals, func(got, want lang.PlanExternalNode) bool {
		return got.Address == want.Address && got.ModulePath == want.ModulePath
	}) {
		t.Fatalf("the link changed the archived child signals: %#v", persisted.Signals)
	}
	want := []lang.PlanSourceFile{{Path: "main.nerv.hcl", Content: root}, {Path: "module/child/main.nerv.hcl", Content: moduleSignal}}
	if !slices.Equal(plan.ExpandedSourceFiles, want) || !slices.Equal(persisted.ExpandedSourceFiles, want) {
		t.Fatalf("expected only regular sources before and after archive reload: %#v / %#v", plan.ExpandedSourceFiles, persisted.ExpandedSourceFiles)
	}
}

type moduleResolverFunc func(context.Context, string, string) (lang.ResolvedModule, error)

func (f moduleResolverFunc) Resolve(ctx context.Context, base, source string) (lang.ResolvedModule, error) {
	return f(ctx, base, source)
}

func testModuleInjectedResolver(t *testing.T) {
	const source = "git::https://example.invalid/repo.git"
	dir := t.TempDir()
	moduleFixtureFile(t, dir, "root.nerv.hcl", moduleCall("remote", source))
	childPath := filepath.Join(dir, "cache", "child.nerv.hcl")
	child, loadDiags, loadErr := lang.LoadSourceBytes(childPath, []byte(moduleSignal))
	requireLoaded(t, loadDiags, loadErr)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	calls := 0
	resolver := moduleResolverFunc(func(gotCtx context.Context, base, raw string) (lang.ResolvedModule, error) {
		calls++
		if gotCtx == nil || gotCtx.Done() != ctx.Done() || base != dir || raw != source {
			t.Errorf("resolver got context %v base %q source %q", gotCtx, base, raw)
		}
		return lang.ResolvedModule{CanonicalKey: source, DisplayRoot: "module/remote", BaseDir: filepath.Dir(childPath), Files: child.Files}, nil
	})
	plan, diags, err := lang.CompileDir(ctx, dir, moduleRegistry(t), lang.ValidateOptions{ModuleResolver: resolver})
	checkModuleCompileResult(t, plan, diags, err)
	requireCompiledPlan(t, plan, diags, err)
	if calls != 1 || len(plan.Signals) != 1 || plan.Signals[0].ModulePath != "module.remote" {
		t.Fatalf("resolver calls=%d signals=%#v", calls, plan.Signals)
	}
}

func testModuleStaticGates(t *testing.T) {
	t.Parallel()
	const credential = `signal "github_module_event" "incoming" { token = %s }` + "\n"
	for _, row := range []struct {
		name, child, code, control string
		allowNib                   bool
	}{
		{"plaintext_secret", fmt.Sprintf(credential, `"ghp_secret123"`), "[NERV006]", fmt.Sprintf(credential, "secret.github_token"), false},
		{"task_without_nib", diagnosticsEvent + diagnosticsReadTask, "[NERV005]", diagnosticsEvent + diagnosticsReadTask, true},
	} {
		t.Run(row.name, func(t *testing.T) {
			reg := moduleRegistry(t)
			dir := t.TempDir()
			moduleFixtureFile(t, dir, "root.nerv.hcl", moduleCall("child", "./child"))
			moduleFixtureFile(t, dir, "child/main.nerv.hcl", row.child)
			control := t.TempDir()
			moduleFixtureFile(t, control, "main.nerv.hcl", row.control)
			plain, plainDiags, plainErr := lang.CompileDir(t.Context(), control, reg, lang.ValidateOptions{NibEnabled: row.allowNib})
			requireCompiledPlan(t, plain, plainDiags, plainErr)
			baseline, baselineDiags, baselineErr := lang.CompileDir(t.Context(), filepath.Join(dir, "child"), reg, lang.ValidateOptions{})
			assertModuleRejected(t, baseline, baselineDiags, baselineErr, row.code)
			plan, diags, err := lang.CompileDir(t.Context(), dir, reg, lang.ValidateOptions{})
			checkModuleCompileResult(t, plan, diags, err)
			assertModuleRejected(t, plan, diags, err, row.code)
		})
	}
}

func testModuleLegacyArchive(t *testing.T) {
	t.Parallel()
	const legacyRevision = "sha256:9fd68114bbdeaf3609ca2d677b2b9920406afb0266bbb1941d126854128fcc72"
	const legacyArchiveHash = "d86cbc6c2b27bc374e1bfb9f6f7cc5b82efde933302396a590e0b51f9f62e396"
	dir := t.TempDir()
	moduleFixtureFile(t, dir, "pr.nerv.hcl", diagnosticsPR)
	reg := diagnosticsRegistry(t)
	loaded, loadDiags, loadErr := lang.LoadDirectory(t.Context(), dir)
	requireLoaded(t, loadDiags, loadErr)
	flat, modulePaths, sources, expandDiags := lang.ExpandModules(loaded, lang.ValidateOptions{})
	requireKernelClean(t, expandDiags)
	if len(flat.Files) != len(loaded.Files) || len(flat.Blocks) != len(loaded.Blocks) ||
		&flat.Files[0] != &loaded.Files[0] || &flat.Blocks[0] != &loaded.Blocks[0] || len(modulePaths) != 0 || sources != nil {
		t.Fatal("module-free expansion must preserve the loaded slices without adding metadata")
	}
	plan, diags, err := lang.CompileDir(t.Context(), dir, reg, lang.ValidateOptions{})
	requireCompiledPlan(t, plan, diags, err)
	if plan.ExpandedSourceFiles != nil || plan.PlanRevision != legacyRevision {
		t.Fatalf("legacy metadata=%#v revision=%q, want nil and %q", plan.ExpandedSourceFiles, plan.PlanRevision, legacyRevision)
	}
	path := filepath.Join(t.TempDir(), "legacy.nervplan")
	requirePlanWrite(t, path, plan)
	archive := readPlanBytes(t, path)
	if got := fmt.Sprintf("%x", sha256.Sum256(archive)); got != legacyArchiveHash {
		t.Fatalf("legacy archive SHA-256 = %s, want %s", got, legacyArchiveHash)
	}
	if bytes.Contains(archive, []byte(`"module_path"`)) || bytes.Contains(archive, []byte(`"expanded_source_files"`)) {
		t.Fatalf("legacy archive contains module fields: %s", archive)
	}
}

type moduleNoCollectors struct{}

func (moduleNoCollectors) Start(context.Context, spi.CollectorSpec, spi.EventSink) error { return nil }
func (moduleNoCollectors) Stop(context.Context, string) error                            { return nil }
func (moduleNoCollectors) Kind() string                                                  { return "module-test" }

func moduleSnapshot(t *testing.T, dir string, plan *lang.CompiledPlan) engine.UnitSnapshot {
	t.Helper()
	e, err := engine.NewEngine(engine.EngineConfig{Store: store.NewMemStore(), Collectors: moduleNoCollectors{}, Runner: replay.NewFakeActionRunner(), Now: moduleClock})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := e.Stop(context.WithoutCancel(t.Context())); err != nil {
			t.Error(err)
		}
	})
	if err := e.LoadUnit(t.Context(), "module-unit", dir, plan); err != nil {
		t.Fatal(err)
	}
	snap, err := e.SnapshotUnit(t.Context(), "module-unit")
	if err != nil {
		t.Fatal(err)
	}
	return snap
}

func testModuleSourceFilesAndSnapshot(t *testing.T) {
	t.Parallel()
	const root = `module "child" {
  source = "./child"
  for_each = { b = "2h", a = "1h" }
  wait = each.value
}
`
	const timeout = `timeout "wait" {
  while = gate.check.ready
  after = %s
}
`
	childKernel := "# Original comment for the source viewer: 雪\n" + moduleSignal + moduleGate +
		"variable \"wait\" {}\n" + fmt.Sprintf(timeout, "var.wait")
	const childReflex = `reflex "github_module_notify" "notify" {
  on = signal.github_module_event.incoming
  subject = "child"
}
`
	dir := t.TempDir()
	moduleFixtureFile(t, dir, "00-root.nerv.hcl", moduleSignal)
	moduleFixtureFile(t, dir, "99-modules.nerv.hcl", root)
	moduleFixtureFile(t, dir, "child/00-kernel.nerv.hcl", childKernel)
	moduleFixtureFile(t, dir, "child/99-reflex.nerv.hcl", childReflex)
	want := []lang.PlanSourceFile{
		{Path: "00-root.nerv.hcl", Content: moduleSignal},
		{Path: "99-modules.nerv.hcl", Content: root},
		{Path: "module/child/00-kernel.nerv.hcl", Content: childKernel},
		{Path: "module/child/99-reflex.nerv.hcl", Content: childReflex},
	}
	for _, f := range want {
		path := strings.TrimPrefix(f.Path, "module/")
		if got := readPlanBytes(t, filepath.Join(dir, filepath.FromSlash(path))); string(got) != f.Content {
			t.Fatalf("fixture %q differs from the original source", path)
		}
	}
	reg := moduleRegistry(t)
	control := t.TempDir()
	controlSource := moduleSignal + moduleGate + fmt.Sprintf(timeout, `"1h"`) + childReflex
	moduleFixtureFile(t, control, "00-root.nerv.hcl", controlSource)
	plain, plainDiags, plainErr := lang.CompileDir(t.Context(), control, reg, lang.ValidateOptions{})
	requireCompiledPlan(t, plain, plainDiags, plainErr)
	if snap := moduleSnapshot(t, control, plain); len(snap.SourceFiles) != 1 || snap.SourceFiles[0].Content != controlSource || len(snap.Nodes) != 4 {
		t.Fatalf("legacy snapshot lost the original disk file or a topology node: %#v", snap)
	}
	plan, diags, err := lang.CompileDir(t.Context(), dir, reg, lang.ValidateOptions{})
	var persisted *lang.CompiledPlan
	var snap engine.UnitSnapshot
	if err == nil && !diags.HasErrors() && plan != nil {
		archive := filepath.Join(t.TempDir(), "sources.nervplan")
		requirePlanWrite(t, archive, plan)
		persisted, err = lang.LoadPlan(archive)
		if err != nil {
			t.Fatal(err)
		}
		// A live filesystem fallback cannot satisfy the expected original snapshot.
		moduleFixtureFile(t, dir, "00-root.nerv.hcl", "# changed after compilation\n")
		snap = moduleSnapshot(t, dir, persisted)
	}
	checkModuleCompileResult(t, plan, diags, err)
	if persisted != nil && snap.UnitID != "module-unit" {
		t.Fatalf("unexpected snapshot unit: %q", snap.UnitID)
	}
	requireCompiledPlan(t, plan, diags, err)
	if !slices.Equal(plan.ExpandedSourceFiles, want) || !slices.Equal(persisted.ExpandedSourceFiles, want) {
		t.Fatalf("source list before/after archive = %#v / %#v; want %#v", plan.ExpandedSourceFiles, persisted.ExpandedSourceFiles, want)
	}
	assertModuleSnapshotJSON(t, snap, persisted, want)
}

func assertModuleSnapshotJSON(t *testing.T, snap engine.UnitSnapshot, plan *lang.CompiledPlan, want []lang.PlanSourceFile) {
	t.Helper()
	raw, err := json.Marshal(snap)
	if err != nil {
		t.Fatal(err)
	}
	var wire struct {
		SourceFiles []engine.SourceFileSnapshot `json:"source_files"`
		Nodes       []struct {
			Address    string `json:"address"`
			ModulePath string `json:"module_path"`
		} `json:"nodes"`
	}
	if err := json.Unmarshal(raw, &wire); err != nil {
		t.Fatal(err)
	}
	if len(wire.SourceFiles) != len(want) {
		t.Fatalf("source_files = %#v, want %d original files", wire.SourceFiles, len(want))
	}
	for i, f := range wire.SourceFiles {
		wantLines := strings.Count(want[i].Content, "\n")
		if want[i].Content != "" && !strings.HasSuffix(want[i].Content, "\n") {
			wantLines++
		}
		if f.Path != want[i].Path || f.Content != want[i].Content || f.Name != filepath.Base(want[i].Path) ||
			f.SizeBytes != int64(len(want[i].Content)) || f.LineCount != wantLines {
			t.Fatalf("source_files[%d] = %#v; contract source = %#v", i, f, want[i])
		}
	}
	paths := map[string]string{}
	for _, node := range wire.Nodes {
		if _, exists := paths[node.Address]; exists {
			t.Fatalf("duplicate topology address %q", node.Address)
		}
		paths[node.Address] = node.ModulePath
	}
	rootPath, rootFound := paths["signal.github_module_event.incoming"]
	if len(plan.Signals) != 3 || len(plan.Reflexes) != 2 || len(plan.Gates) != 2 || len(plan.Timeouts) != 2 ||
		len(paths) != 9 || !rootFound || rootPath != "" {
		t.Fatalf("incorrect topology or root provenance: %v", paths)
	}
	for _, nodes := range [][]lang.PlanExternalNode{plan.Signals, plan.Reflexes} {
		var instancePaths []string
		for _, node := range nodes {
			got, found := paths[node.Address]
			if !found || got != node.ModulePath {
				t.Fatalf("topology node %s path = %q (found %t), expected %q", node.Address, got, found, node.ModulePath)
			}
			if got != "" {
				instancePaths = append(instancePaths, got)
			}
		}
		slices.Sort(instancePaths)
		if !slices.Equal(instancePaths, []string{`module.child["a"]`, `module.child["b"]`}) {
			t.Fatalf("module paths missing or aliased: %v", instancePaths)
		}
	}
	assertModuleSnapshotKernelPaths(t, paths, plan)
}

func assertModuleSnapshotKernelPaths(t *testing.T, paths map[string]string, plan *lang.CompiledPlan) {
	t.Helper()
	// Match each timeout to its fixture key independently of the archived ModulePath.
	for _, instance := range []struct {
		key   string
		after time.Duration
	}{{"a", time.Hour}, {"b", 2 * time.Hour}} {
		want := fmt.Sprintf("module.child[%q]", instance.key)
		timerIndex := slices.IndexFunc(plan.Timeouts, func(node lang.PlanTimeoutNode) bool {
			return node.AfterNS == instance.after.Nanoseconds()
		})
		if timerIndex < 0 {
			t.Fatalf("missing archived timeout for %s with duration %s", want, instance.after)
		}
		timer := plan.Timeouts[timerIndex]
		gateIndex := slices.IndexFunc(plan.Gates, func(node lang.PlanGateNode) bool {
			return strings.TrimSpace(timer.WhileExpr) == node.Address+".ready"
		})
		if gateIndex < 0 {
			t.Fatalf("archived timeout %s does not watch a gate: %q", timer.Address, timer.WhileExpr)
		}
		gate := plan.Gates[gateIndex]
		for _, node := range []struct{ addr, path string }{{gate.Address, gate.ModulePath}, {timer.Address, timer.ModulePath}} {
			got, found := paths[node.addr]
			if !found || got != want || node.path != want {
				t.Fatalf("topology node %s path = %q (found %t), archive path = %q; want %q", node.addr, got, found, node.path, want)
			}
		}
	}
}

func testModuleSnapshotLineCount(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	root := strings.TrimSuffix(moduleSignal, "\n") + "\n" + strings.TrimSuffix(moduleCall("child", "./child"), "\n")
	moduleFixtureFile(t, dir, "root.nerv.hcl", root)
	moduleFixtureFile(t, dir, "child/main.nerv.hcl", strings.TrimSuffix(moduleSignal, "\n"))
	plan, diags, err := lang.CompileDir(t.Context(), dir, moduleRegistry(t), lang.ValidateOptions{})
	checkModuleCompileResult(t, plan, diags, err)
	requireCompiledPlan(t, plan, diags, err)
	snap := moduleSnapshot(t, dir, plan)
	wantLines := map[string]int{"root.nerv.hcl": 2, "module/child/main.nerv.hcl": 1}
	if len(snap.SourceFiles) != len(wantLines) {
		t.Fatalf("snapshot source files = %#v, want %d files", snap.SourceFiles, len(wantLines))
	}
	for _, file := range snap.SourceFiles {
		if file.LineCount != wantLines[file.Path] {
			t.Fatalf("source %q line count = %d, want %d", file.Path, file.LineCount, wantLines[file.Path])
		}
	}
}

// A flat equivalent exercises the same event, edge detector, and payload oracle
// before expansion exists. This distinguishes fixture errors from rewrite errors.
func testModuleFlatReplayControl(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	moduleFixtureFile(t, dir, "main.nerv.hcl", moduleSignal+moduleGate+`reflex "github_module_notify" "dash" {
  on = rising(gate.check.ready)
  when = (2 + 2) * 2 == 8
  subject = "a-b:a-b:org/repo:note"
}
`)
	plan, diags, err := lang.CompileDir(t.Context(), dir, moduleRegistry(t), lang.ValidateOptions{})
	requireCompiledPlan(t, plan, diags, err)
	assertModuleReplay(t, plan, map[string]lang.PlanExternalNode{"a-b": plan.Signals[0]}, []string{"a-b"})
}

func testModuleResolverRetry(t *testing.T) {
	const source = "https://example.invalid/locked"
	dir := t.TempDir()
	moduleFixtureFile(t, dir, "main.nerv.hcl", moduleCall("remote", source))
	resolved, loadDiags, loadErr := lang.LoadSourceBytes(filepath.Join(dir, "cache", "main.nerv.hcl"), []byte(moduleSignal))
	requireLoaded(t, loadDiags, loadErr)
	loaded, diags, err := lang.LoadDirectory(t.Context(), dir)
	requireLoaded(t, diags, err)
	reg := moduleRegistry(t)
	calls := 0
	resolver := moduleResolverFunc(func(ctx context.Context, _, _ string) (lang.ResolvedModule, error) {
		calls++
		if ctx == nil {
			t.Fatal("nil fallback context")
		}
		if calls == 1 {
			return lang.ResolvedModule{}, fmt.Errorf("offline cache: %w", lang.ErrModuleNotInstalled)
		}
		return lang.ResolvedModule{CanonicalKey: "locked", DisplayRoot: "module/remote", BaseDir: resolved.BaseDir, Files: resolved.Files}, nil
	})
	opts := lang.ValidateOptions{ModuleResolver: resolver}
	first, firstDiags, firstErr := lang.CompileModule(loaded, reg, opts)
	second, secondDiags, secondErr := lang.CompileModule(loaded, reg, opts)
	checkModuleCompileResult(t, first, firstDiags, firstErr)
	checkModuleCompileResult(t, second, secondDiags, secondErr)
	assertModuleRejected(t, first, firstDiags, firstErr, fmt.Sprintf("module source %q is not installed; run 'nerv init'", source))
	requireCompiledPlan(t, second, secondDiags, secondErr)
	if calls != 2 || len(second.Signals) != 1 || second.Signals[0].ModulePath != "module.remote" {
		t.Fatalf("retry calls=%d nodes=%#v", calls, second.Signals)
	}
}

func testModuleSourceLimits(t *testing.T) {
	const maxFile = 256 << 10
	const maxTotal = 1 << 20
	for _, row := range []struct {
		name        string
		files, size int
		valid       bool
	}{
		{"file_at_limit", 2, maxFile, true}, {"oversized_file", 2, maxFile + 1, false},
		{"total_at_limit", 5, maxTotal, true}, {"total_over_limit", 5, maxTotal + 1, false},
		{"file_count_at_limit", 64, 4096, true}, {"too_many_files", 65, 4096, false},
	} {
		t.Run(row.name, func(t *testing.T) {
			dir := t.TempDir()
			root := moduleCall("child", "./child")
			moduleFixtureFile(t, dir, "main.nerv.hcl", root)
			remaining := row.size - len(root)
			if row.files == 2 {
				remaining = row.size
			}
			for i := 1; i < row.files; i++ {
				body := "#"
				if i == 1 {
					body = moduleSignal + body
				}
				size := remaining / (row.files - i)
				remaining -= size
				moduleFixtureFile(t, dir, fmt.Sprintf("child/%02d.nerv.hcl", i), body+strings.Repeat("x", size-len(body)))
			}
			plan, diags, err := lang.CompileDir(t.Context(), dir, moduleRegistry(t), lang.ValidateOptions{})
			checkModuleCompileResult(t, plan, diags, err)
			if !row.valid {
				assertModuleRejected(t, plan, diags, err, "source|file", "limit|exceed|too many|too large|maximum")
				return
			}
			requireCompiledPlan(t, plan, diags, err)
			if len(plan.ExpandedSourceFiles) != row.files {
				t.Fatalf("got %d files at the allowed boundary, want %d", len(plan.ExpandedSourceFiles), row.files)
			}
		})
	}
}

func testModuleCanonicalAliases(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	root := moduleCall("first", "./shared") + moduleCall("second", "./shared/../shared")
	moduleFixtureFile(t, dir, "root.nerv.hcl", root)
	moduleFixtureFile(t, dir, "shared/main.nerv.hcl", moduleSignal)
	resolver := lang.LocalModuleResolver{AllowedRoot: dir}
	first, firstErr := resolver.Resolve(t.Context(), dir, "./shared")
	second, secondErr := resolver.Resolve(t.Context(), dir, "./shared/../shared")
	plan, diags, err := lang.CompileDir(t.Context(), dir, moduleRegistry(t), lang.ValidateOptions{})
	checkModuleCompileResult(t, plan, diags, err)
	if (firstErr == nil) != (secondErr == nil) || first.CanonicalKey != second.CanonicalKey {
		t.Fatalf("equivalent source paths disagree: %v (%v) and %v (%v)", first, firstErr, second, secondErr)
	}
	requireCompiledPlan(t, plan, diags, err)
	canonical, err := filepath.EvalSymlinks(filepath.Join(dir, "shared"))
	if err != nil || firstErr != nil || secondErr != nil || first.CanonicalKey != canonical || second.CanonicalKey != canonical {
		t.Fatalf("canonical keys %q and %q, want %q; errors %v, %v, %v", first.CanonicalKey, second.CanonicalKey, canonical, firstErr, secondErr, err)
	}
	if len(plan.Signals) != 2 || plan.Signals[0].Address == plan.Signals[1].Address || plan.Signals[0].ModulePath == plan.Signals[1].ModulePath {
		t.Fatalf("call sites not isolated: %#v", plan.Signals)
	}
	want := []lang.PlanSourceFile{{Path: "root.nerv.hcl", Content: root}, {Path: "module/first/main.nerv.hcl", Content: moduleSignal}}
	if !slices.Equal(plan.ExpandedSourceFiles, want) {
		t.Fatalf("canonical directory source list = %#v, want %#v", plan.ExpandedSourceFiles, want)
	}
}

func testModuleOtherPrimitives(t *testing.T) {
	t.Parallel()
	child := diagnosticsEvent + diagnosticsReadTask + diagnosticsNeuron + `judge "fixture_module_judge" "classify" {
  on = signal.fixture_event.incoming
  model = "model-2026-12-01"
}
`
	dir := t.TempDir()
	moduleFixtureFile(t, dir, "root.nerv.hcl", moduleCall("child", "./child"))
	moduleFixtureFile(t, dir, "child/main.nerv.hcl", child)
	reg := moduleRegistry(t)
	registerExternalSchema(t, reg, externalSchema(lang.KindJudge, "fixture", "fixture_module_judge"))
	opts := lang.ValidateOptions{NibEnabled: true}
	flat, flatDiags, flatErr := lang.CompileDir(t.Context(), filepath.Join(dir, "child"), reg, opts)
	requireCompiledPlan(t, flat, flatDiags, flatErr)
	plan, diags, err := lang.CompileDir(t.Context(), dir, reg, opts)
	checkModuleCompileResult(t, plan, diags, err)
	requireCompiledPlan(t, plan, diags, err)
	if len(plan.Signals) != 1 || len(plan.Tasks) != 1 || len(plan.Judges) != 1 || len(plan.Neurons) != 1 || !plan.NibRequired {
		t.Fatalf("incorrect nodes or execution metadata: %#v", plan)
	}
	judge, task, neuron := plan.Judges[0], plan.Tasks[0], plan.Neurons[0]
	for _, n := range []struct{ addr, prefix, path string }{
		{judge.Address, "judge.fixture_module_judge.", judge.ModulePath},
		{task.Address, "task.fixture_read.", task.ModulePath},
		{neuron.Address, "neuron.", neuron.ModulePath},
	} {
		label, ok := strings.CutPrefix(n.addr, n.prefix)
		if !ok || !hclsyntax.ValidIdentifier(label) || n.path != "module.child" {
			t.Fatalf("incorrect child address or provenance: %#v", n)
		}
		requirePlanEdge(t, plan, lang.PlanEdge{From: plan.Signals[0].Address, To: n.addr, Kind: "event"})
	}
}
