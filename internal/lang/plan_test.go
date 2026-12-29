package lang_test

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"slices"
	"strings"
	"testing"

	"github.com/hashicorp/hcl/v2"
	"github.com/hashicorp/hcl/v2/hclsyntax"
	"github.com/lonegunmanb/nerv/internal/lang"
	"github.com/lonegunmanb/nerv/internal/spi"
	"github.com/zclconf/go-cty/cty"
)

func TestPlan_Adversarial(t *testing.T) {
	// Probe 1: receipt feedback and synchronous cycles test graph traversal across edge kinds.
	// Probe 2: address collision reuses one name across kinds; there is no quota or shared runtime storage.
	// Probe 3: deterministic directories and round trip compare archive bytes and full decoded records.
	// Probe 4: failed writes check directory and destination state after validation and rename failures.
	// Probe 5: invalid archives cross the disk decoder with omitted, null, unknown and trailing data.
	t.Parallel()
	t.Run("receipt feedback", testPlanReceiptFeedback)
	t.Run("synchronous cycles", testPlanCycles)
	t.Run("cycle after validation", testPlanCycleAfterValidation)
	t.Run("address collision", testPlanAddressCollision)
	t.Run("deterministic directories", testPlanDeterminism)
	t.Run("round trip", testPlanRoundTrip)
	t.Run("failed writes", testPlanWriteFailures)
	t.Run("invalid archives", testPlanInvalidArchives)
}

func requireCompiledPlan(t *testing.T, plan *lang.CompiledPlan, diags hcl.Diagnostics, err error) {
	t.Helper()
	requireLoaded(t, diags, err)
	if plan == nil || plan.FormatVersion != lang.PlanFormatVersion || plan.PlanRevision == "" {
		t.Fatalf("expected a versioned, revisioned plan, got %#v", plan)
	}
}

func testPlanDeterminism(t *testing.T) {
	t.Parallel()
	reg := diagnosticsRegistry(t)
	var dirs [2]string
	var plans [2]*lang.CompiledPlan
	var diagnostics [2]hcl.Diagnostics
	var compileErrors [2]error
	for i, name := range []string{"lf source", "crlf source"} {
		dir := filepath.Join(t.TempDir(), name)
		if err := os.Mkdir(dir, 0o700); err != nil {
			t.Fatal(err)
		}
		source := diagnosticsPR
		if i == 1 {
			source = strings.ReplaceAll(source, "\n", "\r\n")
		}
		writeSource(t, dir, "pr.nerv.hcl", source)
		loaded, diags, err := lang.LoadDirectory(t.Context(), dir)
		requireLoaded(t, diags, err)
		_, diags = lang.ValidateModule(loaded, reg, lang.ValidateOptions{})
		requireKernelClean(t, diags)
		dirs[i] = dir
		plans[i], diagnostics[i], compileErrors[i] = lang.CompileDir(t.Context(), dir, reg, lang.ValidateOptions{})
	}
	for i := range plans {
		requireCompiledPlan(t, plans[i], diagnostics[i], compileErrors[i])
	}
	if plans[0].PlanRevision != plans[1].PlanRevision {
		t.Fatalf("LF revision = %q, CRLF revision = %q", plans[0].PlanRevision, plans[1].PlanRevision)
	}
	checkPlanPR(t, plans[0])
	var archives [2][]byte
	for i, dir := range dirs {
		path := filepath.Join(dir, "pr.nervplan")
		requirePlanWrite(t, path, plans[i])
		archives[i] = readPlanBytes(t, path)
	}
	if !bytes.Equal(archives[0], archives[1]) {
		t.Fatalf("archives differ:\nLF: %s\nCRLF: %s", archives[0], archives[1])
	}
	for _, dir := range dirs {
		if bytes.Contains(archives[0], []byte(filepath.Base(dir))) {
			t.Fatalf("archive contains host directory %q", dir)
		}
	}
}

func checkPlanPR(t *testing.T, plan *lang.CompiledPlan) {
	t.Helper()
	var signalAddresses []string
	for _, signal := range plan.Signals {
		signalAddresses = append(signalAddresses, signal.Address)
	}
	if want := []string{"signal.github_checks_rollup.ci", "signal.github_pr_review.agent_rev", "signal.github_pr_state.pr"}; !slices.Equal(signalAddresses, want) {
		t.Fatalf("signal addresses = %v, want %v", signalAddresses, want)
	}
	if len(plan.Gates) != 1 || len(plan.Reflexes) != 1 || plan.Tasks == nil || len(plan.Tasks) != 0 {
		t.Fatalf("PR plan lost its gate, reflex, or empty task slice: %#v", plan)
	}
	expr := plan.Gates[0].Derived["ready"]
	if !strings.Contains(expr, "\n") || !strings.Contains(expr, `contains(labels, "非关键路径")`) || strings.ContainsRune(expr, '\r') || strings.TrimSpace(expr) != expr {
		t.Fatalf("unexpected normalized ready expression: %q", expr)
	}
	gate, reflex := "gate.pr_auto_merge", "reflex.github_merge_pr.merge_non_critical"
	for _, address := range signalAddresses {
		requirePlanEdge(t, plan, lang.PlanEdge{From: address, To: gate, Kind: "event"})
	}
	requirePlanEdge(t, plan, lang.PlanEdge{From: gate, To: reflex, Kind: "event"})
	requirePlanEdge(t, plan, lang.PlanEdge{From: gate, To: reflex, Kind: "state"})
}

func requirePlanEdge(t *testing.T, plan *lang.CompiledPlan, edge lang.PlanEdge) {
	t.Helper()
	count := 0
	for _, candidate := range plan.Edges {
		if candidate == edge {
			count++
		}
	}
	if count != 1 {
		t.Errorf("edge %+v occurs %d times in %+v; want once", edge, count, plan.Edges)
	}
}

func testPlanReceiptFeedback(t *testing.T) {
	t.Parallel()
	reg := lang.NewSchemaRegistry()
	registerDiagnosticsGateSchemas(t, reg)
	run := diagnosticsSchema(lang.KindReflex, "sofa", "sofa_new_run", map[string]cty.Type{"run_id": cty.String, "started": cty.Number})
	run.Idempotency = spi.IdempotencyIdempotent
	registerExternalSchema(t, reg, run)
	loaded := loadDiagnosticsHCL(t, diagnosticsEvent+`
reflex "sofa_new_run" "dispatch_to_sofa" {
  on = signal.fixture_event.incoming
  require { condition = gate.sofa_run_sla["fixture"].in_progress }
}
gate "sofa_run_sla" {
  key_by = string
  on "started" {
    from = reflex.sofa_new_run.dispatch_to_sofa.succeeded
    key = self.event.run_id
  }
  merge { started = max(on.started.started) }
  derived { in_progress = started > 0 }
}
`)
	_, diags := lang.ValidateModule(loaded, reg, lang.ValidateOptions{})
	requireKernelClean(t, diags)
	plan, diags, err := lang.CompileModule(loaded, reg, lang.ValidateOptions{})
	requireCompiledPlan(t, plan, diags, err)
	reflex, gate := "reflex.sofa_new_run.dispatch_to_sofa", "gate.sofa_run_sla"
	requirePlanEdge(t, plan, lang.PlanEdge{From: reflex, To: gate, Kind: "event"})
	requirePlanEdge(t, plan, lang.PlanEdge{From: gate, To: reflex, Kind: "state"})
}

func testPlanCycles(t *testing.T) {
	t.Parallel()
	direct := diagnosticsEvent + fmt.Sprintf(planCycleGate, "a", "y", `derived { ready = gate.b[self.key].x }`) +
		fmt.Sprintf(planCycleGate, "b", "x", `derived { ready = gate.a[self.key].y }`)
	indirect := diagnosticsEvent + `
locals {
  from_a = local.a_state
  from_b = local.b_state
  a_state = gate.a["fixture"].stable
  b_state = gate.b["fixture"].stable
}
` + fmt.Sprintf(planCycleGate, "a", "y", planGC(`local.from_b`)) + fmt.Sprintf(planCycleGate, "b", "x", planGC(`local.from_a`))
	for _, tc := range []struct{ name, source, returnRef string }{
		{"indexed derived pins", direct, "gate.a[self.key].y"},
		{"transitive locals in GC", indirect, "local.from_a"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			reg := diagnosticsRegistry(t)
			control := strings.Replace(tc.source, tc.returnRef, "true", 1)
			if control == tc.source {
				t.Fatal("cycle control did not remove its return edge")
			}
			control = strings.ReplaceAll(control, "self.key", `"fixture"`)
			_, diags := lang.ValidateModule(loadDiagnosticsHCL(t, control), reg, lang.ValidateOptions{})
			requireKernelClean(t, diags)
			loaded := loadDiagnosticsHCL(t, tc.source)
			decodeDiagnosticsFixture(t, loaded, reg)
			_, baseline := lang.ValidateModule(loaded, reg, lang.ValidateOptions{})
			if !baseline.HasErrors() || !strings.Contains(strings.ToLower(lang.FormatDiagnostics(baseline)), "cycl") {
				t.Fatalf("expected the existing symbol resolver to detect the cycle, got %v", baseline)
			}
			plan, diags, err := lang.CompileModule(loaded, reg, lang.ValidateOptions{})
			if err != nil || plan != nil || !diags.HasErrors() || !strings.Contains(strings.ToLower(lang.FormatDiagnostics(diags)), "cycl") {
				t.Fatalf("expected cycle diagnostics and no plan, got plan=%v, diagnostics=%v, err=%v", plan, diags, err)
			}
		})
	}
	t.Run("static gate rejects plaintext", func(t *testing.T) {
		t.Parallel()
		reg := diagnosticsRegistry(t)
		loaded := loadDiagnosticsHCL(t, `provider "github" { token_ref = "unit-test-placeholder" }`)
		_, diags := lang.ValidateModule(loaded, reg, lang.ValidateOptions{})
		requireDiagnosticsGate(t, diags, "[NERV006]", false)
		plan, diags, err := lang.CompileModule(loaded, reg, lang.ValidateOptions{})
		if plan != nil || err != nil {
			t.Fatalf("compile must report the static gate with no plan or Go error, got plan=%v, err=%v", plan, err)
		}
		requireDiagnosticsGate(t, diags, "[NERV006]", false)
	})
}

const planCycleGate = `
gate %q {
  key_by = string
  on "sync" {
    from = signal.fixture_event.incoming
    key = self.event.id
  }
  merge { %s = latest_by_revision(on.sync.seq, on.sync.ready) }
  %s
}
`

func planGC(expr string) string {
	return fmt.Sprintf(`derived { stable = true }
    gc {
      when = %s
      idle_for = "7d"
    }`, expr)
}

func testPlanAddressCollision(t *testing.T) {
	t.Parallel()
	reg := diagnosticsRegistry(t)
	loaded := loadDiagnosticsHCL(t, diagnosticsEvent+fmt.Sprintf(planCycleGate, "incoming", "is_ready", `derived { ready = is_ready }`))
	_, diags := lang.ValidateModule(loaded, reg, lang.ValidateOptions{})
	requireKernelClean(t, diags)
	plan, diags, err := lang.CompileModule(loaded, reg, lang.ValidateOptions{})
	requireCompiledPlan(t, plan, diags, err)
	if len(plan.Signals) != 1 || plan.Signals[0].Address != "signal.fixture_event.incoming" ||
		len(plan.Gates) != 1 || plan.Gates[0].Address != "gate.incoming" {
		t.Fatalf("shared name did not retain both block addresses: signals=%+v, gates=%+v", plan.Signals, plan.Gates)
	}
	requirePlanEdge(t, plan, lang.PlanEdge{From: "signal.fixture_event.incoming", To: "gate.incoming", Kind: "event"})
}

// This fixed wire fixture is independent of the production JSON encoder.
const planCanonicalFixture = `{"format_version":1,"plan_revision":"","nib_required":false,"required_providers":[],"providers":[{"address":"github","name":"github","attributes":{}}],"retire_rules":[],"signals":[],"judges":[],"tasks":[],"reflexes":[],"gates":[],"timeouts":[],"neurons":[],"locals":{"étiquette":"<雪>&"},"edges":[]}` + "\n"

func planArchiveFixture(t *testing.T, canonical string) (lang.CompiledPlan, string) {
	t.Helper()
	revision := fmt.Sprintf("sha256:%x", sha256.Sum256([]byte(canonical)))
	serialized := strings.Replace(canonical, `"plan_revision":""`, `"plan_revision":"`+revision+`"`, 1)
	var plan lang.CompiledPlan
	if err := json.Unmarshal([]byte(serialized), &plan); err != nil {
		t.Fatal(err)
	}
	return plan, serialized
}

func TestPlan_Revision(t *testing.T) {
	t.Parallel()
	t.Run("nil plan", func(t *testing.T) {
		t.Parallel()
		revision, err := lang.ComputePlanRevision(nil)
		if err == nil || revision != "" {
			t.Fatalf("nil plan: revision=%q, err=%v", revision, err)
		}
	})
	t.Run("canonical input is preserved", func(t *testing.T) {
		t.Parallel()
		plan, _ := planArchiveFixture(t, planCanonicalFixture)
		nilTasks, _ := planArchiveFixture(t, strings.Replace(planCanonicalFixture, `"tasks":[]`, `"tasks":null`, 1))
		want, wantNil := plan.PlanRevision, nilTasks.PlanRevision
		plan.PlanRevision = "ignored by revision calculation"
		before := planJSON(t, &plan)
		got, err := lang.ComputePlanRevision(&plan)
		gotNil, nilErr := lang.ComputePlanRevision(&nilTasks)
		if err != nil || got != want || nilErr != nil || gotNil != wantNil || gotNil == got {
			t.Fatalf("empty tasks: (%q, %v), want %q; nil tasks: (%q, %v), want %q", got, err, want, gotNil, nilErr, wantNil)
		}
		if !bytes.Equal(before, planJSON(t, &plan)) || nilTasks.Tasks != nil || nilTasks.PlanRevision != wantNil {
			t.Fatal("revision calculation changed its input")
		}
	})
}

func planJSON(t *testing.T, plan *lang.CompiledPlan) []byte {
	t.Helper()
	raw, err := json.Marshal(plan)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

func testPlanRoundTrip(t *testing.T) {
	t.Parallel()
	plan, _ := planArchiveFixture(t, planCanonicalFixture)
	path := filepath.Join(t.TempDir(), "plans with spaces", "fixture.nervplan")
	requirePlanAbsent(t, filepath.Dir(path))
	requirePlanWrite(t, path, &plan)
	raw := readPlanBytes(t, path)
	if !bytes.HasSuffix(raw, []byte("\n")) || !bytes.Contains(raw, []byte("<雪>&")) {
		t.Fatalf("archive is missing canonical wire text: %s", raw)
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(raw, &fields); err != nil {
		t.Fatal(err)
	}
	if string(fields["tasks"]) != "[]" {
		t.Fatalf("empty tasks encoded as %q, want []", fields["tasks"])
	}
	loaded, err := lang.LoadPlan(path)
	if err != nil || !reflect.DeepEqual(loaded, &plan) {
		t.Fatalf("round trip got %+v, err=%v; want %+v", loaded, err, &plan)
	}
	requireNoPlanTemps(t, filepath.Dir(path))
}

func testPlanInvalidArchives(t *testing.T) {
	t.Parallel()
	fixture, valid := planArchiveFixture(t, planCanonicalFixture)
	t.Run("valid compact archive", func(t *testing.T) {
		t.Parallel()
		file := writeSource(t, t.TempDir(), "valid.nervplan", valid)
		got, err := lang.LoadPlan(file.Path)
		if err != nil || !reflect.DeepEqual(got, &fixture) {
			t.Fatalf("valid compact archive: plan=%+v, err=%v; want %+v", got, err, &fixture)
		}
	})
	_, wrongVersion := planArchiveFixture(t, strings.Replace(planCanonicalFixture, `"format_version":1`, `"format_version":2`, 1))
	for _, tc := range []struct {
		name, raw string
		corrupted bool
	}{
		{"one valid JSON byte changed", strings.Replace(valid, `"name":"github"`, `"name":"githuc"`, 1), true},
		{"empty tasks omitted", strings.Replace(valid, `"tasks":[],`, "", 1), true},
		{"empty tasks changed to null", strings.Replace(valid, `"tasks":[]`, `"tasks":null`, 1), true},
		{"unsupported version with valid revision", wrongVersion, true},
		{"unknown field", strings.Replace(valid, `"tasks":[]`, `"unexpected":true,"tasks":[]`, 1), false},
		{"trailing object", valid + `{}`, false},
		{"trailing garbage", valid + `!`, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			if tc.raw == valid {
				t.Fatal("invalid archive fixture did not change the valid bytes")
			}
			file := writeSource(t, t.TempDir(), "invalid.nervplan", tc.raw)
			got, err := lang.LoadPlan(file.Path)
			if got != nil || err == nil || (tc.corrupted && !errors.Is(err, lang.ErrPlanCorrupted)) {
				t.Fatalf("invalid archive accepted or misclassified: plan=%+v, err=%v", got, err)
			}
		})
	}
}

func testPlanWriteFailures(t *testing.T) {
	t.Parallel()
	t.Run("invalid input before mkdir", func(t *testing.T) {
		t.Parallel()
		dirty, _ := planArchiveFixture(t, planCanonicalFixture)
		dirty.PlanRevision = "stale-revision"
		wrongVersion, _ := planArchiveFixture(t, strings.Replace(planCanonicalFixture, `"format_version":1`, `"format_version":2`, 1))
		for _, tc := range []struct {
			name string
			plan *lang.CompiledPlan
		}{{"dirty revision", &dirty}, {"unsupported format", &wrongVersion}, {"nil plan", nil}} {
			t.Run(tc.name, func(t *testing.T) {
				root := t.TempDir()
				dir := filepath.Join(root, "must stay absent")
				requirePlanAbsent(t, dir)
				err := lang.WritePlan(filepath.Join(dir, "fixture.nervplan"), tc.plan)
				if err == nil || (tc.plan == &dirty && !errors.Is(err, lang.ErrPlanCorrupted)) {
					t.Fatalf("expected input rejection, got %v", err)
				}
				requirePlanAbsent(t, dir)
				requireNoPlanTemps(t, root)
			})
		}
	})
	t.Run("parent path is a file", func(t *testing.T) {
		t.Parallel()
		root := t.TempDir()
		parent := writeSource(t, root, "blocked", "existing contents")
		plan, _ := planArchiveFixture(t, planCanonicalFixture)
		err := lang.WritePlan(filepath.Join(parent.Path, "fixture.nervplan"), &plan)
		if err == nil || errors.Is(err, lang.ErrPlanCorrupted) {
			t.Fatalf("expected filesystem error, got %v", err)
		}
		if !bytes.Equal(readPlanBytes(t, parent.Path), parent.Source) {
			t.Fatal("write changed the existing parent file")
		}
		requireNoPlanTemps(t, root)
	})
	t.Run("rename over nonempty directory", func(t *testing.T) {
		t.Parallel()
		root := t.TempDir()
		path := filepath.Join(root, "occupied.nervplan")
		if err := os.Mkdir(path, 0o700); err != nil {
			t.Fatal(err)
		}
		marker := writeSource(t, path, "keep", "existing destination")
		plan, _ := planArchiveFixture(t, planCanonicalFixture)
		err := lang.WritePlan(path, &plan)
		if err == nil || errors.Is(err, lang.ErrPlanCorrupted) {
			t.Fatalf("expected destination error, got %v", err)
		}
		if !bytes.Equal(readPlanBytes(t, marker.Path), marker.Source) {
			t.Fatal("failed write changed the destination contents")
		}
		requireNoPlanTemps(t, root)
		requireNoPlanTemps(t, path)
	})
}

func requirePlanWrite(t *testing.T, path string, plan *lang.CompiledPlan) {
	t.Helper()
	err := lang.WritePlan(path, plan)
	if err != nil {
		t.Fatal(err)
	}
}

func readPlanBytes(t *testing.T, path string) []byte {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

func requirePlanAbsent(t *testing.T, path string) {
	t.Helper()
	if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected %q to be absent, stat error = %v", path, err)
	}
}

func requireNoPlanTemps(t *testing.T, dir string) {
	t.Helper()
	tmp, err := filepath.Glob(filepath.Join(dir, ".nervplan-*.tmp"))
	if err != nil || len(tmp) != 0 {
		t.Fatalf("temporary archives in %q: %v, err=%v", dir, tmp, err)
	}
}

func testPlanCycleAfterValidation(t *testing.T) {
	t.Parallel()
	reg := lang.NewSchemaRegistry()
	registerDiagnosticsGateSchemas(t, reg)
	reflex := diagnosticsSchema(lang.KindReflex, "fixture", "fixture_act", map[string]cty.Type{"ready": cty.Bool})
	reflex.Idempotency = spi.IdempotencyIdempotent
	registerExternalSchema(t, reg, reflex)
	loaded := loadDiagnosticsHCL(t, diagnosticsEvent+`
reflex "fixture_act" "a" {
  on   = signal.fixture_event.incoming
  when = reflex.fixture_act.b.ready
}
reflex "fixture_act" "b" {
  on   = signal.fixture_event.incoming
  when = reflex.fixture_act.a.ready
}
`)
	_, diags := lang.ValidateModule(loaded, reg, lang.ValidateOptions{})
	requireKernelClean(t, diags)
	plan, diags, err := lang.CompileModule(loaded, reg, lang.ValidateOptions{})
	text := strings.ToLower(lang.FormatDiagnostics(diags))
	if err != nil || plan != nil || !diags.HasErrors() || !strings.Contains(text, "cycl") ||
		!strings.Contains(text, "reflex.fixture_act.a") || !strings.Contains(text, "reflex.fixture_act.b") {
		t.Fatalf("expected plan cycle with both reflex addresses, got plan=%v, diagnostics=%s, err=%v", plan, text, err)
	}
}

func TestPlan_CollectionFieldsAreNotOmitted(t *testing.T) {
	t.Parallel()
	for _, dto := range []any{
		lang.CompiledPlan{}, lang.PlanExternalNode{}, lang.PlanProvider{}, lang.PlanRequireSpec{},
		lang.PlanGateNode{}, lang.PlanNeuronNode{}, lang.PlanNeuronEmit{},
	} {
		raw, err := json.Marshal(dto)
		if err != nil {
			t.Fatal(err)
		}
		var fields map[string]json.RawMessage
		if err := json.Unmarshal(raw, &fields); err != nil {
			t.Fatal(err)
		}
		typ := reflect.TypeOf(dto)
		for i := range typ.NumField() {
			field := typ.Field(i)
			if k := field.Type.Kind(); k != reflect.Slice && k != reflect.Map {
				continue
			}
			name, _, _ := strings.Cut(field.Tag.Get("json"), ",")
			if string(fields[name]) != "null" {
				t.Errorf("%s.%s must serialize its nil collection as null: %s", typ.Name(), field.Name, raw)
			}
		}
	}
}

func TestPlan_GoldenMetadata(t *testing.T) {
	t.Parallel()
	reg := diagnosticsRegistry(t)
	t.Run("explicit dependency", func(t *testing.T) {
		t.Parallel()
		loaded := loadDiagnosticsHCL(t, diagnosticsEvent+`
signal "fixture_event" "downstream" {
  label = "child"
  depends_on = [signal.fixture_event.incoming]
}
`)
		_, diags := lang.ValidateModule(loaded, reg, lang.ValidateOptions{})
		requireKernelClean(t, diags)
		plan, diags, err := lang.CompileModule(loaded, reg, lang.ValidateOptions{})
		requireCompiledPlan(t, plan, diags, err)
		requirePlanEdge(t, plan, lang.PlanEdge{From: "signal.fixture_event.incoming", To: "signal.fixture_event.downstream", Kind: "state"})
	})
	t.Run("failed precondition", func(t *testing.T) {
		t.Parallel()
		src := strings.Replace(diagnosticsChain, `reflex "sofa_new_run" "start_slice_208" {`, `reflex "sofa_new_run" "start_slice_208" {
  precondition {
    condition = false
    error_message = "deployment has not been approved"
  }`, 1)
		loaded := loadDiagnosticsHCL(t, src)
		_, baseline := lang.ValidateModule(loaded, reg, lang.ValidateOptions{})
		requireKernelClean(t, baseline)
		plan, diags, err := lang.CompileModule(loaded, reg, lang.ValidateOptions{})
		if plan != nil && len(plan.Reflexes) != 0 {
			t.Fatalf("disabled reflex present in executable plan: %+v", plan.Reflexes[0])
		}
		if plan == nil && !diags.HasErrors() && err == nil {
			t.Fatal("missing diagnostic for rejected compilation")
		}
	})
	t.Run("satisfied precondition", func(t *testing.T) {
		t.Parallel()
		src := strings.Replace(diagnosticsChain, `reflex "sofa_new_run" "start_slice_208" {`, `reflex "sofa_new_run" "start_slice_208" {
  precondition {
    condition = true
    error_message = "must be ready"
  }`, 1)
		loaded := loadDiagnosticsHCL(t, src)
		plan, diags, err := lang.CompileModule(loaded, reg, lang.ValidateOptions{})
		requireCompiledPlan(t, plan, diags, err)
		if len(plan.Reflexes) != 1 {
			t.Fatalf("satisfied precondition dropped reflex: %+v", plan.Reflexes)
		}
	})
	t.Run("dynamic precondition is rejected", func(t *testing.T) {
		t.Parallel()
		src := strings.Replace(diagnosticsChain, `reflex "sofa_new_run" "start_slice_208" {`, `reflex "sofa_new_run" "start_slice_208" {
  precondition {
    condition = self.event.status == "SUCCEEDED"
    error_message = "must be ready"
  }`, 1)
		loaded := loadDiagnosticsHCL(t, src)
		plan, diags, err := lang.CompileModule(loaded, reg, lang.ValidateOptions{})
		if plan != nil || !diags.HasErrors() || err != nil {
			t.Fatalf("unrepresentable precondition must be rejected, got plan=%v, diags=%v, err=%v", plan, diags, err)
		}
	})
}

func TestPlan_AbsoluteCriteriaPath(t *testing.T) {
	t.Parallel()
	reg := diagnosticsRegistry(t)
	opts := lang.ValidateOptions{NibEnabled: true}
	t.Run("absolute path rejected", func(t *testing.T) {
		t.Parallel()
		src := diagnosticsEvent + diagnosticsLockedProvider + strings.Replace(diagnosticsJudge, "./skills/criteria/SKILL.md", "/opt/nerv/skills/criteria/SKILL.md", 1)
		loaded := loadDiagnosticsHCL(t, src)
		_, diags := lang.ValidateModule(loaded, reg, opts)
		requireKernelClean(t, diags)
		plan, diags, err := lang.CompileModule(loaded, reg, opts)
		if plan != nil {
			path := filepath.Join(t.TempDir(), "absolute.nervplan")
			requirePlanWrite(t, path, plan)
			if bytes.Contains(readPlanBytes(t, path), []byte("/opt/nerv/skills/criteria/SKILL.md")) {
				t.Fatal("serialized host absolute path in judge criteria")
			}
		}
		if plan == nil && !diags.HasErrors() && err == nil {
			t.Fatal("absolute criteria path must produce a compile diagnostic")
		}
	})
	t.Run("relative path survives round trip", func(t *testing.T) {
		t.Parallel()
		src := diagnosticsEvent + diagnosticsLockedProvider + diagnosticsJudge
		loaded := loadDiagnosticsHCL(t, src)
		plan, diags, err := lang.CompileModule(loaded, reg, opts)
		requireCompiledPlan(t, plan, diags, err)
		path := filepath.Join(t.TempDir(), "relative.nervplan")
		requirePlanWrite(t, path, plan)
		loadedPlan, err := lang.LoadPlan(path)
		if err != nil {
			t.Fatal(err)
		}
		if len(loadedPlan.Judges) != 1 || !strings.Contains(loadedPlan.Judges[0].Attrs["criteria"], "./skills/criteria/SKILL.md") {
			t.Fatalf("relative criteria reference lost: %+v", loadedPlan.Judges)
		}
	})
}

func TestPlan_HeredocNormalization(t *testing.T) {
	t.Parallel()
	reg := diagnosticsRegistry(t)
	var archives [2][]byte
	for i, name := range []string{"lf", "crlf"} {
		dir := filepath.Join(t.TempDir(), name)
		if err := os.Mkdir(dir, 0o700); err != nil {
			t.Fatal(err)
		}
		src := `signal "fixture_event" "incoming" {
  label = <<-EOT
    line 1
    line 2
  EOT
}
`
		if i == 1 {
			src = strings.ReplaceAll(src, "\n", "\r\n")
		}
		writeSource(t, dir, "heredoc.nerv.hcl", src)
		loaded, diags, err := lang.LoadDirectory(t.Context(), dir)
		requireLoaded(t, diags, err)
		plan, diags, err := lang.CompileModule(loaded, reg, lang.ValidateOptions{})
		requireCompiledPlan(t, plan, diags, err)
		path := filepath.Join(dir, "heredoc.nervplan")
		requirePlanWrite(t, path, plan)
		archives[i] = readPlanBytes(t, path)
		archived, err := lang.LoadPlan(path)
		if err != nil {
			t.Fatal(err)
		}
		text := archived.Signals[0].Attrs["label"]
		expr, parseDiags := hclsyntax.ParseExpression([]byte(text), "archived.hcl", hcl.InitialPos)
		if parseDiags.HasErrors() {
			t.Fatalf("archived expression %q cannot be parsed: %v", text, parseDiags)
		}
		value, evalDiags := expr.Value(nil)
		if evalDiags.HasErrors() || value.AsString() != "line 1\nline 2\n" {
			t.Fatalf("archived expression %q changed value: %v, %v", text, value, evalDiags)
		}
	}
	if !bytes.Equal(archives[0], archives[1]) {
		t.Fatalf("LF and CRLF archives differ:\nLF: %s\nCRLF: %s", archives[0], archives[1])
	}
}

func TestPlan_ArchiveDestinationSymlink(t *testing.T) {
	t.Parallel()
	if runtime.GOOS == "windows" {
		t.Skip("symlink traversal semantics differ on Windows")
	}
	root := t.TempDir()
	data := filepath.Join(root, "data")
	if err := os.MkdirAll(filepath.Join(data, "current"), 0o700); err != nil {
		t.Fatal(err)
	}
	alias := filepath.Join(root, "alias")
	if err := os.Symlink(filepath.Join(data, "current"), alias); err != nil {
		t.Fatal(err)
	}
	wanted := filepath.Join(data, "output", "build.nervplan")
	given := alias + "/../output/build.nervplan"
	plan, _ := planArchiveFixture(t, planCanonicalFixture)
	if err := lang.WritePlan(given, &plan); err != nil {
		t.Fatalf("cannot write archive at caller's resolved destination: %v", err)
	}
	if _, err := lang.LoadPlan(wanted); err != nil {
		t.Fatalf("resolved archive missing: %v", err)
	}
	requirePlanAbsent(t, filepath.Join(root, "output"))
}

func TestPlan_WindowsReplacementPreservesArchive(t *testing.T) {
	t.Parallel()
	if runtime.GOOS != "windows" {
		t.Skip("Windows file-sharing semantics")
	}
	dir := t.TempDir()
	dst := filepath.Join(dir, "current.nervplan")
	old, _ := planArchiveFixture(t, planCanonicalFixture)
	requirePlanWrite(t, dst, &old)
	before := readPlanBytes(t, dst)

	replacement := old
	replacement.Locals = map[string]string{"large": strings.Repeat("x", 4<<20)}
	revision, err := lang.ComputePlanRevision(&replacement)
	if err != nil {
		t.Fatal(err)
	}
	replacement.PlanRevision = revision

	stop := make(chan struct{})
	opened := make(chan *os.File, 1)
	watcherDone := make(chan struct{})
	go func() {
		defer close(watcherDone)
		for {
			matches, _ := filepath.Glob(filepath.Join(dir, ".nervplan-*.tmp"))
			for _, match := range matches {
				file, openErr := os.Open(match)
				if openErr == nil {
					select {
					case opened <- file:
					default:
						_ = file.Close()
					}
					return
				}
			}
			select {
			case <-stop:
				return
			default:
				runtime.Gosched()
			}
		}
	}()

	writeErr := lang.WritePlan(dst, &replacement)
	close(stop)
	<-watcherDone

	var held *os.File
	select {
	case held = <-opened:
	default:
		t.Fatal("watcher did not observe the staged temporary archive")
	}
	_ = held.Close()
	for _, match := range mustGlob(t, filepath.Join(dir, ".nervplan-*.tmp")) {
		_ = os.Remove(match)
	}
	if writeErr == nil {
		t.Fatal("replacement succeeded while the staged file denied delete sharing")
	}
	after, err := os.ReadFile(dst)
	if err != nil || !bytes.Equal(before, after) {
		t.Fatalf("failed replacement lost or changed the prior archive: %v", err)
	}
	requireNoPlanTemps(t, dir)
}

func mustGlob(t *testing.T, pattern string) []string {
	t.Helper()
	matches, err := filepath.Glob(pattern)
	if err != nil {
		t.Fatal(err)
	}
	return matches
}
