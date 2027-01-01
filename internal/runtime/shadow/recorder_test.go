package shadow_test

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lonegunmanb/nerv/internal/lang"
	"github.com/lonegunmanb/nerv/internal/protocol"
	"github.com/lonegunmanb/nerv/internal/runtime/local"
	"github.com/lonegunmanb/nerv/internal/runtime/shadow"
	"github.com/lonegunmanb/nerv/internal/spi"
	"github.com/lonegunmanb/nerv/internal/store"
	"github.com/zclconf/go-cty/cty"
)

func TestShadow_ModuleScope(t *testing.T) {
	t.Parallel()
	const shadowJudgeHCL = `
judge "typesafe_choice" "shadow_triage" {
  on = signal.fixture_status.run
  text = self.event.status
  criteria = "shadow triage"
  options = ["bug", "question", "other"]
  model = "gpt-4.1-2025-04-14"
  shadow = true
  shadow_of = "judge.typesafe_choice.triage"
}`
	writeModuleFile := func(t *testing.T, dir, rel, content string) {
		t.Helper()
		path := filepath.Join(dir, filepath.FromSlash(rel))
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	compile := func(t *testing.T, childPrimary, rootPrimary bool) (*lang.CompiledPlan, lang.ValidatedModule, string) {
		t.Helper()
		dir := t.TempDir()
		root := ""
		if rootPrimary {
			root = shadowSignalHCL + primaryJudgeHCL
		}
		root += "\n" + `module "triage" { source = "./child" }`
		child := shadowSignalHCL
		if childPrimary {
			child += primaryJudgeHCL
		}
		child += shadowJudgeHCL
		writeModuleFile(t, dir, "root.nerv.hcl", root)
		writeModuleFile(t, dir, "child/main.nerv.hcl", child)
		reg := shadowTestRegistry(t)
		loaded, loadDiags, loadErr := lang.LoadDirectory(t.Context(), dir)
		if loadErr != nil || loadDiags.HasErrors() {
			t.Fatalf("load module fixture: err=%v diags=%s", loadErr, lang.FormatDiagnostics(loadDiags))
		}
		mod, validateDiags := lang.ValidateModule(loaded, reg, lang.ValidateOptions{})
		if validateDiags.HasErrors() {
			return nil, mod, lang.FormatDiagnostics(validateDiags)
		}
		plan, compileDiags, compileErr := lang.CompileDir(t.Context(), dir, reg, lang.ValidateOptions{})
		if compileErr != nil || compileDiags.HasErrors() {
			t.Fatalf("compile module fixture: err=%v diags=%s", compileErr, lang.FormatDiagnostics(compileDiags))
		}
		return plan, mod, ""
	}

	for _, rootPrimary := range []bool{false, true} {
		name := "without_root_primary"
		if rootPrimary {
			name = "with_same_named_root_primary"
		}
		t.Run(name, func(t *testing.T) {
			plan, mod, formatted := compile(t, true, rootPrimary)
			if formatted != "" {
				t.Fatalf("unexpected validation errors: %s", formatted)
			}
			var childPrimary, childShadow *lang.PlanExternalNode
			for i := range plan.Judges {
				judge := &plan.Judges[i]
				if mod.ModulePaths[judge.Address] != "module.triage" {
					continue
				}
				if judge.Shadow {
					childShadow = judge
				} else {
					childPrimary = judge
				}
			}
			if childPrimary == nil || childShadow == nil {
				t.Fatalf("child judges = %+v", plan.Judges)
			}
			if childShadow.ShadowOf != childPrimary.Address {
				t.Fatalf("child shadow_of = %q, want local child primary %q", childShadow.ShadowOf, childPrimary.Address)
			}
			if rootPrimary {
				foundRoot := false
				for _, judge := range plan.Judges {
					if judge.Address == shadowPrimary && mod.ModulePaths[judge.Address] == "" {
						foundRoot = true
					}
				}
				if !foundRoot {
					t.Fatalf("root primary %q missing from plan: %+v", shadowPrimary, plan.Judges)
				}
				if childShadow.ShadowOf == shadowPrimary {
					t.Fatalf("child shadow bound identically named root primary %q", shadowPrimary)
				}
			}
		})
	}

	t.Run("child shadow rejects cross-module root primary", func(t *testing.T) {
		plan, _, formatted := compile(t, false, true)
		if plan != nil {
			t.Fatalf("cross-module shadow unexpectedly compiled: %+v", plan)
		}
		if !strings.Contains(formatted, "same module") {
			t.Fatalf("diagnostics = %q, want same-module rejection", formatted)
		}
	})
}

const (
	shadowUnit      = "shadow-unit"
	shadowPrimary   = "judge.typesafe_choice.triage"
	shadowJudgeAddr = "judge.typesafe_choice.shadow_triage"
	shadowSignalHCL = `signal "fixture_status" "run" {}`
	primaryJudgeHCL = `
judge "typesafe_choice" "triage" {
  on = signal.fixture_status.run
  text = self.event.status
  criteria = "triage issue"
  options = ["bug", "question", "other"]
  model = "gpt-4.1-2025-04-14"
}`
)

func shadowTestRegistry(t *testing.T) *lang.SchemaRegistry {
	t.Helper()
	reg := lang.NewSchemaRegistry()
	register := func(schema lang.BlockSchema) {
		t.Helper()
		if err := reg.Register(schema); err != nil {
			t.Fatalf("register schema %s: %v", schema.TypeName, err)
		}
	}
	register(lang.BlockSchema{
		Kind: lang.KindSignal, Provider: "fixture", TypeName: "fixture_status", Execution: spi.ExecutionPureNetworkIO,
		Outputs: map[string]cty.Type{"id": cty.String, "rev": cty.Number, "status": cty.String},
	})
	register(lang.BlockSchema{
		Kind: lang.KindJudge, Provider: "typesafe", TypeName: "typesafe_choice", Execution: spi.ExecutionPureNetworkIO,
		Attributes: map[string]lang.AttrSchema{
			"text":     {Name: "text", Type: cty.String, Required: true},
			"criteria": {Name: "criteria", Type: cty.String},
			"options":  {Name: "options", Type: cty.List(cty.String), Required: true},
		},
		OutputAnswers: map[string]lang.AnswerKind{"answer": lang.AnswerClass},
	})
	register(lang.BlockSchema{
		Kind: lang.KindReflex, Provider: "fixture", TypeName: "fixture_merge", Execution: spi.ExecutionPureNetworkIO,
		Idempotency: spi.IdempotencyIdempotent,
		Attributes:  map[string]lang.AttrSchema{"subject": {Name: "subject", Type: cty.String, Required: true}},
	})
	return reg
}

func validateShadowSource(t *testing.T, source string) (lang.ValidatedModule, string) {
	t.Helper()
	loaded, diags, err := lang.LoadSourceBytes("shadow.nerv.hcl", []byte(source))
	if err != nil || diags.HasErrors() {
		t.Fatalf("load shadow fixture: err=%v diagnostics=%s", err, diags)
	}
	reg := shadowTestRegistry(t)
	mod, validateDiags := lang.ValidateModule(loaded, reg, lang.ValidateOptions{})
	return mod, lang.FormatDiagnostics(validateDiags)
}

func compileShadowSource(t *testing.T, source string) (*lang.CompiledPlan, string) {
	t.Helper()
	loaded, diags, err := lang.LoadSourceBytes("shadow.nerv.hcl", []byte(source))
	if err != nil || diags.HasErrors() {
		t.Fatalf("load shadow fixture: err=%v diagnostics=%s", err, diags)
	}
	plan, compileDiags, err := lang.CompileModule(loaded, shadowTestRegistry(t), lang.ValidateOptions{})
	if err != nil || compileDiags.HasErrors() || plan == nil {
		t.Fatalf("compile shadow fixture: err=%v diagnostics=%s", err, compileDiags)
	}
	return plan, lang.FormatDiagnostics(compileDiags)
}

func TestShadow_PlanArchiveCompatibility(t *testing.T) {
	t.Parallel()
	const (
		pre050Revision   = "sha256:ba7387ffe43381bc37d0142e7d6139c5a3edde5697a6126e4b86306499f46c7d"
		pre050ArchiveSHA = "6c4da1a792b3635dce9877878e6d720815a13597f61d47ca0e33e429f75e137c"
		reflexOnPrimary  = `
reflex "fixture_merge" "auto_fix" {
  on = judge.typesafe_choice.triage.completed
  subject = self.key
}`
	)
	plan, _ := compileShadowSource(t, shadowSignalHCL+primaryJudgeHCL+reflexOnPrimary)
	computed, err := lang.ComputePlanRevision(plan)
	if err != nil {
		t.Fatal(err)
	}
	if plan.PlanRevision != pre050Revision || computed != pre050Revision {
		t.Fatalf("no-shadow plan revision = %q (computed %q), want frozen pre-050 %q", plan.PlanRevision, computed, pre050Revision)
	}
	path := filepath.Join(t.TempDir(), "legacy.nervplan")
	if err := lang.WritePlan(path, plan); err != nil {
		t.Fatal(err)
	}
	archive, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	gotHash := fmt.Sprintf("%x", sha256.Sum256(archive))
	if gotHash != pre050ArchiveSHA {
		t.Fatalf(".nervplan SHA-256 = %s, want frozen pre-050 %s", gotHash, pre050ArchiveSHA)
	}
	for _, key := range []string{`"shadow"`, `"shadow_of"`} {
		if strings.Contains(string(archive), key) {
			t.Fatalf("no-shadow archive leaked %s: %s", key, archive)
		}
	}
}

func TestShadowCompileGate_Adversarial(t *testing.T) {
	shadowJudge := primaryJudgeHCL + `
judge "typesafe_choice" "shadow_triage" {
  on = signal.fixture_status.run
  text = self.event.status
  criteria = "shadow triage"
  options = ["bug", "question", "other"]
  model = "gpt-4.1-2025-04-14"
  shadow = true
  shadow_of = "judge.typesafe_choice.triage"
}`
	reflexOnPrimary := `
reflex "fixture_merge" "auto_fix" {
  on = judge.typesafe_choice.triage.completed
  subject = self.key
}`

	t.Run("valid shadow compiles and populates plan fields", func(t *testing.T) {
		plan, _ := compileShadowSource(t, shadowSignalHCL+shadowJudge+reflexOnPrimary)
		var primary, shadowNode *lang.PlanExternalNode
		for i := range plan.Judges {
			switch plan.Judges[i].Address {
			case shadowPrimary:
				primary = &plan.Judges[i]
			case shadowJudgeAddr:
				shadowNode = &plan.Judges[i]
			}
		}
		if primary == nil || shadowNode == nil {
			t.Fatalf("compiled judges = %+v", plan.Judges)
		}
		if primary.Shadow || primary.ShadowOf != "" {
			t.Fatalf("primary judge unexpectedly shadowed: %+v", *primary)
		}
		if !shadowNode.Shadow || shadowNode.ShadowOf != shadowPrimary {
			t.Fatalf("shadow judge fields = %+v", *shadowNode)
		}
	})

	t.Run("no-shadow plan omits shadow keys and preserves sha256", func(t *testing.T) {
		source := shadowSignalHCL + primaryJudgeHCL + reflexOnPrimary
		first, _ := compileShadowSource(t, source)
		second, _ := compileShadowSource(t, source)
		rawFirst, err := json.Marshal(first)
		if err != nil {
			t.Fatal(err)
		}
		rawSecond, err := json.Marshal(second)
		if err != nil {
			t.Fatal(err)
		}
		if strings.Contains(string(rawFirst), `"shadow"`) || strings.Contains(string(rawFirst), `"shadow_of"`) {
			t.Fatalf("no-shadow plan leaked shadow keys: %s", rawFirst)
		}
		sumFirst := sha256.Sum256(rawFirst)
		sumSecond := sha256.Sum256(rawSecond)
		if hex.EncodeToString(sumFirst[:]) != hex.EncodeToString(sumSecond[:]) {
			t.Fatal("no-shadow plan JSON is not byte-stable across compiles")
		}
	})

	cases := []struct {
		name   string
		source string
		want   string
	}{
		{
			name: "shadow true without shadow_of",
			source: shadowSignalHCL + primaryJudgeHCL + `
judge "typesafe_choice" "shadow_triage" {
  on = signal.fixture_status.run
  text = self.event.status
  options = ["bug", "question"]
  model = "gpt-4.1-2025-04-14"
  shadow = true
}`,
			want: "does not provide shadow_of",
		},
		{
			name: "shadow_of without shadow true",
			source: shadowSignalHCL + primaryJudgeHCL + `
judge "typesafe_choice" "shadow_triage" {
  on = signal.fixture_status.run
  text = self.event.status
  options = ["bug", "question"]
  model = "gpt-4.1-2025-04-14"
  shadow_of = "judge.typesafe_choice.triage"
}`,
			want: "without shadow = true",
		},
		{
			name: "shadow false with shadow_of",
			source: shadowSignalHCL + primaryJudgeHCL + `
judge "typesafe_choice" "shadow_triage" {
  on = signal.fixture_status.run
  text = self.event.status
  options = ["bug", "question"]
  model = "gpt-4.1-2025-04-14"
  shadow = false
  shadow_of = "judge.typesafe_choice.triage"
}`,
			want: "without shadow = true",
		},
		{
			name: "non-literal bool shadow",
			source: shadowSignalHCL + primaryJudgeHCL + `
judge "typesafe_choice" "shadow_triage" {
  on = signal.fixture_status.run
  text = self.event.status
  options = ["bug", "question"]
  model = "gpt-4.1-2025-04-14"
  shadow = "true"
  shadow_of = "judge.typesafe_choice.triage"
}`,
			want: "static bool literal",
		},
		{
			name: "blank shadow_of",
			source: shadowSignalHCL + primaryJudgeHCL + `
judge "typesafe_choice" "shadow_triage" {
  on = signal.fixture_status.run
  text = self.event.status
  options = ["bug", "question"]
  model = "gpt-4.1-2025-04-14"
  shadow = true
  shadow_of = "   "
}`,
			want: "non-blank static string literal",
		},
		{
			name: "self reference",
			source: shadowSignalHCL + primaryJudgeHCL + `
judge "typesafe_choice" "shadow_triage" {
  on = signal.fixture_status.run
  text = self.event.status
  options = ["bug", "question"]
  model = "gpt-4.1-2025-04-14"
  shadow = true
  shadow_of = "judge.typesafe_choice.shadow_triage"
}`,
			want: "must not reference itself",
		},
		{
			name: "unknown target",
			source: shadowSignalHCL + primaryJudgeHCL + `
judge "typesafe_choice" "shadow_triage" {
  on = signal.fixture_status.run
  text = self.event.status
  options = ["bug", "question"]
  model = "gpt-4.1-2025-04-14"
  shadow = true
  shadow_of = "judge.typesafe_choice.missing"
}`,
			want: "must reference an existing judge",
		},
		{
			name: "chained shadow",
			source: shadowSignalHCL + shadowJudge + `
judge "typesafe_choice" "chained_shadow" {
  on = signal.fixture_status.run
  text = self.event.status
  options = ["bug", "question"]
  model = "gpt-4.1-2025-04-14"
  shadow = true
  shadow_of = "judge.typesafe_choice.shadow_triage"
}`,
			want: "non-shadow primary judge",
		},
		{
			name: "gate direct reference",
			source: shadowSignalHCL + shadowJudge + `
gate "shadow_gate" {
  key_by = string
  on "done" {
    from = judge.typesafe_choice.shadow_triage.completed
    key = self.event.id
  }
  merge { status = latest_by_revision(on.done.rev, self.event.status) }
  derived { ready = status != null }
}`,
			want: "Shadow judge side-effect reference",
		},
		{
			name: "reflex direct reference",
			source: shadowSignalHCL + shadowJudge + `
reflex "fixture_merge" "shadow_fix" {
  on = judge.typesafe_choice.shadow_triage.completed
  subject = self.key
}`,
			want: "Shadow judge side-effect reference",
		},
		{
			name: "retire direct reference",
			source: shadowSignalHCL + shadowJudge + `
nerv {
  retire "shadow_retire" { on = judge.typesafe_choice.shadow_triage.completed }
}`,
			want: "Shadow judge side-effect reference",
		},
		{
			name: "locals indirect reference",
			source: shadowSignalHCL + shadowJudge + `
locals {
  shadow_done = judge.typesafe_choice.shadow_triage.completed
}
gate "shadow_gate" {
  key_by = string
  on "done" {
    from = local.shadow_done
    key = self.event.id
  }
  merge { status = latest_by_revision(on.done.rev, self.event.status) }
  derived { ready = status != null }
}`,
			want: "Shadow judge side-effect reference",
		},
		{
			name: "locals alias gate reference",
			source: shadowSignalHCL + shadowJudge + `
locals {
  shadow_done = judge.typesafe_choice.shadow_triage.completed
  alias_done = local.shadow_done
}
gate "shadow_alias_gate" {
  key_by = string
  on "done" {
    from = local.alias_done
    key = self.event.id
  }
  merge { status = latest_by_revision(on.done.rev, self.event.status) }
  derived { ready = status != null }
}`,
			want: "Shadow judge side-effect reference",
		},
		{
			name: "locals alias reflex reference",
			source: shadowSignalHCL + shadowJudge + `
locals {
  shadow_done = judge.typesafe_choice.shadow_triage.completed
  alias_done = local.shadow_done
}
reflex "fixture_merge" "alias_shadow_fix" {
  on = judge.typesafe_choice.triage.completed
  subject = self.key
  when = local.alias_done != null
}`,
			want: "Shadow judge side-effect reference",
		},
		{
			name: "locals alias retire reference",
			source: shadowSignalHCL + shadowJudge + `
locals {
  shadow_done = judge.typesafe_choice.shadow_triage.completed
  alias_done = local.shadow_done
}
nerv {
  retire "alias_shadow_retire" {
    on = judge.typesafe_choice.triage.completed
    when = local.alias_done != null
  }
}`,
			want: "Shadow judge side-effect reference",
		},
		{
			name: "depends_on reference",
			source: shadowSignalHCL + shadowJudge + `
reflex "fixture_merge" "depends_shadow" {
  on = judge.typesafe_choice.triage.completed
  subject = self.key
  depends_on = [judge.typesafe_choice.shadow_triage]
}`,
			want: "Shadow judge side-effect reference",
		},
		{
			name: "other judge references shadow",
			source: shadowSignalHCL + shadowJudge + `
judge "typesafe_choice" "downstream" {
  on = judge.typesafe_choice.shadow_triage.completed
  text = self.event.status
  options = ["bug", "question"]
  model = "gpt-4.1-2025-04-14"
}`,
			want: "Shadow judge side-effect reference",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, formatted := validateShadowSource(t, tc.source)
			if !strings.Contains(formatted, tc.want) {
				t.Fatalf("diagnostics = %q, want substring %q", formatted, tc.want)
			}
		})
	}
}

func choiceEnvelope(topLabel string) protocol.JudgeResultEnvelope {
	other := 0.1
	if topLabel == "other" {
		other = 0.9
	}
	dist := map[string]float64{"bug": 0.1, "question": 0.0, "other": other}
	dist[topLabel] = 0.9
	sum := dist["bug"] + dist["question"] + dist["other"]
	if sum != 1 {
		for key := range dist {
			dist[key] /= sum
		}
	}
	return protocol.JudgeResultEnvelope{
		Outcome: protocol.JudgeOutcomeAnswered,
		Answer:  &protocol.JudgeAnswer{Class: &protocol.ClassAnswer{Distribution: dist, TopLabel: topLabel}},
	}
}

func probSingleEnvelope(value float64) protocol.JudgeResultEnvelope {
	v := value
	return protocol.JudgeResultEnvelope{
		Outcome: protocol.JudgeOutcomeAnswered,
		Answer:  &protocol.JudgeAnswer{Prob: &protocol.ProbAnswer{Prob: &v}},
	}
}

func probMultiEnvelope(probs map[string]float64) protocol.JudgeResultEnvelope {
	return protocol.JudgeResultEnvelope{
		Outcome: protocol.JudgeOutcomeAnswered,
		Answer:  &protocol.JudgeAnswer{Prob: &protocol.ProbAnswer{Probs: probs}},
	}
}

func scoreEnvelope(kind protocol.ScoreKind, value float64) protocol.JudgeResultEnvelope {
	return protocol.JudgeResultEnvelope{
		Outcome: protocol.JudgeOutcomeAnswered,
		Answer:  &protocol.JudgeAnswer{Score: &protocol.ScoreAnswer{Kind: kind, Value: value, Confidence: 0.9}},
	}
}

func outcomeEnvelope(outcome protocol.JudgeOutcome) protocol.JudgeResultEnvelope {
	return protocol.JudgeResultEnvelope{Outcome: outcome}
}

func TestCompareOutcomes_Adversarial(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name    string
		primary protocol.JudgeResultEnvelope
		shadow  protocol.JudgeResultEnvelope
		agreed  bool
	}{
		{"class same top label", choiceEnvelope("bug"), choiceEnvelope("bug"), true},
		{"class different top label", choiceEnvelope("bug"), choiceEnvelope("question"), false},
		{"prob single same band", probSingleEnvelope(0.2), probSingleEnvelope(0.3), true},
		{"prob single boundary uncertain", probSingleEnvelope(0.35), probSingleEnvelope(0.5), true},
		{"prob single differing band", probSingleEnvelope(0.2), probSingleEnvelope(0.5), false},
		{"prob single high same band", probSingleEnvelope(0.7), probSingleEnvelope(0.9), true},
		{"prob multi same bands", probMultiEnvelope(map[string]float64{"a": 0.2, "b": 0.9}), probMultiEnvelope(map[string]float64{"a": 0.3, "b": 0.7}), true},
		{"prob multi key mismatch", probMultiEnvelope(map[string]float64{"a": 0.2}), probMultiEnvelope(map[string]float64{"a": 0.2, "b": 0.9}), false},
		{"prob multi band mismatch", probMultiEnvelope(map[string]float64{"a": 0.2}), probMultiEnvelope(map[string]float64{"a": 0.5}), false},
		{"prob single vs multi", probSingleEnvelope(0.9), probMultiEnvelope(map[string]float64{"a": 0.9}), false},
		{"score same kind within tolerance", scoreEnvelope(protocol.ScoreKindOrdinal, 4.0), scoreEnvelope(protocol.ScoreKindOrdinal, 4.5), true},
		{"score same kind outside tolerance", scoreEnvelope(protocol.ScoreKindOrdinal, 4.0), scoreEnvelope(protocol.ScoreKindOrdinal, 4.6), false},
		{"score kind mismatch", scoreEnvelope(protocol.ScoreKindOrdinal, 4.0), scoreEnvelope(protocol.ScoreKindScalar, 4.0), false},
		{"score scalar within tolerance", scoreEnvelope(protocol.ScoreKindScalar, 12.0), scoreEnvelope(protocol.ScoreKindScalar, 12.4), true},
		{"cross family class vs prob", choiceEnvelope("bug"), probSingleEnvelope(0.9), false},
		{"cross family score vs class", scoreEnvelope(protocol.ScoreKindScalar, 1), choiceEnvelope("bug"), false},
		{"non answered same outcome", outcomeEnvelope(protocol.JudgeOutcomeAbstain), outcomeEnvelope(protocol.JudgeOutcomeAbstain), true},
		{"non answered different outcomes", outcomeEnvelope(protocol.JudgeOutcomeAbstain), outcomeEnvelope(protocol.JudgeOutcomeError), false},
		{"answered vs abstain", choiceEnvelope("bug"), outcomeEnvelope(protocol.JudgeOutcomeAbstain), false},
		{"timeout vs timeout", outcomeEnvelope(protocol.JudgeOutcomeTimeout), outcomeEnvelope(protocol.JudgeOutcomeTimeout), true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			agreed, primarySummary, shadowSummary := shadow.CompareOutcomes(tc.primary, tc.shadow)
			if agreed != tc.agreed {
				t.Fatalf("agreed = %v, want %v (primary=%q shadow=%q)", agreed, tc.agreed, primarySummary, shadowSummary)
			}
			if primarySummary == "" || shadowSummary == "" {
				t.Fatalf("summaries must not be empty: primary=%q shadow=%q", primarySummary, shadowSummary)
			}
		})
	}
}

func recordFixture(idx int, agreed bool) shadow.ShadowDiffRecord {
	return shadow.ShadowDiffRecord{
		UnitID:           shadowUnit,
		ShadowJudge:      shadowJudgeAddr,
		PrimaryJudge:     shadowPrimary,
		ResourceKey:      fmt.Sprintf("repo#%d", idx),
		EventID:          fmt.Sprintf("ev-%03d", idx),
		Agreed:           agreed,
		PrimaryOutcome:   protocol.JudgeOutcomeAnswered,
		ShadowOutcome:    protocol.JudgeOutcomeAnswered,
		PrimarySummary:   "class:bug",
		ShadowSummary:    "class:question",
		PrimaryLatencyMS: int64(100 + idx),
		ShadowLatencyMS:  int64(200 + idx),
		ShadowCostUSD:    0.001,
		ObservedAt:       time.Date(2026, 1, 1, 0, 0, idx, 0, time.UTC),
	}
}

func TestRecorder_BoundedHistoryAndSummary(t *testing.T) {
	ctx := t.Context()
	st := store.NewMemStore()
	t.Cleanup(func() { _ = st.Close() })
	rec := shadow.NewRecorder(st)

	agreedCount := 0
	for i := 0; i < 125; i++ {
		agreed := i%2 == 0
		if agreed {
			agreedCount++
		}
		if err := rec.RecordComparison(ctx, recordFixture(i, agreed)); err != nil {
			t.Fatalf("record %d: %v", i, err)
		}
	}
	summaries, err := rec.ListSummaries(ctx, []string{shadowUnit})
	if err != nil {
		t.Fatal(err)
	}
	if len(summaries) != 1 {
		t.Fatalf("summaries = %+v, want one", summaries)
	}
	summary := summaries[0]
	if summary.TotalCompared != 125 || summary.AgreedCount != int64(agreedCount) || summary.DisagreedCount != 125-int64(agreedCount) {
		t.Fatalf("counts = %+v", summary)
	}
	if len(summary.Diffs) != shadow.MaxDiffHistory {
		t.Fatalf("len(diffs) = %d, want %d", len(summary.Diffs), shadow.MaxDiffHistory)
	}
	if summary.Diffs[0].EventID != "ev-025" || summary.Diffs[len(summary.Diffs)-1].EventID != "ev-124" {
		t.Fatalf("retained window = first %q last %q, want ev-025..ev-124", summary.Diffs[0].EventID, summary.Diffs[len(summary.Diffs)-1].EventID)
	}
	wantPrimaryTotal := int64(0)
	wantShadowTotal := int64(0)
	for i := 0; i < 125; i++ {
		wantPrimaryTotal += int64(100 + i)
		wantShadowTotal += int64(200 + i)
	}
	if summary.TotalPrimaryLatencyMS != wantPrimaryTotal || summary.TotalShadowLatencyMS != wantShadowTotal {
		t.Fatalf("latency totals = %d/%d, want %d/%d", summary.TotalPrimaryLatencyMS, summary.TotalShadowLatencyMS, wantPrimaryTotal, wantShadowTotal)
	}
	if got := summary.AgreementRate; got != float64(agreedCount)/125 {
		t.Fatalf("agreement rate = %v, want %v", got, float64(agreedCount)/125)
	}
	if summary.AvgPrimaryLatencyMS != float64(wantPrimaryTotal)/125 || summary.AvgShadowLatencyMS != float64(wantShadowTotal)/125 {
		t.Fatalf("avg latency = %v/%v", summary.AvgPrimaryLatencyMS, summary.AvgShadowLatencyMS)
	}
	if math.Abs(summary.TotalShadowCostUSD-0.125) > 1e-9 {
		t.Fatalf("shadow cost = %v, want 0.125", summary.TotalShadowCostUSD)
	}
	diffs, err := rec.ListDiffs(ctx, shadowUnit, shadowJudgeAddr, 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(diffs) != 10 || diffs[len(diffs)-1].EventID != "ev-124" || diffs[0].EventID != "ev-115" {
		t.Fatalf("limited diffs = first %q last %q len %d", diffs[0].EventID, diffs[len(diffs)-1].EventID, len(diffs))
	}
	unknown, err := rec.ListSummaries(ctx, []string{"other-unit"})
	if err != nil || len(unknown) != 0 || unknown == nil {
		t.Fatalf("unknown unit summaries = %v, err=%v", unknown, err)
	}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if err := rec.RecordComparison(canceled, recordFixture(999, true)); err == nil {
		t.Fatal("canceled context recorded a comparison")
	}
}

func TestRecorder_ConcurrentRecordComparison(t *testing.T) {
	ctx := t.Context()
	st := store.NewMemStore()
	t.Cleanup(func() { _ = st.Close() })
	rec := shadow.NewRecorder(st)
	const workers = 4
	const rounds = 5
	var wg sync.WaitGroup
	errs := make(chan error, workers*rounds)
	start := make(chan struct{})
	for i := 0; i < workers; i++ {
		worker := i
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			for round := 0; round < rounds; round++ {
				seq := round*workers + worker
				if err := rec.RecordComparison(ctx, recordFixture(seq, seq%2 == 0)); err != nil {
					errs <- err
				}
			}
		}()
	}
	close(start)
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatalf("concurrent record: %v", err)
	}
	summaries, err := rec.ListSummaries(ctx, []string{shadowUnit})
	if err != nil {
		t.Fatal(err)
	}
	if len(summaries) != 1 || summaries[0].TotalCompared != workers*rounds {
		t.Fatalf("concurrent summaries = %+v", summaries)
	}
}

func TestRecorder_SQLiteColdRestart(t *testing.T) {
	path := filepath.Join(t.TempDir(), "shadow.sqlite")
	st, err := local.OpenSQLiteStore(t.Context(), path)
	if err != nil {
		t.Fatal(err)
	}
	rec := shadow.NewRecorder(st)
	for i := 0; i < 5; i++ {
		if err := rec.RecordComparison(t.Context(), recordFixture(i, i%2 == 0)); err != nil {
			t.Fatalf("record %d: %v", i, err)
		}
	}
	beforeSummaries, err := rec.ListSummaries(t.Context(), []string{shadowUnit})
	if err != nil {
		t.Fatal(err)
	}
	beforeDiffs, err := rec.ListDiffs(t.Context(), shadowUnit, shadowJudgeAddr, 100)
	if err != nil {
		t.Fatal(err)
	}
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}

	reopened, err := local.OpenSQLiteStore(t.Context(), path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = reopened.Close() })
	rec2 := shadow.NewRecorder(reopened)
	afterSummaries, err := rec2.ListSummaries(t.Context(), []string{shadowUnit})
	if err != nil {
		t.Fatal(err)
	}
	afterDiffs, err := rec2.ListDiffs(t.Context(), shadowUnit, shadowJudgeAddr, 100)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(afterSummaries, beforeSummaries) {
		t.Fatalf("summaries drifted across restart:\nbefore=%+v\nafter =%+v", beforeSummaries, afterSummaries)
	}
	if !reflect.DeepEqual(afterDiffs, beforeDiffs) {
		t.Fatalf("diffs drifted across restart:\nbefore=%+v\nafter =%+v", beforeDiffs, afterDiffs)
	}
}
