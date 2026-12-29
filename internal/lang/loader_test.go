package lang_test

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/hashicorp/hcl/v2"
	"github.com/hashicorp/hcl/v2/hclsyntax"
	"github.com/hashicorp/hcl/v2/hclwrite"
	"github.com/lonegunmanb/golden"
	"github.com/lonegunmanb/nerv/internal/lang"
	"github.com/lonegunmanb/nerv/internal/spi"
	"github.com/zclconf/go-cty/cty"
	"github.com/zclconf/go-cty/cty/function"
)

func TestLoadDirectory_OrderAndFileSelection(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	last := writeSource(t, dir, "z.nerv.hcl", `provider "last" {}`)
	first := writeSource(t, dir, "a.nerv.hcl", `provider "first" {}`)
	writeSource(t, dir, "ignored.hcl", "not valid HCL")
	writeSource(t, dir, "backup.nerv.hcl.bak", "not valid HCL")
	nested := filepath.Join(dir, "nested.nerv.hcl")
	if err := os.Mkdir(nested, 0o700); err != nil {
		t.Fatal(err)
	}
	writeSource(t, nested, "inner.nerv.hcl", "not valid HCL")

	got, diags, err := lang.LoadDirectory(t.Context(), dir+string(filepath.Separator)+".")
	requireLoaded(t, diags, err)
	if got.BaseDir != dir || !reflect.DeepEqual(got.Files, []lang.SourceFile{first, last}) {
		t.Fatalf("base = %q, files = %#v; want %q with %q followed by %q", got.BaseDir, got.Files, dir, first.Path, last.Path)
	}
	if len(got.Blocks) != 2 {
		t.Fatalf("got %d blocks, want two", len(got.Blocks))
	}
	for i, source := range []lang.SourceFile{first, last} {
		b := requireBlock(t, got.Blocks, i, "provider", []string{"first", "last"}[i])
		if b.TypeRange.Filename != source.Path {
			t.Errorf("block range = %v, want %s", b.TypeRange, source.Path)
		}
	}
}

func TestLoadDirectory_EmptyAndCancelled(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name string
		want error
	}{
		{"empty", lang.ErrNoConfigFiles},
		{"directory symlink", lang.ErrNoConfigFiles},
		{"cancelled before stat", context.Canceled},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			dir := t.TempDir()
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			switch tc.name {
			case "directory symlink":
				target := t.TempDir()
				writeSource(t, target, "ignored.nerv.hcl", "nerv {}")
				linkPath := filepath.Join(dir, "directory.nerv.hcl")
				if err := os.Symlink(target, linkPath); err != nil {
					if mkdirErr := os.Mkdir(linkPath, 0o700); mkdirErr != nil {
						t.Fatalf("cannot create directory fixture: symlink = %v; mkdir = %v", err, mkdirErr)
					}
				}
			case "cancelled before stat":
				dir = filepath.Join(dir, "missing")
				cancel()
			}
			_, diags, err := lang.LoadDirectory(ctx, dir)
			if !errors.Is(err, tc.want) || len(diags) != 0 {
				t.Fatalf("error = %v, diagnostics = %v; want %v only", err, diags, tc.want)
			}
		})
	}
}

func TestLoadDirectory_DanglingConfigSymlink(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	linkPath := filepath.Join(dir, "a.nerv.hcl")
	if err := os.Symlink("missing-target.nerv.hcl", linkPath); err != nil {
		if mkdirErr := os.Mkdir(linkPath, 0o700); mkdirErr != nil {
			t.Fatalf("cannot create dangling config fixture: symlink = %v; mkdir = %v", err, mkdirErr)
		}
	}
	got, diags, err := lang.LoadDirectory(t.Context(), dir)
	if !errors.Is(err, lang.ErrNoConfigFiles) || len(diags) != 0 {
		t.Fatalf("dangling link only: error = %v, diagnostics = %v; want ErrNoConfigFiles", err, diags)
	}
	if got.BaseDir != dir || len(got.Files) != 0 || len(got.Blocks) != 0 {
		t.Fatalf("dangling link only returned %#v", got)
	}

	valid := writeSource(t, dir, "b.nerv.hcl", "nerv {}\n")
	got, diags, err = lang.LoadDirectory(t.Context(), dir)
	requireLoaded(t, diags, err)
	if !reflect.DeepEqual(got.Files, []lang.SourceFile{valid}) || len(got.Blocks) != 1 {
		t.Fatalf("valid source beside dangling link: files = %#v, blocks = %d", got.Files, len(got.Blocks))
	}
	requireBlock(t, got.Blocks, 0, "nerv")
}

func TestLoadDirectory_SymlinkLoopErrors(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	loopPath := filepath.Join(dir, "loop.nerv.hcl")
	if err := os.Symlink("loop.nerv.hcl", loopPath); err != nil {
		if mkdirErr := os.Mkdir(loopPath, 0o700); mkdirErr != nil {
			t.Fatalf("cannot create loop fixture: symlink = %v; mkdir = %v", err, mkdirErr)
		}
		_, diags, loadErr := lang.LoadDirectory(t.Context(), dir)
		if !errors.Is(loadErr, lang.ErrNoConfigFiles) || len(diags) != 0 {
			t.Fatalf("directory fallback: error = %v, diagnostics = %v; want ErrNoConfigFiles", loadErr, diags)
		}
		return
	}
	_, diags, err := lang.LoadDirectory(t.Context(), dir)
	if err == nil || errors.Is(err, lang.ErrNoConfigFiles) || len(diags) != 0 {
		t.Fatalf("symlink loop: error = %v, diagnostics = %v; want classification error", err, diags)
	}
}

func TestLoadSourceBytes_GoldenNormalization(t *testing.T) {
	t.Parallel()
	const src = `locals {
  b = 2
  a = 1
}
variable "x" {}
`
	for _, filename := range []string{"", "  "} {
		t.Run(fmt.Sprintf("filename=%q", filename), func(t *testing.T) {
			t.Parallel()
			got, diags, err := lang.LoadSourceBytes(filename, []byte(src))
			requireLoaded(t, diags, err)
			const wantPath = "<memory>.nerv.hcl"
			if !reflect.DeepEqual(got.Files, []lang.SourceFile{{Path: wantPath, Source: []byte(src)}}) {
				t.Fatalf("source files = %#v, want original bytes at %s", got.Files, wantPath)
			}
			if len(got.Blocks) != 3 {
				t.Fatalf("got %d blocks, want three", len(got.Blocks))
			}
			for i, name := range []string{"a", "b"} {
				b := requireBlock(t, got.Blocks, i, "local", "", name)
				if attr := b.Attributes()["value"]; attr != nil {
					value, ds := attr.Expr.Value(nil)
					if ds.HasErrors() || !value.RawEquals(cty.NumberIntVal(int64(i+1))) {
						t.Errorf("local %s = %v, diagnostics = %v", name, value, ds)
					}
				} else {
					t.Errorf("local %s is missing its value", name)
				}
			}
			b := requireBlock(t, got.Blocks, 2, "variable", "", "x")
			if b.TypeRange.Filename != wantPath {
				t.Fatalf("variable range = %v, want %s", b.TypeRange, wantPath)
			}
		})
	}
}

func TestLoadSourceBytes_RejectsLooseAttributes(t *testing.T) {
	t.Parallel()
	const filename = "loose.nerv.hcl"
	got, diags, err := lang.LoadSourceBytes(filename, []byte(`foo = "bar"
provider "github" {}
count = 3
`))
	if err != nil || len(diags) != 2 {
		t.Fatalf("error = %v, diagnostics = %v; want two HCL diagnostics", err, diags)
	}
	requireDiagnostic(t, diags, filename, 1)
	requireDiagnostic(t, diags, filename, 3)
	requireBlock(t, got.Blocks, 0, "provider", "github")
}

func TestNewBaseConfig_OverrideSnapshot(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	writeSource(t, dir, "marker.txt", "from-config-directory")
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	funcs := map[string]function.Function{"slice010_marker": markerFunc("original")}
	cfg := lang.NewBaseConfig(ctx, dir, funcs)
	defaults := lang.NewBaseConfig(ctx, dir, nil)
	funcs["slice010_marker"] = markerFunc("replacement")
	funcs["later"] = markerFunc("added")
	if cfg == nil || cfg.Context() != ctx || cfg.DslAbbreviation() != "nerv" || cfg.DslFullName() != "nerv" {
		t.Fatalf("golden factory lost context or DSL names: %v", cfg)
	}
	if defaults == nil || len(defaults.OverrideFunctions) != 0 || len(cfg.OverrideFunctions) != 1 {
		t.Fatalf("unexpected configs after caller map changes: %v, %v", cfg, defaults)
	}
	available := cfg.EmptyEvalContext().Functions
	requireFunctionValue(t, available, "slice010_marker", nil, "original")
	requireFunctionValue(t, available, "file", []cty.Value{cty.StringVal("marker.txt")}, "from-config-directory")
}

func writeSource(t *testing.T, dir, name, content string) lang.SourceFile {
	t.Helper()
	f := lang.SourceFile{Path: filepath.Join(dir, name), Source: []byte(content)}
	if err := os.WriteFile(f.Path, f.Source, 0o600); err != nil {
		t.Fatal(err)
	}
	return f
}

func requireLoaded(t *testing.T, diags hcl.Diagnostics, err error) {
	t.Helper()
	if err != nil || diags.HasErrors() {
		t.Fatalf("load failed: %v; %v", err, diags)
	}
}

func requireBlock(t *testing.T, blocks []*golden.HclBlock, i int, kind string, labels ...string) *golden.HclBlock {
	t.Helper()
	if i >= len(blocks) || blocks[i] == nil || blocks[i].Block == nil {
		t.Fatalf("missing block %d: want %s %q", i, kind, labels)
	}
	b := blocks[i]
	if b.Type != kind || !slices.Equal(b.Labels, labels) {
		t.Fatalf("block %d = %s %q, want %s %q", i, b.Type, b.Labels, kind, labels)
	}
	return b
}

func requireDiagnostic(t *testing.T, diags hcl.Diagnostics, file string, line int) {
	t.Helper()
	for _, d := range diags {
		if d.Severity == hcl.DiagError && d.Subject != nil && d.Subject.Filename == file && d.Subject.Start.Line == line {
			return
		}
	}
	t.Fatalf("no error diagnostic at %s:%d in %v", file, line, diags)
}

func markerFunc(marker string) function.Function {
	return function.New(&function.Spec{Type: function.StaticReturnType(cty.String), Impl: func([]cty.Value, cty.Type) (cty.Value, error) {
		return cty.StringVal(marker), nil
	}})
}

func requireFunctionValue(t *testing.T, funcs map[string]function.Function, name string, args []cty.Value, want string) {
	t.Helper()
	fn, ok := funcs[name]
	if !ok {
		t.Fatalf("function %q missing", name)
	}
	got, err := fn.Call(args)
	if err != nil || !got.RawEquals(cty.StringVal(want)) {
		t.Fatalf("%s() = %v, %v; want %q", name, got, err, want)
	}
}

func TestProviderFromType(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct{ input, want string }{
		{"github_issue_event", "github"},
		{"github_", ""}, {"_foo", ""}, {"github", ""},
		{" _event", ""}, {"github_  ", ""},
	} {
		t.Run(tc.input, func(t *testing.T) {
			t.Parallel()
			got, err := lang.ProviderFromType(tc.input)
			if got != tc.want || (err != nil) != (tc.want == "") {
				t.Fatalf("ProviderFromType(%q) = %q, %v; want %q", tc.input, got, err, tc.want)
			}
		})
	}
}

func TestBlockSchema_Validate(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name    string
		edit    func(*lang.BlockSchema)
		invalid bool
	}{
		{"valid signal", func(*lang.BlockSchema) {}, false},
		{"invalid kind", func(s *lang.BlockSchema) { s.Kind = "gate" }, true},
		{"blank provider", func(s *lang.BlockSchema) { s.Provider = " " }, true},
		{"blank type", func(s *lang.BlockSchema) { s.TypeName = " " }, true},
		{"wrong prefix", func(s *lang.BlockSchema) { s.Provider = "GitHub" }, true},
		{"empty type suffix", func(s *lang.BlockSchema) { s.TypeName = "github_" }, true},
		{"invalid execution", func(s *lang.BlockSchema) { s.Execution = "local_shell" }, true},
		{"negative timeout", func(s *lang.BlockSchema) { s.MaxTimeout = -time.Second }, true},
		{"reflex without idempotency", func(s *lang.BlockSchema) { s.Kind = lang.KindReflex }, true},
		{"valid reflex", func(s *lang.BlockSchema) { s.Kind, s.Idempotency = lang.KindReflex, spi.IdempotencyReconcilable }, false},
		{"invalid reflex idempotency", func(s *lang.BlockSchema) { s.Kind, s.Idempotency = lang.KindReflex, "non-replayable" }, true},
		{"non-replayable reflex enum", func(s *lang.BlockSchema) { s.Kind, s.Idempotency = lang.KindReflex, spi.IdempotencyNonReplayable }, false},
		{"task at limit", func(s *lang.BlockSchema) { asTask(s, 120*time.Second) }, false},
		{"task exceeds limit", func(s *lang.BlockSchema) { asTask(s, 121*time.Second) }, true},
		{"network task", func(s *lang.BlockSchema) { s.Kind = lang.KindTask }, true},
		{"blank attribute key", func(s *lang.BlockSchema) { s.Attributes[" "] = lang.AttrSchema{Name: " ", Type: cty.String} }, true},
		{"mismatched attribute name", func(s *lang.BlockSchema) { s.Attributes["repo"] = lang.AttrSchema{Name: "wrong", Type: cty.String} }, true},
		{"untyped attribute", func(s *lang.BlockSchema) { s.Attributes["repo"] = lang.AttrSchema{Name: "repo", Type: cty.NilType} }, true},
		{"blank output key", func(s *lang.BlockSchema) { s.Outputs[" "] = cty.String }, true},
		{"untyped output", func(s *lang.BlockSchema) { s.Outputs["answer"] = cty.NilType }, true},
		{"judge answer metadata", asJudge, false},
		{"answer outputs on nonjudge", func(s *lang.BlockSchema) { s.OutputAnswers = map[string]lang.AnswerKind{"answer": lang.AnswerProb} }, true},
		{"dynamic answer attribute on nonjudge", func(s *lang.BlockSchema) { s.DynamicAnswerAttr = "repo" }, true},
		{"dynamic answer kind on nonjudge", func(s *lang.BlockSchema) { s.DynamicAnswerKind = lang.AnswerClass }, true},
		{"blank answer key", func(s *lang.BlockSchema) { asJudge(s); s.OutputAnswers[" "] = lang.AnswerScore }, true},
		{"invalid answer kind", func(s *lang.BlockSchema) { asJudge(s); s.OutputAnswers["answer"] = "unknown" }, true},
		{"missing dynamic answer attribute", func(s *lang.BlockSchema) { asJudge(s); s.DynamicAnswerAttr = "missing" }, true},
		{"missing dynamic answer kind", func(s *lang.BlockSchema) { asJudge(s); s.DynamicAnswerKind = lang.AnswerNone }, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			schema := exampleSchema()
			tc.edit(&schema)
			err := schema.Validate()
			reg := lang.NewSchemaRegistry()
			registerErr := reg.Register(schema)
			_, present := reg.Lookup(schema.Kind, schema.TypeName)
			if (err != nil) != tc.invalid || (registerErr != nil) != tc.invalid || present == tc.invalid {
				t.Fatalf("validate = %v, register = %v, lookup present = %t; invalid = %t", err, registerErr, present, tc.invalid)
			}
		})
	}
}

func TestSchemaRegistry_ExactProviderIdentity(t *testing.T) {
	t.Parallel()
	for _, pair := range [][2]string{{"github ", "github_event"}, {"github", "github _event"}} {
		t.Run(pair[0]+"/"+pair[1], func(t *testing.T) {
			t.Parallel()
			schema := exampleSchema()
			schema.Provider, schema.TypeName = pair[0], pair[1]
			reg := lang.NewSchemaRegistry()
			validateErr := schema.Validate()
			registerErr := reg.Register(schema)
			_, found := reg.Lookup(schema.Kind, schema.TypeName)
			if validateErr == nil || registerErr == nil || found {
				t.Fatalf("mismatched provider %q and type %q: validate = %v, register = %v, lookup = %t", pair[0], pair[1], validateErr, registerErr, found)
			}
		})
	}
	valid := exampleSchema()
	reg := lang.NewSchemaRegistry()
	if err := reg.Register(valid); err != nil {
		t.Fatalf("valid schema registration failed: %v", err)
	}
	if _, ok := reg.Lookup(valid.Kind, valid.TypeName); !ok {
		t.Fatal("valid schema was not found after registration")
	}
}

func TestSchemaRegistry_OptionalJudgeAnswerMetadata(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name  string
		fixed map[string]lang.AnswerKind
		attr  string
		kind  lang.AnswerKind
	}{
		{name: "absent"},
		{name: "fixed only", fixed: map[string]lang.AnswerKind{"answer": lang.AnswerProb}},
		{name: "dynamic only", attr: "repo", kind: lang.AnswerClass},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			schema := exampleSchema()
			schema.Kind = lang.KindJudge
			schema.OutputAnswers = maps.Clone(tc.fixed)
			schema.DynamicAnswerAttr, schema.DynamicAnswerKind = tc.attr, tc.kind
			reg := lang.NewSchemaRegistry()
			validateErr := schema.Validate()
			registerErr := reg.Register(schema)
			got, present := reg.Lookup(schema.Kind, schema.TypeName)
			if validateErr != nil || registerErr != nil || !present {
				t.Fatalf("validate = %v, register = %v, lookup present = %t", validateErr, registerErr, present)
			}
			if !maps.Equal(got.OutputAnswers, tc.fixed) || got.DynamicAnswerAttr != tc.attr || got.DynamicAnswerKind != tc.kind {
				t.Fatalf("answer metadata = %v, %q, %q; want %v, %q, %q", got.OutputAnswers, got.DynamicAnswerAttr, got.DynamicAnswerKind, tc.fixed, tc.attr, tc.kind)
			}
		})
	}
}

func TestSchemaRegistry_DuplicateAndSnapshotIsolation(t *testing.T) {
	t.Parallel()
	schema := exampleSchema()
	asJudge(&schema)
	want := exampleSchema()
	asJudge(&want)
	reg := lang.NewSchemaRegistry()
	firstErr := reg.Register(schema)
	schema.Attributes["repo"] = lang.AttrSchema{Name: "repo", Type: cty.Number}
	schema.Outputs["answer"] = cty.Bool
	schema.OutputAnswers["answer"] = lang.AnswerScore
	duplicateErr := reg.Register(schema)
	clone := reg.Clone()
	extra := exampleSchema()
	extra.TypeName = "github_extra"
	extraErr := clone.Register(extra)
	if firstErr != nil || !errors.Is(duplicateErr, lang.ErrDuplicateSchema) || extraErr != nil {
		t.Fatalf("register = %v; duplicate = %v; clone register = %v", firstErr, duplicateErr, extraErr)
	}
	original := requireSchema(t, reg, want)
	cloned := requireSchema(t, clone, want)
	for _, snapshot := range []lang.BlockSchema{original, cloned} {
		delete(snapshot.Attributes, "repo")
		delete(snapshot.Outputs, "answer")
		delete(snapshot.OutputAnswers, "answer")
	}
	requireSchema(t, reg, want)
	requireSchema(t, clone, want)
	requireSchema(t, clone, extra)
	if _, ok := reg.Lookup(extra.Kind, extra.TypeName); ok {
		t.Fatal("clone registration leaked into original")
	}
	originalOnly := exampleSchema()
	originalOnly.TypeName = "github_original"
	if err := reg.Register(originalOnly); err != nil {
		t.Fatal(err)
	}
	if _, ok := clone.Lookup(originalOnly.Kind, originalOnly.TypeName); ok {
		t.Fatal("original registration leaked into clone")
	}
}

func exampleSchema() lang.BlockSchema {
	return lang.BlockSchema{
		Kind: lang.KindSignal, Provider: "github", TypeName: "github_event", Execution: spi.ExecutionPureNetworkIO,
		Attributes: map[string]lang.AttrSchema{"repo": {Name: "repo", Type: cty.String, Required: true, SecretRef: true}},
		Outputs:    map[string]cty.Type{"answer": cty.String},
	}
}

func asJudge(s *lang.BlockSchema) {
	s.Kind = lang.KindJudge
	s.OutputAnswers = map[string]lang.AnswerKind{"answer": lang.AnswerProb}
	s.DynamicAnswerAttr, s.DynamicAnswerKind = "repo", lang.AnswerClass
}

func asTask(s *lang.BlockSchema, limit time.Duration) {
	s.Kind, s.Execution, s.MaxTimeout = lang.KindTask, spi.ExecutionComplexOffload, limit
}

func requireSchema(t *testing.T, reg *lang.SchemaRegistry, want lang.BlockSchema) lang.BlockSchema {
	t.Helper()
	got, ok := reg.Lookup(want.Kind, want.TypeName)
	if !ok || !reflect.DeepEqual(got, want) {
		t.Fatalf("Lookup(%s, %s) = %#v, %t; want %#v", want.Kind, want.TypeName, got, ok, want)
	}
	return got
}

func TestDecodeNervBlocks_PublicHeaderAndRetireRules(t *testing.T) {
	t.Parallel()
	const src = `nerv {
  required_providers {
    github   = { source = "github.com/lonegunmanb/nerv-provider-github", version = "~> 0.1.0" }
    jin10    = { source = "github.com/lonegunmanb/nerv-provider-jin10", version = "~> 0.1.0" }
    typesafe = { source = "github.com/lonegunmanb/nerv-provider-typesafe", version = "~> 0.1.0" }
    sofa     = { source = "github.com/lonegunmanb/nerv-provider-sofa", version = "~> 0.1.0" }
    r42      = { source = "github.com/lonegunmanb/nerv-provider-r42", version = "~> 0.1.0" }
    erya     = { source = "github.com/lonegunmanb/nerv-provider-erya", version = "~> 0.1.0" }
    nib      = { source = "github.com/lonegunmanb/nerv-provider-nib", version = "~> 0.1.0" }
    mail     = { source = "github.com/lonegunmanb/nerv-provider-mail", version = "~> 0.1.0" }
  }
  retire "chained_ok" {
    on = reflex.sofa_new_run.start_slice_208.succeeded
  }
  retire "upstream_aborted" {
    on = signal.sofa_run_event.watch_207
    when = contains(["FAILED", "CANCELED", "DELETED"], self.event.status)
  }
}
provider "github" {}
`
	const filename = "retire.nerv.hcl"
	blocks := goldenBlocks(t, filename, src)
	header, diags := lang.DecodeNervBlocks(blocks)
	if diags.HasErrors() || header == nil {
		t.Fatalf("expected a valid nerv header: %v", diags)
	}
	names := []string{"github", "jin10", "typesafe", "sofa", "r42", "erya", "nib", "mail"}
	if len(header.RequiredProviders) != len(names) {
		t.Fatalf("requirements = %#v", header.RequiredProviders)
	}
	for i, name := range names {
		p, ok := header.RequiredProviders[name]
		if !ok || p.Name != name || p.Source != "github.com/lonegunmanb/nerv-provider-"+name || p.Version != "~> 0.1.0" {
			t.Errorf("requirement %q = %#v", name, p)
		}
		requireRangeAt(t, p.Range, filename, i+3)
	}
	rules := map[string]lang.RetireRule{}
	for _, rule := range header.RetireRules {
		rules[rule.Reason] = rule
	}
	if len(header.RetireRules) != 2 || len(rules) != 2 {
		t.Fatalf("retire rules = %#v", header.RetireRules)
	}
	success, abort := rules["chained_ok"], rules["upstream_aborted"]
	requireRangeAt(t, success.Range, filename, 12)
	requireRangeAt(t, abort.Range, filename, 15)
	requireExpression(t, success.OnExpr, filename, src, `reflex.sofa_new_run.start_slice_208.succeeded`)
	if success.WhenExpr != nil {
		t.Fatal("omitted when has an expression")
	}
	requireExpression(t, abort.OnExpr, filename, src, `signal.sofa_run_event.watch_207`)
	requireExpression(t, abort.WhenExpr, filename, src, `contains(["FAILED", "CANCELED", "DELETED"], self.event.status)`)
}

func TestDecodeNervBlocks_EmptyAndAbsent(t *testing.T) {
	t.Parallel()
	present, presentDiags := lang.DecodeNervBlocks(goldenBlocks(t, "empty.nerv.hcl", `nerv {}`))
	absent, absentDiags := lang.DecodeNervBlocks(goldenBlocks(t, "absent.nerv.hcl", `provider "github" {}`))
	if presentDiags.HasErrors() || present == nil || len(present.RequiredProviders) != 0 || len(present.RetireRules) != 0 {
		t.Fatalf("empty nerv = %#v, %v", present, presentDiags)
	}
	if absent != nil || len(absentDiags) != 0 {
		t.Fatalf("absent nerv = %#v, %v", absent, absentDiags)
	}
}

func TestDecodeNervBlocks_IgnoresGoldenMetadata(t *testing.T) {
	t.Parallel()
	const filename = "metadata.nerv.hcl"
	const src = `nerv {
  depends_on = []
  precondition {}
  retire "done" {
    on = true
    for_each = {}
    dynamic "ignored" {}
  }
}
`
	header, diags := lang.DecodeNervBlocks(goldenBlocks(t, filename, src))
	if diags.HasErrors() || header == nil || len(header.RetireRules) != 1 {
		t.Fatalf("want one retire rule, got %#v; diagnostics: %v", header, diags)
	}
	rule := header.RetireRules[0]
	if rule.Reason != "done" {
		t.Errorf("retire reason = %q, want done", rule.Reason)
	}
	requireExpressionValue(t, rule.OnExpr, cty.True)
}

func TestDecodeNervBlocks_RejectsInvalidHeaders(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct{ name, src string }{
		{"duplicate header", "nerv {}\nnerv {}"},
		{"labeled header", `nerv "x" {}`},
		{"unknown header attribute", `nerv { extra = true }`},
		{"unknown header block", inNerv(`other {}`)},
		{"duplicate required_providers", inNerv("required_providers {}\nrequired_providers {}")},
		{"labeled required_providers", inNerv(`required_providers "x" {}`)},
		{"nested required_providers block", inNerv("required_providers {\n  github {}\n}")},
		{"duplicate retire reason", inNerv("retire \"same\" { on = true }\nretire \"same\" { on = false }")},
		{"duplicate padded retire reason", inNerv("retire \" done \" { on = true }\nretire \" done \" { on = false }")},
		{"blank retire reason", inNerv(`retire "  " { on = true }`)},
		{"missing retire reason", inNerv(`retire { on = true }`)},
		{"extra retire label", inNerv(`retire "done" "extra" { on = true }`)},
		{"missing retire on", inNerv(`retire "done" { when = true }`)},
		{"unknown retire attribute", inNerv(`retire "done" {
  on = true
  other = false
}`)},
		{"unknown retire nested block", inNerv(`retire "done" {
  on = true
  other {}
}`)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			const filename = "bad-header.nerv.hcl"
			_, ds := lang.DecodeNervBlocks(goldenBlocks(t, filename, tc.src))
			requirePositionedError(t, ds, filename)
		})
	}
}

func TestDecodeNervBlocks_RejectsInvalidRequirements(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct{ name, value string }{
		{"non-object", `"github"`},
		{"not a literal", `var.requirement`},
		{"unknown key", `{ source = "owner/repo", version = "1", extra = "value" }`},
		{"missing source", `{ version = "1" }`},
		{"missing version", `{ source = "owner/repo" }`},
		{"non-string source", `{ source = true, version = "1" }`},
		{"non-string version", `{ source = "owner/repo", version = 1 }`},
		{"null source", `{ source = null, version = "1" }`},
		{"blank source", `{ source = "  ", version = "1" }`},
		{"blank version", `{ source = "owner/repo", version = "" }`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			const filename = "bad-requirement.nerv.hcl"
			src := inNerv("required_providers {\n  github = " + tc.value + "\n}")
			_, ds := lang.DecodeNervBlocks(goldenBlocks(t, filename, src))
			requireDiagnostic(t, ds, filename, 3)
		})
	}
}

func TestDecodeNervBlocks_RejectsComputedRequirementObject(t *testing.T) {
	t.Parallel()
	const filename = "computed-requirement.nerv.hcl"
	const expr = `true ? { source = "owner/repo", version = "1" } : { source = "owner/repo", version = "2" }`
	requireExpressionValue(t, parseFixtureExpression(t, filename, expr, hcl.InitialPos), cty.ObjectVal(map[string]cty.Value{
		"source": cty.StringVal("owner/repo"), "version": cty.StringVal("1"),
	}))
	src := inNerv("required_providers {\n  github = " + expr + "\n}")
	_, diags := lang.DecodeNervBlocks(goldenBlocks(t, filename, src))
	requireDiagnostic(t, diags, filename, 3)
}

func TestDecodeProviderBlocks_RejectsInvalidProviders(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct{ name, src string }{
		{"no name", `provider {}`},
		{"blank name", `provider "  " {}`},
		{"two labels", `provider "github" "extra" {}`},
		{"empty alias", `provider "github" { alias = "" }`},
		{"blank alias", `provider "github" { alias = "  " }`},
		{"numeric alias", `provider "github" { alias = 3 }`},
		{"null alias", `provider "github" { alias = null }`},
		{"nonliteral model", `provider "github" { model = var.model }`},
		{"computed model", `provider "github" { model = "${true}" }`},
		{"blank model", `provider "github" { model = "  " }`},
		{"non-string transport", `provider "github" { transport = true }`},
		{"blank transport", `provider "github" { transport = "" }`},
		{"nested block", "provider \"github\" {\n  unknown {}\n}"},
		{"duplicate default", "provider \"github\" {}\nprovider \"github\" {}"},
		{"duplicate padded default", "provider \" github \" {}\nprovider \" github \" {}"},
		{"duplicate alias", "provider \"github\" { alias = \"secondary\" }\nprovider \"github\" { alias = \"secondary\" }"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			const filename = "bad-provider.nerv.hcl"
			_, ds := lang.DecodeProviderBlocks(goldenBlocks(t, filename, tc.src))
			requirePositionedError(t, ds, filename)
		})
	}
}

func TestDecodeProviderBlocks_RejectsComputedStrings(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct{ attr, expr, want string }{
		{"alias", `"account-${1}"`, "account-1"},
		{"model", `"pinned-${1}"`, "pinned-1"},
		{"transport", `"poll-${1}"`, "poll-1"},
	} {
		t.Run(tc.attr, func(t *testing.T) {
			t.Parallel()
			const filename = "computed-provider.nerv.hcl"
			requireExpressionValue(t, parseFixtureExpression(t, filename, tc.expr, hcl.InitialPos), cty.StringVal(tc.want))
			src := `provider "github" { ` + tc.attr + " = " + tc.expr + " }"
			_, diags := lang.DecodeProviderBlocks(goldenBlocks(t, filename, src))
			requireDiagnostic(t, diags, filename, 1)
		})
	}
}

func TestDecodeHeaderBlocks_PreservesLiteralLabels(t *testing.T) {
	t.Parallel()
	const filename = "literal-labels.nerv.hcl"
	const src = `nerv {
  retire "done" { on = true }
  retire " done " { on = false }
}
provider "github" {}
provider " github " {}
`
	blocks := goldenBlocks(t, filename, src)
	nerv, nervDiags := lang.DecodeNervBlocks(blocks)
	providers, providerDiags := lang.DecodeProviderBlocks(blocks)
	if nervDiags.HasErrors() || providerDiags.HasErrors() {
		t.Fatalf("unexpected diagnostics: nerv = %v; provider = %v", nervDiags, providerDiags)
	}
	if nerv == nil || len(nerv.RetireRules) != 2 {
		t.Fatalf("retire rules = %#v", nerv)
	}
	if nerv.RetireRules[0].Reason != "done" || nerv.RetireRules[1].Reason != " done " {
		t.Errorf("retire reasons = %q, %q; want literal labels", nerv.RetireRules[0].Reason, nerv.RetireRules[1].Reason)
	}
	if len(providers) != 2 || providers[0].Name != "github" || providers[1].Name != " github " {
		t.Fatalf("providers = %#v; want literal names", providers)
	}
	if providers[0].Address() == providers[1].Address() {
		t.Errorf("distinct provider labels collapsed to address %q", providers[0].Address())
	}
}

func TestPartitionHeaderBlocks_GoldenInitConfigHandoff(t *testing.T) {
	t.Parallel()
	const filename = "handoff.nerv.hcl"
	const src = `nerv {}
provider "github" {}
provider "github" { alias = "secondary" }
locals {
  a = 1
}
`
	loaded, loadDiags, err := lang.LoadSourceBytes(filename, []byte(src))
	requireLoaded(t, loadDiags, err)
	if len(loaded.Blocks) != 4 {
		t.Fatalf("loaded %d blocks, want 4", len(loaded.Blocks))
	}
	raw := slices.Clone(loaded.Blocks)

	dagBlocks, headerBlocks := lang.PartitionHeaderBlocks(loaded.Blocks)
	if !slices.Equal(loaded.Blocks, raw) {
		t.Fatal("partition mutated the raw loader block stream")
	}
	if len(headerBlocks) != 3 {
		t.Fatalf("header blocks = %d, want 3", len(headerBlocks))
	}
	nerv, nervDiags := lang.DecodeNervBlocks(headerBlocks)
	providers, providerDiags := lang.DecodeProviderBlocks(headerBlocks)
	if nervDiags.HasErrors() || providerDiags.HasErrors() || nerv == nil || len(providers) != 2 {
		t.Fatalf("header decode failed: nerv = %#v (%v); providers = %#v (%v)", nerv, nervDiags, providers, providerDiags)
	}
	if providers[0].Address() != "provider.github" || providers[1].Address() != "provider.github.secondary" {
		t.Fatalf("provider addresses = %q, %q", providers[0].Address(), providers[1].Address())
	}
	if len(dagBlocks) != 1 {
		t.Fatalf("DAG blocks = %d, want 1", len(dagBlocks))
	}
	local := requireBlock(t, dagBlocks, 0, "local", "", "a")
	value := local.Attributes()["value"]
	if value == nil {
		t.Fatal("normalized local is missing its value attribute")
	}
	requireExpressionValue(t, value.Expr, cty.NumberIntVal(1))

	cfg := lang.NewBaseConfig(t.Context(), t.TempDir(), nil)
	if err := golden.InitConfig(cfg, dagBlocks); err != nil {
		t.Fatalf("golden.InitConfig failed on header-free DAG input: %v", err)
	}
	if !slices.Equal(loaded.Blocks, raw) {
		t.Fatal("golden.InitConfig mutated the raw loader block stream")
	}
}

func inNerv(body string) string { return "nerv {\n" + body + "\n}\n" }

func goldenBlocks(t *testing.T, filename, src string) []*golden.HclBlock {
	t.Helper()
	parsed, syntaxDiags := hclsyntax.ParseConfig([]byte(src), filename, hcl.InitialPos)
	written, writeDiags := hclwrite.ParseConfig([]byte(src), filename, hcl.InitialPos)
	if syntaxDiags.HasErrors() || writeDiags.HasErrors() {
		t.Fatalf("fixture must parse: %v, %v", syntaxDiags, writeDiags)
	}
	body, ok := parsed.Body.(*hclsyntax.Body)
	if !ok || len(body.Blocks) == 0 || len(body.Blocks) != len(written.Body().Blocks()) {
		t.Fatalf("expected matching HCL block fixtures: %T", parsed.Body)
	}
	return golden.AsHclBlocks(body.Blocks, written.Body().Blocks())
}

func requirePositionedError(t *testing.T, ds hcl.Diagnostics, filename string) {
	t.Helper()
	for _, d := range ds {
		if d.Severity == hcl.DiagError && d.Subject != nil && d.Subject.Filename == filename && d.Subject.Start.Line > 0 {
			return
		}
	}
	t.Fatalf("no positioned error for %s in %v", filename, ds)
}

func requireRangeAt(t *testing.T, r hcl.Range, file string, line int) {
	t.Helper()
	if r.Filename != file || r.Start.Line != line || r.End.Byte <= r.Start.Byte {
		t.Errorf("range = %#v, want nonempty range at %s:%d", r, file, line)
	}
}

func requireExpression(t *testing.T, expr hcl.Expression, file, src, want string) {
	t.Helper()
	if expr == nil {
		t.Fatalf("missing expression %q", want)
	}
	r := expr.Range()
	if r.Filename != file || r.Start.Byte < 0 || r.End.Byte <= r.Start.Byte || r.End.Byte > len(src) {
		t.Fatalf("invalid source range for %q: %#v", want, r)
	}
	if got := src[r.Start.Byte:r.End.Byte]; got != want {
		t.Fatalf("expression = %q, want %q", got, want)
	}
	native := parseFixtureExpression(t, file, want, r.Start)
	if got, expected := expr.Variables(), native.Variables(); !slices.EqualFunc(got, expected, func(a, b hcl.Traversal) bool {
		return reflect.DeepEqual(a, b)
	}) {
		t.Errorf("expression %q: traversals = %#v, want %#v", want, got, expected)
	}
}

func parseFixtureExpression(t *testing.T, file, src string, start hcl.Pos) hcl.Expression {
	t.Helper()
	expr, diags := hclsyntax.ParseExpression([]byte(src), file, start)
	if diags.HasErrors() {
		t.Fatalf("invalid HCL expression fixture %q: %v", src, diags)
	}
	return expr
}

func requireExpressionValue(t *testing.T, expr hcl.Expression, want cty.Value) {
	t.Helper()
	if expr == nil {
		t.Fatalf("missing expression for %v", want)
	}
	if got, diags := expr.Value(nil); diags.HasErrors() || !got.RawEquals(want) {
		t.Fatalf("expression value = %v, diagnostics = %v; want %v", got, diags, want)
	}
}

func TestLangLoader_Adversarial(t *testing.T) {
	// Probe 1: siblings share a block stream, and Register/Lookup/Clone interleave on a registry.
	// Probe 2: schema kind key isolation, same-key registration contention, and module header collisions.
	// Probe 3: repeat disk loads after a file change and compare syntax diagnostics to hclsyntax directly.
	// Probe 4: a malformed file contributes zero blocks; failed schema registration leaves existing state intact.
	// Probe 5: real on-disk HCL and memory entrypoints agree on alias and raw expression semantics.
	t.Parallel()
	t.Run("sibling decoders and provider address keys", adversarialSiblingDecoders)
	t.Run("header collisions across files", adversarialModuleHeaderCollisions)
	t.Run("concurrent registry and schema keys", adversarialRegistryKeys)
	t.Run("concurrent writers contend for one schema key", adversarialConcurrentDuplicateSchema)
	t.Run("syntax rollback and reload", adversarialSyntaxRollback)
	t.Run("invalid schema write leaves registered state intact", adversarialRegistryRollback)
	t.Run("disk and memory provider assembly", adversarialSourceSeams)
}

func adversarialSiblingDecoders(t *testing.T) {
	t.Parallel()
	const src = `provider "github" { alias = "secondary" }
nerv {}
provider "github" {}
provider "other" { alias = "secondary" }
`
	blocks := goldenBlocks(t, "aliases.nerv.hcl", src)
	head1, hd1 := lang.DecodeNervBlocks(blocks)
	providers1, pd1 := lang.DecodeProviderBlocks(blocks)
	providers2, pd2 := lang.DecodeProviderBlocks(blocks)
	head2, hd2 := lang.DecodeNervBlocks(blocks)
	if hd1.HasErrors() || hd2.HasErrors() || pd1.HasErrors() || pd2.HasErrors() || head1 == nil || !reflect.DeepEqual(head1, head2) {
		t.Fatalf("sibling decoders disagree: %v; %v; %v; %v", hd1, hd2, pd1, pd2)
	}
	if !reflect.DeepEqual(providers1, providers2) {
		t.Fatal("a sibling decoder changed the provider results")
	}
	want := []string{"provider.github.secondary", "provider.github", "provider.other.secondary"}
	var got []string
	for _, p := range providers1 {
		got = append(got, p.Address())
	}
	slices.Sort(got)
	slices.Sort(want)
	if !slices.Equal(got, want) {
		t.Fatalf("addresses = %v, want %v", got, want)
	}
	if len(blocks) != 4 {
		t.Fatalf("original block count = %d", len(blocks))
	}
	requireBlock(t, blocks, 0, "provider", "github")
	requireBlock(t, blocks, 1, "nerv")
	requireBlock(t, blocks, 2, "provider", "github")
	requireBlock(t, blocks, 3, "provider", "other")
}

func adversarialModuleHeaderCollisions(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	last := writeSource(t, dir, "z.nerv.hcl", `nerv {}
provider "github" { alias = "enterprise" }
`)
	first := writeSource(t, dir, "a.nerv.hcl", `nerv {}
provider "github" { alias = "secondary" }
provider "github.enterprise" {}
`)
	middle := writeSource(t, dir, "m.nerv.hcl", `nerv {}
provider "github" { alias = "secondary" }
`)
	for _, file := range []lang.SourceFile{first, middle, last} {
		goldenBlocks(t, file.Path, string(file.Source))
	}
	loaded, loadDiags, err := lang.LoadDirectory(t.Context(), dir)
	_, nervDiags := lang.DecodeNervBlocks(loaded.Blocks)
	_, providerDiags := lang.DecodeProviderBlocks(loaded.Blocks)
	if err != nil || len(loadDiags) != 0 {
		t.Fatalf("want a clean directory load: %v; diagnostics: %v", err, loadDiags)
	}
	if !reflect.DeepEqual(loaded.Files, []lang.SourceFile{first, middle, last}) {
		t.Fatalf("wrong source order: %#v", loaded.Files)
	}
	requireDiagnostic(t, nervDiags, middle.Path, 1)
	requireDiagnostic(t, nervDiags, last.Path, 1)
	requireDiagnostic(t, providerDiags, middle.Path, 2) // Same name and alias.
	requireDiagnostic(t, providerDiags, last.Path, 2)   // Distinct tuples, same provider.github.enterprise address.
}

func adversarialRegistryKeys(t *testing.T) {
	t.Parallel()
	reg := lang.NewSchemaRegistry()
	signal := exampleSchema()
	initialErr := reg.Register(signal)
	judge := exampleSchema()
	asJudge(&judge)
	judge.Outputs["answer"] = cty.Number
	task := exampleSchema()
	asTask(&task, 120*time.Second)
	reflex := exampleSchema()
	reflex.Kind, reflex.Idempotency = lang.KindReflex, spi.IdempotencyIdempotent
	peers := []lang.BlockSchema{judge, task, reflex}
	errs := make([]error, len(peers))
	snapshots := make([]*lang.SchemaRegistry, len(peers))
	foundSignal := make([]bool, len(peers))
	var workers sync.WaitGroup
	start := make(chan struct{})
	for i, schema := range peers {
		workers.Go(func() {
			<-start
			errs[i] = reg.Register(schema)
			_, foundSignal[i] = reg.Lookup(signal.Kind, signal.TypeName)
			snapshots[i] = reg.Clone()
		})
	}
	close(start)
	workers.Wait()
	if initialErr != nil {
		t.Fatal(initialErr)
	}
	requireSchema(t, reg, signal)
	for i, schema := range peers {
		if errs[i] != nil || !foundSignal[i] || snapshots[i] == nil {
			t.Fatalf("write or read failed for %s: %v, signal present = %t", schema.Kind, errs[i], foundSignal[i])
		}
		requireSchema(t, reg, schema)
		requireSchema(t, snapshots[i], signal)
		requireSchema(t, snapshots[i], schema)
	}
}

func adversarialConcurrentDuplicateSchema(t *testing.T) {
	t.Parallel()
	for round := range 16 {
		t.Run(fmt.Sprintf("round %d", round+1), contendForSchemaKey)
	}
}

func contendForSchemaKey(t *testing.T) {
	const candidates = 8
	reg := lang.NewSchemaRegistry()
	var schemas [candidates]lang.BlockSchema
	var errs [candidates]error
	var ready, workers sync.WaitGroup
	ready.Add(candidates)
	start := make(chan struct{})
	for i := range schemas {
		schema := exampleSchema()
		field := fmt.Sprintf("candidate_%d", i)
		schema.Attributes[field] = lang.AttrSchema{Name: field, Type: cty.Bool}
		schema.Outputs[field] = cty.Number
		schemas[i] = schema
		workers.Go(func() {
			ready.Done()
			<-start
			errs[i] = reg.Register(schema)
		})
	}
	ready.Wait()
	close(start)
	workers.Wait()
	winner := -1
	for i, err := range errs {
		switch {
		case err == nil && winner == -1:
			winner = i
		case err == nil:
			t.Fatalf("candidates %d and %d both registered the same key", winner, i)
		case !errors.Is(err, lang.ErrDuplicateSchema):
			t.Fatalf("candidate %d: got %v, want ErrDuplicateSchema", i, err)
		}
	}
	if winner == -1 {
		t.Fatal("no candidate registered the schema")
	}
	requireSchema(t, reg, schemas[winner])
}

func adversarialSyntaxRollback(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	good := writeSource(t, dir, "a.nerv.hcl", `provider "first" {}`)
	bad := writeSource(t, dir, "m.nerv.hcl", `provider "must_not_escape" {}
locals {
  a = 1
  a = 2
}
`)
	last := writeSource(t, dir, "z.nerv.hcl", `provider "last" {}`)
	_, parserDiags := hclsyntax.ParseConfig(bad.Source, bad.Path, hcl.InitialPos)
	if !parserDiags.HasErrors() {
		t.Fatal("expected syntax parser errors from the malformed fixture")
	}
	before, beforeDiags, beforeErr := lang.LoadDirectory(t.Context(), dir)
	memoryBefore, memoryDiags, memoryErr := lang.LoadSourceBytes(bad.Path, bad.Source)
	writeSource(t, dir, "m.nerv.hcl", `provider "fixed" {}`)
	after, afterDiags, afterErr := lang.LoadDirectory(t.Context(), dir)
	if beforeErr != nil || memoryErr != nil || !reflect.DeepEqual(beforeDiags, parserDiags) || !reflect.DeepEqual(memoryDiags, parserDiags) {
		t.Fatalf("want exactly syntax diagnostics %v; disk = %v, %v; memory = %v, %v", parserDiags, beforeErr, beforeDiags, memoryErr, memoryDiags)
	}
	if len(before.Blocks) != 2 || len(memoryBefore.Blocks) != 0 {
		t.Fatalf("expected disk to omit only malformed-file blocks and memory to omit all: %d, %d", len(before.Blocks), len(memoryBefore.Blocks))
	}
	if b := requireBlock(t, before.Blocks, 0, "provider", "first"); b.TypeRange.Filename != good.Path {
		t.Errorf("first block range = %v", b.TypeRange)
	}
	if b := requireBlock(t, before.Blocks, 1, "provider", "last"); b.TypeRange.Filename != last.Path {
		t.Errorf("last block range = %v", b.TypeRange)
	}
	requireLoaded(t, afterDiags, afterErr)
	if len(after.Blocks) != 3 {
		t.Fatalf("repaired directory has %d blocks, want three", len(after.Blocks))
	}
	requireBlock(t, after.Blocks, 0, "provider", "first")
	requireBlock(t, after.Blocks, 1, "provider", "fixed")
	requireBlock(t, after.Blocks, 2, "provider", "last")
}

func adversarialRegistryRollback(t *testing.T) {
	t.Parallel()
	reg := lang.NewSchemaRegistry()
	want := exampleSchema()
	validErr := reg.Register(want)
	invalid := exampleSchema()
	invalid.Execution = ""
	invalid.Outputs["answer"] = cty.Bool
	invalidErr := reg.Register(invalid)
	snapshot := reg.Clone()
	if validErr != nil || invalidErr == nil || errors.Is(invalidErr, lang.ErrDuplicateSchema) {
		t.Fatalf("valid register = %v; invalid replacement = %v, want validation error", validErr, invalidErr)
	}
	requireSchema(t, reg, want)
	requireSchema(t, snapshot, want)
}

func adversarialSourceSeams(t *testing.T) {
	t.Parallel()
	const src = `provider "github" {
  alias      = "二次"
  model      = "jev-2026-11-03"
  transport  = "poll"
  token_ref  = secret.github_pat.ref
  optional   = null
  for_each   = {}
  depends_on = []
  precondition {}
  dynamic "ignored" {}
}
`
	dir := t.TempDir()
	f := writeSource(t, dir, "設定 space.nerv.hcl", src)
	goldenBlocks(t, f.Path, src) // Verify the fixture independently of the two production entrypoints.
	disk, diskDiags, diskErr := lang.LoadDirectory(t.Context(), dir)
	mem, memDiags, memErr := lang.LoadSourceBytes(f.Path, f.Source)
	diskProviders, diskDecode := lang.DecodeProviderBlocks(disk.Blocks)
	memProviders, memDecode := lang.DecodeProviderBlocks(mem.Blocks)
	requireLoaded(t, diskDiags, diskErr)
	requireLoaded(t, memDiags, memErr)
	for _, result := range []struct {
		ps []lang.ProviderBlock
		ds hcl.Diagnostics
	}{{diskProviders, diskDecode}, {memProviders, memDecode}} {
		if result.ds.HasErrors() || len(result.ps) != 1 {
			t.Fatalf("provider decode = %#v, %v", result.ps, result.ds)
		}
		p := result.ps[0]
		if p.Name != "github" || p.Alias != "二次" || p.Address() != "provider.github.二次" || p.Model != "jev-2026-11-03" || p.Transport != "poll" {
			t.Errorf("provider fields = %#v", p)
		}
		requireRangeAt(t, p.Range, f.Path, 1)
		if len(p.Attributes) != 2 {
			t.Errorf("want only raw provider attributes, got %#v", p.Attributes)
		}
		requireExpression(t, p.Attributes["token_ref"], f.Path, src, "secret.github_pat.ref")
		requireExpression(t, p.Attributes["optional"], f.Path, src, "null")
		requireExpressionValue(t, p.Attributes["optional"], cty.NullVal(cty.DynamicPseudoType))
	}
}
