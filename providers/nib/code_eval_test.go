package nibprovider_test

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"go/parser"
	"go/token"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/lonegunmanb/nerv/pkg/plugin"
	nibprovider "github.com/lonegunmanb/nerv/providers/nib"
	"github.com/zclconf/go-cty/cty"
)

func TestCodeEval_Adversarial(t *testing.T) {
	t.Parallel()
	t.Run("probe1_parse_defaults_and_validation", testCodeEvalParseAndValidation)
	t.Run("probe1_cache_key_determinism_and_sensitivity", testCodeEvalCacheKey)
	t.Run("probe1_schemas_registered", testCodeEvalSchemas)
	t.Run("probe5_static_imports", testCodeEvalStaticImports)
}

func testCodeEvalParseAndValidation(t *testing.T) {
	t.Parallel()
	goPayload := marshalCodeEvalSpec(t, nibprovider.CodeEvalSpec{
		Code:             "package main\n\nfunc main() {}\n",
		GoMod:            "module example.com/eval\n\ngo 1.24\n",
		GoSum:            "example.com/dep v1.0.0 h1:abc\n",
		ToolchainVersion: "go1.24.0",
	})
	goSpec, err := nibprovider.ParseCodeEvalSpec(nibprovider.TaskGoEval, goPayload)
	if err != nil {
		t.Fatalf("ParseCodeEvalSpec(go) error = %v", err)
	}
	if goSpec.Lang != nibprovider.EvalLangGo || goSpec.TargetTriple != nibprovider.DefaultEvalTargetTriple || goSpec.Profile != "" {
		t.Fatalf("normalized go spec = %+v", goSpec)
	}

	rustPayload := marshalCodeEvalSpec(t, nibprovider.CodeEvalSpec{
		Code:             "fn main() { println!(\"ok\"); }\n",
		CargoToml:        "[package]\nname = \"eval\"\nversion = \"0.1.0\"\n",
		CargoLock:        "version = 3\n",
		ToolchainVersion: "1.82.0",
	})
	rustSpec, err := nibprovider.ParseCodeEvalSpec(nibprovider.TaskRustEval, rustPayload)
	if err != nil {
		t.Fatalf("ParseCodeEvalSpec(rust) error = %v", err)
	}
	if rustSpec.Lang != nibprovider.EvalLangRust || rustSpec.Profile != nibprovider.DefaultRustEvalProfile || rustSpec.TargetTriple != nibprovider.DefaultEvalTargetTriple {
		t.Fatalf("normalized rust spec = %+v", rustSpec)
	}

	matchingLang := marshalCodeEvalSpec(t, nibprovider.CodeEvalSpec{
		Lang:             "go",
		Code:             "package main\n",
		ToolchainVersion: "go1.24.0",
	})
	if _, err := nibprovider.ParseCodeEvalSpec(nibprovider.TaskGoEval, matchingLang); err != nil {
		t.Fatalf("ParseCodeEvalSpec(matching explicit lang) error = %v", err)
	}

	reverseGo := marshalCodeEvalSpec(t, nibprovider.CodeEvalSpec{
		Lang:             "rust",
		Code:             "package main\n",
		ToolchainVersion: "go1.24.0",
	})
	if _, err := nibprovider.ParseCodeEvalSpec(nibprovider.TaskGoEval, reverseGo); err == nil {
		t.Fatal("ParseCodeEvalSpec accepted reverse lang mismatch")
	}
	reverseRust := marshalCodeEvalSpec(t, nibprovider.CodeEvalSpec{
		Lang:             "go",
		Code:             "fn main() {}\n",
		ToolchainVersion: "1.82.0",
	})
	if _, err := nibprovider.ParseCodeEvalSpec(nibprovider.TaskRustEval, reverseRust); err == nil {
		t.Fatal("ParseCodeEvalSpec accepted reverse rust lang mismatch")
	}

	invalidCases := []struct {
		name     string
		taskType string
		payload  []byte
	}{
		{
			name:     "go_with_cargo_manifest",
			taskType: nibprovider.TaskGoEval,
			payload: marshalCodeEvalSpec(t, nibprovider.CodeEvalSpec{
				Code: "package main\n", CargoToml: "[package]\n", ToolchainVersion: "go1.24.0",
			}),
		},
		{
			name:     "go_with_cargo_lock",
			taskType: nibprovider.TaskGoEval,
			payload: marshalCodeEvalSpec(t, nibprovider.CodeEvalSpec{
				Code: "package main\n", CargoLock: "version = 3\n", ToolchainVersion: "go1.24.0",
			}),
		},
		{
			name:     "rust_with_go_manifest",
			taskType: nibprovider.TaskRustEval,
			payload: marshalCodeEvalSpec(t, nibprovider.CodeEvalSpec{
				Code: "fn main() {}\n", GoMod: "module example.com/eval\n", ToolchainVersion: "1.82.0",
			}),
		},
		{
			name:     "rust_with_go_sum",
			taskType: nibprovider.TaskRustEval,
			payload: marshalCodeEvalSpec(t, nibprovider.CodeEvalSpec{
				Code: "fn main() {}\n", GoSum: "example.com/dep v1.0.0 h1:abc\n", ToolchainVersion: "1.82.0",
			}),
		},
		{
			name:     "empty_code",
			taskType: nibprovider.TaskGoEval,
			payload: marshalCodeEvalSpec(t, nibprovider.CodeEvalSpec{
				ToolchainVersion: "go1.24.0",
			}),
		},
		{
			name:     "oversized_code",
			taskType: nibprovider.TaskGoEval,
			payload: marshalCodeEvalSpec(t, nibprovider.CodeEvalSpec{
				Code: strings.Repeat("x", 256*1024+1), ToolchainVersion: "go1.24.0",
			}),
		},
		{
			name:     "floating_latest",
			taskType: nibprovider.TaskGoEval,
			payload: marshalCodeEvalSpec(t, nibprovider.CodeEvalSpec{
				Code: "package main\n", ToolchainVersion: "latest",
			}),
		},
		{
			name:     "floating_suffix_latest",
			taskType: nibprovider.TaskRustEval,
			payload: marshalCodeEvalSpec(t, nibprovider.CodeEvalSpec{
				Code: "fn main() {}\n", ToolchainVersion: "1.82.0-latest",
			}),
		},
		{
			name:     "wildcard_toolchain",
			taskType: nibprovider.TaskRustEval,
			payload: marshalCodeEvalSpec(t, nibprovider.CodeEvalSpec{
				Code: "fn main() {}\n", ToolchainVersion: "1.82.*",
			}),
		},
		{
			name:     "invalid_rust_profile",
			taskType: nibprovider.TaskRustEval,
			payload: marshalCodeEvalSpec(t, nibprovider.CodeEvalSpec{
				Code: "fn main() {}\n", ToolchainVersion: "1.82.0", Profile: "bench",
			}),
		},
	}
	for _, testCase := range invalidCases {
		testCase := testCase
		t.Run(testCase.name, func(t *testing.T) {
			t.Parallel()
			if _, err := nibprovider.ParseCodeEvalSpec(testCase.taskType, testCase.payload); err == nil {
				t.Fatalf("ParseCodeEvalSpec(%s) accepted invalid payload", testCase.name)
			}
		})
	}

	release := marshalCodeEvalSpec(t, nibprovider.CodeEvalSpec{
		Code: "fn main() {}\n", ToolchainVersion: "1.82.0", Profile: "release",
	})
	releaseSpec, err := nibprovider.ParseCodeEvalSpec(nibprovider.TaskRustEval, release)
	if err != nil || releaseSpec.Profile != "release" {
		t.Fatalf("ParseCodeEvalSpec(release) = %+v, err = %v", releaseSpec, err)
	}
}

func testCodeEvalCacheKey(t *testing.T) {
	t.Parallel()
	lf := nibprovider.CodeEvalSpec{
		Lang:             nibprovider.EvalLangGo,
		Code:             "package main\n\nfunc main() {}\n",
		GoMod:            "module example.com/eval\n\ngo 1.24\n",
		GoSum:            "example.com/dep v1.0.0 h1:abc\n",
		ToolchainVersion: "go1.24.0",
		TargetTriple:     nibprovider.DefaultEvalTargetTriple,
	}
	crlf := lf
	crlf.Code = strings.ReplaceAll(lf.Code, "\n", "\r\n")
	crlf.GoMod = strings.ReplaceAll(lf.GoMod, "\n", "\r\n")
	crlf.GoSum = strings.ReplaceAll(lf.GoSum, "\n", "\r\n")

	lfKey, err := nibprovider.ComputeBuildCacheKey(lf)
	if err != nil {
		t.Fatalf("ComputeBuildCacheKey(LF) error = %v", err)
	}
	crlfKey, err := nibprovider.ComputeBuildCacheKey(crlf)
	if err != nil {
		t.Fatalf("ComputeBuildCacheKey(CRLF) error = %v", err)
	}
	if lfKey != crlfKey {
		t.Fatalf("CRLF/LF keys differ: %q != %q", lfKey, crlfKey)
	}
	if !strings.HasPrefix(lfKey, "eval-") || len(lfKey) != len("eval-")+64 {
		t.Fatalf("cache key = %q, want eval- plus 64 hex chars", lfKey)
	}
	if want := expectedEvalCacheKey(t, lf); lfKey != want {
		t.Fatalf("cache key = %q, want canonical formula %q", lfKey, want)
	}

	variants := []nibprovider.CodeEvalSpec{lf, lf, lf, lf, lf}
	variants[0].Code += "\n"
	variants[1].GoMod += "\n"
	variants[2].GoSum += "\n"
	variants[3].ToolchainVersion = "go1.24.1"
	variants[4].TargetTriple = "darwin/arm64"
	for index, variant := range variants {
		key, err := nibprovider.ComputeBuildCacheKey(variant)
		if err != nil {
			t.Fatalf("ComputeBuildCacheKey(variant %d) error = %v", index, err)
		}
		if key == lfKey {
			t.Fatalf("variant %d did not change cache key", index)
		}
	}

	rustBase := nibprovider.CodeEvalSpec{
		Lang:             nibprovider.EvalLangRust,
		Code:             "fn main() {}\n",
		CargoToml:        "[package]\nname = \"eval\"\nversion = \"0.1.0\"\n",
		CargoLock:        "version = 3\n",
		ToolchainVersion: "1.82.0",
		Profile:          "dev",
		TargetTriple:     nibprovider.DefaultEvalTargetTriple,
	}
	rustKey, err := nibprovider.ComputeBuildCacheKey(rustBase)
	if err != nil {
		t.Fatalf("ComputeBuildCacheKey(rust) error = %v", err)
	}
	for name, mutate := range map[string]func(*nibprovider.CodeEvalSpec){
		"cargo_toml": func(spec *nibprovider.CodeEvalSpec) { spec.CargoToml += "\n" },
		"cargo_lock": func(spec *nibprovider.CodeEvalSpec) { spec.CargoLock += "\n" },
		"profile":    func(spec *nibprovider.CodeEvalSpec) { spec.Profile = "release" },
	} {
		variant := rustBase
		mutate(&variant)
		key, err := nibprovider.ComputeBuildCacheKey(variant)
		if err != nil {
			t.Fatalf("ComputeBuildCacheKey(rust %s) error = %v", name, err)
		}
		if key == rustKey {
			t.Fatalf("rust %s change did not alter cache key", name)
		}
	}
}

func testCodeEvalSchemas(t *testing.T) {
	t.Parallel()
	schemas := nibprovider.NewProvider().Schemas()
	want := map[string]struct {
		attrs map[string]bool
	}{
		nibprovider.TaskGoEval: {
			attrs: map[string]bool{"code": true, "toolchain_version": true, "go_mod": true, "go_sum": true, "target_triple": true, "input": true},
		},
		nibprovider.TaskRustEval: {
			attrs: map[string]bool{"code": true, "toolchain_version": true, "cargo_toml": true, "cargo_lock": true, "profile": true, "target_triple": true, "input": true},
		},
	}
	for _, schema := range schemas {
		spec, ok := want[schema.TypeName]
		if !ok {
			continue
		}
		delete(want, schema.TypeName)
		if schema.Kind != plugin.KindTask || schema.Provider != nibprovider.ProviderName || schema.Execution != plugin.ExecutionComplexOffload {
			t.Fatalf("schema %q metadata = %+v", schema.TypeName, schema)
		}
		if schema.MaxTimeout != 120*time.Second {
			t.Fatalf("schema %q max timeout = %s, want 120s", schema.TypeName, schema.MaxTimeout)
		}
		if len(schema.Attributes) != len(spec.attrs) {
			t.Fatalf("schema %q attributes = %v", schema.TypeName, schema.Attributes)
		}
		for name := range spec.attrs {
			attr, exists := schema.Attributes[name]
			if !exists {
				t.Fatalf("schema %q missing attribute %q", schema.TypeName, name)
			}
			if (name == "code" || name == "toolchain_version") && !attr.Required {
				t.Fatalf("schema %q attribute %q must be required", schema.TypeName, name)
			}
		}
		if resultType, exists := schema.Outputs["result"]; !exists || !resultType.Equals(cty.DynamicPseudoType) {
			t.Fatalf("schema %q result output = %v", schema.TypeName, schema.Outputs["result"])
		}
	}
	if len(want) != 0 {
		t.Fatalf("missing code-evaluation schemas: %v", want)
	}
}

func testCodeEvalStaticImports(t *testing.T) {
	t.Parallel()
	file, err := parser.ParseFile(token.NewFileSet(), "code_eval.go", nil, parser.ImportsOnly)
	if err != nil {
		t.Fatalf("parse code_eval.go: %v", err)
	}
	for _, imp := range file.Imports {
		path, err := strconv.Unquote(imp.Path.Value)
		if err != nil {
			t.Fatalf("unquote import %s: %v", imp.Path.Value, err)
		}
		if path == "os/exec" || isForbiddenNibImport(path) {
			t.Fatalf("providers/nib/code_eval.go imports forbidden package %q", path)
		}
	}
}

func marshalCodeEvalSpec(t *testing.T, spec nibprovider.CodeEvalSpec) []byte {
	t.Helper()
	raw, err := json.Marshal(spec)
	if err != nil {
		t.Fatalf("marshal CodeEvalSpec: %v", err)
	}
	return raw
}

func expectedEvalCacheKey(t *testing.T, spec nibprovider.CodeEvalSpec) string {
	t.Helper()
	normalize := func(value string) string {
		value = strings.ReplaceAll(value, "\r\n", "\n")
		return strings.ReplaceAll(value, "\r", "\n")
	}
	hash := func(value string) string {
		sum := sha256.Sum256([]byte(normalize(value)))
		return hex.EncodeToString(sum[:])
	}
	manifest, lock := spec.GoMod, spec.GoSum
	if spec.Lang == nibprovider.EvalLangRust {
		manifest, lock = spec.CargoToml, spec.CargoLock
	}
	material := struct {
		Lang             string `json:"lang"`
		CodeSHA256       string `json:"code_sha256"`
		ManifestSHA256   string `json:"manifest_sha256"`
		LockSHA256       string `json:"lock_sha256"`
		TargetTriple     string `json:"target_triple"`
		ToolchainVersion string `json:"toolchain_version"`
		Profile          string `json:"profile"`
	}{
		Lang:             spec.Lang,
		CodeSHA256:       hash(spec.Code),
		ManifestSHA256:   hash(manifest),
		LockSHA256:       hash(lock),
		TargetTriple:     spec.TargetTriple,
		ToolchainVersion: spec.ToolchainVersion,
		Profile:          spec.Profile,
	}
	canonical, err := json.Marshal(material)
	if err != nil {
		t.Fatalf("marshal canonical cache key material: %v", err)
	}
	sum := sha256.Sum256(canonical)
	return "eval-" + hex.EncodeToString(sum[:])
}

func isForbiddenNibImport(path string) bool {
	return path == "github.com/lonegunmanb/nib" ||
		strings.HasPrefix(path, "github.com/lonegunmanb/nib/") ||
		path == "github.com/lonegunmanb/sofa/nib" ||
		strings.HasPrefix(path, "github.com/lonegunmanb/sofa/nib/") ||
		path == "github.com/lonegunmanb/nerv/adapters/nib" ||
		strings.HasPrefix(path, "github.com/lonegunmanb/nerv/adapters/nib/")
}
