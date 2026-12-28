package qualityscope_test

import (
	"slices"
	"testing"

	"github.com/lonegunmanb/nerv/scripts/qualityscope"
)

func TestSelect(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name    string
		changed []string
		want    qualityscope.Selection
	}{
		{"nil diff", nil, qualityscope.Selection{Full: true, LintAll: true, NonDocChanged: true}},
		{"empty diff", []string{}, qualityscope.Selection{Full: true, LintAll: true, NonDocChanged: true}},
		{"documents only", []string{"docs/stage1/README.md", "specs/001/spec.md", `docs\a.md`}, qualityscope.Selection{}},
		{"lint config only", []string{".golangci.yml"}, qualityscope.Selection{LintAll: true, NonDocChanged: true, AddDirs: []string{"."}}},
		{"fixture folds to package", []string{"tools/hookspurity/testdata/src/bad.go"}, qualityscope.Selection{NonDocChanged: true, AddDirs: []string{"tools/hookspurity"}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got := qualityscope.Select(tc.changed)
			// PENDING_IMPL: scope the diff and treat missing change information as full.
			t.Skip("pending implementation in next worker")
			assertSelection(t, got, tc.want)
		})
	}
}

func TestSelectTriggers(t *testing.T) {
	t.Parallel()
	for _, path := range []string{
		"go.mod", "go.sum", ".custom-gcl.yml", "scripts/slow-test-allowlist.txt",
		"scripts/check-go-quality.go", "internal/protocol/types.go", `./internal\spi\types.go`,
	} {
		t.Run("full/"+path, func(t *testing.T) {
			t.Parallel()
			got := qualityscope.Select([]string{path})
			// PENDING_IMPL: shared gate and core changes rerun the full Go suite.
			t.Skip("pending implementation in next worker")
			if !got.Full || !got.NonDocChanged || got.RunFormalCheck {
				t.Errorf("Select(%q) = %+v; want full non-doc scope without a formal trigger", path, got)
			}
		})
	}
	for _, path := range []string{
		"contracts/actors/gate.go", "tools/specgen/main.go", "internal/tlcrunner/run.go",
		"scripts/verify-tla.go", "verification/tla/generated/Model.tla",
	} {
		t.Run("formal/"+path, func(t *testing.T) {
			t.Parallel()
			got := qualityscope.Select([]string{path})
			// PENDING_IMPL: formal changes independently trigger on-demand verification.
			t.Skip("pending implementation in next worker")
			if !got.RunFormalCheck || !got.NonDocChanged || got.Full || got.LintAll {
				t.Errorf("Select(%q) = %+v; want incremental non-doc scope with a formal trigger", path, got)
			}
		})
	}
}

func TestSelectMixedTriggers(t *testing.T) {
	t.Parallel()
	changed := []string{
		"go.mod", ".golangci.yml", "verification/tla/generated/Model.tla", "tools/slowtest/slowtest.go",
	}
	reversed := slices.Clone(changed)
	slices.Reverse(reversed)
	want := qualityscope.Selection{
		Full: true, LintAll: true, NonDocChanged: true, RunFormalCheck: true,
		AddDirs: []string{".", "verification/tla/generated", "tools/slowtest"},
	}
	for _, tc := range []struct {
		name    string
		changed []string
	}{
		{"full trigger first", changed},
		{"full trigger last", reversed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got := qualityscope.Select(tc.changed)
			// PENDING_IMPL: accumulate all trigger flags and directories regardless of path order.
			t.Skip("pending implementation in next worker")
			assertSelection(t, got, want)
		})
	}
}

func TestIsDocOnly(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		path string
		want bool
	}{
		{"README.md", true}, {`./docs\manual.txt`, true}, {"specs/001/schema.json", true},
		{".specify/memory/config.yml", true}, {".agents/examples/config.json", true},
		{"docsource/main.go", false}, {"nested/docs/generate.go", false}, {"notes.md.go", false},
	} {
		t.Run(tc.path, func(t *testing.T) {
			t.Parallel()
			got := qualityscope.IsDocOnly(tc.path)
			// PENDING_IMPL: normalize separators and match the documented prefixes and suffix.
			t.Skip("pending implementation in next worker")
			if got != tc.want {
				t.Errorf("IsDocOnly(%q) = %t; want %t", tc.path, got, tc.want)
			}
		})
	}
}

func TestQualityscope_Adversarial(t *testing.T) {
	// Probe 1: overlap planning keeps deadcode and formal checks independent of hook availability.
	// Probe 2: environment-key collision deduplicates CGO without aliasing the input buffer.
	// Probe 3: reverse graph checks exact closures over duplicate and distinct seeds, including cycles and test edges.
	// Probe 4: a deleted seed amid valid seeds requires fallback without contaminating the next call.
	// Probe 5: raw diff paths collide across spellings and fold through nested fixture directories.
	t.Parallel()
	t.Run("overlap planning", testOverlapPlanning)
	t.Run("environment-key collision", testEnvironmentKeys)
	t.Run("reverse graph", testReverseGraph)
	t.Run("deleted seed", testDeletedSeed)
	t.Run("raw diff paths", testRawDiffPaths)
}

func testOverlapPlanning(t *testing.T) {
	t.Parallel()
	present := qualityscope.PlanOverlapChecks(true)
	absent := qualityscope.PlanOverlapChecks(false)
	// PENDING_IMPL: formal lock and deadcode always run; hooks depend on availability.
	t.Skip("pending implementation in next worker")
	if want := (qualityscope.OverlapChecks{Deadcode: true, HooksPurity: true, FormalLock: true}); present != want {
		t.Errorf("PlanOverlapChecks(true) = %+v; want %+v", present, want)
	}
	if want := (qualityscope.OverlapChecks{Deadcode: true, FormalLock: true}); absent != want {
		t.Errorf("PlanOverlapChecks(false) = %+v; want %+v", absent, want)
	}
}

func testEnvironmentKeys(t *testing.T) {
	t.Parallel()
	backing := []string{"PATH=/bin", "cgo_enabled=1", "CGO_ENABLED=1", "CGO_ENABLED_EXTRA=keep", "spare-capacity sentinel"}
	input := backing[:4]
	original := slices.Clone(backing)
	got := qualityscope.PureGoEnv(input)
	fromNil := qualityscope.PureGoEnv(nil)
	// PENDING_IMPL: canonicalize the key and never write into the caller's backing array.
	t.Skip("pending implementation in next worker")
	if !slices.Equal(backing, original) {
		t.Fatalf("input backing array changed: %q; want %q", backing, original)
	}
	want := []string{"CGO_ENABLED=0", "CGO_ENABLED_EXTRA=keep", "PATH=/bin"}
	if sorted := slices.Sorted(slices.Values(got)); !slices.Equal(sorted, want) {
		t.Fatalf("PureGoEnv(input) = %q; want exactly %q in any order", got, want)
	}
	got[0] = "result mutation"
	if !slices.Equal(backing, original) {
		t.Errorf("writing to the result changed input: %q", backing)
	}
	if !slices.Equal(fromNil, []string{"CGO_ENABLED=0"}) {
		t.Errorf("PureGoEnv(nil) = %q; want only CGO_ENABLED=0", fromNil)
	}
}

func reverseGraph() []qualityscope.PackageMeta {
	return []qualityscope.PackageMeta{
		{Dir: "z/consumer", ImportPath: "example.test/repo/z/consumer", XTestImports: []string{"example.test/repo/middle"}},
		{Dir: "leaf", ImportPath: "example.test/repo/leaf", TestImports: []string{"example.test/repo/z/consumer"}},
		{Dir: "unrelated", ImportPath: "example.test/repo/unrelated", Imports: []string{"example.test/external/leaf"}},
		{Dir: "middle", ImportPath: "example.test/repo/middle", Imports: []string{"example.test/repo/leaf", "fmt"}},
		{Dir: ".", ImportPath: "example.test/repo", TestImports: []string{"example.test/repo/z/consumer"}},
	}
}

func testReverseGraph(t *testing.T) {
	t.Parallel()
	wantUnion := []string{".", "./leaf", "./middle", "./unrelated", "./z/consumer"}
	for _, tc := range []struct {
		name  string
		seeds []string
		want  []string
	}{
		{"duplicate seed", []string{"leaf", "leaf"}, []string{".", "./leaf", "./middle", "./z/consumer"}},
		{"distinct seeds", []string{"leaf", "unrelated"}, wantUnion},
		{"distinct seeds reversed", []string{"unrelated", "leaf"}, wantUnion},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got, fallback := qualityscope.ExpandReverseDeps(reverseGraph(), tc.seeds)
			// PENDING_IMPL: return the sorted, deduplicated union of all seed closures despite the cycle.
			t.Skip("pending implementation in next worker")
			if fallback || !slices.Equal(got, tc.want) {
				t.Errorf("ExpandReverseDeps with seeds %q = (%q, %t); want (%q, false)", tc.seeds, got, fallback, tc.want)
			}
		})
	}
}

func testDeletedSeed(t *testing.T) {
	t.Parallel()
	pkgs := reverseGraph()
	_, fallback := qualityscope.ExpandReverseDeps(pkgs, []string{"leaf", "deleted"})
	got, nextFallback := qualityscope.ExpandReverseDeps(pkgs, []string{"unrelated"})
	// PENDING_IMPL: missing seeds fail closed without polluting an independent request.
	t.Skip("pending implementation in next worker")
	if !fallback {
		t.Error("a valid seed must not mask a deleted seed")
	}
	if nextFallback || !slices.Equal(got, []string{"./unrelated"}) {
		t.Errorf("next ExpandReverseDeps = (%q, %t); want ([./unrelated], false)", got, nextFallback)
	}
}

func testRawDiffPaths(t *testing.T) {
	t.Parallel()
	got := qualityscope.Select([]string{
		`./tools\hookspurity\testdata\src\bad.go`,
		"tools/hookspurity/check.go", "tools/hookspurity/testdata/src/testdata/other.go",
		"tools/hookspurity-extra/check.go", `./docs\notes.txt`,
	})
	// PENDING_IMPL: fixture paths share one owner without swallowing a neighboring package.
	t.Skip("pending implementation in next worker")
	assertSelection(t, got, qualityscope.Selection{NonDocChanged: true, AddDirs: []string{"tools/hookspurity", "tools/hookspurity-extra"}})
}

func assertSelection(t *testing.T, got, want qualityscope.Selection) {
	t.Helper()
	if !slices.Equal(slices.Sorted(slices.Values(got.AddDirs)), slices.Sorted(slices.Values(want.AddDirs))) {
		t.Errorf("AddDirs = %q; want %q in any order", got.AddDirs, want.AddDirs)
	}
	if got.Full != want.Full || got.LintAll != want.LintAll || got.NonDocChanged != want.NonDocChanged || got.RunFormalCheck != want.RunFormalCheck {
		t.Errorf("selection = %+v; want %+v", got, want)
	}
}
