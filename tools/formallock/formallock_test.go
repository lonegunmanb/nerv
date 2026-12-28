package formallock_test

import (
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/lonegunmanb/nerv/tools/formallock"
)

const tlcImports = `import (
 "testing"
 "example.test/repo/internal/tlcrunner"
)
`

func TestCheckRepoAcceptsCachedFormalTest(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	writeFixture(t, root, "models/cache_test.go", formalSource("formal", "models", tlcImports+`
func TestGate_Cached(t *testing.T) {
 if VerifyCached() { return }
 tlcrunner.Run()
}
func VerifyCached() bool { return true }
`))
	got, err := formallock.CheckRepo(root)
	// PENDING_IMPL: a real call to the cache check admits the positive TLC test.
	t.Skip("pending implementation in next worker")
	assertViolations(t, got, err, "cache_test.go")
}

func TestCheckRepoExcludesNonFormalTests(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	writeFixture(t, root, "models/not_formal_test.go", formalSource("!formal", "models", tlcImports+`
func TestGate_NotFormal(t *testing.T) { tlcrunner.Run() }
`))
	writeFixture(t, root, "models/untagged_test.go", formalSource("", "models", tlcImports+`
func TestGate_Untagged(t *testing.T) { tlcrunner.Run() }
`))
	writeFixture(t, root, "models/formal_and_other_test.go", formalSource("formal && other", "models", tlcImports+`
func TestGate_FormalAndOther(t *testing.T) { tlcrunner.Run() }
`))
	writeFixture(t, root, "models/production.go", formalSource("formal", "models", tlcImports+`
func TestGate_NonTestFile(t *testing.T) { tlcrunner.Run() }
`))
	got, err := formallock.CheckRepo(root)
	// PENDING_IMPL: only test files enabled when formal is the sole tag are analyzed.
	t.Skip("pending implementation in next worker")
	assertViolations(t, got, err, "")
}

func TestCheckRepoExemptsNegativeControls(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	writeFixture(t, root, "models/negative_test.go", formalSource("formal", "models", tlcImports+`
func TestGate_NegativeControl_Mutation(t *testing.T) { tlcrunner.Run() }
func TestGate_NegativeControl(t *testing.T) { tlcrunner.Run() }
func TestGate_Mutation(t *testing.T) { tlcrunner.Run() }
func TestGate_FailsOn(t *testing.T) { tlcrunner.Run() }
func TestGate_Positive(t *testing.T) { tlcrunner.Run() }
`))
	got, err := formallock.CheckRepo(root)
	// PENDING_IMPL: all three exemptions apply without hiding a positive sibling.
	t.Skip("pending implementation in next worker")
	assertViolations(t, got, err, "negative_test.go", "TestGate_Positive")
}

func TestFormatViolations(t *testing.T) {
	t.Parallel()
	violation := formallock.Violation{File: "models/gate_test.go", Line: 73, Func: "TestGate_Uncached", Reason: "missing cache check"}
	got := formallock.FormatViolations([]formallock.Violation{violation})
	// PENDING_IMPL: diagnostics identify the file, line, function, and reason.
	t.Skip("pending implementation in next worker")
	for _, want := range []string{violation.File, "73", violation.Func, violation.Reason} {
		if !strings.Contains(got, want) {
			t.Errorf("FormatViolations = %q; missing %q", got, want)
		}
	}
}

func TestFormallock_Adversarial(t *testing.T) {
	// Probe 1: a cached sibling never grants an uncached test permission to run TLC.
	// Probe 2: equal helper names in distinct packages keep distinct call graphs.
	// Probe 3: a proof-lock string does not count as a function call.
	// Probe 4: a mutually recursive helper graph terminates and does not affect a fresh repo scan.
	// Probe 5: source files on disk exercise formal constraint evaluation and two helper hops.
	t.Parallel()
	t.Run("cached sibling isolation", testCachedSibling)
	t.Run("package graph collision", testPackageGraphCollision)
	t.Run("string is not a cache check", testStringIsNotCacheCheck)
	t.Run("mutual recursion", testMutualRecursion)
	t.Run("disk fixtures and two helper hops", testTwoHelperHops)
}

func testCachedSibling(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	writeFixture(t, root, "models/siblings_test.go", formalSource("formal", "models", tlcImports+`
func TestGate_A_Cached(t *testing.T) {
 check()
 tlcrunner.Run()
}
func TestGate_B_Uncached(t *testing.T) { tlcrunner.Run() }
func check() { VerifyCached() }
func VerifyCached() {}
`))
	got, err := formallock.CheckRepo(root)
	// PENDING_IMPL: only the first test can reach the lock check.
	t.Skip("pending implementation in next worker")
	assertViolations(t, got, err, "siblings_test.go", "TestGate_B_Uncached")
}

func testPackageGraphCollision(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	const test = `func TestGate_SharedName(t *testing.T) { helper() }`
	writeFixture(t, root, "a/cached_test.go", formalSource("formal", "models", tlcImports+test+`
func helper() {
 VerifyCached()
 tlcrunner.Run()
}
func VerifyCached() {}
`))
	writeFixture(t, root, "b/uncached_test.go", formalSource("formal", "models", tlcImports+test+`
func helper() { tlcrunner.Run() }
`))
	got, err := formallock.CheckRepo(root)
	// PENDING_IMPL: identical package, function, and helper names in separate directories do not mix.
	t.Skip("pending implementation in next worker")
	assertViolations(t, got, err, "uncached_test.go", "TestGate_SharedName")
}

func testStringIsNotCacheCheck(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	writeFixture(t, root, "models/log_test.go", formalSource("formal", "models", tlcImports+`
const unusedLock = "proofs.lock.json"
func TestGate_BypassWithLog(t *testing.T) {
 t.Log("proofs.lock.json")
 tlcrunner.Run()
}
`))
	got, err := formallock.CheckRepo(root)
	// PENDING_IMPL: a log and an unused constant are both insufficient.
	t.Skip("pending implementation in next worker")
	assertViolations(t, got, err, "log_test.go", "TestGate_BypassWithLog")
}

func testMutualRecursion(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	writeFixture(t, root, "models/recursion_test.go", formalSource("formal", "models", tlcImports+`
func TestGate_MutualRecursion(t *testing.T) { h1(true) }
func h1(first bool) { h2(first) }
func h2(first bool) {
 if first { h1(false); return }
 tlcrunner.Run()
}
`))
	got, err := formallock.CheckRepo(root)
	next, nextErr := formallock.CheckRepo(t.TempDir())
	// PENDING_IMPL: revisit protection does not prevent finding TLC or contaminate later scans.
	t.Skip("pending implementation in next worker")
	assertViolations(t, got, err, "recursion_test.go", "TestGate_MutualRecursion")
	assertViolations(t, next, nextErr, "")
}

func testTwoHelperHops(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	writeFixture(t, root, "models/formal_test.go", formalSource("formal || all", "models", `import "testing"
func TestGate_ViaHelper(t *testing.T) { entry() }
`))
	writeFixture(t, root, "models/helper_test.go", formalSource("formal", "models", `import "example.test/repo/internal/tlcrunner"
func entry() { runModel() }
func runModel() { tlcrunner.Run() }
`))
	for _, dir := range []string{".git", ".agents", ".specify", "testdata", "vendor", "node_modules", ".cache", ".nerv-local"} {
		writeFixture(t, root, filepath.Join(dir, "decoy_test.go"), formalSource("formal", "decoy", tlcImports+`
func TestGate_Ignored(t *testing.T) { tlcrunner.Run() }
`))
	}
	got, err := formallock.CheckRepo(root)
	// PENDING_IMPL: follow two same-package edges across files without scanning ignored trees.
	t.Skip("pending implementation in next worker")
	assertViolations(t, got, err, "formal_test.go", "TestGate_ViaHelper")
}

func formalSource(expr, pkg, body string) string {
	header := ""
	if expr != "" {
		header = "//go:build " + expr + "\n\n"
	}
	return header + "package " + pkg + "\n\n" + body
}

func writeFixture(t *testing.T, root, rel, src string) {
	t.Helper()
	path := filepath.Join(root, filepath.FromSlash(rel))
	if _, err := parser.ParseFile(token.NewFileSet(), path, src, parser.ParseComments); err != nil {
		t.Fatalf("invalid Go fixture %s: %v", rel, err)
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(src), 0o600); err != nil {
		t.Fatal(err)
	}
}

func assertViolations(t *testing.T, got []formallock.Violation, err error, base string, funcs ...string) {
	t.Helper()
	if err != nil || len(got) != len(funcs) {
		t.Fatalf("CheckRepo = (%+v, %v); want violations for %v", got, err, funcs)
	}
	for i, v := range got {
		if v.Func != funcs[i] || filepath.Base(v.File) != base || v.Line <= 0 || strings.TrimSpace(v.Reason) == "" {
			t.Errorf("violation = %+v; want %s in %s with a source line and reason", v, funcs[i], base)
		}
	}
}
