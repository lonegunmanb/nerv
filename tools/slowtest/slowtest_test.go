package slowtest_test

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/lonegunmanb/nerv/tools/slowtest"
)

func TestSlowtestDefaults(t *testing.T) {
	t.Parallel()
	if slowtest.DefaultBudget != 15*time.Second || slowtest.MaxFailureOutputBytes != 64*1024 || slowtest.AllowlistPath != "scripts/slow-test-allowlist.txt" {
		t.Fatalf("unexpected defaults: budget=%s cap=%d allowlist=%q", slowtest.DefaultBudget, slowtest.MaxFailureOutputBytes, slowtest.AllowlistPath)
	}
	raw, err := os.ReadFile(filepath.Join("..", "..", filepath.FromSlash(slowtest.AllowlistPath)))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(strings.TrimSpace(string(raw)), "#") {
		t.Fatal("initial allowlist needs a comment header")
	}
}

func TestParseAllowlist(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, row string
		line      int
	}{
		{"valid", "slow/pkg TestSlow # uses a large fixture", 0},
		{"no separator", "slow/pkg TestSlow", 3},
		{"blank reason", "slow/pkg TestSlow #   ", 3},
		{"duplicate key", "first/pkg   TestFirst # different reason", 3},
		{"too few fields", "slow/pkg # reason", 3},
		{"too many fields", "slow/pkg TestSlow extra # reason", 3},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			entries, err := slowtest.ParseAllowlist(strings.NewReader("# allowlist\nfirst/pkg TestFirst # first reason\n" + tc.row))
			if tc.line != 0 {
				lineRef := regexp.MustCompile(fmt.Sprintf(`(?i)(line[ :]+%d([^0-9]|$)|:%d:)`, tc.line, tc.line))
				if err == nil || !lineRef.MatchString(err.Error()) {
					t.Errorf("error = %v; want a diagnostic for line %d", err, tc.line)
				}
				return
			}
			if err != nil || len(entries) != 2 {
				t.Fatalf("ParseAllowlist = (%+v, %v); want two entries", entries, err)
			}
			for _, entry := range entries {
				if entry.Package == "slow/pkg" && entry.Test == "TestSlow" && entry.Reason == "uses a large fixture" {
					return
				}
			}
			t.Errorf("missing package, test, or reason in entries: %+v", entries)
		})
	}
}

func TestResolveBudget(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		env     string
		want    time.Duration
		invalid bool
	}{
		{"", 9 * time.Second, false}, {"0", 0, false}, {" 0 ", 0, true}, {"   ", 0, true},
		{"15s ", 0, true}, {"15s", 15 * time.Second, false}, {"150ms", 150 * time.Millisecond, false},
		{"-1s", 0, true}, {"oops", 0, true},
	} {
		t.Run(fmt.Sprintf("%q", tc.env), func(t *testing.T) {
			t.Parallel()
			got, err := slowtest.ResolveBudget(tc.env, 9*time.Second)
			if (err != nil) != tc.invalid || !tc.invalid && got != tc.want {
				t.Errorf("ResolveBudget(%q) = (%v, %v); want duration %v, invalid=%t", tc.env, got, err, tc.want, tc.invalid)
			}
		})
	}
}

func TestSlowtest_Adversarial(t *testing.T) {
	// Probe 1: disabling the budget leaves ranked output available to the formatter.
	// Probe 2: identical test names stay isolated when a relative allowlist meets real Go package paths.
	// Probe 3: explicit expected timings and violations distinguish 15.000s from 15.001s.
	// Probe 4: malformed JSON errors, while an independent compiler-text stream keeps its diagnostics.
	// Probe 5: interleaved raw Go test and build events exercise output promotion and byte caps.
	t.Parallel()
	t.Run("disabled budget and formatting", testDisabledBudgetAndFormatting)
	t.Run("allowlist package isolation", testAllowlistIsolation)
	t.Run("relative allowlist with Go event packages", testRelativeAllowlistWithGoEvents)
	t.Run("duration and test filtering", testTimingBoundary)
	t.Run("malformed JSON and compiler text", testCompilerTextAndMalformedJSON)
	t.Run("raw output promotion and limits", testOutputPromotionAndLimits)
}

func testDisabledBudgetAndFormatting(t *testing.T) {
	t.Parallel()
	a := slowtest.Timing{Package: "a/pkg", Test: "TestA", Elapsed: 19 * time.Second}
	b := slowtest.Timing{Package: "a/pkg", Test: "TestB", Elapsed: 19 * time.Second}
	c := slowtest.Timing{Package: "b/pkg", Test: "TestA", Elapsed: 19 * time.Second}
	z := slowtest.Timing{Package: "z/pkg", Test: "TestSlowest", Elapsed: 21 * time.Second}
	want := []slowtest.Timing{z, a, b, c}
	budget, err := slowtest.ResolveBudget("0", slowtest.DefaultBudget)
	got := slowtest.Evaluate([]slowtest.Timing{c, b, z, a}, budget, nil)
	format := (slowtest.Report{Top: want}).FormatTop(2)
	diagnostic := (slowtest.Report{Violations: []slowtest.Timing{z}}).Error()
	if err != nil || !slices.Equal(got.Top, want) || len(got.Violations) != 0 {
		t.Errorf("disabled evaluation = (%+v, %v); want top %v and no violations", got, err, want)
	}
	first, second := strings.Index(format, z.Test), strings.Index(format, a.Test)
	if first < 0 || second <= first || strings.Contains(format, b.Test) || strings.Contains(format, c.Package) || !strings.Contains(format, z.Package) {
		t.Errorf("FormatTop(2) = %q; want the two highest ranked tests in order, with package context", format)
	}
	if !strings.Contains(diagnostic, z.Test) || !strings.Contains(diagnostic, z.Package) {
		t.Errorf("Report.Error() = %q; want the violating package and test", diagnostic)
	}
}

func testAllowlistIsolation(t *testing.T) {
	t.Parallel()
	allow, err := slowtest.ParseAllowlist(strings.NewReader("# approved slow tests\n\nallowed/pkg\tTestShared # intentionally large fixture\n"))
	excepted := slowtest.Timing{Package: "allowed/pkg", Test: "TestShared", Elapsed: 25 * time.Second}
	unexcepted := slowtest.Timing{Package: "other/pkg", Test: "TestShared", Elapsed: 24 * time.Second}
	report := slowtest.Evaluate([]slowtest.Timing{unexcepted, excepted}, slowtest.DefaultBudget, allow)
	if err != nil || !slices.Equal(report.Violations, []slowtest.Timing{unexcepted}) || !slices.Equal(report.Top, []slowtest.Timing{excepted, unexcepted}) {
		t.Errorf("allowlisted evaluation = (%+v, %v); want both ranked and only %v violating", report, err, unexcepted)
	}
}

func testRelativeAllowlistWithGoEvents(t *testing.T) {
	t.Parallel()
	const stream = `{"Action":"pass","Package":"github.com/lonegunmanb/nerv/tools/slowtest","Test":"TestShared","Elapsed":25}
{"Action":"pass","Package":"github.com/lonegunmanb/nerv/tools/formallock","Test":"TestShared","Elapsed":25}`
	summary, parseErr := slowtest.ParseJSON(strings.NewReader(stream))
	allow, allowErr := slowtest.ParseAllowlist(strings.NewReader("tools/slowtest TestShared # fixture\n"))
	report := slowtest.Evaluate(summary.Timings, slowtest.DefaultBudget, allow)
	if parseErr != nil || allowErr != nil {
		t.Fatalf("ParseJSON error = %v; ParseAllowlist error = %v; want neither", parseErr, allowErr)
	}
	// The report may retain import paths or display repository-relative paths.
	relativePackages := func(timings []slowtest.Timing) []slowtest.Timing {
		timings = slices.Clone(timings)
		for i := range timings {
			timings[i].Package = strings.TrimPrefix(timings[i].Package, "github.com/lonegunmanb/nerv/")
		}
		return timings
	}
	approved := slowtest.Timing{Package: "tools/slowtest", Test: "TestShared", Elapsed: 25 * time.Second}
	unapproved := slowtest.Timing{Package: "tools/formallock", Test: "TestShared", Elapsed: 25 * time.Second}
	assertExactTimings(t, "ranked tests", relativePackages(report.Top), []slowtest.Timing{approved, unapproved})
	assertExactTimings(t, "violations", relativePackages(report.Violations), []slowtest.Timing{unapproved})
}

func testTimingBoundary(t *testing.T) {
	t.Parallel()
	const stream = `{"Action":"pass","Package":"boundary/pkg","Test":"TestA","Elapsed":15.000}
{"Action":"pass","Package":"over/pkg","Test":"TestA/sub","Elapsed":25}
{"Action":"skip","Package":"over/pkg","Test":"TestSkipped","Elapsed":40}
{"Action":"pass","Package":"over/pkg","Test":"TestA","Elapsed":15.001}
{"Action":"pass","Package":"over/pkg","Test":"TestRound","Elapsed":0.0000000016}
{"Action":"fail","Package":"bad/pkg","Test":"TestBad","Elapsed":20}
{"Action":"pass","Package":"example/pkg","Test":"ExampleSlow","Elapsed":16}
{"Action":"pass","Package":"over/pkg","Elapsed":45}`
	summary, err := slowtest.ParseJSON(strings.NewReader(stream))
	report := slowtest.Evaluate(summary.Timings, slowtest.DefaultBudget, nil)
	if err != nil {
		t.Fatal(err)
	}
	over := slowtest.Timing{Package: "over/pkg", Test: "TestA", Elapsed: 15*time.Second + time.Millisecond}
	example := slowtest.Timing{Package: "example/pkg", Test: "ExampleSlow", Elapsed: 16 * time.Second}
	assertExactTimings(t, "timings", summary.Timings, []slowtest.Timing{
		{Package: "boundary/pkg", Test: "TestA", Elapsed: 15 * time.Second},
		over,
		{Package: "over/pkg", Test: "TestRound", Elapsed: 2 * time.Nanosecond},
		example,
	})
	assertExactTimings(t, "violations", report.Violations, []slowtest.Timing{over, example})
}

func assertExactTimings(t *testing.T, label string, got, want []slowtest.Timing) {
	t.Helper()
	if len(got) != len(want) {
		t.Errorf("%s = %+v; want exactly %+v", label, got, want)
		return
	}
	for _, timing := range want {
		if !slices.Contains(got, timing) {
			t.Errorf("%s = %+v; missing %+v", label, got, timing)
		}
	}
}

func testCompilerTextAndMalformedJSON(t *testing.T) {
	t.Parallel()
	const compilerText = "main.go:5: syntax error: unexpected }, expecting {"
	_, malformedErr := slowtest.ParseJSON(strings.NewReader(`  {"Action":`))
	summary, textErr := slowtest.ParseJSON(strings.NewReader(compilerText + "\n" + `{"Action":"build-fail","ImportPath":"broken/pkg"}`))
	if malformedErr == nil {
		t.Error("malformed JSON must return an error")
	}
	if textErr != nil || !strings.Contains(summary.FailureOutput, compilerText) || !slices.Equal(summary.FailedPackages, []string{"broken/pkg"}) {
		t.Errorf("compiler stream = (%+v, %v); want the original compiler diagnostic and failed package", summary, textErr)
	}
}

func testOutputPromotionAndLimits(t *testing.T) {
	t.Parallel()
	t.Run("only failing keys are promoted once", testFailedOutput)
	t.Run("per-package and total limits", testOutputCaps)
	t.Run("per-package cap across output events", testCumulativePackageCap)
	t.Run("raw startup diagnostics", testRawStartupDiagnostics)
	t.Run("per-package cap across failure events", testCumulativePackageCapAcrossFailures)
}

func testRawStartupDiagnostics(t *testing.T) {
	t.Parallel()
	const diagnostic = "go: cannot load module sibling listed in go.work file: open sibling/go.mod: no such file or directory\n"
	got, err := slowtest.ParseJSON(strings.NewReader(diagnostic))
	if err != nil || got.FailureOutput != diagnostic || len(got.FailedPackages) != 0 {
		t.Fatalf("raw diagnostic = (%+v, %v); want exact FailureOutput and no failed packages", got, err)
	}
	const passing = `{"Action":"output","Package":"ok/pkg","Output":"successful package output\n"}
{"Action":"pass","Package":"ok/pkg"}
`
	mixed, mixedErr := slowtest.ParseJSON(strings.NewReader(diagnostic + passing))
	if mixedErr != nil || mixed.FailureOutput != "" || len(mixed.FailedPackages) != 0 || len(mixed.Timings) != 0 {
		t.Errorf("raw diagnostic with passing package = (%+v, %v); want successful package output excluded and no failure", mixed, mixedErr)
	}
}

func testCumulativePackageCapAcrossFailures(t *testing.T) {
	t.Parallel()
	const (
		pkgA        = "a/pkg"
		pkgB        = "b/pkg"
		lateA       = "late from a\n"
		diagnosticB = "specific failure from b\n"
	)
	var stream strings.Builder
	enc := json.NewEncoder(&stream)
	for _, event := range []map[string]string{
		{"Action": "output", "Package": pkgA, "Test": "TestA", "Output": strings.Repeat("a", 32*1024)},
		{"Action": "fail", "Package": pkgA, "Test": "TestA"},
		{"Action": "output", "Package": pkgA, "Output": lateA},
		{"Action": "fail", "Package": pkgA},
		{"Action": "output", "Package": pkgB, "Output": diagnosticB},
		{"Action": "fail", "Package": pkgB},
	} {
		if err := enc.Encode(event); err != nil {
			t.Fatal(err)
		}
	}
	got, err := slowtest.ParseJSON(strings.NewReader(stream.String()))
	if err != nil || got.FailureOutput != strings.Repeat("a", 32*1024)+diagnosticB {
		t.Fatalf("FailureOutput has %d bytes with error %v; want exactly 32 KiB from A plus B's diagnostic", len(got.FailureOutput), err)
	}
	if strings.Contains(got.FailureOutput, lateA) {
		t.Error("FailureOutput retained package output after A exhausted its 32 KiB cap")
	}
	wantPackages := []string{pkgA, pkgB}
	if !slices.Equal(slices.Sorted(slices.Values(got.FailedPackages)), wantPackages) {
		t.Errorf("failed packages = %v; want %v", got.FailedPackages, wantPackages)
	}
}

func testFailedOutput(t *testing.T) {
	t.Parallel()
	const stream = `{"Action":"output","Package":"pass/pkg","Output":"passing output"}
{"Action":"build-output","ImportPath":"built/pkg","Output":"successful build output"}
{"Action":"output","Package":"pkg/a","Test":"TestFirst","Output":"first diagnostic\n"}
{"Action":"build-output","ImportPath":"broken/pkg","Output":"builder diagnostic"}
{"Action":"pass","Package":"pass/pkg"}`
	waiting, waitingErr := slowtest.ParseJSON(strings.NewReader(stream))
	done, doneErr := slowtest.ParseJSON(strings.NewReader(stream + `
{"Action":"fail","Package":"pkg/a","Test":"TestFirst"}
{"Action":"build-fail","ImportPath":"broken/pkg"}
{"Action":"output","Package":"pkg/a","Output":"cleanup diagnostic\n"}
{"Action":"fail","Package":"pkg/a"}
{"Action":"build-fail","ImportPath":"broken/pkg"}`))
	if waitingErr != nil || waiting.FailureOutput != "" || len(waiting.FailedPackages) != 0 {
		t.Errorf("before failures = (%+v, %v); want no promoted output or failed packages", waiting, waitingErr)
	}
	if doneErr != nil || !slices.Equal(slices.Sorted(slices.Values(done.FailedPackages)), []string{"broken/pkg", "pkg/a"}) {
		t.Errorf("failed packages = (%v, %v); want broken/pkg and pkg/a once each", done.FailedPackages, doneErr)
	}
	for _, text := range []string{"first diagnostic", "cleanup diagnostic", "builder diagnostic"} {
		if strings.Count(done.FailureOutput, text) != 1 {
			t.Errorf("FailureOutput = %q; want one copy of %q", done.FailureOutput, text)
		}
	}
	for _, text := range []string{"passing output", "successful build output"} {
		if strings.Contains(done.FailureOutput, text) {
			t.Errorf("FailureOutput leaked %q: %q", text, done.FailureOutput)
		}
	}
}

func testOutputCaps(t *testing.T) {
	t.Parallel()
	one := largeFailureStream(t, 1)
	many := largeFailureStream(t, 3)
	single, singleErr := slowtest.ParseJSON(strings.NewReader(one))
	total, totalErr := slowtest.ParseJSON(strings.NewReader(many))
	if singleErr != nil || !strings.Contains(single.FailureOutput, "start-a:") || strings.Count(single.FailureOutput, "A") > 32*1024 || strings.Contains(single.FailureOutput, "tail-a") {
		t.Errorf("single package output has %d payload bytes and error %v; want the leading diagnostic capped at 32 KiB", strings.Count(single.FailureOutput, "A"), singleErr)
	}
	const marker = "\n... [truncated]"
	if totalErr != nil || len(total.FailureOutput) > 64*1024 || !strings.HasSuffix(total.FailureOutput, marker) || !strings.Contains(total.FailureOutput, "start-a:") || !strings.Contains(total.FailureOutput, "start-b:") {
		t.Errorf("aggregate output has %d bytes and error %v; want early diagnostics and a truncation marker within 64 KiB", len(total.FailureOutput), totalErr)
	}
	if want := []string{"large/a", "large/b", "large/c"}; !slices.Equal(slices.Sorted(slices.Values(total.FailedPackages)), want) {
		t.Errorf("failed packages after truncation = %v; want %v", total.FailedPackages, want)
	}
}

func testCumulativePackageCap(t *testing.T) {
	t.Parallel()
	const (
		pkg        = "pkg/a"
		chunkBytes = 1024
		overCap    = "unique diagnostic beyond the package cap"
	)
	var stream, want strings.Builder
	enc := json.NewEncoder(&stream)
	encode := func(action, output string) {
		t.Helper()
		if err := enc.Encode(map[string]string{"Action": action, "Package": pkg, "Output": output}); err != nil {
			t.Fatal(err)
		}
	}
	for i := range 32 {
		prefix := fmt.Sprintf("package diagnostic %02d: ", i)
		chunk := prefix + strings.Repeat("x", chunkBytes-len(prefix)-1) + "\n"
		want.WriteString(chunk)
		encode("output", chunk)
	}
	encode("output", overCap)
	encode("fail", "")
	if want.Len() != 32*1024 {
		t.Fatalf("fixture has %d bytes before the cap; want 32 KiB", want.Len())
	}
	got, err := slowtest.ParseJSON(strings.NewReader(stream.String()))
	if err != nil || !slices.Equal(got.FailedPackages, []string{pkg}) {
		t.Fatalf("failed packages = (%q, %v); want only %q and no error", got.FailedPackages, err, pkg)
	}
	if !strings.Contains(got.FailureOutput, want.String()) {
		t.Errorf("failure output (%d bytes) must preserve all 32 KiB from the first diagnostic onward", len(got.FailureOutput))
	}
	if strings.Contains(got.FailureOutput, overCap) {
		t.Error("failure output retained the diagnostic beyond the package cap")
	}
}

func largeFailureStream(t *testing.T, packages int) string {
	t.Helper()
	var buf strings.Builder
	enc := json.NewEncoder(&buf)
	for _, label := range "abc"[:packages] {
		path := "large/" + string(label)
		text := fmt.Sprintf("start-%c:%stail-%c", label, strings.Repeat(strings.ToUpper(string(label)), 70*1024), label)
		if err := enc.Encode(map[string]string{"Action": "output", "Package": path, "Output": text}); err != nil {
			t.Fatal(err)
		}
		if err := enc.Encode(map[string]string{"Action": "fail", "Package": path}); err != nil {
			t.Fatal(err)
		}
	}
	return buf.String()
}
