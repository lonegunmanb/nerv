package cli_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"

	gatedomain "github.com/lonegunmanb/nerv/internal/actor/gate/domain"
	reflexdomain "github.com/lonegunmanb/nerv/internal/actor/reflex/domain"
	timeoutdomain "github.com/lonegunmanb/nerv/internal/actor/timeout/domain"
	"github.com/lonegunmanb/nerv/internal/cli"
	"github.com/lonegunmanb/nerv/internal/lang"
	"github.com/lonegunmanb/nerv/internal/protocol"
	"github.com/lonegunmanb/nerv/internal/replay"
	"github.com/lonegunmanb/nerv/internal/spi"
	"github.com/lonegunmanb/nerv/scripts/qualityscope"
	"github.com/zclconf/go-cty/cty"
)

const (
	minimalHCL = `nerv {}`
	statusHCL  = `signal "sofa_run_event" "status" {}`
	secretHCL  = `provider "github" { token_ref = "fixture-plaintext" }`
	taskHCL    = statusHCL + `
task "nib_inspect_repo" "inspect" {
  on      = signal.sofa_run_event.status
  timeout = "90s"
}
`
	offloadHCL = statusHCL + `
reflex "nib_run_task" "offload" {
  on      = signal.sofa_run_event.status
  payload = "fixture"
}
`
)

type result struct {
	code           int
	stdout, stderr string
}

func runCLI(ctx context.Context, opts cli.Options, args ...string) result {
	var out, errOut bytes.Buffer
	code := cli.Execute(ctx, args, &out, &errOut, opts)
	return result{code, out.String(), errOut.String()}
}

func (r result) requireCode(t *testing.T, want int) {
	t.Helper()
	if r.code != want {
		t.Fatalf("exit code = %d, want %d\nstdout: %q\nstderr: %q", r.code, want, r.stdout, r.stderr)
	}
}

func (r result) requireError(t *testing.T, code int) {
	t.Helper()
	r.requireCode(t, code)
	if r.stdout != "" || strings.TrimSpace(r.stderr) == "" || strings.Contains(r.stderr, "Usage:") {
		t.Fatalf("expected only an error on stderr; stdout=%q stderr=%q", r.stdout, r.stderr)
	}
}

func requireJSON[T any](t *testing.T, r result, code int) T {
	t.Helper()
	r.requireCode(t, code)
	if r.stderr != "" {
		t.Fatalf("JSON output left bytes on stderr: %q", r.stderr)
	}
	var out T
	if trimmed := strings.TrimSpace(r.stdout); !strings.HasPrefix(trimmed, "{") {
		t.Fatalf("expected one JSON object, got %q", r.stdout)
	}
	if err := json.Unmarshal([]byte(r.stdout), &out); err != nil {
		t.Fatalf("stdout must contain exactly one JSON object: %v; got %q", err, r.stdout)
	}
	return out
}

func requireValid(t *testing.T, r result) {
	t.Helper()
	out := requireJSON[cli.ValidateOutput](t, r, 0)
	if !out.Valid || out.Diagnostics == nil || len(out.Diagnostics) != 0 {
		t.Fatalf("valid config must emit valid=true and diagnostics=[]; got %q", r.stdout)
	}
}

func requireRejected(t *testing.T, r result, command, marker string) {
	t.Helper()
	var diags []cli.DiagnosticItem
	if command == "validate" {
		out := requireJSON[struct {
			Valid       *bool                `json:"valid"`
			Diagnostics []cli.DiagnosticItem `json:"diagnostics"`
		}](t, r, 2)
		if out.Valid == nil || *out.Valid {
			t.Fatalf("rejected configuration must report valid=false: %s", r.stdout)
		}
		diags = out.Diagnostics
	} else {
		diags = requireJSON[cli.PlanOutput](t, r, 2).Diagnostics
	}
	if len(diags) == 0 || !strings.Contains(strings.ToLower(r.stdout), strings.ToLower(marker)) {
		t.Fatalf("expected structured diagnostic containing %q: %s", marker, r.stdout)
	}
}

func requirePlan(t *testing.T, r result, path string, nibRequired bool) *lang.CompiledPlan {
	t.Helper()
	out := requireJSON[cli.PlanOutput](t, r, 0)
	plan, err := lang.LoadPlan(path)
	if err != nil {
		t.Fatalf("read CLI archive: %v", err)
	}
	if out.PlanRevision == "" || out.PlanRevision != plan.PlanRevision || out.OutPath != path ||
		out.NibRequired != nibRequired || plan.NibRequired != nibRequired ||
		out.GateCount != len(plan.Gates) || out.ReflexCount != len(plan.Reflexes) ||
		out.TimeoutCount != len(plan.Timeouts) || out.EdgeCount != len(plan.Edges) ||
		out.Diagnostics == nil || len(out.Diagnostics) != 0 || strings.Contains(r.stdout, `\u0026`) {
		t.Fatalf("plan JSON does not describe the persisted archive: %s", r.stdout)
	}
	return plan
}

// The opt-in runs the pending contracts against the scaffold for red-first verification.
func pendingCLI(t *testing.T) {
	t.Helper()
	if os.Getenv("NERV_TEST_PENDING_CLI") != "1" {
		t.Skip("pending implementation in next worker")
	}
}

func writeFile(t *testing.T, path string, data []byte) {
	t.Helper()
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatal(err)
	}
}

func readFile(t *testing.T, path string) []byte {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func requireAbsent(t *testing.T, path string) {
	t.Helper()
	if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected %q not to exist; stat error = %v", path, err)
	}
}

func configDir(t *testing.T, source string) string {
	t.Helper()
	dir := t.TempDir()
	writeFile(t, filepath.Join(dir, "unit.nerv.hcl"), []byte(source))
	return dir
}

func fixturePlan(t *testing.T, dir string, reg *lang.SchemaRegistry, nib bool) *lang.CompiledPlan {
	t.Helper()
	plan, diags, err := lang.CompileDir(t.Context(), dir, reg, lang.ValidateOptions{NibEnabled: nib})
	if err != nil || diags.HasErrors() || plan == nil {
		t.Fatalf("invalid positive fixture: %v\n%s", err, lang.FormatDiagnostics(diags))
	}
	return plan
}

func writeArchive(t *testing.T, path string, plan *lang.CompiledPlan) {
	t.Helper()
	if err := lang.WritePlan(path, plan); err != nil {
		t.Fatal(err)
	}
}

func TestCLI_ExitCodes(t *testing.T) {
	t.Parallel()
	t.Run("version", func(t *testing.T) {
		r := runCLI(t.Context(), cli.Options{Version: "fixture-version"}, "--version")
		r.requireCode(t, 0)
		if r.stderr != "" || strings.TrimSpace(r.stdout) != "nerv version fixture-version" {
			t.Fatalf("version stdout=%q stderr=%q", r.stdout, r.stderr)
		}
	})
	t.Run("usage", func(t *testing.T) {
		for _, tc := range []struct {
			name string
			args []string
		}{
			{"missing out", []string{"plan"}},
			{"missing plan", []string{"replay", "--events", "stream.jsonl"}},
			{"missing events", []string{"replay", "--plan", "unit.nervplan"}},
			{"unknown flag", []string{"validate", "--bogus"}},
			{"too many validate dirs", []string{"validate", "a", "b"}},
			{"too many plan dirs", []string{"plan", "a", "b", "--out", "unit.nervplan"}},
			{"unexpected replay arg", []string{"replay", "a", "--plan", "unit.nervplan", "--events", "stream.jsonl"}},
			{"epoch not uint64", []string{"replay", "--plan", "unit.nervplan", "--events", "stream.jsonl", "--authz-epoch=-1"}},
		} {
			t.Run(tc.name, func(t *testing.T) {
				runCLI(t.Context(), cli.Options{}, tc.args...).requireError(t, 2)
			})
		}
	})
	t.Run("validate valid JSON", func(t *testing.T) {
		dir := configDir(t, minimalHCL)
		fixturePlan(t, dir, lang.NewSchemaRegistry(), false)
		r := runCLI(t.Context(), cli.Options{}, "validate", dir, "--json")
		// PENDING_IMPL: successful validation emits a single uncontaminated JSON object.
		pendingCLI(t)
		requireValid(t, r)
	})
	t.Run("empty and missing directories", testDirectoryExitCodes)
}

func testDirectoryExitCodes(t *testing.T) {
	for _, command := range []string{"validate", "plan"} {
		t.Run(command, func(t *testing.T) {
			empty := t.TempDir()
			missing := filepath.Join(empty, "missing")
			out := filepath.Join(empty, "unit.nervplan")
			requireAbsent(t, missing)
			requireAbsent(t, out)
			if _, _, err := lang.LoadDirectory(t.Context(), empty); !errors.Is(err, lang.ErrNoConfigFiles) {
				t.Fatalf("expected a directory with no configuration, got %v", err)
			}
			emptyResult := runCLI(t.Context(), cli.Options{}, configArgs(command, empty, out)...)
			missingResult := runCLI(t.Context(), cli.Options{}, configArgs(command, missing, out)...)
			// PENDING_IMPL: no config is exit 2; directory I/O is exit 1.
			pendingCLI(t)
			emptyResult.requireError(t, 2)
			missingResult.requireError(t, 1)
			requireAbsent(t, out)
		})
	}
}

func configArgs(command, dir, out string, flags ...string) []string {
	args := []string{command, dir}
	if command == "plan" {
		args = append(args, "--out", out)
	}
	return append(args, flags...)
}

func TestCLI_Adversarial(t *testing.T) {
	// Probe 1: nib flag isolation across validate and plan calls; no CLI background loops.
	// Probe 2: a rejected plan cannot overwrite the valid archive at the same output path; no CLI quota.
	// Probe 3: replay uses the persisted archive and the injected runner confirms actual actions.
	// Probe 4: cancellation, archive corruption, and failed plan writes leave no new side effects.
	// Probe 5: HCL, JSONL, blob files, and strict stdout JSON cross the real CLI boundary.
	t.Parallel()
	t.Run("static diagnostics", testStaticDiagnostics)
	t.Run("nib flag isolation", testNibFlagIsolation)
	t.Run("sync cycle preserves destination", testPlanCycle)
	t.Run("plan write failure", testPlanWriteFailure)
	t.Run("canceled compilation", testCanceledCompilation)
	t.Run("replay fault classification", testReplayFailures)
	t.Run("real directory claim check", testClaimCheck)
	t.Run("directory blob store", testDirBlobStore)
}

func testStaticDiagnostics(t *testing.T) {
	for _, tc := range []struct{ name, config, marker string }{
		{"plaintext secret", secretHCL, "[NERV006]"},
		{"HCL syntax", `nerv {`, "unclosed configuration block"},
	} {
		for _, command := range []string{"validate", "plan"} {
			t.Run(tc.name+"/"+command, func(t *testing.T) {
				dir := configDir(t, tc.config)
				path := filepath.Join(dir, "unit.nervplan")
				requireAbsent(t, path)
				machine := runCLI(t.Context(), cli.Options{}, configArgs(command, dir, path, "--json")...)
				requireAbsent(t, path)
				text := runCLI(t.Context(), cli.Options{}, configArgs(command, dir, path)...)
				// PENDING_IMPL: only the requested channel carries diagnostics; invalid plans are not written.
				pendingCLI(t)
				requireRejected(t, machine, command, tc.marker)
				text.requireError(t, 2)
				if count := strings.Count(strings.ToLower(text.stderr), strings.ToLower(tc.marker)); count != 1 {
					t.Fatalf("expected exactly one %s diagnostic on stderr; got %q", tc.marker, text.stderr)
				}
				requireAbsent(t, path)
			})
		}
	}
}

func testNibFlagIsolation(t *testing.T) {
	for _, tc := range []struct{ name, source string }{{"task", taskHCL}, {"reflex", offloadHCL}} {
		t.Run(tc.name, func(t *testing.T) {
			dir := configDir(t, tc.source)
			fixturePlan(t, dir, fixtureRegistry(t), true)
			allowed := filepath.Join(dir, "allowed & local.nervplan")
			blocked := filepath.Join(dir, "blocked.nervplan")
			requireAbsent(t, blocked)
			// Opt in, then check fresh calls do not inherit the opt-in or create an archive.
			v := runCLI(t.Context(), cli.Options{}, "validate", dir, "--nib=true", "--json")
			p := runCLI(t.Context(), cli.Options{}, "plan", dir, "--out", allowed, "--nib=true", "--json")
			var rejected []result
			for _, flag := range [][]string{nil, {"--nib=false"}} {
				for _, command := range []string{"validate", "plan"} {
					args := configArgs(command, dir, blocked, "--json")
					rejected = append(rejected, runCLI(t.Context(), cli.Options{}, append(args, flag...)...))
					requireAbsent(t, blocked)
				}
			}
			// PENDING_IMPL: default and explicit false both fail closed after an opt-in invocation.
			pendingCLI(t)
			requireValid(t, v)
			requirePlan(t, p, allowed, true)
			for i, r := range rejected {
				requireRejected(t, r, []string{"validate", "plan"}[i%2], "[NERV005]")
			}
		})
	}
}

func testPlanCycle(t *testing.T) {
	const cycle = statusHCL + `
reflex "fixture_act" "a" {
  on   = signal.sofa_run_event.status
  when = reflex.fixture_act.b.ready
}
reflex "fixture_act" "b" {
  on   = signal.sofa_run_event.status
  when = reflex.fixture_act.a.ready
}
`
	reg := fixtureRegistry(t)
	dir := configDir(t, cycle)
	loaded, diags, err := lang.LoadDirectory(t.Context(), dir)
	if err != nil || diags.HasErrors() {
		t.Fatalf("load cycle fixture: %v %s", err, lang.FormatDiagnostics(diags))
	}
	if _, diags = lang.ValidateModule(loaded, reg, lang.ValidateOptions{}); diags.HasErrors() {
		t.Fatalf("cycle fixture should pass validation: %s", lang.FormatDiagnostics(diags))
	}
	old := filepath.Join(dir, "existing.nervplan")
	missing := filepath.Join(dir, "absent.nervplan")
	writeArchive(t, old, fixturePlan(t, configDir(t, minimalHCL), reg, false))
	before := readFile(t, old)
	requireAbsent(t, missing)
	opts := cli.Options{Registry: reg}
	valid := runCLI(t.Context(), opts, "validate", dir, "--json")
	first := runCLI(t.Context(), opts, "plan", dir, "--out", old, "--json")
	second := runCLI(t.Context(), opts, "plan", dir, "--out", missing, "--json")
	// PENDING_IMPL: compilation rejects a synchronous cycle without creating or replacing an archive.
	pendingCLI(t)
	requireValid(t, valid)
	requireRejected(t, first, "plan", "cycle")
	requireRejected(t, second, "plan", "cycle")
	requireAbsent(t, missing)
	if !bytes.Equal(before, readFile(t, old)) {
		t.Fatal("failed compilation changed the previous archive")
	}
}

func testPlanWriteFailure(t *testing.T) {
	dir := configDir(t, minimalHCL)
	fixturePlan(t, dir, lang.NewSchemaRegistry(), false)
	target := filepath.Join(t.TempDir(), "unit.nervplan")
	if err := os.Mkdir(target, 0o700); err != nil {
		t.Fatal(err)
	}
	sentinel := filepath.Join(target, "sentinel")
	writeFile(t, sentinel, []byte("must survive"))
	r := runCLI(t.Context(), cli.Options{}, "plan", dir, "--out", target, "--json")
	// PENDING_IMPL: failed final write is a runtime error and cleans its staging file.
	pendingCLI(t)
	r.requireError(t, 1)
	if got := string(readFile(t, sentinel)); got != "must survive" {
		t.Fatalf("failed write changed the destination: %q", got)
	}
	entries, err := os.ReadDir(filepath.Dir(target))
	if err != nil || len(entries) != 1 || entries[0].Name() != filepath.Base(target) {
		t.Fatalf("failed write left staging artifacts: %v, err=%v", entries, err)
	}
}

func testCanceledCompilation(t *testing.T) {
	dir := configDir(t, minimalHCL)
	fixturePlan(t, dir, lang.NewSchemaRegistry(), false)
	path := filepath.Join(dir, "unit.nervplan")
	requireAbsent(t, path)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	v := runCLI(ctx, cli.Options{}, "validate", dir, "--json")
	p := runCLI(ctx, cli.Options{}, "plan", dir, "--out", path, "--json")
	// PENDING_IMPL: canceled validate and plan forward the context and report exit 1.
	pendingCLI(t)
	for _, r := range []result{v, p} {
		r.requireError(t, 1)
		if !strings.Contains(r.stderr, context.Canceled.Error()) {
			t.Fatalf("lost cancellation error: %q", r.stderr)
		}
	}
	requireAbsent(t, path)
}

func replayCLI(t *testing.T, opts cli.Options, archive, stream string, flags ...string) result {
	t.Helper()
	args := []string{"replay", "--plan", archive, "--events", stream, "--json"}
	return runCLI(t.Context(), opts, append(args, flags...)...)
}

func testReplayFailures(t *testing.T) {
	dir := configDir(t, retireHCL)
	plan := fixturePlan(t, dir, fixtureRegistry(t), false)
	good := filepath.Join(dir, "good.nervplan")
	writeArchive(t, good, plan)
	bad := tamperedArchive(t, good)
	goodStream, _ := writeStream(t, retireEvent("good", "run-207", "SUCCEEDED", 0))
	badStream := filepath.Join(dir, "bad.jsonl")
	writeFile(t, badStream, []byte("{\"kind\":\n"))
	if _, err := replay.LoadStream(bytes.NewReader(readFile(t, badStream))); err == nil {
		t.Fatal("malformed JSONL control was accepted")
	}
	oldEpoch, _ := writeStream(t, replay.StreamRecord{Kind: replay.RecordRevoke, AuthzEpoch: 6})
	control := replayCLI(t, cli.Options{}, good, goodStream)
	for _, tc := range []struct {
		name, archive, file string
		flags               []string
		code                int
	}{
		{"tampered archive", bad, goodStream, nil, 1},
		{"missing archive", filepath.Join(dir, "missing.nervplan"), goodStream, nil, 1},
		{"missing stream", good, filepath.Join(dir, "missing.jsonl"), nil, 1},
		{"malformed JSONL", good, badStream, nil, 2},
		{"zero authz epoch", good, goodStream, []string{"--authz-epoch=0"}, 2},
		{"runtime epoch regression", good, oldEpoch, []string{"--authz-epoch=7"}, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			runner := replay.NewFakeActionRunner()
			r := replayCLI(t, cli.Options{Runner: runner}, tc.archive, tc.file, tc.flags...)
			// PENDING_IMPL: only the defective input fails; no action reaches the injected runner.
			pendingCLI(t)
			r.requireError(t, tc.code)
			if got := runner.Recorded(); len(got) != 0 {
				t.Fatalf("replay failure dispatched actions: %+v", got)
			}
			rpt := report(t, control, plan.PlanRevision)
			assertHandoff(t, rpt, "run-207")
		})
	}
}

func tamperedArchive(t *testing.T, good string) string {
	t.Helper()
	data := readFile(t, good)
	// Change content without changing the archive's JSON shape or stored revision.
	idx := bytes.Index(data, []byte("watch_207"))
	if idx < 0 {
		t.Fatal("the fixture has no signal name to tamper with")
	}
	data[idx] = 'x'
	if !json.Valid(data) {
		t.Fatal("tampered archive must still be well formed JSON")
	}
	path := filepath.Join(filepath.Dir(good), "tampered.nervplan")
	writeFile(t, path, data)
	if _, err := lang.LoadPlan(path); !errors.Is(err, lang.ErrPlanCorrupted) {
		t.Fatalf("expected a revision mismatch, got %v", err)
	}
	return path
}

func testDirBlobStore(t *testing.T) {
	dir := t.TempDir()
	root := filepath.Join(dir, "blobs")
	if err := os.Mkdir(root, 0o700); err != nil {
		t.Fatal(err)
	}
	body := []byte("fixture blob")
	digest := blobDigest(body)
	path := filepath.Join(root, strings.TrimPrefix(digest, "sha256:"))
	writeFile(t, path, body)
	store := cli.NewDirBlobStore(root)
	t.Run("reads canonical digest", func(t *testing.T) {
		got, getErr := store.Get(t.Context(), digest)
		ref, statErr := store.Stat(t.Context(), digest)
		// PENDING_IMPL: both read methods resolve a valid digest to the same file.
		pendingCLI(t)
		wantRef := spi.BlobRef{Digest: digest, SizeBytes: int64(len(body)), ContentType: "application/octet-stream"}
		if getErr != nil || statErr != nil || !bytes.Equal(got, body) || ref != wantRef {
			t.Fatalf("Get=(%q,%v) Stat=(%+v,%v); want (%q,%+v)", got, getErr, ref, statErr, body, wantRef)
		}
	})
	t.Run("traversal", func(t *testing.T) {
		writeFile(t, filepath.Join(dir, "outside"), []byte("outside sentinel"))
		writeFile(t, filepath.Join(root, "outside"), []byte("inside sentinel"))
		for _, invalid := range []string{"sha256:../../etc/passwd", "sha256:../outside", "sha256:" + strings.Repeat("q", 64)} {
			t.Run(invalid, func(t *testing.T) {
				got, getErr := store.Get(t.Context(), invalid)
				ref, statErr := store.Stat(t.Context(), invalid)
				// PENDING_IMPL: validation rejects malformed digests before filesystem lookup.
				pendingCLI(t)
				if getErr == nil || statErr == nil || len(got) != 0 || ref != (spi.BlobRef{}) ||
					errors.Is(getErr, os.ErrNotExist) || errors.Is(statErr, os.ErrNotExist) {
					t.Fatalf("invalid digest %q reached the filesystem or returned data: Get=(%q,%v) Stat=(%+v,%v)", invalid, got, getErr, ref, statErr)
				}
			})
		}
	})
	t.Run("read only mutations", func(t *testing.T) {
		newPayload := []byte("must not be written")
		newPath := filepath.Join(root, strings.TrimPrefix(blobDigest(newPayload), "sha256:"))
		requireAbsent(t, newPath)
		_, putErr := store.Put(t.Context(), newPayload, "text/plain")
		delErr := store.Delete(t.Context(), digest)
		if !errors.Is(putErr, cli.ErrReadOnlyBlobStore) || !errors.Is(delErr, cli.ErrReadOnlyBlobStore) {
			t.Fatalf("Put error = %v, Delete error = %v; both must be ErrReadOnlyBlobStore", putErr, delErr)
		}
		requireAbsent(t, newPath)
		if got := readFile(t, path); !bytes.Equal(got, body) {
			t.Fatalf("mutation touched the original blob: %q", got)
		}
	})
	t.Run("canceled reads", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		got, getErr := store.Get(ctx, digest)
		ref, statErr := store.Stat(ctx, digest)
		// PENDING_IMPL: canceling the context prevents either read from accessing an existing blob.
		pendingCLI(t)
		if !errors.Is(getErr, context.Canceled) || !errors.Is(statErr, context.Canceled) || len(got) != 0 || ref != (spi.BlobRef{}) {
			t.Fatalf("canceled Get=(%q,%v) Stat=(%+v,%v)", got, getErr, ref, statErr)
		}
	})
}

func blobDigest(body []byte) string { return fmt.Sprintf("sha256:%x", sha256.Sum256(body)) }

func testClaimCheck(t *testing.T) {
	dir := configDir(t, retireHCL)
	plan := fixturePlan(t, dir, fixtureRegistry(t), false)
	archive := filepath.Join(dir, "unit.nervplan")
	writeArchive(t, archive, plan)
	body := []byte(fmt.Sprintf(`{"run_id":"run-207","status":"SUCCEEDED","padding":%q}`,
		strings.Repeat("a", spi.ClaimCheckThresholdBytes)))
	digest := blobDigest(body)
	rec := retireEvent("claim", "run-207", "SUCCEEDED", 0)
	rec.Event.Payload, rec.Event.PayloadRef = nil, digest
	stream, records := writeStream(t, rec)
	blobDir := t.TempDir()
	blobPath := filepath.Join(blobDir, strings.TrimPrefix(digest, "sha256:"))
	writeFile(t, blobPath, body)
	// The file contains JSON business fields that are absent from the envelope.
	if len(body) <= spi.ClaimCheckThresholdBytes || len(records[0].Event.Payload) != 0 || records[0].Event.PayloadRef != digest {
		t.Fatal("fixture did not cross the claim check boundary")
	}
	runner := replay.NewFakeActionRunner()
	ok := replayCLI(t, cli.Options{Runner: runner}, archive, stream, "--blobs-dir", blobDir)
	mutated := bytes.Clone(body)
	mutated[len(mutated)-3] = 'b'
	if !json.Valid(mutated) || blobDigest(mutated) == digest {
		t.Fatal("bad claim control must retain valid JSON and change the digest")
	}
	writeFile(t, blobPath, mutated)
	blockedRunner := replay.NewFakeActionRunner()
	opts := cli.Options{Runner: blockedRunner}
	bad := replayCLI(t, opts, archive, stream, "--blobs-dir", blobDir)
	missing := replayCLI(t, opts, archive, stream)
	// PENDING_IMPL: replay hydrates the matching file and rejects missing or mismatched blobs before dispatch.
	pendingCLI(t)
	assertHandoff(t, report(t, ok, plan.PlanRevision), "run-207")
	assertSingleAction(t, runner.Recorded(), "sofa_new_run")
	bad.requireError(t, 1)
	missing.requireError(t, 1)
	if got := blockedRunner.Recorded(); len(got) != 0 {
		t.Fatalf("invalid claim checks dispatched actions: %+v", got)
	}
}

func TestCLI_BinarySmoke(t *testing.T) {
	bin := filepath.Join(t.TempDir(), "nerv")
	if runtime.GOOS == "windows" {
		bin += ".exe"
	}
	build := exec.CommandContext(t.Context(), "go", "build", "-o", bin, "./cmd/nerv")
	build.Dir = filepath.Join("..", "..")
	build.Env = qualityscope.PureGoEnv(os.Environ())
	if output, err := build.CombinedOutput(); err != nil {
		t.Fatalf("go build ./cmd/nerv: %v\n%s", err, output)
	}
	var stdout, stderr bytes.Buffer
	version := exec.CommandContext(t.Context(), bin, "--version")
	version.Stdout, version.Stderr = &stdout, &stderr
	if err := version.Run(); err != nil || strings.TrimSpace(stdout.String()) != "nerv version dev" || stderr.Len() != 0 {
		t.Fatalf("nerv --version: err=%v stdout=%q stderr=%q", err, &stdout, &stderr)
	}
	t.Run("validate", func(t *testing.T) {
		dir := configDir(t, minimalHCL)
		fixturePlan(t, dir, lang.NewSchemaRegistry(), false)
		validate := exec.CommandContext(t.Context(), bin, "validate", "--json")
		validate.Dir = dir // Exercise the default configuration directory in a real process.
		stdout.Reset()
		stderr.Reset()
		validate.Stdout, validate.Stderr = &stdout, &stderr
		err := validate.Run()
		// PENDING_IMPL: the executable validates a real file in the current directory.
		pendingCLI(t)
		if err != nil {
			t.Fatalf("nerv validate: %v; stdout=%q stderr=%q", err, &stdout, &stderr)
		}
		requireValid(t, result{0, stdout.String(), stderr.String()})
	})
}

func TestCLI_Step1(t *testing.T) {
	t.Parallel()
	t.Run("5.2 sofa run SLA", testSLA)
	t.Run("5.3 PR auto merge", testPRMerge)
	t.Run("5.6 retire", testRetire)
}

type milestoneCase struct {
	name    string
	records []replay.StreamRecord
	check   func(*testing.T, replay.ReplayReport, []replay.RecordedAction)
}

func runMilestone(t *testing.T, source string, cases ...milestoneCase) {
	t.Helper()
	dir := configDir(t, source)
	baseline := fixturePlan(t, dir, fixtureRegistry(t), false)
	archive := filepath.Join(dir, "unit & fixture.nervplan")
	requireAbsent(t, archive)
	v := runCLI(t.Context(), cli.Options{}, "validate", dir, "--json")
	p := runCLI(t.Context(), cli.Options{}, "plan", dir, "--out", archive, "--json")
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			stream, records := writeStream(t, tc.records...)
			runner := replay.NewFakeActionRunner()
			r := replayCLI(t, cli.Options{Runner: runner}, archive, stream)
			defaultRunner := replayCLI(t, cli.Options{}, archive, stream)
			// Verify the fixture against the already shipped harness, independently of CLI wiring.
			fixtureRunner := replay.NewFakeActionRunner()
			harness, err := replay.NewReplayHarness(replay.ReplayConfig{Plan: baseline, Runner: fixtureRunner})
			if err != nil {
				t.Fatal(err)
			}
			want, err := harness.Run(t.Context(), records)
			if err != nil {
				t.Fatalf("replay fixture rejected: %v", err)
			}
			tc.check(t, want, fixtureRunner.Recorded())
			// PENDING_IMPL: the same rules and events close the loop through validate, plan, and replay.
			pendingCLI(t)
			requireValid(t, v)
			actual := requirePlan(t, p, archive, false)
			tc.check(t, report(t, r, actual.PlanRevision), runner.Recorded())
			report(t, defaultRunner, actual.PlanRevision)
			if defaultRunner.stdout != r.stdout {
				t.Fatalf("default and injected fake runner reports differ:\ndefault: %s\ninjected: %s", defaultRunner.stdout, r.stdout)
			}
		})
	}
}

func writeStream(t *testing.T, input ...replay.StreamRecord) (string, []replay.StreamRecord) {
	t.Helper()
	var wire bytes.Buffer
	enc := json.NewEncoder(&wire)
	for _, rec := range input {
		if err := enc.Encode(rec); err != nil {
			t.Fatal(err)
		}
	}
	path := filepath.Join(t.TempDir(), "stream events.jsonl")
	writeFile(t, path, wire.Bytes())
	records, err := replay.LoadStream(bytes.NewReader(readFile(t, path)))
	if err != nil || len(records) != len(input) {
		t.Fatalf("invalid JSONL fixture: loaded %d records, want %d; %v", len(records), len(input), err)
	}
	return path, records
}

func event(id, typ, name, key string, at time.Duration, payload string) replay.StreamRecord {
	observed := time.Date(2026, time.January, 1, 0, 0, 0, 0, time.UTC).Add(at)
	return replay.StreamRecord{Kind: replay.RecordEvent, Event: &protocol.EventEnvelope{
		EventID: id, RootEventIDs: []string{id}, ResourceKey: key,
		ObservedAt: observed, SignalType: typ, SignalName: name, Payload: []byte(payload),
	}}
}

func tick(delta time.Duration) replay.StreamRecord {
	return replay.StreamRecord{Kind: replay.RecordTick, AdvanceMS: delta.Milliseconds()}
}

func report(t *testing.T, r result, revision string) replay.ReplayReport {
	t.Helper()
	out := requireJSON[replay.ReplayReport](t, r, 0)
	if out.PlanRevision != revision || out.Actions == nil || out.Warnings == nil ||
		out.GateStates == nil || out.TimeoutPhases == nil || out.ReflexPhases == nil {
		t.Fatalf("missing replay report fields or incorrect archive revision: %s", r.stdout)
	}
	return out
}

func assertSingleAction(t *testing.T, actions []replay.RecordedAction, actionType string) replay.RecordedAction {
	t.Helper()
	if len(actions) != 1 {
		t.Fatalf("want one %s action, got %+v", actionType, actions)
	}
	action := actions[0]
	if action.ActionType != actionType || action.OperationID == "" || action.IsReconcile || action.Status != spi.ActionStatusSucceeded {
		t.Fatalf("unexpected action: %+v", action)
	}
	return action
}

func assertNoActions(t *testing.T, out replay.ReplayReport, calls []replay.RecordedAction) {
	t.Helper()
	if len(out.Actions) != 0 || len(calls) != 0 {
		t.Fatalf("unexpected action: report=%+v runner=%+v", out.Actions, calls)
	}
}

const slaHCL = statusHCL + `
reflex "sofa_new_run" "dispatch_to_sofa" {
  on        = signal.sofa_run_event.status
  when      = self.event.status == "REQUESTED"
  plan_file = "./plans/sla.sofaplan"
  envs      = { UPSTREAM_RUN_ID = self.event.run_id }
}
gate "sofa_run_sla" {
  key_by = string
  on "started" {
    from = reflex.sofa_new_run.dispatch_to_sofa.succeeded
    key  = self.event.run_id
  }
  on "terminal" {
    from = signal.sofa_run_event.status
    key  = self.event.run_id
    when = self.event.status == "SUCCEEDED"
  }
  merge {
    started_at   = min_time(on.started.observed_at)
    terminal_at  = max_time(on.terminal.terminal_at)
    issue_number = max(on.started.issue_number)
  }
  derived {
    in_progress = started_at != null && terminal_at == null
  }
}
timeout "sofa_delivery_overdue" {
  while = gate.sofa_run_sla.in_progress
  after = "2h"
}
reflex "github_issue_comment" "notify_sla_delay" {
  on           = timeout.sofa_delivery_overdue.expired
  repo         = "lonegunmanb/sofa"
  issue_number = gate.sofa_run_sla.issue_number
  body         = "Run ${self.key} is overdue"
  require {
    condition = gate.sofa_run_sla.in_progress
  }
}
gate "notification_receipt" {
  key_by = string
  on "alert" {
    from = reflex.github_issue_comment.notify_sla_delay.succeeded
    key  = self.key
  }
  merge {
    receipts = max(1)
  }
  derived {
    confirmed = receipts == 1
  }
}
`

func testSLA(t *testing.T) {
	const key = "run-42"
	const timer = "timeout.sofa_delivery_overdue"
	start := event("started", "reflex", "reflex.sofa_new_run.dispatch_to_sofa.succeeded", key, 0, `{"run_id":"run-42","issue_number":42}`)
	terminal := event("completed", "sofa_run_event", "status", key, time.Hour,
		`{"run_id":"run-42","status":"SUCCEEDED","terminal_at":"2026-01-01T01:00:00Z"}`)
	early := tick(2*time.Hour - time.Millisecond)
	runMilestone(t, slaHCL,
		milestoneCase{"before deadline", []replay.StreamRecord{start, early}, func(t *testing.T, out replay.ReplayReport, calls []replay.RecordedAction) {
			assertNoActions(t, out, calls)
			if out.TimeoutPhases[timer][key] != timeoutdomain.PhaseArmed || out.TicksProcessed != 1 {
				t.Fatalf("timer not armed before the deadline: %+v", out)
			}
		}},
		milestoneCase{"terminal suppresses alarm", []replay.StreamRecord{start, terminal, tick(2 * time.Hour)}, func(t *testing.T, out replay.ReplayReport, calls []replay.RecordedAction) {
			assertNoActions(t, out, calls)
			if out.TimeoutPhases[timer][key] != timeoutdomain.PhaseIdle {
				t.Fatalf("timer not disarmed by completion: %+v", out.TimeoutPhases)
			}
		}},
		milestoneCase{"deadline emits succeeded receipt", []replay.StreamRecord{start, early, tick(time.Millisecond)}, func(t *testing.T, out replay.ReplayReport, calls []replay.RecordedAction) {
			assertSingleAction(t, out.Actions, "github_issue_comment")
			action := assertSingleAction(t, calls, "github_issue_comment")
			var payload struct {
				IssueNumber int    `json:"issue_number"`
				Body        string `json:"body"`
			}
			if err := json.Unmarshal(action.PayloadJSON, &payload); err != nil || payload.IssueNumber != 42 || payload.Body != "Run run-42 is overdue" {
				t.Fatalf("unexpected alert payload: %s; err=%v", action.PayloadJSON, err)
			}
			if out.TimeoutPhases[timer][key] != timeoutdomain.PhaseExpired ||
				out.ReflexPhases["reflex.github_issue_comment.notify_sla_delay"][key] != reflexdomain.PhaseSucceeded ||
				out.GateStates["gate.notification_receipt"][key].Pins["confirmed"] != gatedomain.TriTrue {
				t.Fatalf("deadline did not close the timeout, reflex, and receipt loop: %+v", out)
			}
		}},
	)
}

const prHCL = `
signal "github_pr_state" "pr" { repo = "lonegunmanb/sofa" }
signal "github_checks_rollup" "ci" { repo = "lonegunmanb/sofa" }
signal "github_pr_review" "agent_rev" {
  repo     = "lonegunmanb/sofa"
  reviewer = "sofa-independent-reviewer"
}
gate "pr_auto_merge" {
  key_by = number
  on "pr" {
    from = signal.github_pr_state.pr
    key  = self.event.pr_number
  }
  on "ci" {
    from = signal.github_checks_rollup.ci
    key  = self.event.pr_number
  }
  on "review" {
    from = signal.github_pr_review.agent_rev
    key  = self.event.pr_number
  }
  merge {
    pr_open     = latest_by_revision(on.pr.updated_at_seq, on.pr.state == "OPEN")
    head_sha    = latest_by_revision(on.pr.updated_at_seq, on.pr.head_sha)
    labels      = latest_by_revision(on.pr.updated_at_seq, on.pr.labels)
    checks_sha  = latest_by_revision(on.ci.check_eval_seq, on.ci.head_sha)
    checks_pass = latest_by_revision(on.ci.check_eval_seq, on.ci.all_required_passed)
    review_sha  = latest_by_revision(on.review.submitted_at_seq, on.review.commit_sha)
    verdict     = latest_by_revision(on.review.submitted_at_seq, on.review.verdict)
  }
  derived {
    ready = (
      pr_open == true && head_sha != null && contains(labels, "非关键路径") &&
      checks_sha == head_sha && checks_pass == true && review_sha == head_sha && verdict == "APPROVED"
    )
  }
}
reflex "github_merge_pr" "merge_non_critical" {
  on = rising(gate.pr_auto_merge.ready)
  require {
    condition = gate.pr_auto_merge.ready
    unchanged = [gate.pr_auto_merge.head_sha]
  }
  repo              = "lonegunmanb/sofa"
  pr_number         = self.key
  expected_head_sha = gate.pr_auto_merge.head_sha
  verify_labels     = ["非关键路径"]
  merge_method      = "squash"
}
`

func testPRMerge(t *testing.T) {
	const key = "42"
	green := event("checks-green", "github_checks_rollup", "ci", key, 3*time.Minute,
		`{"pr_number":42,"check_eval_seq":3,"head_sha":"head-abc","all_required_passed":true}`)
	approve := event("review-approved", "github_pr_review", "agent_rev", key, 2*time.Minute,
		`{"pr_number":42,"submitted_at_seq":2,"commit_sha":"head-abc","verdict":"APPROVED"}`)
	stale := event("checks-stale", "github_checks_rollup", "ci", key, time.Minute,
		`{"pr_number":42,"check_eval_seq":1,"head_sha":"head-old","all_required_passed":false}`)
	pr := event("pr-open", "github_pr_state", "pr", key, 0,
		`{"pr_number":42,"updated_at_seq":1,"head_sha":"head-abc","state":"OPEN","labels":["非关键路径"]}`)
	runMilestone(t, prHCL,
		milestoneCase{"incomplete evidence", []replay.StreamRecord{green, approve, stale}, func(t *testing.T, out replay.ReplayReport, calls []replay.RecordedAction) {
			assertNoActions(t, out, calls)
			if out.GateStates["gate.pr_auto_merge"][key].Pins["ready"] == gatedomain.TriTrue {
				t.Fatal("merge gate became ready without PR evidence")
			}
		}},
		milestoneCase{"out of order with a duplicate", []replay.StreamRecord{green, approve, stale, pr, green}, func(t *testing.T, out replay.ReplayReport, calls []replay.RecordedAction) {
			state := out.GateStates["gate.pr_auto_merge"][key]
			if state.Pins["ready"] != gatedomain.TriTrue || state.Conflict || state.Slots["checks_sha"].Rev != 3 ||
				out.ReflexPhases["reflex.github_merge_pr.merge_non_critical"][key] != reflexdomain.PhaseSucceeded {
				t.Fatalf("out of order evidence did not converge: %+v", out)
			}
			assertSingleAction(t, out.Actions, "github_merge_pr")
			action := assertSingleAction(t, calls, "github_merge_pr")
			var payload struct {
				PRNumber        int      `json:"pr_number"`
				ExpectedHeadSHA string   `json:"expected_head_sha"`
				VerifyLabels    []string `json:"verify_labels"`
			}
			if err := json.Unmarshal(action.PayloadJSON, &payload); err != nil || payload.PRNumber != 42 ||
				payload.ExpectedHeadSHA != "head-abc" || !slices.Equal(payload.VerifyLabels, []string{"非关键路径"}) {
				t.Fatalf("merge did not use the converged head and labels: %s; err=%v", action.PayloadJSON, err)
			}
		}},
	)
}

const retireHCL = `
nerv {
  retire "chained_ok" {
    on = reflex.sofa_new_run.start_slice_208.succeeded
  }
  retire "upstream_aborted" {
    on   = signal.sofa_run_event.watch_207
    when = contains(["FAILED", "CANCELED", "DELETED"], self.event.status)
  }
}
signal "sofa_run_event" "watch_207" { run_id = "run-207" }
reflex "sofa_new_run" "start_slice_208" {
  on        = signal.sofa_run_event.watch_207
  when      = self.event.status == "SUCCEEDED"
  plan_file = "./plans/slice-208.sofaplan"
  envs      = { UPSTREAM_RUN_ID = self.event.run_id }
}
`

func retireEvent(id, key, status string, at time.Duration) replay.StreamRecord {
	return event(id, "sofa_run_event", "watch_207", key, at, fmt.Sprintf(`{"run_id":%q,"status":%q}`, key, status))
}

func testRetire(t *testing.T) {
	const key = "run-207"
	first := retireEvent("done-207", key, "SUCCEEDED", 0)
	later := retireEvent("later-success", "another-run", "SUCCEEDED", time.Minute)
	aborted := retireEvent("aborted-207", key, "CANCELED", 0)
	runMilestone(t, retireHCL,
		milestoneCase{"later event alone can dispatch", []replay.StreamRecord{later}, func(t *testing.T, out replay.ReplayReport, calls []replay.RecordedAction) {
			assertHandoff(t, out, "another-run")
			assertSingleAction(t, calls, "sofa_new_run")
		}},
		milestoneCase{"success tombstones later actions", []replay.StreamRecord{first, later, tick(time.Hour)}, func(t *testing.T, out replay.ReplayReport, calls []replay.RecordedAction) {
			assertHandoff(t, out, key)
			assertSingleAction(t, calls, "sofa_new_run")
			if _, exists := out.ReflexPhases["reflex.sofa_new_run.start_slice_208"]["another-run"]; exists {
				t.Fatal("later event created reflex state after retirement")
			}
		}},
		milestoneCase{"upstream abort tombstones without a handoff", []replay.StreamRecord{aborted, later}, func(t *testing.T, out replay.ReplayReport, calls []replay.RecordedAction) {
			assertNoActions(t, out, calls)
			if out.UnitStatus != replay.UnitResolved || out.RetireReason != "upstream_aborted" {
				t.Fatalf("upstream abort did not retire the plan: %+v", out)
			}
		}},
	)
}

func assertHandoff(t *testing.T, out replay.ReplayReport, key string) {
	t.Helper()
	if out.UnitStatus != replay.UnitResolved || out.RetireReason != "chained_ok" ||
		out.ReflexPhases["reflex.sofa_new_run.start_slice_208"][key] != reflexdomain.PhaseSucceeded {
		t.Fatalf("successful handoff did not resolve the unit: %+v", out)
	}
	action := assertSingleAction(t, out.Actions, "sofa_new_run")
	var payload struct {
		Envs map[string]string `json:"envs"`
	}
	if err := json.Unmarshal(action.PayloadJSON, &payload); err != nil || payload.Envs["UPSTREAM_RUN_ID"] != key {
		t.Fatalf("handoff did not use the upstream run ID %q: %s; err=%v", key, action.PayloadJSON, err)
	}
}

// This registry checks fixture construction independently of the default CLI
// registry. Only the cycle injection uses it when calling the CLI itself.
func fixtureRegistry(t *testing.T) *lang.SchemaRegistry {
	t.Helper()
	reg := lang.NewSchemaRegistry()
	str, num, boolean := cty.String, cty.Number, cty.Bool
	for _, schema := range []lang.BlockSchema{
		fixtureSchema(lang.KindSignal, "sofa_run_event", map[string]cty.Type{"run_id": str},
			map[string]cty.Type{"run_id": str, "status": str, "terminal_at": str}),
		fixtureSchema(lang.KindSignal, "github_pr_state", map[string]cty.Type{"repo": str},
			map[string]cty.Type{"pr_number": num, "updated_at_seq": num, "head_sha": str, "state": str, "labels": cty.List(str)}),
		fixtureSchema(lang.KindSignal, "github_checks_rollup", map[string]cty.Type{"repo": str},
			map[string]cty.Type{"pr_number": num, "check_eval_seq": num, "head_sha": str, "all_required_passed": boolean}),
		fixtureSchema(lang.KindSignal, "github_pr_review", map[string]cty.Type{"repo": str, "reviewer": str},
			map[string]cty.Type{"pr_number": num, "submitted_at_seq": num, "commit_sha": str, "verdict": str}),
		fixtureSchema(lang.KindReflex, "github_issue_comment", map[string]cty.Type{"repo": str, "issue_number": num, "body": str}, nil),
		fixtureSchema(lang.KindReflex, "github_merge_pr", map[string]cty.Type{
			"repo": str, "pr_number": num, "expected_head_sha": str, "verify_labels": cty.List(str), "merge_method": str,
		}, nil),
		fixtureSchema(lang.KindReflex, "sofa_new_run", map[string]cty.Type{"plan_file": str, "envs": cty.Map(str)},
			map[string]cty.Type{"run_id": str, "observed_at": str, "issue_number": num}),
		fixtureSchema(lang.KindReflex, "fixture_act", nil, map[string]cty.Type{"ready": boolean}),
		fixtureSchema(lang.KindReflex, "nib_run_task", map[string]cty.Type{"payload": str}, nil),
		fixtureSchema(lang.KindTask, "nib_inspect_repo", nil, nil),
	} {
		if err := reg.Register(schema); err != nil {
			t.Fatalf("register fixture schema %q: %v", schema.TypeName, err)
		}
	}
	return reg
}

func fixtureSchema(kind lang.BlockKind, typ string, attrs, outputs map[string]cty.Type) lang.BlockSchema {
	provider, _, _ := strings.Cut(typ, "_")
	schema := lang.BlockSchema{Kind: kind, Provider: provider, TypeName: typ, Outputs: outputs, Execution: spi.ExecutionPureNetworkIO}
	schema.Attributes = make(map[string]lang.AttrSchema, len(attrs))
	for name, attrType := range attrs {
		schema.Attributes[name] = lang.AttrSchema{Name: name, Type: attrType}
	}
	if kind == lang.KindReflex {
		schema.Idempotency = spi.IdempotencyIdempotent
	}
	switch typ {
	case "github_merge_pr":
		schema.Idempotency = spi.IdempotencyReconcilable
	case "nib_run_task":
		schema.Idempotency, schema.Execution = spi.IdempotencyNonReplayable, spi.ExecutionComplexOffload
	case "nib_inspect_repo":
		schema.MaxTimeout, schema.Execution = 120*time.Second, spi.ExecutionComplexOffload
	}
	return schema
}
