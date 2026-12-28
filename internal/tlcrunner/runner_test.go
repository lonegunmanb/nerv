package tlcrunner_test

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lonegunmanb/nerv/internal/tlcrunner"
	"github.com/lonegunmanb/nerv/tools/tla2tools"
)

const successBanner = "Model checking completed. No error has been found."
const successOutput = successBanner + "\n4,567,890 states generated, 1,234,567 distinct states found, 0 states left on queue.\n"
const unitTLA = "---- MODULE Model ----\n====\n"
const unitCFG = "INIT Init\nNEXT Next\n"

func TestComputeFingerprint(t *testing.T) {
	t.Parallel()
	tool := tla2tools.PinnedSHA256
	base := tlcrunner.ComputeFingerprint([]byte(unitTLA), []byte(unitCFG), tool, false)
	crlf := func(s string) string { return strings.ReplaceAll(s, "\n", "\r\n") }
	// PENDING_IMPL: Fingerprints have a SHA-256 encoding and normalize both file inputs independently.
	pendingRunner(t)
	if !regexp.MustCompile(`^sha256:[0-9a-f]{64}$`).MatchString(base) {
		t.Fatalf("fingerprint format = %q", base)
	}
	for _, tc := range []struct{ tla, cfg string }{
		{crlf(unitTLA), unitCFG}, {unitTLA, crlf(unitCFG)}, {crlf(unitTLA), crlf(unitCFG)},
	} {
		if got := tlcrunner.ComputeFingerprint([]byte(tc.tla), []byte(tc.cfg), tool, false); got != base {
			t.Errorf("line-ending change: got %q, want %q", got, base)
		}
	}
	for _, tc := range []struct {
		name, tla, cfg, tool string
		deadlock             bool
	}{
		{"TLA byte", strings.Replace(unitTLA, "Model", "Nodel", 1), unitCFG, tool, false},
		{"CFG byte", unitTLA, strings.Replace(unitCFG, "Init", "Anit", 1), tool, false},
		{"toolchain", unitTLA, unitCFG, tool + "!", false},
		{"deadlock", unitTLA, unitCFG, tool, true},
	} {
		if got := tlcrunner.ComputeFingerprint([]byte(tc.tla), []byte(tc.cfg), tc.tool, tc.deadlock); got == base {
			t.Errorf("%s change reused fingerprint %q", tc.name, got)
		}
	}
}

func TestProofLock_IOAndMatching(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "missing parent", "proofs.lock.json")
	assertRunnerAbsent(t, path)
	empty, err := tlcrunner.LoadProofLock(path)
	// PENDING_IMPL: Missing locks initialize an empty v1 map; saving produces reloadable v1 JSON.
	pendingRunner(t)
	if err != nil || empty == nil || empty.Version != 1 || empty.Models == nil || len(empty.Models) != 0 {
		t.Fatalf("missing proof lock: lock = %+v, error = %v", empty, err)
	}
	const model = `café "quoted"/counter`
	entry := fixedEntry('a', 17)
	empty.Models[model] = entry
	empty.Models["blank"] = tlcrunner.ProofLockEntry{}
	if err := tlcrunner.SaveProofLock(path, empty); err != nil {
		t.Fatal(err)
	}
	assertProofEntry(t, path, model, entry.Fingerprint, entry.DistinctStates)
	loaded, err := tlcrunner.LoadProofLock(path)
	if err != nil || loaded == nil || loaded.Version != 1 || loaded.Models[model] != entry {
		t.Fatalf("reloaded lock = %+v, error = %v", loaded, err)
	}
	if !tlcrunner.CheckProofLock(loaded, model, entry.Fingerprint) ||
		tlcrunner.CheckProofLock(loaded, "unknown", entry.Fingerprint) ||
		tlcrunner.CheckProofLock(loaded, model, fixedEntry('b', 0).Fingerprint) ||
		tlcrunner.CheckProofLock(loaded, "blank", "") ||
		tlcrunner.CheckProofLock(nil, model, entry.Fingerprint) {
		t.Fatal("CheckProofLock must require a matching model and nonempty fingerprint")
	}
}

func TestSaveProofLock_NonemptyDirectory(t *testing.T) {
	t.Parallel()
	parent := t.TempDir()
	path := filepath.Join(parent, "proofs.lock.json")
	if err := os.Mkdir(path, 0o750); err != nil {
		t.Fatal(err)
	}
	const contents = "keep this unrelated file"
	sentinel := filepath.Join(path, "sentinel")
	writeRunnerFile(t, sentinel, contents)
	lock := &tlcrunner.ProofLock{Version: 1, Models: map[string]tlcrunner.ProofLockEntry{"Model": fixedEntry('a', 5)}}
	err := tlcrunner.SaveProofLock(path, lock)
	// PENDING_IMPL: Failed publication preserves the target directory and cleans up temporary entries.
	pendingRunner(t)
	if err == nil {
		t.Fatal("SaveProofLock succeeded over a nonempty directory")
	}
	if got := readRunnerFile(t, sentinel); got != contents {
		t.Fatalf("sentinel = %q, want %q", got, contents)
	}
	assertOnlyRunnerEntry(t, parent, filepath.Base(path))
	assertOnlyRunnerEntry(t, path, filepath.Base(sentinel))

	// The same payload must save normally when the destination is usable.
	retryPath := filepath.Join(parent, "retry.lock.json")
	if err := tlcrunner.SaveProofLock(retryPath, lock); err != nil {
		t.Fatalf("save beside the blocked destination: %v", err)
	}
	assertProofEntry(t, retryPath, "Model", fixedEntry('a', 5).Fingerprint, 5)
}

func assertOnlyRunnerEntry(t *testing.T, dir, name string) {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil || len(entries) != 1 || entries[0].Name() != name {
		t.Fatalf("entries in %q = %v, error = %v; want only %q", dir, entries, err, name)
	}
}

type commandFunc func(context.Context, string, ...string) ([]byte, error)

func (f commandFunc) CombinedOutput(ctx context.Context, name string, args ...string) ([]byte, error) {
	return f(ctx, name, args...)
}

func javaOnly(name string) (string, error) {
	if name == "java" {
		return name, nil
	}
	return "", exec.ErrNotFound
}

// Remove the pending guard when the runner API stubs are replaced.
var runnerImplementationPending = true

func pendingRunner(t *testing.T) {
	t.Helper()
	if runnerImplementationPending {
		t.Skip("pending implementation in next worker")
	}
}

func TestRun_JavaArguments(t *testing.T) {
	for _, tc := range []struct {
		name, heapEnv, workersEnv, heap, workers string
		explicit                                 tlcrunner.RunOptions
	}{
		{name: "defaults", heap: "1536m", workers: "2"},
		{name: "environment", heapEnv: "512m", workersEnv: "3", heap: "512m", workers: "3"},
		{name: "explicit", heapEnv: "512m", workersEnv: "3", heap: "1g", workers: "4", explicit: tlcrunner.RunOptions{MaxHeap: "1g", Workers: 4, CheckDeadlock: true}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("NERV_TLC_MAX_HEAP", tc.heapEnv)
			t.Setenv("NERV_TLC_WORKERS", tc.workersEnv)
			fixture := modelOptions(t, "Model")
			t.Setenv(tla2tools.PathEnvVar, fixture.JarPath)
			opts := tc.explicit
			opts.ModelName, opts.TLAPath, opts.CFGPath = fixture.ModelName, fixture.TLAPath, fixture.CFGPath
			var calls, lookedUp []string
			var metaExists bool
			opts.LookPath = func(name string) (string, error) {
				lookedUp = append(lookedUp, name)
				return javaOnly(name)
			}
			opts.Exec = commandFunc(func(_ context.Context, name string, args ...string) ([]byte, error) {
				calls = append(calls, name)
				calls = append(calls, args...)
				info, err := os.Stat(argvValue(args, "-metadir"))
				metaExists = err == nil && info.IsDir()
				return []byte(successOutput), nil
			})
			result, err := tlcrunner.Run(t.Context(), opts)
			// PENDING_IMPL: Local Java wins; heap/workers honor precedence and the scratch directory is removed.
			pendingRunner(t)
			if err != nil || result.ModelName != opts.ModelName || !slices.Equal(lookedUp, []string{"java"}) {
				t.Fatalf("local run: result = %+v, error = %v, lookup = %q", result, err, lookedUp)
			}
			meta := argvValue(calls, "-metadir")
			want := []string{"java", "-XX:+UseParallelGC", "-Xmx" + tc.heap, "-cp", fixture.JarPath, "tlc2.TLC", "-workers", tc.workers, "-metadir", meta}
			if !opts.CheckDeadlock {
				want = append(want, "-deadlock")
			}
			want = append(want, "-config", opts.CFGPath, opts.TLAPath)
			if !slices.Equal(calls, want) || !metaExists {
				t.Fatalf("local argv = %q, want %q with a live metadir (found = %t)", calls, want, metaExists)
			}
			assertRunnerAbsent(t, meta)
		})
	}
}

func TestRun_ContainerArgv(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		runtime        string
		separateConfig bool
		lookups        []string
	}{
		{"podman", true, []string{"java", "podman"}},
		{"docker", false, []string{"java", "podman", "docker"}},
	} {
		t.Run(tc.runtime, func(t *testing.T) {
			opts := modelOptions(t, "Model")
			opts.MaxHeap, opts.Workers = "1g", 3
			if tc.separateConfig {
				opts.CFGPath = filepath.Join(t.TempDir(), "other model config.cfg")
				writeRunnerFile(t, opts.CFGPath, unitCFG)
			}
			var lookups, call []string
			opts.LookPath = func(name string) (string, error) {
				lookups = append(lookups, name)
				if name == tc.runtime || name == "docker" {
					return name, nil
				}
				return "", exec.ErrNotFound
			}
			opts.Exec = commandFunc(func(_ context.Context, name string, args ...string) ([]byte, error) {
				call = append(call, name)
				call = append(call, args...)
				return []byte(successOutput), nil
			})
			_, err := tlcrunner.Run(t.Context(), opts)
			// PENDING_IMPL: Container fallback publishes POSIX arguments and read-only mounts, with writable metadata.
			pendingRunner(t)
			if err != nil || !slices.Equal(lookups, tc.lookups) {
				t.Fatalf("container run: error = %v, lookups = %q, want %q", err, lookups, tc.lookups)
			}
			cfgMount := "/work/"
			want := []string{tc.runtime, "run", "--rm", "-v", filepath.Dir(opts.TLAPath) + ":/work:ro"}
			if tc.separateConfig {
				cfgMount = "/cfg/"
				want = append(want, "-v", filepath.Dir(opts.CFGPath)+":/cfg:ro")
			}
			want = append(want, "-v", opts.JarPath+":/tla/tla2tools.jar:ro", "eclipse-temurin:21-jre-alpine",
				"java", "-XX:+UseParallelGC", "-Xmx1g", "-cp", "/tla/tla2tools.jar", "tlc2.TLC",
				"-workers", "3", "-metadir", "/tmp/tlc-meta", "-deadlock", "-config", cfgMount+filepath.Base(opts.CFGPath), "/work/"+filepath.Base(opts.TLAPath))
			if !slices.Equal(call, want) {
				t.Fatalf("container argv = %q, want %q", call, want)
			}
		})
	}
}

func TestRun_PodmanRelativeInputsAndDefaultJar(t *testing.T) {
	t.Chdir(t.TempDir())
	t.Setenv(tla2tools.PathEnvVar, "") // Register restoration before unsetting it.
	if err := os.Unsetenv(tla2tools.PathEnvVar); err != nil {
		t.Fatal(err)
	}
	opts := tlcrunner.RunOptions{
		ModelName: "Model",
		TLAPath:   filepath.Join("models", "Model.tla"),
		CFGPath:   filepath.Join("config", "Model.cfg"),
		LookPath: func(name string) (string, error) {
			if name == "podman" {
				return name, nil
			}
			return "", exec.ErrNotFound
		},
	}
	jar := filepath.Join("tools", "tla", "tla2tools.jar")
	for path, body := range map[string]string{opts.TLAPath: unitTLA, opts.CFGPath: unitCFG, jar: "fake JAR"} {
		if err := os.MkdirAll(filepath.Dir(path), 0o750); err != nil {
			t.Fatal(err)
		}
		writeRunnerFile(t, path, body)
	}
	var command string
	var argv []string
	opts.Exec = commandFunc(func(_ context.Context, name string, args ...string) ([]byte, error) {
		command, argv = name, slices.Clone(args)
		return []byte(successOutput), nil
	})
	_, err := tlcrunner.Run(t.Context(), opts)
	// PENDING_IMPL: Checkout-relative inputs and the default JAR become host binds with POSIX container paths.
	pendingRunner(t)
	if err != nil || command != "podman" || len(argv) == 0 {
		t.Fatalf("Podman run: command = %q, argv = %q, error = %v", command, argv, err)
	}
	assertHostBind(t, argv, filepath.Dir(opts.TLAPath), "/work")
	assertHostBind(t, argv, filepath.Dir(opts.CFGPath), "/cfg")
	assertHostBind(t, argv, jar, "/tla/tla2tools.jar")
	if argvValue(argv, "-cp") != "/tla/tla2tools.jar" || argvValue(argv, "-config") != "/cfg/Model.cfg" || argv[len(argv)-1] != "/work/Model.tla" {
		t.Fatalf("Podman argv does not use the expected POSIX paths: %q", argv)
	}
}

func assertHostBind(t *testing.T, argv []string, source, target string) {
	t.Helper()
	for i := 0; i+1 < len(argv); i++ {
		host, ok := strings.CutSuffix(argv[i+1], ":"+target+":ro")
		if argv[i] != "-v" || !ok {
			continue
		}
		slash := filepath.ToSlash(host)
		if !filepath.IsAbs(host) && !strings.HasPrefix(slash, "./") && !strings.HasPrefix(slash, "../") {
			t.Fatalf("mount for %s uses a volume name instead of a host path: %q", target, host)
		}
		got, gotErr := os.Stat(host)
		want, wantErr := os.Stat(source)
		if gotErr != nil || wantErr != nil || !os.SameFile(got, want) {
			t.Fatalf("mount for %s resolves %q instead of %q (stat errors: %v, %v)", target, host, source, gotErr, wantErr)
		}
		return
	}
	t.Fatalf("no read-only mount for %s in %q", target, argv)
}

func argvValue(args []string, arg string) string {
	if i := slices.Index(args, arg); i >= 0 && i+1 < len(args) {
		return args[i+1]
	}
	return ""
}

func TestRun_ParsesTLCOutput(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, output, diagnostic string
		execErr                  error
		states                   int64
	}{
		{name: "thousands", output: successOutput, states: 1_234_567},
		{name: "final_count_after_progress", output: "Progress(5) at 2026-01-02 03:04:05: 220 states generated, 100 distinct states found, 5 states left on queue.\n" +
			successBanner + "\n4567890 states generated, 1234567 distinct states found, 0 states left on queue.\n", states: 1_234_567},
		{name: "zero", output: successBanner + "\n0 distinct states found\n"},
		{name: "invariant", output: "Error: Invariant Inv is violated.", diagnostic: "invariant", execErr: errors.New("exit status 12")},
		{name: "liveness", output: "Error: Temporal properties were violated.", diagnostic: "temporal", execErr: errors.New("exit status 13")},
		{name: "deadlock", output: "Error: Deadlock reached.", diagnostic: "deadlock", execErr: errors.New("exit status 11")},
		{name: "syntax", output: "Error: Syntax error in Model.tla.", diagnostic: "syntax", execErr: errors.New("exit status 150")},
		{name: "no_success_banner", output: "3 distinct states found\n", diagnostic: "any"},
		{name: "nonzero_with_success_banner", output: successOutput, diagnostic: "any", execErr: errors.New("exit status 1")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			opts := modelOptions(t, "Model")
			opts.Exec = commandFunc(func(context.Context, string, ...string) ([]byte, error) {
				return []byte(tc.output), tc.execErr
			})
			got, err := tlcrunner.Run(t.Context(), opts)
			// PENDING_IMPL: Require exit success and the TLC banner; distinguish failures and parse distinct counts.
			pendingRunner(t)
			if tc.diagnostic != "" {
				if err == nil || (tc.diagnostic != "any" && !strings.Contains(strings.ToLower(err.Error()), tc.diagnostic)) {
					t.Fatalf("Run error = %v, want %q diagnostic", err, tc.diagnostic)
				}
				return
			}
			if err != nil || got.DistinctStates != tc.states || got.RawOutput != tc.output || got.Skipped {
				t.Fatalf("Run = %+v, error = %v; want %d states and raw output %q", got, err, tc.states, tc.output)
			}
		})
	}
}

func TestRun_ReportsTLCExit150(t *testing.T) {
	t.Parallel()
	const banner = "Error: Parsing or semantic analysis failed."
	opts := modelOptions(t, "Model")
	opts.Exec = commandFunc(func(context.Context, string, ...string) ([]byte, error) {
		return []byte(banner + "\n"), errors.New("exit status 150")
	})
	_, err := tlcrunner.Run(t.Context(), opts)
	// PENDING_IMPL: The pinned parse failure gets a diagnosis even without the word syntax in TLC output.
	pendingRunner(t)
	if err == nil {
		t.Fatal("Run succeeded despite TLC exit 150")
	}
	// Reject errors that echo TLC output even after stripping the leading Error label.
	diagnostic := strings.ReplaceAll(strings.ToLower(err.Error()), "parsing or semantic analysis failed", "")
	if !regexp.MustCompile(`\b(parse|parser|parsing|semantic|syntax)\b`).MatchString(diagnostic) {
		t.Fatalf("Run error = %q, want a parse, semantic, or syntax diagnosis beyond the TLC banner", err)
	}
}

func TestRun_CommandDeadline(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name          string
		timeout, want time.Duration
	}{
		{"explicit", 25 * time.Millisecond, 25 * time.Millisecond},
		{"default", 0, 5 * time.Minute},
	} {
		t.Run(tc.name, func(t *testing.T) {
			opts := modelOptions(t, "Model")
			opts.Timeout = tc.timeout
			parent, cancelParent := context.WithTimeout(t.Context(), 10*time.Minute)
			defer cancelParent()
			safety, cancelSafety := context.WithTimeout(t.Context(), 2*time.Second)
			defer cancelSafety()
			var deadline, entered time.Time
			var hasDeadline bool
			var commandErr error
			opts.Exec = commandFunc(func(ctx context.Context, _ string, _ ...string) ([]byte, error) {
				entered = time.Now()
				deadline, hasDeadline = ctx.Deadline()
				if tc.timeout == 0 {
					return []byte(successOutput), nil
				}
				select {
				case <-ctx.Done():
					commandErr = ctx.Err()
				case <-safety.Done():
					commandErr = errors.New("test safety deadline expired")
				}
				return nil, commandErr
			})
			finished := make(chan error, 1)
			beforeRun := time.Now()
			go func() {
				_, err := tlcrunner.Run(parent, opts)
				finished <- err
			}()
			var err error
			select {
			case err = <-finished:
			case <-safety.Done():
				t.Fatalf("Run did not finish within the test safety bound: %v", safety.Err())
			}
			// PENDING_IMPL: The command gets the configured or default deadline, and a timed-out command fails Run.
			pendingRunner(t)
			parentDeadline, _ := parent.Deadline()
			if !hasDeadline || !deadline.Before(parentDeadline) || deadline.Before(beforeRun.Add(tc.want)) || deadline.After(entered.Add(tc.want)) {
				t.Fatalf("command deadline = %v (present: %t), want a %v deadline created during Run and before %v", deadline, hasDeadline, tc.want, parentDeadline)
			}
			if tc.timeout == 0 && err != nil {
				t.Fatalf("immediate command with default timeout failed: %v", err)
			}
			if tc.timeout != 0 && (err == nil || !errors.Is(commandErr, context.DeadlineExceeded)) {
				t.Fatalf("Run error = %v, command error = %v; want failure after the child deadline", err, commandErr)
			}
		})
	}
}

func TestRun_NoJavaOrContainerRuntime(t *testing.T) {
	t.Parallel()
	opts := modelOptions(t, "Model")
	var lookups []string
	opts.LookPath = func(name string) (string, error) {
		lookups = append(lookups, name)
		return "", exec.ErrNotFound
	}
	var calls atomic.Int32
	opts.Exec = countingSuccess(&calls)
	_, err := tlcrunner.Run(t.Context(), opts)
	// PENDING_IMPL: An unavailable runtime reports an error without invoking a process.
	pendingRunner(t)
	if err == nil || calls.Load() != 0 || !slices.Equal(lookups, []string{"java", "podman", "docker"}) {
		t.Fatalf("Run without tools: error = %v, execs = %d, lookups = %q", err, calls.Load(), lookups)
	}
}

func TestTLCRunner_Adversarial(t *testing.T) {
	// Probe 1: force_keeps_sibling and TestVerifyCached_ConcurrentUpdateLock — a writer must preserve sibling proofs.
	// Probe 2: model_key_and_input_boundaries and TestVerifyCached_ConcurrentUpdateLock — isolate model keys and merge aliased lock paths.
	// Probe 3: lock_hit_skips_execution and input_edit_invalidates_hit — count commands and inspect persisted proofs.
	// Probe 4: failed_run_keeps_disk, publish_failure_keeps_disk, and forced_reload_keeps_disk — failed verification cannot replace proofs.
	// Probe 5: corrupt_lock and forced_reload_keeps_disk — exercise raw on-disk JSON through VerifyCached.
	t.Run("force_keeps_sibling", testForceKeepsSibling)
	t.Run("model_key_and_input_boundaries", testModelKeyAndInputBoundaries)
	t.Run("lock_hit_skips_execution", testLockHitSkipsExecution)
	t.Run("input_edit_invalidates_hit", testInputEditInvalidatesHit)
	t.Run("failed_run_keeps_disk", testFailedRunKeepsDisk)
	t.Run("publish_failure_keeps_disk", testPublishFailureKeepsDisk)
	t.Run("corrupt_lock", testCorruptLock)
	t.Run("forced_reload_keeps_disk", testForcedReloadKeepsDisk)
}

func testLockHitSkipsExecution(t *testing.T) {
	t.Parallel()
	opts := modelOptions(t, "Model")
	fp := fixtureFingerprint(t, opts)
	original := seedLock(t, opts.LockPath, map[string]tlcrunner.ProofLockEntry{
		opts.ModelName: {Fingerprint: fp, DistinctStates: 3, VerifiedAt: fixedVerifiedAt},
	})
	var calls, lookups atomic.Int32
	opts.Exec = countingSuccess(&calls)
	opts.LookPath = func(name string) (string, error) {
		lookups.Add(1)
		return javaOnly(name)
	}
	opts.UpdateLock = true
	writeRunnerFile(t, opts.TLAPath, strings.ReplaceAll(unitTLA, "\n", "\r\n"))
	writeRunnerFile(t, opts.CFGPath, strings.ReplaceAll(unitCFG, "\n", "\r\n"))
	got, err := tlcrunner.VerifyCached(t.Context(), opts)
	// PENDING_IMPL: A persisted hit survives CRLF and needs no lookup, command, or lock rewrite.
	pendingRunner(t)
	if err != nil || !got.Skipped || got.ModelName != opts.ModelName || got.Fingerprint != fp || got.Duration != 0 {
		t.Fatalf("cache hit: result = %+v, error = %v", got, err)
	}
	if calls.Load() != 0 || lookups.Load() != 0 || readRunnerFile(t, opts.LockPath) != original {
		t.Fatalf("cache hit: commands = %d, lookups = %d, or lock was rewritten", calls.Load(), lookups.Load())
	}
	opts.CheckDeadlock = true
	opts.UpdateLock = false
	miss, err := tlcrunner.VerifyCached(t.Context(), opts)
	if err != nil || miss.Skipped || miss.Fingerprint == fp || miss.Fingerprint != fixtureFingerprint(t, opts) || calls.Load() != 1 {
		t.Fatalf("cache lookup after CheckDeadlock changed: result = %+v, error = %v, calls = %d", miss, err, calls.Load())
	}
	if readRunnerFile(t, opts.LockPath) != original {
		t.Fatal("verification with UpdateLock disabled rewrote the lock")
	}
}

func testInputEditInvalidatesHit(t *testing.T) {
	t.Parallel()
	for _, input := range []string{"TLA", "CFG"} {
		t.Run(input, func(t *testing.T) {
			opts := modelOptions(t, "Model") // UpdateLock stays false for both calls.
			fp := fixtureFingerprint(t, opts)
			original := seedLock(t, opts.LockPath, map[string]tlcrunner.ProofLockEntry{
				opts.ModelName: {Fingerprint: fp, DistinctStates: 3, VerifiedAt: fixedVerifiedAt},
			})
			var calls atomic.Int32
			opts.Exec = countingSuccess(&calls)
			hit, hitErr := tlcrunner.VerifyCached(t.Context(), opts)
			hitCalls := calls.Load()
			path, old, replacement := opts.TLAPath, "Model", "Nodel"
			if input == "CFG" {
				path, old, replacement = opts.CFGPath, "Init", "Anit"
			}
			before := readRunnerFile(t, path)
			after := strings.Replace(before, old, replacement, 1)
			if after == before {
				t.Fatalf("fixture %q does not contain %q", path, old)
			}
			writeRunnerFile(t, path, after)
			miss, missErr := tlcrunner.VerifyCached(t.Context(), opts)
			// PENDING_IMPL: One in-place input edit invalidates the hit without rewriting the old lock.
			pendingRunner(t)
			if hitErr != nil || !hit.Skipped || hit.Fingerprint != fp || hitCalls != 0 {
				t.Fatalf("initial hit: result = %+v, error = %v, commands = %d", hit, hitErr, hitCalls)
			}
			if missErr != nil || miss.Skipped || miss.Fingerprint == fp || miss.Fingerprint != fixtureFingerprint(t, opts) || calls.Load() != 1 {
				t.Fatalf("verification after %s edit: result = %+v, error = %v, commands = %d", input, miss, missErr, calls.Load())
			}
			if readRunnerFile(t, opts.LockPath) != original {
				t.Fatal("verification rewrote the old lock with UpdateLock disabled")
			}
		})
	}
}

func testForceKeepsSibling(t *testing.T) {
	t.Parallel()
	opts := modelOptions(t, "Model")
	opts.Force, opts.UpdateLock = true, true
	fp := fixtureFingerprint(t, opts)
	const sibling = `sibling "café"`
	other := fixedEntry('b', 7)
	seedLock(t, opts.LockPath, map[string]tlcrunner.ProofLockEntry{
		opts.ModelName: {Fingerprint: fp, DistinctStates: 2, VerifiedAt: fixedVerifiedAt},
		sibling:        other,
	})
	var calls atomic.Int32
	opts.Exec = countingSuccess(&calls)
	got, err := tlcrunner.VerifyCached(t.Context(), opts)
	// PENDING_IMPL: Force reruns a current proof and updates only its own entry.
	pendingRunner(t)
	if err != nil || got.Skipped || got.Fingerprint != fp || calls.Load() != 1 {
		t.Fatalf("forced verification: result = %+v, calls = %d, error = %v", got, calls.Load(), err)
	}
	assertProofEntry(t, opts.LockPath, opts.ModelName, fp, 1_234_567)
	if saved := decodeLock(t, opts.LockPath); len(saved.Models) != 2 || saved.Models[sibling] != other {
		t.Fatalf("forced verification changed sibling entry: %+v", saved.Models)
	}
	opts.Force = false
	got, err = tlcrunner.VerifyCached(t.Context(), opts)
	if err != nil || !got.Skipped || calls.Load() != 1 {
		t.Fatalf("reloaded cache: result = %+v, calls = %d, error = %v", got, calls.Load(), err)
	}
}

func testModelKeyAndInputBoundaries(t *testing.T) {
	t.Parallel()
	opts := modelOptions(t, "Model")
	fp := fixtureFingerprint(t, opts)
	original := seedLock(t, opts.LockPath, map[string]tlcrunner.ProofLockEntry{
		"same fingerprint, different key": {Fingerprint: fp, DistinctStates: 3, VerifiedAt: fixedVerifiedAt},
	})
	var calls atomic.Int32
	opts.Exec = countingSuccess(&calls)
	got, err := tlcrunner.VerifyCached(t.Context(), opts)
	// PENDING_IMPL: A sibling's digest cannot satisfy a miss, and adjacent input fields cannot alias.
	pendingRunner(t)
	if err != nil || got.Skipped || calls.Load() != 1 || readRunnerFile(t, opts.LockPath) != original {
		t.Fatalf("same-fingerprint sibling: result = %+v, calls = %d, error = %v, want one execution without a lock update", got, calls.Load(), err)
	}
	first := tlcrunner.ComputeFingerprint([]byte("a"), []byte("bc"), tla2tools.PinnedSHA256, false)
	second := tlcrunner.ComputeFingerprint([]byte("ab"), []byte("c"), tla2tools.PinnedSHA256, false)
	if first == second {
		t.Fatalf("ambiguous TLA/CFG boundaries produced the same fingerprint %q", first)
	}
}

func testFailedRunKeepsDisk(t *testing.T) {
	t.Parallel()
	opts := modelOptions(t, "Model")
	opts.UpdateLock = true
	previous := fixedEntry('b', 9)
	original := seedLock(t, opts.LockPath, map[string]tlcrunner.ProofLockEntry{"previous": previous})
	var calls atomic.Int32
	opts.Exec = commandFunc(func(context.Context, string, ...string) ([]byte, error) {
		calls.Add(1)
		return []byte("Error: Invariant Inv is violated."), errors.New("exit status 12")
	})
	_, err := tlcrunner.VerifyCached(t.Context(), opts)
	// PENDING_IMPL: Failed TLC execution must not touch the old proof, and a later retry can still publish.
	pendingRunner(t)
	if err == nil || calls.Load() != 1 || readRunnerFile(t, opts.LockPath) != original {
		t.Fatalf("failed verification: error = %v, commands = %d, or proof lock changed", err, calls.Load())
	}
	opts.Exec = countingSuccess(&calls)
	got, err := tlcrunner.VerifyCached(t.Context(), opts)
	if err != nil || got.Skipped || calls.Load() != 2 {
		t.Fatalf("retry after failure: result = %+v, error = %v, commands = %d", got, err, calls.Load())
	}
	assertProofEntry(t, opts.LockPath, opts.ModelName, fixtureFingerprint(t, opts), 1_234_567)
	if saved := decodeLock(t, opts.LockPath); len(saved.Models) != 2 || saved.Models["previous"] != previous {
		t.Fatalf("retry corrupted previous lock state: %+v", saved.Models)
	}
}

func testPublishFailureKeepsDisk(t *testing.T) {
	t.Parallel()
	opts := modelOptions(t, "Model")
	opts.Force, opts.UpdateLock = true, true
	parent := t.TempDir()
	opts.LockPath = filepath.Join(parent, "proofs.lock.json")
	original := seedLock(t, opts.LockPath, map[string]tlcrunner.ProofLockEntry{
		opts.ModelName: fixedEntry('a', 3),
		"sibling":      fixedEntry('b', 7),
	})
	requireDeniedLockReplacement(t, opts.LockPath)
	var calls atomic.Int32
	opts.Exec = countingSuccess(&calls)
	_, err := tlcrunner.VerifyCached(t.Context(), opts)
	// PENDING_IMPL: A successful command followed by a publication failure returns an error and preserves the old lock.
	pendingRunner(t)
	if err == nil || calls.Load() != 1 {
		t.Fatalf("forced verification: error = %v, commands = %d; want a publication error after one command", err, calls.Load())
	}
	if got := readRunnerFile(t, opts.LockPath); got != original {
		t.Fatalf("publication failure changed the proof lock: got %q, want %q", got, original)
	}
	assertOnlyRunnerEntry(t, parent, filepath.Base(opts.LockPath))
}

func requireDeniedLockReplacement(t *testing.T, lockPath string) {
	t.Helper()
	parent := filepath.Dir(lockPath)
	//nolint:tmgocheck // Directory write permission is deliberately removed to exercise publication rollback.
	if err := os.Chmod(parent, 0o500); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := os.Chmod(parent, 0o700); err != nil {
			t.Error(err)
		}
	})
	probe, err := os.CreateTemp(parent, "permission-probe-*")
	if err == nil {
		if err := probe.Close(); err != nil {
			t.Fatal(err)
		}
		t.Skip("directory permissions do not block atomic replacement for this process")
	}
	if !errors.Is(err, os.ErrPermission) {
		t.Fatalf("probe lock publication: got %v, want permission denied", err)
	}
	// Opening without truncating proves an in-place write could still damage the existing proof.
	old, err := os.OpenFile(lockPath, os.O_WRONLY, 0)
	if err != nil {
		t.Fatalf("the existing proof must remain writable: %v", err)
	}
	if err := old.Close(); err != nil {
		t.Fatal(err)
	}
}

func testForcedReloadKeepsDisk(t *testing.T) {
	t.Parallel()
	opts := modelOptions(t, "Model")
	opts.Force, opts.UpdateLock = true, true
	const original = `{"version":2,"models":{"sibling":{"fingerprint":"sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb","distinct_states":7,"verified_at":"2026-01-02T03:04:05Z"}}}`
	writeRunnerFile(t, opts.LockPath, original)
	var calls atomic.Int32
	opts.Exec = countingSuccess(&calls)
	_, err := tlcrunner.VerifyCached(t.Context(), opts)
	// PENDING_IMPL: Force bypasses the initial read; a version error on reload must not erase the old proofs.
	pendingRunner(t)
	if err == nil || !strings.Contains(strings.ToLower(err.Error()), "version") || calls.Load() != 1 {
		t.Fatalf("forced verification: error = %v, commands = %d; want a lock version error after one command", err, calls.Load())
	}
	if got := readRunnerFile(t, opts.LockPath); got != original {
		t.Fatalf("failed reload changed the proof lock: got %q, want %q", got, original)
	}
}

func testCorruptLock(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct{ name, contents string }{
		{"malformed_JSON", `{"version":1,"models":`},
		{"unknown_version", `{"version":2,"models":{}}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			opts := modelOptions(t, "Model")
			writeRunnerFile(t, opts.LockPath, tc.contents)
			opts.UpdateLock = true
			var calls atomic.Int32
			opts.Exec = countingSuccess(&calls)
			_, loadErr := tlcrunner.LoadProofLock(opts.LockPath)
			got, verifyErr := tlcrunner.VerifyCached(t.Context(), opts)
			// PENDING_IMPL: Invalid lock data fails closed before execution and is never reset to an empty lock.
			pendingRunner(t)
			if loadErr == nil || verifyErr == nil || got.Skipped || calls.Load() != 0 || readRunnerFile(t, opts.LockPath) != tc.contents {
				t.Fatalf("corrupt lock: load error = %v, verify result = %+v, verify error = %v, commands = %d, or lock changed", loadErr, got, verifyErr, calls.Load())
			}
		})
	}
}

func TestVerifyCached_ConcurrentUpdateLock(t *testing.T) {
	t.Parallel()
	a, b := modelOptions(t, "ModelA"), modelOptions(t, "ModelB")
	sep := string(filepath.Separator)
	b.LockPath = filepath.Dir(a.LockPath) + sep + "." + sep + filepath.Base(a.LockPath)
	a.UpdateLock, b.UpdateLock = true, true
	assertRunnerAbsent(t, a.LockPath)
	// The timeout is a deadlock guard; command overlap is measured by the handshake.
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	entered, release := make(chan struct{}, 2), make(chan struct{})
	fake := commandFunc(func(ctx context.Context, _ string, _ ...string) ([]byte, error) {
		entered <- struct{}{}
		select {
		case <-release:
			return []byte(successOutput), nil
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	})
	type outcome struct {
		result tlcrunner.VerifyResult
		err    error
	}
	completed := make(chan outcome, 2)
	for _, opts := range []tlcrunner.RunOptions{a, b} {
		opts.Exec = fake
		go func() {
			result, err := tlcrunner.VerifyCached(ctx, opts)
			completed <- outcome{result, err}
		}()
	}
	var outcomes []outcome
	started := 0
	for range 2 {
		select {
		case <-entered:
			started++
		case got := <-completed:
			outcomes = append(outcomes, got)
		case <-ctx.Done():
		}
	}
	close(release)
	for len(outcomes) < 2 {
		select {
		case got := <-completed:
			outcomes = append(outcomes, got)
		case <-ctx.Done():
			t.Fatalf("concurrent verification did not finish: %v; commands started = %d", ctx.Err(), started)
		}
	}
	// PENDING_IMPL: No lock is held across TLC; concurrent writers through path aliases preserve both proofs.
	pendingRunner(t)
	if started != 2 {
		t.Fatalf("only %d commands entered before release; want 2", started)
	}
	seen := make(map[string]bool)
	for _, got := range outcomes {
		if got.err != nil || got.result.Skipped {
			t.Fatalf("concurrent verification: result = %+v, error = %v", got.result, got.err)
		}
		seen[got.result.ModelName] = true
	}
	if len(decodeLock(t, a.LockPath).Models) != 2 || !seen[a.ModelName] || !seen[b.ModelName] {
		t.Fatalf("missing concurrent results: %v", outcomes)
	}
	for _, opts := range []tlcrunner.RunOptions{a, b} {
		assertProofEntry(t, a.LockPath, opts.ModelName, fixtureFingerprint(t, opts), 1_234_567)
	}
}

const fixedVerifiedAt = "2026-01-02T03:04:05Z"

func fixedEntry(digit byte, states int64) tlcrunner.ProofLockEntry {
	return tlcrunner.ProofLockEntry{
		Fingerprint:    "sha256:" + strings.Repeat(string(digit), 64),
		DistinctStates: states, VerifiedAt: fixedVerifiedAt,
	}
}

func modelOptions(t *testing.T, model string) tlcrunner.RunOptions {
	t.Helper()
	dir := t.TempDir()
	opts := tlcrunner.RunOptions{
		ModelName: model, TLAPath: filepath.Join(dir, model+".tla"), CFGPath: filepath.Join(dir, model+".cfg"),
		JarPath: filepath.Join(dir, "tools with spaces.jar"), LockPath: filepath.Join(dir, "proofs.lock.json"), LookPath: javaOnly,
	}
	writeRunnerFile(t, opts.TLAPath, strings.Replace(unitTLA, "Model", model, 1))
	writeRunnerFile(t, opts.CFGPath, unitCFG)
	writeRunnerFile(t, opts.JarPath, "test-only fake command input")
	return opts
}

func fixtureFingerprint(t *testing.T, opts tlcrunner.RunOptions) string {
	t.Helper()
	return tlcrunner.ComputeFingerprint([]byte(readRunnerFile(t, opts.TLAPath)), []byte(readRunnerFile(t, opts.CFGPath)), tla2tools.PinnedSHA256, opts.CheckDeadlock)
}

func countingSuccess(calls *atomic.Int32) commandFunc {
	return func(context.Context, string, ...string) ([]byte, error) {
		calls.Add(1)
		return []byte(successOutput), nil
	}
}

// These types describe the persisted contract independently of production JSON tags.
type diskProofLock struct {
	Version int                       `json:"version"`
	Models  map[string]diskProofEntry `json:"models"`
}

type diskProofEntry struct {
	Fingerprint    string `json:"fingerprint"`
	DistinctStates int64  `json:"distinct_states"`
	VerifiedAt     string `json:"verified_at"`
}

func seedLock(t *testing.T, path string, entries map[string]tlcrunner.ProofLockEntry) string {
	t.Helper()
	lock := diskProofLock{Version: 1, Models: make(map[string]diskProofEntry, len(entries))}
	for name, entry := range entries {
		lock.Models[name] = diskProofEntry(entry)
	}
	data, err := json.Marshal(lock)
	if err != nil {
		t.Fatal(err)
	}
	writeRunnerFile(t, path, string(data))
	return string(data)
}

func decodeLock(t *testing.T, path string) tlcrunner.ProofLock {
	t.Helper()
	data := readRunnerFile(t, path)
	var onDisk diskProofLock
	if err := json.Unmarshal([]byte(data), &onDisk); err != nil || onDisk.Version != 1 || onDisk.Models == nil || !strings.HasSuffix(data, "\n") {
		t.Fatalf("expected v1 proof lock JSON with a final newline, got %q, decode error = %v", data, err)
	}
	decoded := tlcrunner.ProofLock{Version: onDisk.Version, Models: make(map[string]tlcrunner.ProofLockEntry, len(onDisk.Models))}
	for name, entry := range onDisk.Models {
		decoded.Models[name] = tlcrunner.ProofLockEntry(entry)
	}
	return decoded
}

func assertProofEntry(t *testing.T, path, model, fp string, states int64) {
	t.Helper()
	entry, ok := decodeLock(t, path).Models[model]
	if !ok || entry.Fingerprint != fp || entry.DistinctStates != states {
		t.Fatalf("persisted proof %q = %+v (found = %t), want %q and %d distinct states", model, entry, ok, fp, states)
	}
	verifiedAt, err := time.Parse(time.RFC3339, entry.VerifiedAt)
	if err != nil || verifiedAt.Format(time.RFC3339) != verifiedAt.UTC().Format(time.RFC3339) {
		t.Fatalf("verified_at = %q, want RFC3339 UTC, error = %v", entry.VerifiedAt, err)
	}
}

func writeRunnerFile(t *testing.T, path, body string) {
	t.Helper()
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
}

func readRunnerFile(t *testing.T, path string) string {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return string(data)
}

func assertRunnerAbsent(t *testing.T, path string) {
	t.Helper()
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatalf("stat %q = %v, want not exist", path, err)
	}
}
