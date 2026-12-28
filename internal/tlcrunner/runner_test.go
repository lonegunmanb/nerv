package tlcrunner_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"regexp"
	"runtime"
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

func TestSaveProofLock_AtomicReplacementFailureKeepsExisting(t *testing.T) {
	t.Parallel()
	parent := t.TempDir()
	path := filepath.Join(parent, "proofs.lock.json")
	original := seedLock(t, path, map[string]tlcrunner.ProofLockEntry{
		"first":  fixedEntry('a', 3),
		"second": fixedEntry('b', 7),
	})
	replacement := &tlcrunner.ProofLock{Version: 1, Models: map[string]tlcrunner.ProofLockEntry{
		"first":  fixedEntry('a', 3),
		"second": fixedEntry('b', 7),
		"third":  fixedEntry('c', 9),
	}}
	replaceCalled := false
	boundaryContents := ""
	err := tlcrunner.SaveProofLockWithReplace(path, replacement, func(stagedPath, destinationPath string) error {
		replaceCalled = true
		boundaryContents = readRunnerFile(t, destinationPath)
		if info, statErr := os.Stat(stagedPath); statErr != nil || info.IsDir() || info.Size() == 0 {
			t.Fatalf("staged proof lock %q is missing or invalid: %v", stagedPath, statErr)
		}
		return errors.New("injected replacement failure")
	})
	if err == nil || !replaceCalled {
		t.Fatalf("SaveProofLockWithReplace: error = %v, replace called = %t; want forced failure", err, replaceCalled)
	}
	if boundaryContents != original {
		t.Fatalf("destination at replacement boundary = %q, want original %q", boundaryContents, original)
	}
	if got := readRunnerFile(t, path); got != original {
		t.Fatalf("replacement failure changed proof lock: got %q, want %q", got, original)
	}
	assertOnlyRunnerEntry(t, parent, filepath.Base(path))

	if err := tlcrunner.SaveProofLock(path, replacement); err != nil {
		t.Fatalf("successful replacement after forced failure: %v", err)
	}
	if got := decodeLock(t, path); len(got.Models) != 3 || got.Models["third"] != replacement.Models["third"] {
		t.Fatalf("successful replacement contents = %+v", got.Models)
	}
	assertOnlyRunnerEntry(t, parent, filepath.Base(path))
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
			opts.VerifyJar = fixture.VerifyJar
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
			if err != nil || result.ModelName != opts.ModelName || !slices.Equal(lookedUp, []string{"java"}) {
				t.Fatalf("local run: result = %+v, error = %v, lookup = %q", result, err, lookedUp)
			}
			meta := argvValue(calls, "-metadir")
			cfgArgument := filepath.Base(opts.CFGPath)
			want := []string{"java", "-XX:+UseParallelGC", "-Xmx" + tc.heap, "-cp", fixture.JarPath, "tlc2.TLC", "-workers", tc.workers, "-metadir", meta}
			if !opts.CheckDeadlock {
				want = append(want, "-deadlock")
			}
			want = append(want, "-config", cfgArgument, opts.TLAPath)
			resolvedCfg := filepath.Join(filepath.Dir(opts.TLAPath), argvValue(calls, "-config"))
			if !slices.Equal(calls, want) || !metaExists || !sameRunnerFile(t, resolvedCfg, opts.CFGPath) {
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
			if err != nil || !slices.Equal(lookups, tc.lookups) {
				t.Fatalf("container run: error = %v, lookups = %q, want %q", err, lookups, tc.lookups)
			}
			name := argvValue(call, "--name")
			if !strings.HasPrefix(name, "nerv-tlc-") {
				t.Fatalf("container run missing unique name: %q", call)
			}
			cfgArgument := path.Base(filepath.ToSlash(opts.CFGPath))
			wantConfig := path.Join("/work", cfgArgument)
			want := []string{tc.runtime, "run", "--rm", "--name", name, "-v", filepath.Dir(opts.TLAPath) + ":/work:ro"}
			if tc.separateConfig {
				cfgArgument = "../cfg/" + cfgArgument
				wantConfig = path.Join("/cfg", filepath.Base(opts.CFGPath))
				want = append(want, "-v", filepath.Dir(opts.CFGPath)+":/cfg:ro")
			}
			want = append(want, "-v", opts.JarPath+":/tla/tla2tools.jar:ro", "eclipse-temurin:21-jre-alpine",
				"java", "-XX:+UseParallelGC", "-Xmx1g", "-cp", "/tla/tla2tools.jar", "tlc2.TLC",
				"-workers", "3", "-metadir", "/tmp/tlc-meta", "-deadlock", "-config", cfgArgument, "/work/"+filepath.Base(opts.TLAPath))
			if !slices.Equal(call, want) {
				t.Fatalf("container argv = %q, want %q", call, want)
			}
			if resolved := path.Clean(path.Join("/work", argvValue(call, "-config"))); resolved != wantConfig {
				t.Fatalf("container -config %q resolves from /work to %q, want %q", argvValue(call, "-config"), resolved, wantConfig)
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
		VerifyJar: acceptAnyJar,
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
	if err != nil || command != "podman" || len(argv) == 0 {
		t.Fatalf("Podman run: command = %q, argv = %q, error = %v", command, argv, err)
	}
	assertHostBind(t, argv, filepath.Dir(opts.TLAPath), "/work")
	assertHostBind(t, argv, filepath.Dir(opts.CFGPath), "/cfg")
	assertHostBind(t, argv, jar, "/tla/tla2tools.jar")
	cfgArgument := argvValue(argv, "-config")
	if argvValue(argv, "-cp") != "/tla/tla2tools.jar" || cfgArgument != "../cfg/Model.cfg" ||
		path.Clean(path.Join("/work", cfgArgument)) != "/cfg/Model.cfg" || argv[len(argv)-1] != "/work/Model.tla" {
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

func TestRun_LocalJavaSplitConfigArgument(t *testing.T) {
	t.Parallel()
	opts := modelOptions(t, "Model")
	configDir := filepath.Join(t.TempDir(), "environment configs")
	if err := os.MkdirAll(configDir, 0o750); err != nil {
		t.Fatal(err)
	}
	opts.CFGPath = filepath.Join(configDir, "Model.cfg")
	writeRunnerFile(t, opts.CFGPath, unitCFG)
	var call []string
	opts.Exec = commandFunc(func(_ context.Context, name string, args ...string) ([]byte, error) {
		call = append(call, name)
		call = append(call, args...)
		return []byte(successOutput), nil
	})
	if _, err := tlcrunner.Run(t.Context(), opts); err != nil {
		t.Fatalf("split-directory local run: %v", err)
	}
	cfgArgument := argvValue(call, "-config")
	tlaArgument := call[len(call)-1]
	if cfgArgument == "" || filepath.IsAbs(cfgArgument) {
		t.Fatalf("local -config argument = %q, want a path relative to the model directory", cfgArgument)
	}
	resolved := filepath.Join(filepath.Dir(tlaArgument), cfgArgument)
	if !sameRunnerFile(t, resolved, opts.CFGPath) {
		t.Fatalf("local -config %q from model directory resolves to %q, want %q", cfgArgument, resolved, opts.CFGPath)
	}
}

func TestRun_LocalJavaSplitConfigThroughSymlinkedModelDirectory(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	realModelDir := filepath.Join(root, "checkout", "models")
	aliasModelDir := filepath.Join(root, "models")
	configDir := filepath.Join(root, "configs")
	if err := os.MkdirAll(realModelDir, 0o750); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(configDir, 0o750); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(realModelDir, aliasModelDir); err != nil {
		t.Fatalf("create model directory alias: %v", err)
	}
	const model = "---- MODULE Counter ----\nVARIABLE x\nInit == x = 0\nNext == x' = x\n====\n"
	const config = "INIT Init\nNEXT Next\nSPECIFICATION Spec\n"
	writeRunnerFile(t, filepath.Join(realModelDir, "Counter.tla"), model)
	cfgPath := filepath.Join(configDir, "Counter.cfg")
	writeRunnerFile(t, cfgPath, config)

	var calls atomic.Int32
	var configRead bool
	opts := tlcrunner.RunOptions{
		ModelName: "Counter", TLAPath: filepath.Join(aliasModelDir, "Counter.tla"), CFGPath: cfgPath,
		VerifyJar: acceptAnyJar, LookPath: javaOnly,
	}
	opts.Exec = commandFunc(func(_ context.Context, name string, args ...string) ([]byte, error) {
		calls.Add(1)
		if name != "java" {
			return nil, fmt.Errorf("unexpected runtime %q", name)
		}
		tlaArgument := args[len(args)-1]
		cfgArgument := argvValue(args, "-config")
		if cfgArgument == "" || filepath.IsAbs(cfgArgument) {
			return nil, fmt.Errorf("local -config = %q, want a relative path", cfgArgument)
		}
		// Match pinned TLC's java.io.File(parent, child) lookup without cleaning
		// the relative route, so a symlinked model parent exposes the real path.
		resolvedCFG := filepath.Dir(tlaArgument) + string(filepath.Separator) + cfgArgument
		got, err := os.ReadFile(resolvedCFG)
		if err != nil {
			return nil, fmt.Errorf("TLC config resolution from %q + %q: %w", filepath.Dir(tlaArgument), cfgArgument, err)
		}
		if string(got) != config {
			return nil, fmt.Errorf("resolved unexpected config %q", got)
		}
		configRead = true
		return []byte(successBanner + "\n3 distinct states found\n"), nil
	})
	result, err := tlcrunner.Run(t.Context(), opts)
	if err != nil || !configRead || calls.Load() != 1 || result.DistinctStates != 3 {
		t.Fatalf("symlinked split-directory run: result = %+v, error = %v, commands = %d, config read = %t", result, err, calls.Load(), configRead)
	}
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
	if err == nil {
		t.Fatal("Run succeeded despite TLC exit 150")
	}
	// Reject errors that echo TLC output even after stripping the leading Error label.
	diagnostic := strings.ReplaceAll(strings.ToLower(err.Error()), "parsing or semantic analysis failed", "")
	if !regexp.MustCompile(`\b(parse|parser|parsing|semantic|syntax)\b`).MatchString(diagnostic) {
		t.Fatalf("Run error = %q, want a parse, semantic, or syntax diagnosis beyond the TLC banner", err)
	}
}

func TestRun_ClassifiesMixedFailureTranscripts(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, output, diagnosis string
		execErr                 error
	}{
		{
			name:      "implied_temporal_then_deadlock",
			output:    "Implied-temporal checking--satisfiability problem has 1 branches.\nError: Deadlock reached.\n",
			diagnosis: "deadlock reached",
			execErr:   errors.New("exit status 11"),
		},
		{
			name:      "parse_failure_after_invariant_named_path",
			output:    "Parsing file /tmp/invariant-model/Counter.tla\nError: Parsing or semantic analysis failed.\n",
			diagnosis: "parse/semantic failure",
			execErr:   errors.New("exit status 150"),
		},
		{
			name:      "parse_exit_code_after_invariant_named_path",
			output:    "Parsing file /tmp/invariant-model/Counter.tla\n",
			diagnosis: "parse/semantic failure",
			execErr:   errors.New("exit status 150"),
		},
		{
			name:      "initial_state_invariant",
			output:    "Error: Invariant Inv is violated by the initial state:\ncounter = -1\n",
			diagnosis: "invariant violated",
			execErr:   errors.New("exit status 12"),
		},
		{
			name:      "later_invariant",
			output:    "Error: Invariant Inv is violated.\n",
			diagnosis: "invariant violated",
			execErr:   errors.New("exit status 12"),
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			opts := modelOptions(t, "Model")
			opts.Exec = commandFunc(func(context.Context, string, ...string) ([]byte, error) {
				return []byte(tc.output), tc.execErr
			})
			_, err := tlcrunner.Run(t.Context(), opts)
			if err == nil || errorDiagnosis(err) != tc.diagnosis {
				t.Fatalf("Run error = %v, diagnosis = %q; want %q", err, errorDiagnosis(err), tc.diagnosis)
			}
		})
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
	if err == nil || calls.Load() != 0 || !slices.Equal(lookups, []string{"java", "podman", "docker"}) {
		t.Fatalf("Run without tools: error = %v, execs = %d, lookups = %q", err, calls.Load(), lookups)
	}
}

func TestRun_ContainerCancellationCleansUp(t *testing.T) {
	opts := modelOptions(t, "Model")
	opts.LookPath = func(name string) (string, error) {
		if name == "podman" {
			return name, nil
		}
		return "", exec.ErrNotFound
	}
	parent, cancelParent := context.WithCancel(t.Context())
	defer cancelParent()
	var (
		runName        string
		activeName     string
		sawRunRemove   bool
		cleanupCalled  bool
		cleanupLive    bool
		cleanupBounded bool
		cleanupName    string
	)
	runStarted := make(chan struct{})
	opts.Exec = commandFunc(func(ctx context.Context, name string, args ...string) ([]byte, error) {
		if name != "podman" {
			return nil, fmt.Errorf("unexpected runtime %q", name)
		}
		if len(args) > 0 && args[0] == "run" {
			sawRunRemove = slices.Contains(args, "--rm")
			runName = argvValue(args, "--name")
			activeName = runName
			close(runStarted)
			<-ctx.Done()
			return nil, ctx.Err()
		}
		if len(args) >= 3 && args[0] == "rm" {
			cleanupCalled = true
			cleanupLive = ctx.Err() == nil
			_, cleanupBounded = ctx.Deadline()
			cleanupName = args[len(args)-1]
			activeName = ""
			return nil, nil
		}
		return nil, fmt.Errorf("unexpected podman arguments %q", args)
	})
	finished := make(chan error, 1)
	go func() {
		_, err := tlcrunner.Run(parent, opts)
		finished <- err
	}()
	select {
	case <-runStarted:
	case <-time.After(2 * time.Second):
		t.Fatal("container run did not start")
	}
	cancelParent()
	var err error
	select {
	case err = <-finished:
	case <-time.After(2 * time.Second):
		t.Fatal("Run did not finish after cancellation")
	}
	if err == nil || !errors.Is(err, context.Canceled) {
		t.Fatalf("Run error = %v, want context cancellation", err)
	}
	if !sawRunRemove || runName == "" || !cleanupCalled || !cleanupLive || !cleanupBounded || cleanupName != runName || activeName != "" {
		t.Fatalf("container lifecycle: --rm = %t, run name = %q, cleanup = %t, cleanup live = %t, bounded = %t, cleanup name = %q, active = %q",
			sawRunRemove, runName, cleanupCalled, cleanupLive, cleanupBounded, cleanupName, activeName)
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

func TestVerifyCached_SnapshotsFingerprintedInputs(t *testing.T) {
	t.Parallel()
	for _, input := range []string{"TLA", "CFG"} {
		t.Run(input, func(t *testing.T) {
			opts := modelOptions(t, "Model")
			goodTLA := readRunnerFile(t, opts.TLAPath)
			goodCFG := readRunnerFile(t, opts.CFGPath)
			badTLA := strings.Replace(goodTLA, "Model", "Nodel", 1)
			badCFG := strings.Replace(goodCFG, "Init", "Anit", 1)
			targetPath, goodTarget := opts.TLAPath, goodTLA
			if input == "CFG" {
				badTLA = goodTLA
				targetPath, goodTarget = opts.CFGPath, goodCFG
			} else {
				badCFG = goodCFG
			}
			if badTLA == goodTLA && badCFG == goodCFG {
				t.Fatal("failing fixture is identical to the passing fixture")
			}
			writeRunnerFile(t, opts.TLAPath, badTLA)
			writeRunnerFile(t, opts.CFGPath, badCFG)
			opts.UpdateLock = true

			var calls atomic.Int32
			opts.Exec = commandFunc(func(_ context.Context, _ string, args ...string) ([]byte, error) {
				calls.Add(1)
				if err := os.WriteFile(targetPath, []byte(goodTarget), 0o600); err != nil {
					return nil, err
				}
				tlaArg := args[len(args)-1]
				cfgArg := argvValue(args, "-config")
				if !filepath.IsAbs(cfgArg) {
					cfgArg = filepath.Join(filepath.Dir(tlaArg), cfgArg)
				}
				actualTLA, err := os.ReadFile(tlaArg)
				if err != nil {
					return nil, err
				}
				actualCFG, err := os.ReadFile(cfgArg)
				if err != nil {
					return nil, err
				}
				if string(actualTLA) != goodTLA || string(actualCFG) != goodCFG {
					return []byte("Error: Invariant Inv is violated.\n"), errors.New("exit status 12")
				}
				return []byte(successOutput), nil
			})

			first, err := tlcrunner.VerifyCached(t.Context(), opts)
			if err == nil || first.Skipped || calls.Load() != 1 {
				t.Fatalf("first verification: result = %+v, error = %v, calls = %d", first, err, calls.Load())
			}
			assertRunnerAbsent(t, opts.LockPath)

			writeRunnerFile(t, opts.TLAPath, badTLA)
			writeRunnerFile(t, opts.CFGPath, badCFG)
			second, err := tlcrunner.VerifyCached(t.Context(), opts)
			if err == nil || second.Skipped || calls.Load() != 2 {
				t.Fatalf("restored failing input: result = %+v, error = %v, calls = %d; want execution and failure", second, err, calls.Load())
			}
			assertRunnerAbsent(t, opts.LockPath)
		})
	}
}

func TestVerifyCached_SnapshotInsideModelDirectory(t *testing.T) {
	workDir := t.TempDir()
	t.Setenv("TMPDIR", workDir)
	t.Setenv("TMP", workDir)
	t.Setenv("TEMP", workDir)

	const modelName = "Counter"
	const model = "---- MODULE Counter ----\nVARIABLE x\nInit == x = 0\nNext == x' = x\n====\n"
	const config = "INIT Init\nNEXT Next\n"
	tlaPath := filepath.Join(workDir, modelName+".tla")
	cfgPath := filepath.Join(workDir, modelName+".cfg")
	lockPath := filepath.Join(workDir, "proofs.lock.json")
	writeRunnerFile(t, tlaPath, model)
	writeRunnerFile(t, cfgPath, config)

	var calls atomic.Int32
	var stagedInputs bool
	opts := tlcrunner.RunOptions{
		ModelName: modelName, TLAPath: tlaPath, CFGPath: cfgPath, LockPath: lockPath,
		UpdateLock: true, VerifyJar: acceptAnyJar, LookPath: javaOnly,
	}
	opts.Exec = commandFunc(func(_ context.Context, name string, args ...string) ([]byte, error) {
		calls.Add(1)
		if name != "java" {
			return nil, fmt.Errorf("unexpected runtime %q", name)
		}
		tlaArgument := args[len(args)-1]
		cfgArgument := argvValue(args, "-config")
		stageDir := filepath.Dir(tlaArgument)
		if filepath.Dir(stageDir) == workDir && strings.HasPrefix(filepath.Base(stageDir), "nerv-tlc-inputs-") {
			stagedInputs = true
		}
		resolvedCFG := stageDir + string(filepath.Separator) + cfgArgument
		gotTLA, err := os.ReadFile(tlaArgument)
		if err != nil {
			return nil, fmt.Errorf("read staged TLA: %w", err)
		}
		gotCFG, err := os.ReadFile(resolvedCFG)
		if err != nil {
			return nil, fmt.Errorf("read staged CFG: %w", err)
		}
		if string(gotTLA) != model || string(gotCFG) != config {
			return nil, errors.New("command opened unexpected input bytes")
		}
		return []byte(successBanner + "\n1 distinct states found\n"), nil
	})
	result, err := tlcrunner.VerifyCached(t.Context(), opts)
	if err != nil || result.Skipped || result.DistinctStates != 1 || calls.Load() != 1 || !stagedInputs {
		t.Fatalf("TMPDIR-inside-model verification: result = %+v, error = %v, commands = %d, staged inputs = %t",
			result, err, calls.Load(), stagedInputs)
	}
	assertProofEntry(t, lockPath, modelName, result.Fingerprint, 1)

	entries, err := os.ReadDir(workDir)
	if err != nil {
		t.Fatal(err)
	}
	names := make([]string, 0, len(entries))
	for _, entry := range entries {
		names = append(names, entry.Name())
	}
	slices.Sort(names)
	want := []string{modelName + ".cfg", modelName + ".tla", "proofs.lock.json"}
	if !slices.Equal(names, want) {
		t.Fatalf("work directory entries = %q, want exactly %q with no leftover staging directories", names, want)
	}
}

func TestVerifyCached_VerifiesPinnedToolchainBeforeRun(t *testing.T) {
	t.Run("cold_run_rejects_wrong_jar", func(t *testing.T) {
		opts := modelOptions(t, "Model")
		opts.VerifyJar = nil
		opts.JarPath = filepath.Join(t.TempDir(), "wrong-toolchain.jar")
		writeRunnerFile(t, opts.JarPath, "not the pinned TLC JAR")
		opts.UpdateLock = true
		var lookups, calls atomic.Int32
		opts.LookPath = func(name string) (string, error) {
			lookups.Add(1)
			return javaOnly(name)
		}
		opts.Exec = countingSuccess(&calls)
		_, err := tlcrunner.VerifyCached(t.Context(), opts)
		if err == nil || lookups.Load() != 0 || calls.Load() != 0 {
			t.Fatalf("wrong JAR: error = %v, runtime lookups = %d, commands = %d", err, lookups.Load(), calls.Load())
		}
		assertRunnerAbsent(t, opts.LockPath)
	})

	t.Run("env_override_rejects_wrong_jar", func(t *testing.T) {
		wrongJar := filepath.Join(t.TempDir(), "override.jar")
		writeRunnerFile(t, wrongJar, "wrong override bytes")
		t.Setenv(tla2tools.PathEnvVar, wrongJar)
		opts := modelOptions(t, "Model")
		opts.VerifyJar = nil
		opts.JarPath = ""
		opts.UpdateLock = true
		var lookups, calls atomic.Int32
		opts.LookPath = func(name string) (string, error) {
			lookups.Add(1)
			return javaOnly(name)
		}
		opts.Exec = countingSuccess(&calls)
		_, err := tlcrunner.VerifyCached(t.Context(), opts)
		if err == nil || lookups.Load() != 0 || calls.Load() != 0 {
			t.Fatalf("wrong override JAR: error = %v, runtime lookups = %d, commands = %d", err, lookups.Load(), calls.Load())
		}
		assertRunnerAbsent(t, opts.LockPath)
	})

	t.Run("seeded_hit_ignores_missing_jar_and_runtime", func(t *testing.T) {
		opts := modelOptions(t, "Model")
		fp := fixtureFingerprint(t, opts)
		original := seedLock(t, opts.LockPath, map[string]tlcrunner.ProofLockEntry{
			opts.ModelName: {Fingerprint: fp, DistinctStates: 3, VerifiedAt: fixedVerifiedAt},
		})
		opts.VerifyJar = nil
		opts.JarPath = filepath.Join(t.TempDir(), "not installed", "tla2tools.jar")
		opts.UpdateLock = true
		var lookups, calls atomic.Int32
		opts.LookPath = func(string) (string, error) {
			lookups.Add(1)
			return "", errors.New("cache hit must not look up a runtime")
		}
		opts.Exec = countingSuccess(&calls)
		got, err := tlcrunner.VerifyCached(t.Context(), opts)
		if err != nil || !got.Skipped || lookups.Load() != 0 || calls.Load() != 0 || readRunnerFile(t, opts.LockPath) != original {
			t.Fatalf("seeded cache hit: result = %+v, error = %v, lookups = %d, commands = %d", got, err, lookups.Load(), calls.Load())
		}
	})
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
	replaceCalled := false
	opts.ReplaceLockFile = func(stagedPath, destinationPath string) error {
		replaceCalled = true
		if info, err := os.Stat(stagedPath); err != nil || info.IsDir() || info.Size() == 0 {
			t.Fatalf("staged proof lock %q is missing or invalid: %v", stagedPath, err)
		}
		if got := readRunnerFile(t, destinationPath); got != original {
			t.Fatalf("destination at publication boundary = %q, want original %q", got, original)
		}
		return errors.New("injected proof lock publication failure")
	}
	var calls atomic.Int32
	opts.Exec = countingSuccess(&calls)
	_, err := tlcrunner.VerifyCached(t.Context(), opts)
	if err == nil || !replaceCalled || calls.Load() != 1 {
		t.Fatalf("forced verification: error = %v, commands = %d; want a publication error after one command", err, calls.Load())
	}
	if got := readRunnerFile(t, opts.LockPath); got != original {
		t.Fatalf("publication failure changed the proof lock: got %q, want %q", got, original)
	}
	assertOnlyRunnerEntry(t, parent, filepath.Base(opts.LockPath))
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

func TestVerifyCached_ConcurrentUpdateLockAlias(t *testing.T) {
	a, b := modelOptions(t, "ModelA"), modelOptions(t, "ModelB")
	realDir := filepath.Join(t.TempDir(), "LockStore")
	if err := os.MkdirAll(realDir, 0o750); err != nil {
		t.Fatal(err)
	}
	aliasDir := testLockDirectoryAlias(t, realDir)
	a.LockPath = filepath.Join(realDir, "proofs.lock.json")
	b.LockPath = filepath.Join(aliasDir, "proofs.lock.json")
	if filepath.Clean(a.LockPath) == filepath.Clean(b.LockPath) {
		t.Fatalf("alias paths are identical: %q", a.LockPath)
	}
	a.UpdateLock, b.UpdateLock = true, true
	assertRunnerAbsent(t, a.LockPath)

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	commandsEntered := make(chan struct{}, 2)
	releaseCommands := make(chan struct{})
	fake := commandFunc(func(ctx context.Context, _ string, _ ...string) ([]byte, error) {
		commandsEntered <- struct{}{}
		select {
		case <-releaseCommands:
			return []byte(successOutput), nil
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	})
	firstReplaceEntered := make(chan struct{})
	secondReplaceEntered := make(chan struct{})
	releaseReplace := make(chan struct{})
	var replaceCalls atomic.Int32
	replace := func(stagedPath, destinationPath string) error {
		switch replaceCalls.Add(1) {
		case 1:
			close(firstReplaceEntered)
		case 2:
			close(secondReplaceEntered)
		}
		select {
		case <-releaseReplace:
			return os.Rename(stagedPath, destinationPath)
		case <-ctx.Done():
			return ctx.Err()
		}
	}

	type outcome struct {
		result tlcrunner.VerifyResult
		err    error
	}
	completed := make(chan outcome, 2)
	for _, opts := range []tlcrunner.RunOptions{a, b} {
		opts.Exec = fake
		opts.ReplaceLockFile = replace
		go func() {
			result, err := tlcrunner.VerifyCached(ctx, opts)
			completed <- outcome{result: result, err: err}
		}()
	}
	for range 2 {
		select {
		case <-commandsEntered:
		case <-ctx.Done():
			t.Fatalf("commands did not start: %v", ctx.Err())
		}
	}
	close(releaseCommands)
	select {
	case <-firstReplaceEntered:
	case <-ctx.Done():
		t.Fatalf("first lock update did not start: %v", ctx.Err())
	}
	// If the alias bypassed the per-file mutex, the second updater reaches the
	// publication boundary while the first one is still holding its stale copy.
	select {
	case <-secondReplaceEntered:
	case <-time.After(100 * time.Millisecond):
	}
	close(releaseReplace)

	outcomes := make([]outcome, 0, 2)
	for len(outcomes) < 2 {
		select {
		case got := <-completed:
			outcomes = append(outcomes, got)
		case <-ctx.Done():
			t.Fatalf("concurrent alias verification did not finish: %v", ctx.Err())
		}
	}
	for _, got := range outcomes {
		if got.err != nil || got.result.Skipped {
			t.Fatalf("concurrent alias verification: result = %+v, error = %v", got.result, got.err)
		}
	}
	if got := decodeLock(t, a.LockPath); len(got.Models) != 2 {
		t.Fatalf("aliased concurrent updates lost a proof: %+v", got.Models)
	}
	for _, opts := range []tlcrunner.RunOptions{a, b} {
		assertProofEntry(t, a.LockPath, opts.ModelName, fixtureFingerprint(t, opts), 1_234_567)
	}
	assertOnlyRunnerEntry(t, realDir, filepath.Base(a.LockPath))
}

func testLockDirectoryAlias(t *testing.T, realDir string) string {
	t.Helper()
	realInfo, err := os.Stat(realDir)
	if err != nil {
		t.Fatal(err)
	}
	if runtime.GOOS == "windows" || runtime.GOOS == "darwin" {
		parent := filepath.Dir(realDir)
		base := filepath.Base(realDir)
		altBase := strings.ToUpper(base)
		if altBase == base {
			altBase = strings.ToLower(base)
		}
		altDir := filepath.Join(parent, altBase)
		if altDir != realDir {
			if aliasInfo, statErr := os.Stat(altDir); statErr == nil && os.SameFile(realInfo, aliasInfo) {
				return altDir
			}
		}
	}
	linkDir := filepath.Join(t.TempDir(), "lock directory alias")
	if err := os.Symlink(realDir, linkDir); err == nil {
		return linkDir
	}
	t.Fatalf("cannot create a symlink or case alias for %q", realDir)
	return ""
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
		JarPath: filepath.Join(dir, "tools with spaces.jar"), LockPath: filepath.Join(dir, "proofs.lock.json"),
		LookPath: javaOnly, VerifyJar: acceptAnyJar,
	}
	writeRunnerFile(t, opts.TLAPath, strings.Replace(unitTLA, "Model", model, 1))
	writeRunnerFile(t, opts.CFGPath, unitCFG)
	writeRunnerFile(t, opts.JarPath, "test-only fake command input")
	return opts
}

func acceptAnyJar(string, string) error {
	return nil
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

func sameRunnerFile(t *testing.T, left, right string) bool {
	t.Helper()
	leftInfo, leftErr := os.Stat(left)
	rightInfo, rightErr := os.Stat(right)
	return leftErr == nil && rightErr == nil && os.SameFile(leftInfo, rightInfo)
}

func errorDiagnosis(err error) string {
	const prefix = "tlc: "
	message := err.Error()
	if !strings.HasPrefix(message, prefix) {
		return ""
	}
	rest := strings.TrimPrefix(message, prefix)
	if separator := strings.IndexByte(rest, ':'); separator >= 0 {
		return rest[:separator]
	}
	return rest
}
