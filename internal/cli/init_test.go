package cli_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lonegunmanb/nerv/internal/cli"
	"github.com/lonegunmanb/nerv/internal/lang"
	"github.com/lonegunmanb/nerv/internal/lang/modfetch"
	"github.com/lonegunmanb/nerv/internal/store"
)

const (
	moduleRepo   = "https://modules.example.invalid/team/rules.git"
	moduleRaw    = "git::" + moduleRepo + "//guard?ref=v1"
	moduleRoot   = "nerv {}\nmodule \"guard\" { source = \"" + moduleRaw + "\" }\n"
	moduleBody   = `output "status" { value = "ready" }` + "\n"
	moduleCommit = "abcdef0123456789abcdef0123456789abcdef01"
)

// moduleFetchSpy records attempts even when the caller ignores a fetch failure.
type moduleFetchSpy struct {
	calls atomic.Int32
	body  string
	fault error
}

func (f *moduleFetchSpy) Fetch(ctx context.Context, src modfetch.GitSource, dst string) (string, error) {
	f.calls.Add(1)
	if err := ctx.Err(); err != nil {
		return "", err
	}
	if src.RepoURL != moduleRepo || src.Subdir != "guard" || src.Ref != "v1" {
		return "", fmt.Errorf("unexpected module: %+v", src)
	}
	if f.fault != nil {
		return "", f.fault
	}
	if err := os.MkdirAll(dst, 0o700); err != nil {
		return "", err
	}
	if err := os.WriteFile(filepath.Join(dst, "guard.nerv.hcl"), []byte(f.body), 0o600); err != nil {
		return "", err
	}
	return moduleCommit, nil
}

func moduleConfig(t *testing.T) string {
	t.Helper()
	root := configDir(t, moduleRoot)
	_, diags, err := lang.LoadDirectory(t.Context(), root)
	if err != nil || diags.HasErrors() {
		t.Fatalf("module fixture: %v %v", err, diags)
	}
	_, diags, err = lang.CompileDir(t.Context(), root, cli.DefaultStep1Registry(), lang.ValidateOptions{})
	if err != nil || !diags.HasErrors() || !strings.Contains(lang.FormatDiagnostics(diags), "nerv init") {
		t.Fatalf("uninstalled fixture should require init: %v %v", err, diags)
	}
	return root
}

func TestInitCLI(t *testing.T) {
	t.Run("cwd-and-explicit-state", func(t *testing.T) {
		root := moduleConfig(t)
		t.Chdir(root)
		state := t.TempDir()
		fake := &moduleFetchSpy{body: moduleBody}
		opts := cli.Options{ModuleFetcher: fake}
		args := []string{"init", "--state-dir", state}
		first := runCLI(t.Context(), opts, args...)
		t.Logf("init: %+v", first)
		// PENDING_IMPL: Default the source directory to dot, honor the state flag and report locked sources.
		t.Skip("pending implementation in next worker")
		first.requireCode(t, cli.ExitOK)
		if !strings.Contains(first.stdout, moduleRaw) || first.stderr != "" || fake.calls.Load() != 1 {
			t.Fatalf("text: %+v, fetches=%d", first, fake.calls.Load())
		}
		requireAbsent(t, filepath.Join(root, ".nerv", "modules.lock.json"))
		lock := filepath.Join(state, "modules.lock.json")
		before := readFile(t, lock)
		second := runCLI(t.Context(), opts, append(args, "--json")...)
		second.requireCode(t, cli.ExitOK)
		if !json.Valid([]byte(second.stdout)) || !strings.Contains(second.stdout, moduleRaw) || second.stderr != "" || fake.calls.Load() != 1 || !bytes.Equal(before, readFile(t, lock)) {
			t.Fatalf("cached init: %+v, fetches=%d", second, fake.calls.Load())
		}
		fake.body = "# refreshed\n" + moduleBody
		upgraded := runCLI(t.Context(), opts, append(args, "--upgrade", "--json")...)
		upgraded.requireCode(t, cli.ExitOK)
		if fake.calls.Load() != 2 || bytes.Equal(before, readFile(t, lock)) {
			t.Fatal("--upgrade did not refresh the lock")
		}
	})
	for _, tc := range []struct {
		name, source string
		code, calls  int32
	}{
		{"invalid-source", "git::file:///bad?ref=main", 2, 0}, {"cycle", moduleRaw, 2, 1}, {"io", moduleRaw, 1, 1}, {"too-many-args", moduleRaw, 2, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root := configDir(t, strings.Replace(moduleRoot, moduleRaw, tc.source, 1))
			fake := &moduleFetchSpy{body: moduleBody}
			args := []string{"init", root}
			switch tc.name {
			case "cycle":
				fake.body = strings.TrimPrefix(moduleRoot, "nerv {}\n")
			case "io":
				fake.fault = errors.New("fixture fetch interrupted")
			case "too-many-args":
				args = append(args, t.TempDir())
			}
			r := runCLI(t.Context(), cli.Options{ModuleFetcher: fake}, args...)
			t.Logf("init: %+v", r)
			// PENDING_IMPL: Classify configuration and fetch errors without publishing a partial lock.
			t.Skip("pending implementation in next worker")
			r.requireError(t, int(tc.code))
			if fake.calls.Load() != tc.calls || strings.Contains(r.stderr, "unknown command") {
				t.Fatalf("%+v, fetches=%d", r, fake.calls.Load())
			}
			if fake.fault != nil && !strings.Contains(r.stderr, fake.fault.Error()) {
				t.Fatalf("missing fetch error: %s", r.stderr)
			}
			requireAbsent(t, filepath.Join(root, ".nerv", "modules.lock.json"))
		})
	}
}

type moduleWorkspace struct {
	root, state string
	fetch       *moduleFetchSpy
	init        result
}

func initModuleWorkspace(t *testing.T) moduleWorkspace {
	t.Helper()
	w := moduleWorkspace{root: moduleConfig(t), state: t.TempDir(), fetch: &moduleFetchSpy{body: moduleBody}}
	w.init = runCLI(t.Context(), cli.Options{ModuleFetcher: w.fetch}, "init", w.root, "--state-dir", w.state, "--json")
	return w
}

func (w moduleWorkspace) requireInstall(t *testing.T) string {
	t.Helper()
	w.init.requireCode(t, cli.ExitOK)
	if w.fetch.calls.Load() != 1 || !json.Valid([]byte(w.init.stdout)) || !strings.Contains(w.init.stdout, moduleRaw) {
		t.Fatalf("init result: %+v, calls=%d", w.init, w.fetch.calls.Load())
	}
	paths, err := filepath.Glob(filepath.Join(w.state, "modules", "*", "guard.nerv.hcl"))
	if err != nil || len(paths) != 1 || string(readFile(t, paths[0])) != moduleBody {
		t.Fatalf("installed files: %v, %v", paths, err)
	}
	return paths[0]
}

func (w moduleWorkspace) requireOffline(t *testing.T) {
	t.Helper()
	if w.fetch.calls.Load() != 1 {
		t.Fatalf("offline command fetched %d time(s)", w.fetch.calls.Load()-1)
	}
}

func TestOfflineModuleCommands(t *testing.T) {
	for _, name := range []string{"validate", "plan", "watch"} {
		t.Run(name, func(t *testing.T) {
			w := initModuleWorkspace(t)
			artifact := filepath.Join(t.TempDir(), "offline.nervplan")
			args := []string{name, w.root, "--state-dir", w.state, "--json"}
			if name == "plan" {
				args = append(args, "--out", artifact)
			}
			if name == "watch" {
				args = []string{"watch", "add", filepath.Join(w.root, "unit.nerv.hcl"), "--id=installed", "--state-dir", w.state, "--json"}
			}
			opts := cli.Options{ModuleFetcher: w.fetch}
			good := runCLI(t.Context(), opts, args...)
			t.Logf("%s result: %+v", name, good)
			// PENDING_IMPL: Each consumer reads the custom lock and refuses modified bytes without repairing them.
			t.Skip("pending implementation in next worker")
			path := w.requireInstall(t)
			good.requireCode(t, cli.ExitOK)
			if !json.Valid([]byte(good.stdout)) || good.stderr != "" {
				t.Fatalf("offline output: %+v", good)
			}
			switch name {
			case "validate":
				if !requireJSON[cli.ValidateOutput](t, good, cli.ExitOK).Valid {
					t.Fatal("invalid cached module")
				}
			case "plan":
				plan, err := lang.LoadPlan(artifact)
				if err != nil || !slices.ContainsFunc(plan.ExpandedSourceFiles, func(f lang.PlanSourceFile) bool { return f.Content == moduleBody }) {
					t.Fatalf("offline plan omitted module: %v %v", plan, err)
				}
				if err := os.Remove(artifact); err != nil {
					t.Fatal(err)
				}
			case "watch":
				if !bytes.Equal(readFile(t, step2WatchPath(w.state, "active", "installed")), []byte(moduleRoot)) {
					t.Fatal("watch published different source")
				}
				args[3] = "--id=blocked"
			}
			writeFile(t, path, []byte(strings.Replace(moduleBody, "ready", "Ready", 1)))
			bad := runCLI(t.Context(), opts, args...)
			if bad.code == 0 || !strings.Contains(bad.stdout+bad.stderr, modfetch.ErrModuleDigestMismatch.Error()) {
				t.Fatalf("tamper was not diagnosed: %+v", bad)
			}
			requireAbsent(t, artifact)
			requireAbsent(t, step2WatchPath(w.state, "active", "blocked"))
			w.requireOffline(t)
		})
	}
}

func TestServerOfflineModules(t *testing.T) {
	for _, mode := range []string{"static", "watch"} {
		t.Run(mode, func(t *testing.T) {
			w := initModuleWorkspace(t)
			started, r := runModuleServer(t, w, mode)
			t.Logf("server startup: loaded=%t result=%+v", started, r)
			// PENDING_IMPL: Both static and watch startup paths resolve the same offline lock.
			t.Skip("pending implementation in next worker")
			cache := w.requireInstall(t)
			r.requireCode(t, cli.ExitOK)
			if !started {
				t.Fatalf("%s server did not load the cached unit", mode)
			}
			writeFile(t, cache, []byte("# changed\n"+moduleBody))
			started, r = runModuleServer(t, w, mode)
			if started || r.code == cli.ExitOK || !strings.Contains(r.stderr, modfetch.ErrModuleDigestMismatch.Error()) {
				t.Fatalf("%s accepted changed cache: started=%t, result=%+v", mode, started, r)
			}
			w.requireOffline(t)
		})
	}
}

// Observe readiness through the existing in-process store seam. No listener or collector is needed.
func runModuleServer(t *testing.T, w moduleWorkspace, mode string) (bool, result) {
	t.Helper()
	st := &listenStore{MemStore: store.NewMemStore(), polled: make(chan struct{})}
	reg := store.NewRegistry()
	if err := reg.Register("fixture", func(context.Context, string) (store.Store, error) { return st, nil }); err != nil {
		t.Fatal(err)
	}
	args := []string{"server", "--dev", "--state-dir", w.state, "--db-driver=fixture", "--reminder-interval=5ms"}
	if mode == "static" {
		args = append(args, "--config-dir", w.root)
	} else {
		path := step2WatchPath(w.state, "active", "installed")
		if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
			t.Fatal(err)
		}
		writeFile(t, path, []byte(moduleRoot))
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	done := make(chan result, 1)
	go func() { done <- runCLI(ctx, cli.Options{ModuleFetcher: w.fetch, StoreRegistry: reg}, args...) }()
	select {
	case r := <-done:
		return false, r
	case <-ctx.Done():
		t.Fatal("module server startup stalled")
	case <-st.polled:
	}
	id := "static"
	if mode == "watch" {
		id = "installed"
	}
	rec, found, err := st.GetUnit(ctx, id)
	cancel()
	select {
	case r := <-done:
		if err != nil {
			t.Fatal(err)
		}
		return found && rec.Status == store.UnitStatusActive && rec.PlanRevision != "", r
	case <-time.After(2 * time.Second):
		t.Fatal("module server did not shut down")
	}
	return false, result{}
}

func TestOfflineModuleMissingState(t *testing.T) {
	for _, name := range []string{"validate", "plan", "watch"} {
		t.Run(name, func(t *testing.T) {
			root := moduleConfig(t)
			spy := &moduleFetchSpy{fault: errors.New("unexpected fetch outside init")}
			artifact := filepath.Join(t.TempDir(), "missing.nervplan")
			state := filepath.Join(root, ".nerv")
			args := []string{name, root}
			if name == "plan" {
				args = append(args, "--out", artifact)
			}
			if name == "watch" {
				args = []string{"watch", "add", filepath.Join(root, "unit.nerv.hcl"), "--state-dir", state}
			}
			r := runCLI(t.Context(), cli.Options{ModuleFetcher: spy}, args...)
			if r.code == cli.ExitOK || !strings.Contains(r.stderr, "nerv init") || spy.calls.Load() != 0 {
				t.Fatalf("uninstalled %s: %+v fetches=%d", name, r, spy.calls.Load())
			}
			requireAbsent(t, artifact)
			requireAbsent(t, filepath.Join(state, "modules.lock.json"))
			requireAbsent(t, step2WatchPath(state, "active", "unit"))
		})
	}
}
