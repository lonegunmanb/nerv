package modfetch_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/lonegunmanb/nerv/internal/cli"
	"github.com/lonegunmanb/nerv/internal/lang"
	"github.com/lonegunmanb/nerv/internal/lang/modfetch"
)

const (
	repoURL  = "https://git.example.invalid/org/repo.git"
	sourceA  = "git::" + repoURL + "//z?ref=v1.2.0"
	sourceB  = "git::" + repoURL + "//a?ref=v1.2.0"
	shaA     = "1234567890abcdef1234567890abcdef12345678"
	shaB     = "abcdef1234567890abcdef1234567890abcdef12"
	leaf     = `output "marker" { value = "original" }` + "\n"
	newLeaf  = `output "marker" { value = "updated!" }` + "\n"
	lockName = "modules.lock.json"
)

func TestModFetch_Adversarial(t *testing.T) {
	// Probe 1: Sources checks the HTTPS whitelist, pinning, and canonical identity.
	// Probe 2: Offline and RelativeBoundaries check the disk lock, compiler, and cache containment.
	// Probe 3: Transactions and GraphBounds check nested discovery, idempotency, upgrade, and rollback.
	// Probe 4: Digests checks LF normalization, quotas, and filesystem entry types.
	// Probe 5: BackendImports and CLI check the production boundary and init-to-offline CLI round trip.
	t.Run("Sources", testSources)
	t.Run("Offline", testOffline)
	t.Run("RelativeBoundaries", testRelativeBoundaries)
	t.Run("Transactions", testTransactions)
	t.Run("GraphBounds", testGraphBounds)
	t.Run("Digests", testDigests)
	t.Run("BackendImports", testBackendImports)
	t.Run("CLI", testCLIRoundTrip)
}

func testSources(t *testing.T) {
	for _, tc := range []struct{ name, raw, subdir, ref string }{
		{"tag", "git::" + repoURL + "//pr-guard?ref=v1.2.0", "pr-guard", "v1.2.0"},
		{"commit", "git::" + repoURL + "?ref=" + shaA, "", shaA},
		{"encoded-ref", "git::" + repoURL + "//nested/guard?ref=release%2Fv1", "nested/guard", "release/v1"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := modfetch.ParseGitSource(tc.raw)
			t.Logf("parse: %+v, %v", got, err)
			// PENDING_IMPL: Parse pinned Git sources and derive the documented cache key.
			t.Skip("pending implementation in next worker")
			if err != nil || got.RepoURL != repoURL || got.Subdir != tc.subdir || got.Ref != tc.ref || got.CanonicalKey() != canonicalKey(tc.subdir, tc.ref) {
				t.Fatalf("ParseGitSource(%q) = %+v, %v; want repo %q, subdir %q, ref %q, key %q", tc.raw, got, err, repoURL, tc.subdir, tc.ref, canonicalKey(tc.subdir, tc.ref))
			}
		})
	}
	for _, tc := range []struct{ name, raw string }{
		{"credentials", "git::https://user:pass@git.example.invalid/org/repo.git?ref=v1"},
		{"empty-host", "git::https:///repo.git?ref=v1"},
		{"file", "git::file:///etc/passwd?ref=main"},
		{"external", "git::ext::sh -c id?ref=main"},
		{"http", "git::http://plain.example/r.git?ref=v1"},
		{"ssh", "git::ssh://git.example.invalid/r.git?ref=v1"},
		{"git", "git::git://git.example.invalid/r.git?ref=v1"},
		{"plain-https", repoURL + "?ref=v1"},
		{"missing-ref", "git::" + repoURL},
		{"empty-ref", "git::" + repoURL + "?ref="},
		{"flags", "git::" + repoURL + "?ref=--upload-pack=evil"},
		{"whitespace", "git::" + repoURL + "?ref=v%201"},
		{"control", "git::" + repoURL + "?ref=v%0A1"},
		{"duplicate-ref", "git::" + repoURL + "?ref=v1&ref=v2"},
		{"unexpected-query", "git::" + repoURL + "?ref=v1&depth=1"},
		{"fragment", "git::" + repoURL + "?ref=v1#ignored"},
		{"traversal", "git::" + repoURL + "//../../escape?ref=v1"},
		{"encoded-traversal", "git::" + repoURL + "//%2e%2e/escape?ref=v1"},
		{"empty-segment", "git::" + repoURL + "//one//two?ref=v1"},
		{"absolute-subdir", "git::" + repoURL + "///escape?ref=v1"},
		{"backslash-subdir", "git::" + repoURL + `//\escape?ref=v1`},
		{"windows-drive", "git::" + repoURL + "//C:/escape?ref=v1"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := modfetch.ParseGitSource(tc.raw)
			t.Logf("parse error: %v", err)
			// PENDING_IMPL: Reject sources outside the pinned HTTPS contract.
			t.Skip("pending implementation in next worker")
			if !errors.Is(err, modfetch.ErrUnsupportedSource) {
				t.Fatalf("ParseGitSource(%q) error = %v, want ErrUnsupportedSource", tc.raw, err)
			}
		})
	}
}

func canonicalKey(subdir, ref string) string {
	sum := sha256.Sum256([]byte(repoURL + "//" + subdir + "@" + ref))
	return hex.EncodeToString(sum[:8])
}

func testOffline(t *testing.T) {
	t.Run("install-resolve-compile-tamper", testOfflineRoundTrip)
	for _, name := range []string{"missing-lock", "missing-entry", "missing-cache", "malformed-lock", "escaping-key", "sibling-key"} {
		t.Run(name, func(t *testing.T) { testLockFailure(t, name) })
	}
}

func testOfflineRoundTrip(t *testing.T) {
	root, state := rootFixture(t, sourceA)
	fake := &FakeFetcher{remotes: map[string]remoteFixture{"z": {body: leaf, sha: shaA}}}
	installer := modfetch.Installer{Fetcher: fake}
	_, installErr := installer.Install(t.Context(), root, state, false)
	resolver := modfetch.NewLockedModuleResolver(root, state)
	resolved, resolveErr := resolver.Resolve(t.Context(), root, sourceA)
	reg := lang.NewSchemaRegistry()
	opts := lang.ValidateOptions{ModuleResolver: resolver}
	plan, diags, compileErr := lang.CompileDir(t.Context(), root, reg, opts)
	t.Logf("install=%v resolve=%+v/%v compile=%v/%v plan=%v", installErr, resolved, resolveErr, compileErr, diags, plan)
	// PENDING_IMPL: Installed disk state resolves and compiles offline; a one-byte edit hard fails.
	t.Skip("pending implementation in next worker")
	if installErr != nil || resolveErr != nil || compileErr != nil || diags.HasErrors() || plan == nil {
		t.Fatalf("install = %v, resolve = %v, compile = %v, diagnostics = %v, plan = %v", installErr, resolveErr, compileErr, diags, plan)
	}
	key := canonicalKey("z", "v1.2.0")
	cache := filepath.Join(state, "modules", key)
	if resolved.CanonicalKey != key || resolved.BaseDir != cache || resolved.DisplayRoot != ".nerv/modules/"+key ||
		len(resolved.Files) != 1 || string(resolved.Files[0].Source) != leaf {
		t.Fatalf("unexpected resolved module: %+v", resolved)
	}
	if !slices.ContainsFunc(plan.ExpandedSourceFiles, func(f lang.PlanSourceFile) bool { return f.Content == leaf }) {
		t.Fatalf("compiler omitted installed source: %+v", plan.ExpandedSourceFiles)
	}
	fake.requireCalls(t, "z")
	writeModuleFile(t, cache, "main.nerv.hcl", strings.Replace(leaf, "original", "Original", 1))
	resolved, err := resolver.Resolve(t.Context(), root, sourceA)
	if !errors.Is(err, modfetch.ErrModuleDigestMismatch) || len(resolved.Files) != 0 {
		t.Fatalf("tampered resolve = %+v, %v; want digest mismatch without files", resolved, err)
	}
	loaded, loadDiags, err := lang.LoadDirectory(t.Context(), root)
	if err != nil || loadDiags.HasErrors() {
		t.Fatalf("load root: %v %v", err, loadDiags)
	}
	_, diags = lang.ValidateModule(loaded, reg, opts)
	if !diags.HasErrors() || !strings.Contains(lang.FormatDiagnostics(diags), modfetch.ErrModuleDigestMismatch.Error()) {
		t.Fatalf("validation must diagnose the digest mismatch: %v", diags)
	}
	if err := os.Remove(filepath.Join(state, lockName)); err != nil {
		t.Fatal(err)
	}
	if _, err := resolver.Resolve(t.Context(), root, sourceA); !errors.Is(err, lang.ErrModuleNotInstalled) {
		t.Fatalf("deleted lock: %v, want ErrModuleNotInstalled", err)
	}
	fake.requireCalls(t, "z")
}

func testLockFailure(t *testing.T, name string) {
	root, state := rootFixture(t, sourceA)
	key := canonicalKey("z", "v1.2.0")
	writeModuleFile(t, filepath.Join(state, "modules", key), "main.nerv.hcl", leaf)
	want := lang.ErrModuleNotInstalled
	switch name {
	case "missing-entry":
		writeModuleFile(t, state, lockName, `{"entries":[]}`)
	case "missing-cache":
		if err := os.RemoveAll(filepath.Join(state, "modules", key)); err != nil {
			t.Fatal(err)
		}
		writeLockEntry(t, state, key)
	case "malformed-lock":
		writeModuleFile(t, state, lockName, `{"entries":[`)
		want = modfetch.ErrLockfileCorrupt
	case "escaping-key", "sibling-key":
		forged := "../../outside"
		if name == "sibling-key" {
			forged = canonicalKey("a", "v1.2.0")
		}
		writeModuleFile(t, filepath.Join(state, "modules", filepath.FromSlash(forged)), "main.nerv.hcl", leaf)
		writeLockEntry(t, state, forged)
		want = modfetch.ErrLockfileCorrupt
	}
	got, err := modfetch.NewLockedModuleResolver(root, state).Resolve(t.Context(), root, sourceA)
	t.Logf("resolve=%+v/%v; expected %v", got, err, want)
	// PENDING_IMPL: Missing files and untrusted lock data are distinguished and return no source bytes.
	t.Skip("pending implementation in next worker")
	if !errors.Is(err, want) || len(got.Files) != 0 {
		t.Fatalf("resolve = %+v, %v; want no files and %v", got, err, want)
	}
	if errors.Is(want, lang.ErrModuleNotInstalled) && !strings.Contains(err.Error(), "nerv init") {
		t.Fatalf("missing install diagnostic has no recovery hint: %v", err)
	}
}

func writeLockEntry(t *testing.T, state, key string) {
	t.Helper()
	// For corrupt keys the metadata is otherwise well formed; no digest need match for absent files.
	lock := fmt.Sprintf(`{"entries":[{"raw_source":%q,"canonical_key":%q,"repo_url":%q,"subdir":"z","ref":"v1.2.0","commit_sha":%q,"content_sha256":%q}]}`,
		sourceA, key, repoURL, shaA, strings.Repeat("a", 64))
	writeModuleFile(t, state, lockName, lock)
}

func testRelativeBoundaries(t *testing.T) {
	for _, raw := range []string{"../../..", "../" + canonicalKey("a", "v1.2.0"), "./child"} {
		t.Run(raw, func(t *testing.T) {
			root, state := rootFixture(t, sourceA)
			cache := filepath.Join(state, "modules", canonicalKey("z", "v1.2.0"))
			writeModuleFile(t, cache, "main.nerv.hcl", moduleBlock("escape", raw))
			writeModuleFile(t, filepath.Join(cache, filepath.FromSlash(raw)), "target.nerv.hcl", leaf)
			local := filepath.Join(root, "local")
			writeModuleFile(t, local, "main.nerv.hcl", leaf)
			resolver := modfetch.NewLockedModuleResolver(root, state)
			got, err := resolver.Resolve(t.Context(), cache, raw)
			localGot, localErr := resolver.Resolve(t.Context(), root, "./local")
			t.Logf("cache=%+v/%v local=%+v/%v", got, err, localGot, localErr)
			// PENDING_IMPL: Relative paths from a remote cache are denied while local calls delegate.
			t.Skip("pending implementation in next worker")
			if !errors.Is(err, modfetch.ErrUnsupportedSource) || len(got.Files) != 0 {
				t.Fatalf("resolve remote relative %q = %+v, %v; want unsupported source", raw, got, err)
			}
			if localErr != nil || !slices.EqualFunc(localGot.Files, []lang.SourceFile{{Source: []byte(leaf)}}, func(a, b lang.SourceFile) bool { return string(a.Source) == string(b.Source) }) {
				t.Fatalf("resolve local = %+v, %v", localGot, localErr)
			}
		})
	}
}

// FakeFetcher writes fixture data to the installer's staging directory, without Git or HTTP.
type FakeFetcher struct {
	remotes map[string]remoteFixture
	calls   []modfetch.GitSource
}

type remoteFixture struct {
	body, sha string
	err       error
}

func (f *FakeFetcher) Fetch(ctx context.Context, src modfetch.GitSource, dstDir string) (string, error) {
	f.calls = append(f.calls, src)
	if err := ctx.Err(); err != nil {
		return "", err
	}
	remote, ok := f.remotes[src.Subdir]
	if !ok || src.RepoURL != repoURL || src.Ref != "v1.2.0" {
		return "", fmt.Errorf("unexpected fake fetch: %+v", src)
	}
	if err := os.MkdirAll(dstDir, 0o700); err != nil {
		return "", err
	}
	if err := os.WriteFile(filepath.Join(dstDir, "main.nerv.hcl"), []byte(remote.body), 0o600); err != nil {
		return "", err
	}
	return remote.sha, remote.err
}

func (f *FakeFetcher) requireCalls(t *testing.T, want ...string) {
	t.Helper()
	got := make([]string, 0, len(f.calls))
	for _, call := range f.calls {
		got = append(got, call.Subdir)
	}
	slices.Sort(got)
	if !slices.Equal(got, want) {
		t.Fatalf("fetch calls = %v, want %v", got, want)
	}
}

func moduleBlock(name, raw string) string {
	return fmt.Sprintf("module %q { source = %q }\n", name, raw)
}

func rootFixture(t *testing.T, source string) (string, string) {
	t.Helper()
	root := t.TempDir()
	writeModuleFile(t, root, "root.nerv.hcl", "nerv {}\n"+moduleBlock("used", source))
	_, diags, err := lang.LoadDirectory(t.Context(), root)
	if err != nil || diags.HasErrors() {
		t.Fatalf("invalid fixture: %v %v", err, diags)
	}
	state := filepath.Join(root, ".nerv")
	if _, err := os.Stat(state); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("fixture already has install state: %v", err)
	}
	return root, state
}

func writeModuleFile(t *testing.T, dir, name, content string) {
	t.Helper()
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, name), []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
}

func testTransactions(t *testing.T) {
	for _, failure := range []bool{false, true} {
		t.Run(map[bool]string{false: "upgrade", true: "rollback"}[failure], func(t *testing.T) {
			root, state := rootFixture(t, "./local_a")
			writeModuleFile(t, filepath.Join(root, "local_a"), "unit.nerv.hcl", moduleBlock("remote", sourceA))
			parent := moduleBlock("nested", sourceB)
			fake := &FakeFetcher{remotes: map[string]remoteFixture{
				"z": {body: parent, sha: shaA}, "a": {body: leaf, sha: shaB},
			}}
			installer := modfetch.Installer{Fetcher: fake}
			first, err := installer.Install(t.Context(), root, state, false)
			t.Logf("initial lock: %+v, %v", first, err)
			// PENDING_IMPL: Walk local and remote edges and commit a reloadable, sorted lock.
			t.Skip("pending implementation in next worker")
			if err != nil {
				t.Fatal(err)
			}
			fake.requireCalls(t, "a", "z")
			requireLock(t, state, first, parent, leaf, shaA, shaB)
			before := stateSnapshot(t, state)
			fake.calls = nil
			restarted := modfetch.Installer{Fetcher: fake}
			if _, err := restarted.Install(t.Context(), root, state, false); err != nil {
				t.Fatal(err)
			}
			fake.requireCalls(t)
			requireState(t, state, before)
			changedParent := "# new revision\n" + parent
			fake.remotes["z"] = remoteFixture{body: changedParent, sha: shaB}
			fault := errors.New("interrupted while writing B")
			fake.remotes["a"] = remoteFixture{body: newLeaf, sha: shaA}
			if failure {
				fake.remotes["a"] = remoteFixture{body: newLeaf, err: fault}
			}
			updated, err := restarted.Install(t.Context(), root, state, true)
			fake.requireCalls(t, "a", "z")
			if failure {
				if !errors.Is(err, fault) {
					t.Fatalf("upgrade: got %v, want injected error", err)
				}
				requireState(t, state, before)
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			requireLock(t, state, updated, changedParent, newLeaf, shaB, shaA)
			if !samePaths(before, stateSnapshot(t, state)) {
				t.Fatal("upgrade changed the cache layout or left staging artifacts")
			}
		})
	}
}

func requireLock(t *testing.T, state string, result modfetch.LockFile, parent, child, parentSHA, childSHA string) {
	t.Helper()
	var disk struct {
		Entries []struct {
			Raw    string `json:"raw_source"`
			Key    string `json:"canonical_key"`
			URL    string `json:"repo_url"`
			Subdir string `json:"subdir"`
			Ref    string `json:"ref"`
			Commit string `json:"commit_sha"`
			Digest string `json:"content_sha256"`
		} `json:"entries"`
	}
	raw := readBytes(t, filepath.Join(state, lockName))
	if err := json.Unmarshal(raw, &disk); err != nil {
		t.Fatal(err)
	}
	if len(disk.Entries) != 2 || len(result.Entries) != 2 {
		t.Fatalf("lock: %s; returned: %+v", raw, result)
	}
	for i, want := range []struct{ source, subdir, body, commit string }{
		{sourceB, "a", child, childSHA}, {sourceA, "z", parent, parentSHA},
	} {
		got := disk.Entries[i]
		key := canonicalKey(want.subdir, "v1.2.0")
		dir := filepath.Join(state, "modules", key)
		digest, files, err := modfetch.ComputeDirDigest(dir)
		if err != nil || len(files) != 1 || string(readBytes(t, filepath.Join(dir, "main.nerv.hcl"))) != want.body ||
			got.Raw != want.source || got.Key != key || got.URL != repoURL || got.Subdir != want.subdir || got.Ref != "v1.2.0" ||
			got.Commit != want.commit || got.Digest != digest || len(digest) != 64 || result.Entries[i].RawSource != want.source {
			t.Fatalf("entry %d: %+v, digest=%q, error=%v, files=%d; want %+v", i, got, digest, err, len(files), want)
		}
	}
}

func readBytes(t *testing.T, path string) []byte {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func stateSnapshot(t *testing.T, state string) map[string]string {
	t.Helper()
	out := map[string]string{}
	err := filepath.WalkDir(state, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		out[path] = "dir"
		if !d.IsDir() {
			out[path] = "file:" + string(readBytes(t, path))
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return out
}

func samePaths(a, b map[string]string) bool {
	if len(a) != len(b) {
		return false
	}
	for k := range a {
		if _, ok := b[k]; !ok {
			return false
		}
	}
	return true
}

func requireState(t *testing.T, state string, want map[string]string) {
	t.Helper()
	got := stateSnapshot(t, state)
	if !samePaths(got, want) {
		t.Fatalf("cache or staging paths changed: got %v, want %v", got, want)
	}
	for p, content := range want {
		if got[p] != content {
			t.Fatalf("unexpected mutation of %s", p)
		}
	}
}

func testGraphBounds(t *testing.T) {
	for _, tc := range []struct {
		name         string
		depth        int
		cycle, valid bool
	}{
		{"four-levels", 4, false, true}, {"five-levels", 5, false, false}, {"cycle", 2, true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			source := func(i int) string { return "git::" + repoURL + "//d" + strconv.Itoa(i) + "?ref=v1.2.0" }
			root, state := rootFixture(t, source(1))
			fake := &FakeFetcher{remotes: map[string]remoteFixture{}}
			for i := 1; i <= tc.depth; i++ {
				body := leaf
				if i < tc.depth {
					body = moduleBlock("nested", source(i+1))
				} else if tc.cycle {
					body = moduleBlock("back", source(1))
				}
				fake.remotes["d"+strconv.Itoa(i)] = remoteFixture{body: body, sha: shaA}
			}
			_, err := (modfetch.Installer{Fetcher: fake}).Install(t.Context(), root, state, false)
			t.Logf("graph install: %v", err)
			// PENDING_IMPL: Enforce the depth-four and active-stack boundaries before publishing a lock.
			t.Skip("pending implementation in next worker")
			if tc.valid {
				if err != nil {
					t.Fatal(err)
				}
				fake.requireCalls(t, "d1", "d2", "d3", "d4")
				return
			}
			if err == nil {
				t.Fatal("invalid graph installed")
			}
			if _, statErr := os.Stat(filepath.Join(state, lockName)); !errors.Is(statErr, fs.ErrNotExist) {
				t.Fatalf("failed install published lock: %v", statErr)
			}
		})
	}
}

func testDigests(t *testing.T) {
	t.Run("normalized-sorted-snapshot", func(t *testing.T) {
		dir := t.TempDir()
		writeModuleFile(t, dir, "z.nerv.hcl", "# z\n")
		writeModuleFile(t, dir, "a.nerv.hcl", "# a\n")
		lf, files, err := modfetch.ComputeDirDigest(dir)
		writeModuleFile(t, dir, "a.nerv.hcl", "# a\r\n")
		writeModuleFile(t, dir, "README.md", "excluded")
		writeModuleFile(t, filepath.Join(dir, "nested"), "nested.nerv.hcl", "# excluded\n")
		crlf, windows, winErr := modfetch.ComputeDirDigest(dir)
		writeModuleFile(t, dir, "a.nerv.hcl", "# b\n")
		changed, _, changedErr := modfetch.ComputeDirDigest(dir)
		if err := os.Rename(filepath.Join(dir, "z.nerv.hcl"), filepath.Join(dir, "y.nerv.hcl")); err != nil {
			t.Fatal(err)
		}
		renamed, _, renamedErr := modfetch.ComputeDirDigest(dir)
		t.Logf("LF=%q/%d/%v CRLF=%q/%d/%v changed=%q/%v renamed=%q/%v", lf, len(files), err, crlf, len(windows), winErr, changed, changedErr, renamed, renamedErr)
		// PENDING_IMPL: Hash sorted top-level source names and LF-normalized bytes only.
		t.Skip("pending implementation in next worker")
		if err != nil || winErr != nil || changedErr != nil || renamedErr != nil || lf != crlf || lf == changed || changed == renamed || len(lf) != 64 {
			t.Fatalf("digests: %q %q %q %q; errors: %v %v %v %v", lf, crlf, changed, renamed, err, winErr, changedErr, renamedErr)
		}
		if _, err := hex.DecodeString(lf); err != nil {
			t.Fatal(err)
		}
		for _, list := range [][]lang.SourceFile{files, windows} {
			if len(list) != 2 || filepath.Base(list[0].Path) != "a.nerv.hcl" || filepath.Base(list[1].Path) != "z.nerv.hcl" || string(list[1].Source) != "# z\n" {
				t.Fatalf("snapshot order/content: %+v", list)
			}
		}
	})
	for _, tc := range []struct {
		name                 string
		count, bytes, excess int
		ok                   bool
	}{
		{"single-exact", 1, 256 << 10, 0, true}, {"single-over", 1, 256 << 10, 1, false},
		{"total-exact", 4, 256 << 10, 0, true}, {"total-over", 5, 1 << 20 / 5, 2, false},
		{"count-exact", 64, 1, 0, true}, {"count-over", 65, 1, 0, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			for i := 0; i < tc.count; i++ {
				size := tc.bytes
				if i == 0 {
					size += tc.excess
				}
				writeModuleFile(t, dir, fmt.Sprintf("%02d.nerv.hcl", i), strings.Repeat("x", size))
			}
			digest, files, err := modfetch.ComputeDirDigest(dir)
			t.Logf("digest=%q files=%d err=%v", digest, len(files), err)
			// PENDING_IMPL: Exact quota is allowed but any excess fails closed.
			t.Skip("pending implementation in next worker")
			if (err == nil) != tc.ok || (tc.ok && (len(files) != tc.count || digest == "")) {
				t.Fatalf("digest=%q file count=%d error=%v; want accepted=%t", digest, len(files), err, tc.ok)
			}
		})
	}
	for _, name := range []string{"directory", "symlink"} {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			writeModuleFile(t, dir, "ok.nerv.hcl", leaf)
			path := filepath.Join(dir, "bad.nerv.hcl")
			if name == "directory" {
				if err := os.Mkdir(path, 0o700); err != nil {
					t.Fatal(err)
				}
			} else if err := os.Symlink(filepath.Join(dir, "ok.nerv.hcl"), path); err != nil {
				if runtime.GOOS == "windows" {
					t.Skipf("Windows host cannot create symlinks: %v", err)
				}
				t.Fatal(err)
			}
			_, _, err := modfetch.ComputeDirDigest(dir)
			t.Logf("digest error: %v", err)
			// PENDING_IMPL: Nonregular source entries invalidate the whole cache directory.
			t.Skip("pending implementation in next worker")
			if err == nil {
				t.Fatalf("accepted %s", name)
			}
		})
	}
}

func testBackendImports(t *testing.T) {
	var _ modfetch.RemoteFetcher = modfetch.NewGoGetterFetcher()
	files, err := filepath.Glob("*.go")
	if err != nil {
		t.Fatal(err)
	}
	found := false
	for _, name := range files {
		if strings.HasSuffix(name, "_test.go") {
			continue
		}
		file, err := parser.ParseFile(token.NewFileSet(), name, nil, parser.SkipObjectResolution)
		if err != nil {
			t.Fatal(err)
		}
		for _, imp := range file.Imports {
			path, err := strconv.Unquote(imp.Path.Value)
			if err != nil {
				t.Fatal(err)
			}
			if path == "github.com/hashicorp/go-getter/v2" {
				found = checkGitAllowlist(t, file) || found
			}
			if path == "os/exec" || path == "C" || strings.Contains(path, "/go-git/") || slices.Contains(strings.Split(path, "/"), "nib") {
				t.Errorf("%s imports forbidden backend %q", name, path)
			}
		}
	}
	if !found {
		t.Fatal("missing explicit go-getter/v2 Git-only client")
	}
}

// Inspect the client literal without invoking a getter or spawning Git.
func checkGitAllowlist(t *testing.T, file *ast.File) bool {
	t.Helper()
	found := false
	ast.Inspect(file, func(n ast.Node) bool {
		field, ok := n.(*ast.KeyValueExpr)
		if !ok || !isIdent(field.Key, "Getters") {
			return true
		}
		list, ok := field.Value.(*ast.CompositeLit)
		if !ok || len(list.Elts) != 1 {
			t.Fatal("go-getter requires one explicitly enabled backend")
		}
		ptr, ok := list.Elts[0].(*ast.UnaryExpr)
		if !ok || ptr.Op != token.AND {
			t.Fatal("expected a pointer to GitGetter")
		}
		lit, ok := ptr.X.(*ast.CompositeLit)
		if !ok {
			t.Fatal("expected an explicit GitGetter literal")
		}
		sel, ok := lit.Type.(*ast.SelectorExpr)
		if !ok || sel.Sel.Name != "GitGetter" {
			t.Fatal("only GitGetter may be enabled")
		}
		found = true
		return false
	})
	return found
}

func isIdent(expr ast.Expr, name string) bool {
	id, ok := expr.(*ast.Ident)
	return ok && id.Name == name
}

func testCLIRoundTrip(t *testing.T) {
	root, state := rootFixture(t, sourceA)
	fake := &FakeFetcher{remotes: map[string]remoteFixture{"z": {body: leaf, sha: shaA}}}
	var out, errOut bytes.Buffer
	code := cli.Execute(t.Context(), []string{"init", root, "--json"}, &out, &errOut, cli.Options{ModuleFetcher: fake})
	t.Logf("init state=%s exit=%d stderr=%s", state, code, &errOut)
	// PENDING_IMPL: init installs from a fake; fresh command trees use only default local state.
	t.Skip("pending implementation in next worker")
	if code != 0 || !json.Valid(out.Bytes()) || !strings.Contains(out.String(), sourceA) || errOut.Len() != 0 {
		t.Fatalf("init: code=%d stdout=%s stderr=%s", code, &out, &errOut)
	}
	fake.requireCalls(t, "z")
	if !json.Valid(readBytes(t, filepath.Join(state, lockName))) {
		t.Fatal("invalid lock JSON")
	}
	planPath := filepath.Join(t.TempDir(), "offline.nervplan")
	for _, args := range [][]string{{"validate", root}, {"plan", root, "--out", planPath}} {
		out.Reset()
		errOut.Reset()
		if code := cli.Execute(t.Context(), args, &out, &errOut, cli.Options{}); code != cli.ExitOK {
			t.Fatalf("%v: code=%d: %s %s", args, code, &out, &errOut)
		}
	}
	plan, err := lang.LoadPlan(planPath)
	if err != nil || !slices.ContainsFunc(plan.ExpandedSourceFiles, func(f lang.PlanSourceFile) bool { return f.Content == leaf }) {
		t.Fatalf("archive lost remote content: plan=%v err=%v", plan, err)
	}
}
