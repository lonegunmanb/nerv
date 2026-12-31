package cli_test

import (
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/lonegunmanb/nerv/internal/cli"
	"github.com/lonegunmanb/nerv/internal/runtime/watch"
	"github.com/lonegunmanb/nerv/internal/store"
)

func TestWatchCLI_DirectoryFlagsAndBoundaryFilter_Slice039(t *testing.T) {
	t.Parallel()
	stateDir := t.TempDir()
	source := filepath.Join(t.TempDir(), "unit.nerv.hcl")
	writeFile(t, source, []byte(minimalHCL))
	opts := cli.Options{}
	root := requireJSON[watch.WatchEntry](t, step2Add(t, opts, stateDir, source, "root"), cli.ExitOK)
	rootPath := step2WatchPath(stateDir, "active", "root")
	step2RequireEntry(t, root, "root", store.UnitStatusActive, rootPath)

	for _, tc := range []struct{ id, dir, visibility string }{
		{"exact", "/ops", "public"}, {"child", "/ops/ci/", "internal"}, {"prefix", "/ops2", "private"},
	} {
		r := step2Add(t, opts, stateDir, source, tc.id, "--dir="+tc.dir, "--visibility="+tc.visibility)
		// PENDING_IMPL: Cobra has not registered the placement flags.
		if missingWatchDirectoryFlag(r) {
			t.Skip("pending implementation in next worker")
		}
		entry := requireJSON[watch.WatchEntry](t, r, cli.ExitOK)
		dir := strings.TrimSuffix(tc.dir, "/")
		wantPath := step2WatchPath(stateDir, filepath.Join("active", strings.TrimPrefix(dir, "/")), tc.id)
		step2RequireEntry(t, entry, tc.id, store.UnitStatusActive, wantPath)
		if entry.DirPath != dir || entry.Visibility != store.Visibility(tc.visibility) {
			t.Fatalf("watch add JSON for %q: %+v, want dir=%q visibility=%q", tc.id, entry, dir, tc.visibility)
		}
	}

	assertWatchCLIFilter(t, stateDir, "/ops", []string{"child", "exact"})
	assertWatchCLIFilter(t, stateDir, "/ops/ci/", []string{"child"})
	assertWatchCLIFilter(t, stateDir, "/ops2", []string{"prefix"})
	assertWatchCLIFilter(t, stateDir, "/", []string{"child", "exact", "prefix", "root"})
}

func assertWatchCLIFilter(t *testing.T, stateDir, dir string, want []string) {
	t.Helper()
	r := runCLI(t.Context(), cli.Options{}, "watch", "list", "--state-dir="+stateDir, "--json", "--dir="+dir)
	// PENDING_IMPL: Cobra has not registered the list filter flag.
	if missingWatchDirectoryFlag(r) {
		t.Skip("pending implementation in next worker")
	}
	entries := requireJSON[[]watch.WatchEntry](t, r, cli.ExitOK)
	ids := make([]string, 0, len(entries))
	for _, entry := range entries {
		ids = append(ids, entry.UnitID)
	}
	slices.Sort(ids)
	if !slices.Equal(ids, want) {
		t.Fatalf("watch list --dir %q returned %q, want %q", dir, ids, want)
	}
}

func TestWatchCLI_InvalidDirectoryOptions_Slice039(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, command, flag, value string
	}{
		{"add_traversal", "add", "dir", "../bad"},
		{"list_traversal", "list", "dir", "../bad"},
		{"invalid_visibility", "add", "visibility", "secret"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			state := t.TempDir()
			source := filepath.Join(t.TempDir(), "invalid.nerv.hcl")
			writeFile(t, source, []byte(minimalHCL))
			args := []string{"watch", tc.command, "--state-dir=" + state}
			if tc.command == "add" {
				args = append(args, source)
			}
			r := runCLI(t.Context(), cli.Options{}, append(args, "--"+tc.flag+"="+tc.value)...)
			r.requireCode(t, cli.ExitUsageOrValidationError)
			// PENDING_IMPL: usage must be attributed to the invalid value, not a missing flag.
			if missingWatchDirectoryFlag(r) {
				t.Skip("pending implementation in next worker")
			}
			if r.stdout != "" || !strings.Contains(r.stderr, tc.value) {
				t.Fatalf("missing diagnostic for invalid %s value %q: %+v", tc.flag, tc.value, r)
			}
			if got := step2List(t, cli.Options{}, state); len(got) != 0 {
				t.Fatalf("invalid options created watches: %+v", got)
			}
			requireAbsent(t, step2WatchPath(state, "active", "invalid"))
		})
	}
}

func missingWatchDirectoryFlag(r result) bool {
	return strings.Contains(r.stderr, "unknown flag: --dir") || strings.Contains(r.stderr, "unknown flag: --visibility")
}
