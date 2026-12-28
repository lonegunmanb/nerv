package tla2tools_test

import (
	"crypto/sha256"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/lonegunmanb/nerv/tools/tla2tools"
)

const jarFixture = "fake jar bytes\x00\xff\n"

func TestTLA2Tools_ReleasePin(t *testing.T) {
	t.Parallel()
	if tla2tools.PinnedURL != "https://github.com/tlaplus/tlaplus/releases/download/v1.7.1/tla2tools.jar" ||
		tla2tools.PinnedSHA256 != "d532ba31aafe17afba1130f92410d9257454ff7393d1eb2fe032f0c07f352da5" {
		t.Fatalf("release pin = %q / %q", tla2tools.PinnedURL, tla2tools.PinnedSHA256)
	}
	if tla2tools.PathEnvVar != "TLA2TOOLS_JAR" || tla2tools.URLEnvVar != "NERV_TLA2TOOLS_URL" {
		t.Fatalf("override names = %q / %q", tla2tools.PathEnvVar, tla2tools.URLEnvVar)
	}
}

func TestResolveJarPath(t *testing.T) {
	fallback := filepath.Join("tools", "tla", "tla2tools.jar")
	override := filepath.Join(t.TempDir(), "preinstalled jar.jar")
	t.Setenv("TLA2TOOLS_JAR", "")
	gotFallback := tla2tools.ResolveJarPath(fallback)
	t.Setenv("TLA2TOOLS_JAR", override)
	gotOverride := tla2tools.ResolveJarPath(fallback)
	// PENDING_IMPL: The path override is returned verbatim; an empty override preserves the default.
	pendingFetch(t)
	if gotFallback != fallback || gotOverride != override {
		t.Fatalf("ResolveJarPath: default = %q, override = %q", gotFallback, gotOverride)
	}
}

func TestVerifyFileSHA256(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "artifact.jar")
	writeJarFixture(t, path, jarFixture)
	valid := tla2tools.VerifyFileSHA256(path, strings.ToUpper(jarSHA256(jarFixture)))
	wrong := tla2tools.VerifyFileSHA256(path, jarSHA256(jarFixture+"!"))
	missing := tla2tools.VerifyFileSHA256(path+".missing", jarSHA256(jarFixture))
	// PENDING_IMPL: Accept the correct digest regardless of case; reject bad bytes and missing files.
	pendingFetch(t)
	if valid != nil || wrong == nil || missing == nil {
		t.Fatalf("VerifyFileSHA256: valid = %v, mismatch = %v, missing = %v", valid, wrong, missing)
	}
}

func TestEnsureWithChecksum_DownloadAndReuse(t *testing.T) {
	t.Setenv("TLA2TOOLS_JAR", "")
	server, requests := jarServer(t, http.StatusOK, jarFixture)
	path := filepath.Join(t.TempDir(), "missing parent", "tla2tools.jar")
	assertJarAbsent(t, path)
	digest := strings.ToUpper(jarSHA256(jarFixture))
	err := tla2tools.EnsureWithChecksum(t.Context(), path, server.URL, digest, io.Discard)
	// PENDING_IMPL: Create the parent, publish verified bytes and reuse the file with zero HTTP requests.
	pendingFetch(t)
	if err != nil {
		t.Fatal(err)
	}
	assertJarBytes(t, path, jarFixture)
	assertJarDirectory(t, filepath.Dir(path), filepath.Base(path))
	if got := requests.Load(); got != 1 {
		t.Fatalf("cold request count = %d, want 1", got)
	}
	if err := tla2tools.EnsureWithChecksum(t.Context(), path, server.URL, digest, io.Discard); err != nil {
		t.Fatal(err)
	}
	if got := requests.Load(); got != 1 {
		t.Fatalf("request count after reuse = %d, want 1", got)
	}
}

func TestEnsureWithChecksum_ReplacesInvalidCachedJar(t *testing.T) {
	t.Setenv(tla2tools.PathEnvVar, "")
	server, requests := jarServer(t, http.StatusOK, jarFixture)
	dir := filepath.Join(t.TempDir(), "tools", "tla")
	if err := os.MkdirAll(dir, 0o750); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "tla2tools.jar")
	writeJarFixture(t, path, "outdated JAR bytes")
	digest := jarSHA256(jarFixture)
	err := tla2tools.EnsureWithChecksum(t.Context(), path, server.URL, digest, io.Discard)
	// PENDING_IMPL: Verified downloads replace an invalid cache entry and the repaired JAR is reused.
	pendingFetch(t)
	if err != nil || requests.Load() != 1 {
		t.Fatalf("replacement: error = %v, requests = %d; want success after one request", err, requests.Load())
	}
	assertJarBytes(t, path, jarFixture)
	assertJarDirectory(t, dir, filepath.Base(path))
	if err := tla2tools.EnsureWithChecksum(t.Context(), path, server.URL, digest, io.Discard); err != nil || requests.Load() != 1 {
		t.Fatalf("reuse after replacement: error = %v, requests = %d; want success with no additional request", err, requests.Load())
	}
	assertJarBytes(t, path, jarFixture)
	assertJarDirectory(t, dir, filepath.Base(path))
}

func TestEnsure_OverrideStillRequiresPinnedDigest(t *testing.T) {
	t.Setenv("TLA2TOOLS_JAR", "")
	server, requests := jarServer(t, http.StatusOK, jarFixture)
	t.Setenv("NERV_TLA2TOOLS_URL", server.URL)
	dir := t.TempDir()
	path := filepath.Join(dir, "tla2tools.jar")
	err := tla2tools.Ensure(t.Context(), path, io.Discard)
	// PENDING_IMPL: Ensure uses the URL override but does not trust bytes that fail the release pin.
	pendingFetch(t)
	if err == nil || requests.Load() != 1 {
		t.Fatalf("Ensure: error = %v, requests = %d; want checksum rejection after one request", err, requests.Load())
	}
	assertJarDirectory(t, dir, "")
}

func TestTLA2Tools_Adversarial(t *testing.T) {
	// Probe 1: preinstalled_and_default_paths — reject the override, then use the default independently.
	// Probe 2: preinstalled_and_default_paths — same basename in two directories must not alias.
	// Probe 3: preinstalled_and_default_paths — inspect persisted bytes and count actual HTTP requests.
	// Probe 4: failed_download_rollback — reject tampered/500 responses without touching the destination.
	// Probe 5: failed_download_rollback — exercise loopback HTTP and the real destination directory.
	t.Run("preinstalled_and_default_paths", testPreinstalledAndDefaultPaths)
	t.Run("missing_preinstalled_path", testMissingPreinstalledPath)
	t.Run("failed_download_rollback", testFailedDownloadRollback)
}

func testPreinstalledAndDefaultPaths(t *testing.T) {
	server, requests := jarServer(t, http.StatusOK, jarFixture)
	path := filepath.Join(t.TempDir(), "tla2tools.jar")
	fallback := filepath.Join(t.TempDir(), filepath.Base(path))
	const old = "preinstalled wrong jar"
	writeJarFixture(t, path, old)
	//nolint:tmgocheck // The read-only fixture restores owner write access before TempDir cleanup.
	if err := os.Chmod(path, 0o400); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := os.Chmod(path, 0o600); err != nil && !os.IsNotExist(err) {
			t.Error(err)
		}
	})
	t.Setenv("TLA2TOOLS_JAR", path)
	digest := jarSHA256(jarFixture)
	err := tla2tools.EnsureWithChecksum(t.Context(), path, server.URL, digest, io.Discard)
	// PENDING_IMPL: An invalid preinstalled JAR is never fetched or overwritten; the default remains usable.
	pendingFetch(t)
	if err == nil || requests.Load() != 0 {
		t.Fatalf("invalid preinstalled path: error = %v, requests = %d", err, requests.Load())
	}
	assertJarBytes(t, path, old)
	assertJarDirectory(t, filepath.Dir(path), filepath.Base(path))
	if err := tla2tools.EnsureWithChecksum(t.Context(), path, server.URL, jarSHA256(old), io.Discard); err != nil || requests.Load() != 0 {
		t.Fatalf("valid preinstalled path: error = %v, requests = %d", err, requests.Load())
	}
	if err := tla2tools.EnsureWithChecksum(t.Context(), fallback, server.URL, digest, io.Discard); err != nil {
		t.Fatalf("fetch independent fallback: %v", err)
	}
	if got := requests.Load(); got != 1 {
		t.Fatalf("fallback request count = %d, want 1", got)
	}
	assertJarBytes(t, fallback, jarFixture)
	assertJarBytes(t, path, old)
}

func testMissingPreinstalledPath(t *testing.T) {
	server, requests := jarServer(t, http.StatusOK, jarFixture)
	path := filepath.Join(t.TempDir(), "missing", "tla2tools.jar")
	t.Setenv("TLA2TOOLS_JAR", path)
	assertJarAbsent(t, filepath.Dir(path))
	err := tla2tools.EnsureWithChecksum(t.Context(), path, server.URL, jarSHA256(jarFixture), io.Discard)
	// PENDING_IMPL: Reject a missing preinstalled JAR without creating directories or making a request.
	pendingFetch(t)
	if err == nil || requests.Load() != 0 {
		t.Fatalf("missing preinstalled path: error = %v, requests = %d", err, requests.Load())
	}
	assertJarAbsent(t, filepath.Dir(path))
}

func testFailedDownloadRollback(t *testing.T) {
	t.Setenv("TLA2TOOLS_JAR", "")
	for _, tc := range []struct {
		name, body, existing string
		status               int
	}{
		{name: "tampered_cold", status: http.StatusOK, body: jarFixture + "!"},
		{name: "tampered_replacement", status: http.StatusOK, body: jarFixture + "!", existing: "keep old jar"},
		{name: "http_500_even_with_correct_body", status: http.StatusInternalServerError, body: jarFixture},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server, requests := jarServer(t, tc.status, tc.body)
			dir := t.TempDir()
			path := filepath.Join(dir, "tla2tools.jar")
			if tc.existing == "" {
				assertJarAbsent(t, path)
			} else {
				writeJarFixture(t, path, tc.existing)
			}
			err := tla2tools.EnsureWithChecksum(t.Context(), path, server.URL, jarSHA256(jarFixture), io.Discard)
			// PENDING_IMPL: A failed download leaves the previous bytes (if any) and no temporary files.
			pendingFetch(t)
			if err == nil || requests.Load() != 1 {
				t.Fatalf("failed download: error = %v, requests = %d", err, requests.Load())
			}
			if tc.existing == "" {
				assertJarDirectory(t, dir, "")
			} else {
				assertJarBytes(t, path, tc.existing)
				assertJarDirectory(t, dir, filepath.Base(path))
			}
		})
	}
}

// Remove the pending guard when the fetch API stubs are replaced.
var fetchImplementationPending = true

func pendingFetch(t *testing.T) {
	t.Helper()
	if fetchImplementationPending {
		t.Skip("pending implementation in next worker")
	}
}

func jarSHA256(body string) string { return fmt.Sprintf("%x", sha256.Sum256([]byte(body))) }

func jarServer(t *testing.T, status int, body string) (*httptest.Server, *atomic.Int32) {
	t.Helper()
	var requests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		requests.Add(1)
		w.WriteHeader(status)
		_, _ = io.WriteString(w, body)
	}))
	t.Cleanup(server.Close)
	return server, &requests
}

func writeJarFixture(t *testing.T, path, body string) {
	t.Helper()
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
}

func assertJarBytes(t *testing.T, path, want string) {
	t.Helper()
	got, err := os.ReadFile(path)
	if err != nil || string(got) != want {
		t.Fatalf("read JAR %q: bytes = %q, want %q, error = %v", path, got, want, err)
	}
}

func assertJarAbsent(t *testing.T, path string) {
	t.Helper()
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatalf("stat %q = %v, want not exist", path, err)
	}
}

func assertJarDirectory(t *testing.T, dir, only string) {
	t.Helper()
	files, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	if (only == "" && len(files) != 0) || (only != "" && (len(files) != 1 || files[0].Name() != only)) {
		t.Fatalf("directory contents = %v, want only %q (empty means no entries)", files, only)
	}
}
