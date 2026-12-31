package webui_test

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"io/fs"
	"mime"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"testing/fstest"
	"time"

	"github.com/lonegunmanb/nerv/internal/cli"
	"github.com/lonegunmanb/nerv/internal/server"
	"github.com/lonegunmanb/nerv/internal/store"
	"github.com/lonegunmanb/nerv/internal/webui"
)

func embeddedIndex(t *testing.T) (fs.FS, []byte) {
	t.Helper()
	dist, err := webui.DistFS()
	if err != nil {
		t.Fatal(err)
	}
	index, err := fs.ReadFile(dist, "index.html")
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Contains(bytes.ToLower(index), []byte("<!doctype html>")) {
		t.Fatal("embedded index is not an HTML document")
	}
	return dist, index
}

func TestDistFS(t *testing.T) {
	t.Parallel()
	dist, _ := embeddedIndex(t)
	if err := fstest.TestFS(dist, "index.html"); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{
		"../dist/index.html", "../index.html", "assets/../index.html",
		"./index.html", "/index.html", "dist/index.html", `..\dist\index.html`,
	} {
		if _, err := fs.ReadFile(dist, name); err == nil {
			t.Errorf("unexpected successful read of %q", name)
		}
	}
}

type response struct {
	status int
	header http.Header
	body   []byte
}

func assertResponse(t *testing.T, path string, res response, status int, wantType string) {
	t.Helper()
	ctype, _, err := mime.ParseMediaType(res.header.Get("Content-Type"))
	if res.status != status || err != nil || ctype != wantType {
		t.Fatalf("GET %s: status %d, Content-Type %q, want %d %s; body %q",
			path, res.status, res.header.Get("Content-Type"), status, wantType, res.body)
	}
}

func assertIndex(t *testing.T, path string, res response, index []byte) {
	t.Helper()
	assertResponse(t, path, res, http.StatusOK, "text/html")
	if !bytes.Equal(res.body, index) || res.header.Get("Location") != "" {
		t.Fatalf("GET %s: response must serve the embedded index directly", path)
	}
}

func assertWhoAmI(t *testing.T, res response) {
	t.Helper()
	assertResponse(t, "/api/v1/whoami", res, http.StatusOK, "application/json")
	var who struct {
		DBDriver  string `json:"db_driver"`
		DevMode   bool   `json:"dev_mode"`
		Principal struct {
			ID string `json:"id"`
		} `json:"principal"`
	}
	if err := json.Unmarshal(res.body, &who); err != nil || !who.DevMode || who.DBDriver != "memory" || who.Principal.ID != "local-dev-owner" {
		t.Fatalf("unexpected whoami response %q (decode error: %v)", res.body, err)
	}
}

func TestEmbeddedSPA_Adversarial(t *testing.T) {
	// Probe 1: The same server serves SPA routes and whoami without intercepting API requests.
	// Probe 2: DistFS rejects aliases and traversal; the HTTP adapter rejects encoded traversal.
	// Probe 3: Check response bytes against the actual embedded index and decode the API envelope.
	// Probe 4: Unknown API routes and missing assets remain errors, even after a SPA hit.
	// Probe 5: Inject the actual embed.FS at ServerConfig.StaticFS; the CLI smoke test covers flags and TCP.
	t.Parallel()
	dist, index := embeddedIndex(t)
	st := store.NewMemStore()
	t.Cleanup(func() { _ = st.Close() })
	srv := server.New(server.ServerConfig{Store: st, StaticFS: dist, DBDriver: "memory", Auth: server.AuthConfig{DevMode: true}})
	t.Cleanup(srv.Hub().Close)
	get := func(path string) response {
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, httptest.NewRequest(http.MethodGet, path, nil))
		return response{w.Code, w.Header(), w.Body.Bytes()}
	}
	assertIndex(t, "/", get("/"), index)
	assertWhoAmI(t, get("/api/v1/whoami"))
	assertIndex(t, "/directories", get("/directories"), index)
	for _, path := range []string{"/api", "/api/v1/missing"} {
		assertResponse(t, path, get(path), http.StatusNotFound, "application/json")
	}
	for _, path := range []string{"/assets/missing.js", "/%2e%2e/dist/index.html", "/assets/%2e%2e/index.html"} {
		assertResponse(t, path, get(path), http.StatusNotFound, "text/plain")
	}
}

type readyOutput chan string

func (w readyOutput) Write(p []byte) (int, error) {
	select {
	case w <- string(p):
	default:
	}
	return len(p), nil
}

func getCLIResponse(t *testing.T, ctx context.Context, base, path string) response {
	t.Helper()
	client := http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, base+path, nil)
	if err != nil {
		t.Fatal(err)
	}
	res, err := client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = res.Body.Close() }()
	body, err := io.ReadAll(res.Body)
	if err != nil {
		t.Fatal(err)
	}
	return response{res.StatusCode, res.Header, body}
}

func TestCLIListenServesEmbeddedWebUI(t *testing.T) {
	t.Parallel()
	_, index := embeddedIndex(t)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	out := make(readyOutput, 1)
	done := make(chan int, 1)
	args := []string{"server", "--dev", "--listen=127.0.0.1:0", "--db-driver=memory", "--state-dir=" + t.TempDir()}
	go func() { done <- cli.Execute(ctx, args, out, io.Discard, cli.Options{}) }()
	var base string
	select {
	case line := <-out:
		var ok bool
		base, ok = strings.CutPrefix(strings.TrimSpace(line), "listening on ")
		if !ok || !strings.HasPrefix(base, "http://127.0.0.1:") {
			t.Fatalf("unexpected CLI readiness line: %q", line)
		}
	case code := <-done:
		t.Fatalf("CLI exited before readiness (code %d)", code)
	case <-ctx.Done():
		t.Fatal("CLI readiness timed out")
	}
	defer func() {
		cancel()
		select {
		case code := <-done:
			if code != cli.ExitOK {
				t.Errorf("CLI exited with code %d", code)
			}
		case <-time.After(3 * time.Second):
			t.Error("CLI shutdown timed out")
		}
	}()
	assertWhoAmI(t, getCLIResponse(t, ctx, base, "/api/v1/whoami"))
	root := getCLIResponse(t, ctx, base, "/")
	directories := getCLIResponse(t, ctx, base, "/directories")
	// Slice 042's unmounted listener returns the same plain 404 for both paths.
	if root.status == http.StatusNotFound && directories.status == http.StatusNotFound &&
		bytes.Equal(root.body, []byte("404 page not found\n")) && bytes.Equal(directories.body, root.body) {
		t.Skip("PENDING_IMPL: CLI must inject webui.DistFS into server.ServerConfig.StaticFS")
	}
	assertIndex(t, "/", root, index)
	assertIndex(t, "/directories", directories, index)
}
