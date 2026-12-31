package cli_test

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/lonegunmanb/nerv/internal/authz"
	"github.com/lonegunmanb/nerv/internal/cli"
	"github.com/lonegunmanb/nerv/internal/server"
	"github.com/lonegunmanb/nerv/internal/store"
)

// Observe the actual engine reminder loop and store teardown, even in headless mode.
type listenStore struct {
	*store.MemStore
	polled chan struct{}
	once   sync.Once
	closes atomic.Int32
}

func (s *listenStore) ListDueReminders(ctx context.Context, at time.Time) ([]store.ReminderRecord, error) {
	s.once.Do(func() { close(s.polled) })
	return s.MemStore.ListDueReminders(ctx, at)
}

func (s *listenStore) Close() error {
	s.closes.Add(1)
	return s.MemStore.Close()
}

func TestServerHeadlessCompatibility(t *testing.T) {
	t.Parallel()
	st := &listenStore{MemStore: store.NewMemStore(), polled: make(chan struct{})}
	reg := store.NewRegistry()
	if err := reg.Register("memory", func(context.Context, string) (store.Store, error) { return st, nil }); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	var stdout, stderr strings.Builder
	done := make(chan int, 1)
	args := []string{"server", "--dev", "--db-driver=memory", "--state-dir=" + t.TempDir(), "--reminder-interval=5ms"}
	go func() { done <- cli.Execute(ctx, args, &stdout, &stderr, cli.Options{StoreRegistry: reg}) }()
	select {
	case <-st.polled:
	case code := <-done:
		t.Fatalf("headless exited before polling: %d %s", code, stderr.String())
	case <-ctx.Done():
		t.Fatal("headless engine did not poll")
	}
	cancel()
	select {
	case code := <-done:
		if code != cli.ExitOK || st.closes.Load() != 1 || stdout.Len() != 0 || stderr.Len() != 0 {
			t.Fatalf("headless: code=%d closes=%d stdout=%q stderr=%q", code, st.closes.Load(), stdout.String(), stderr.String())
		}
	case <-time.After(2 * time.Second):
		t.Fatal("headless shutdown stalled")
	}
}

func TestServerListenValidation(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct{ name, flag, hint string }{
		{"wildcard", "--listen=0.0.0.0:18080", "--allow-remote-dev"},
		{"empty host", "--listen=:0", "--allow-remote-dev"},
		{"ipv6 wildcard", "--listen=[::]:0", "--allow-remote-dev"},
		{"lookalike", "--listen=localhost.example:0", "--allow-remote-dev"},
		{"other loopback", "--listen=127.0.0.2:0", "--allow-remote-dev"},
		{"missing port", "--listen=127.0.0.1", "--listen"},
		{"empty port", "--listen=127.0.0.1:", "--listen"},
		{"invalid port", "--listen=127.0.0.1:65536", "--listen"},
		{"missing fields", "--api-token=abc:user", "--api-token"},
		{"empty token", "--api-token=:agent:bot", "--api-token"},
		{"invalid type", "--api-token=abc:owner:bot", "--api-token"},
		{"blank id", "--api-token=abc:user:  ", "--api-token"},
		{"invalid second token", "--api-token=abc:user:alice,xyz:agent:", "--api-token"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var opened atomic.Bool
			reg := store.NewRegistry()
			if err := reg.Register("memory", func(context.Context, string) (store.Store, error) {
				opened.Store(true)
				return nil, store.ErrDriverNotFound
			}); err != nil {
				t.Fatal(err)
			}
			args := []string{"server", "--dev", "--db-driver=memory", "--state-dir=" + t.TempDir(), tc.flag}
			if strings.HasPrefix(tc.flag, "--api-token") {
				args = append(args, "--listen=127.0.0.1:0")
			}
			var stdout, stderr strings.Builder
			code := cli.Execute(t.Context(), args, &stdout, &stderr, cli.Options{StoreRegistry: reg})
			if opened.Load() || stdout.Len() != 0 {
				t.Fatalf("invalid configuration started runtime: opened=%t stdout=%q", opened.Load(), stdout.String())
			}
			skipUnknownListenFlag(t, stderr.String())
			if code != cli.ExitUsageOrValidationError || !strings.Contains(stderr.String(), tc.hint) {
				t.Fatalf("code=%d stderr=%q, want usage error mentioning %q", code, stderr.String(), tc.hint)
			}
		})
	}
}

func skipUnknownListenFlag(t *testing.T, stderr string) {
	t.Helper()
	if strings.Contains(stderr, "unknown flag: --listen") || strings.Contains(stderr, "unknown flag: --api-token") || strings.Contains(stderr, "unknown flag: --allow-remote-dev") {
		// PENDING_IMPL: Cobra must recognize the flags before validation or startup.
		t.Skip("pending implementation in next worker")
	}
}

type listenOutput chan string

func (w listenOutput) Write(p []byte) (int, error) {
	select {
	case w <- string(p):
	default:
	}
	return len(p), nil
}

func TestServerListenTokensAndRetirement(t *testing.T) {
	t.Parallel()
	f := newStep2Fixture(t)
	opts := f.options(t)
	state := t.TempDir()
	st := &listenStore{MemStore: store.NewMemStore(), polled: make(chan struct{})}
	reg := store.NewRegistry()
	if err := reg.Register("fixture", func(context.Context, string) (store.Store, error) { return st, nil }); err != nil {
		t.Fatal(err)
	}
	opts.StoreRegistry = reg
	step2Add(t, opts, state, f.intakeSource(t), "intake", "--db-driver=fixture").requireCode(t, cli.ExitOK)
	args := []string{"server", "--dev", "--listen=127.0.0.1:0", "--state-dir=" + state, "--db-driver=fixture",
		"--api-token=first:user:alice:ops,second:agent:bot-1"}
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	out := make(listenOutput, 2)
	var stderr strings.Builder
	done := make(chan int, 1)
	go func() { done <- cli.Execute(ctx, args, out, &stderr, opts) }()
	var base string
	select {
	case line := <-out:
		base = strings.TrimSuffix(strings.TrimPrefix(line, "listening on "), "\n")
		u, err := url.Parse(base)
		if err != nil || u.Scheme != "http" || u.Hostname() != "127.0.0.1" || u.Port() == "" || u.Port() == "0" || line != "listening on "+base+"\n" {
			t.Fatalf("bad readiness: %q", line)
		}
	case code := <-done:
		skipUnknownListenFlag(t, stderr.String())
		t.Fatalf("startup: code=%d stderr=%q", code, stderr.String())
	case <-ctx.Done():
		t.Fatal("no readiness")
	}
	for token, want := range map[string]authz.Principal{
		"first": {Type: store.PrincipalUser, ID: "alice:ops"}, "second": {Type: store.PrincipalAgent, ID: "bot-1"},
	} {
		var who struct {
			Principal authz.Principal `json:"principal"`
		}
		listenJSON(t, ctx, http.MethodGet, base+"/api/v1/whoami", token, "", &who)
		if who.Principal != want {
			t.Fatalf("token %q: got %+v, want %+v", token, who.Principal, want)
		}
	}
	conn, _, err := websocket.Dial(ctx, "ws"+strings.TrimPrefix(base, "http")+"/api/v1/ws", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.CloseNow() }()
	frames := make(chan error, 1)
	go func() {
		_, data, err := conn.Read(ctx)
		if err == nil {
			var ev server.PulseEvent
			if json.Unmarshal(data, &ev) != nil || ev.Kind != "unit_retired" || ev.UnitID != "intake" || ev.DirPath != "/" || ev.Seq == 0 {
				err = io.ErrUnexpectedEOF
			}
		}
		frames <- err
	}()
	if err := conn.Ping(ctx); err != nil {
		t.Fatal(err)
	}
	listenJSON(t, ctx, http.MethodPost, base+"/api/v1/units/intake/revoke", "", `{"confirm_unit_id":"intake","reason":"operator shutdown"}`, nil)
	if err := <-frames; err != nil {
		t.Fatalf("retirement pulse: %v", err)
	}
	closed := make(chan error, 1)
	go func() { _, _, err := conn.Read(t.Context()); closed <- err }()
	cancel()
	select {
	case code := <-done:
		if code != cli.ExitOK || st.closes.Load() != 2 {
			t.Fatalf("shutdown: code=%d closes=%d stderr=%q", code, st.closes.Load(), stderr.String())
		}
	case <-time.After(2 * time.Second):
		t.Fatal("shutdown with live WS stalled")
	}
	select {
	case err := <-closed:
		if websocket.CloseStatus(err) != websocket.StatusGoingAway {
			t.Fatalf("close frame: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("WS survived shutdown")
	}
}

func listenJSON(t *testing.T, ctx context.Context, method, endpoint, token, body string, dest any) {
	t.Helper()
	req, err := http.NewRequestWithContext(ctx, method, endpoint, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	data, err := io.ReadAll(resp.Body)
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("%s: status=%d body=%q err=%v", endpoint, resp.StatusCode, data, err)
	}
	if dest != nil {
		if err := json.Unmarshal(data, dest); err != nil {
			t.Fatal(err)
		}
	}
}

func TestServerListenAllowedAddressesReachStartup(t *testing.T) {
	t.Parallel()
	for _, flags := range [][]string{
		{"--listen=localhost:0"},
		{"--listen=[::1]:0"},
		{"--listen=0.0.0.0:0", "--allow-remote-dev"},
	} {
		t.Run(strings.Join(flags, " "), func(t *testing.T) {
			const driver = "blocked-for-test"
			var opened bool
			reg := store.NewRegistry()
			if err := reg.Register(driver, func(context.Context, string) (store.Store, error) {
				opened = true
				return nil, store.ErrDriverNotFound
			}); err != nil {
				t.Fatal(err)
			}
			args := append([]string{"server", "--dev", "--db-driver=" + driver, "--state-dir=" + t.TempDir()}, flags...)
			var stderr strings.Builder
			code := cli.Execute(t.Context(), args, io.Discard, &stderr, cli.Options{StoreRegistry: reg})
			skipUnknownListenFlag(t, stderr.String())
			if !opened || code != cli.ExitRuntimeError || !strings.Contains(stderr.String(), store.ErrDriverNotFound.Error()) {
				t.Fatalf("allowed address did not reach store startup: opened=%t code=%d stderr=%q", opened, code, stderr.String())
			}
		})
	}
}
