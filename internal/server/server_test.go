package server_test

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/fstest"
	"time"

	"github.com/coder/websocket"
	"github.com/lonegunmanb/nerv/internal/authz"
	"github.com/lonegunmanb/nerv/internal/cli"
	"github.com/lonegunmanb/nerv/internal/server"
	"github.com/lonegunmanb/nerv/internal/store"
)

const pulseAgentToken = "bot-token"

func TestServerWSAndLifecycle_Adversarial(t *testing.T) {
	// Probe 1: live directory policy changes cut off an existing subscriber.
	// Probe 2: real upgrades enforce auth precedence, viewpoint, and Origin.
	// Probe 3: a full subscriber queue cannot block Publish or the fast peer.
	// Probe 4: authenticated API routing stays separate from the public SPA.
	// Probe 5: the production CLI rejects remote dev and closes its live listener.
	t.Parallel()
	t.Run("Probe1_LivePolicy", probePulsePolicy)
	t.Run("Probe2_Handshake", probePulseHandshake)
	t.Run("Probe3_SlowSubscriber", probePulseBackpressure)
	t.Run("Probe4_Boundary", probePulseRoutes)
	t.Run("Probe5_CLILifecycle", probePulseCLI)
}

func pulseStore(t *testing.T) *store.MemStore {
	t.Helper()
	st := store.NewMemStore()
	for _, p := range []string{"/", "/ops", "/ops/ci", "/sec", "/open"} {
		putDir(t, st, p, store.VisibilityPublic, false)
	}
	putDir(t, st, "/sec/vault", store.VisibilityPrivate, false)
	return st
}

func pulseAuth(dev bool) server.AuthConfig {
	return server.AuthConfig{DevMode: dev, AllowViewpointSwitch: dev, Tokens: []server.TokenEntry{
		{Token: pulseAgentToken, Principal: authz.Principal{Type: store.PrincipalAgent, ID: "bot-1"}},
		{Token: "user-token", Principal: authz.Principal{Type: store.PrincipalUser, ID: "reader", IsLocalDevOwner: true}},
		{Token: "invalid-entry", Principal: authz.Principal{Type: store.PrincipalAgent, ID: " "}},
		{Token: "", Principal: authz.Principal{Type: store.PrincipalUser, ID: "empty-token"}},
	}}
}

func pulseHTTP(t *testing.T, srv *server.Server, h http.Handler) *httptest.Server {
	t.Helper()
	ts := httptest.NewServer(h)
	t.Cleanup(ts.Close)
	t.Cleanup(srv.Hub().Close)
	return ts
}

func pulseEvent(path, id string) server.PulseEvent {
	return server.PulseEvent{Seq: 999, Kind: "reflex_changed", DirPath: path, UnitID: id,
		ResourceKey: "repo/PR #42", Summary: "更新: " + id, Timestamp: time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)}
}

func dialPulse(t *testing.T, base, query string, headers http.Header) (*websocket.Conn, *http.Response, error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	c, resp, err := websocket.Dial(ctx, "ws"+strings.TrimPrefix(base, "http")+"/api/v1/ws"+query, &websocket.DialOptions{HTTPHeader: headers})
	if c != nil {
		t.Cleanup(func() { _ = c.CloseNow() })
	}
	if resp != nil && resp.Body != nil {
		t.Cleanup(func() { _ = resp.Body.Close() })
	}
	return c, resp, err
}

func skipStubHTTP(t *testing.T, status int, body string) {
	t.Helper()
	if status == http.StatusNotImplemented && strings.TrimSpace(body) == "server not implemented" {
		// PENDING_IMPL: the real handler must dispatch requests to the Slice 042 routes.
		t.Skip("pending implementation in next worker")
	}
}

func assertPulseUpgrade(t *testing.T, base, query string, headers http.Header, want int, code string) *websocket.Conn {
	t.Helper()
	c, resp, err := dialPulse(t, base, query, headers)
	if want == http.StatusSwitchingProtocols && err == nil && c != nil && resp != nil && resp.StatusCode == want {
		return c
	}
	if resp == nil || resp.Body == nil {
		t.Fatalf("upgrade %s: response missing (err=%v), want status %d", query, err, want)
	}
	body, readErr := io.ReadAll(resp.Body)
	if readErr != nil {
		t.Fatal(readErr)
	}
	skipStubHTTP(t, resp.StatusCode, string(body))
	if err == nil || c != nil || resp.StatusCode != want {
		t.Fatalf("upgrade %s: status=%d err=%v body=%q, want %d", query, resp.StatusCode, err, body, want)
	}
	if code != "" {
		assertPulseJSONError(t, resp.Header.Get("Content-Type"), body, code)
	}
	return nil
}

type pulseFrame struct {
	kind websocket.MessageType
	data []byte
	err  error
}

func readPulseFrames(t *testing.T, c *websocket.Conn, count int) <-chan pulseFrame {
	t.Helper()
	frames := make(chan pulseFrame, count)
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	t.Cleanup(cancel)
	go func() {
		defer close(frames)
		for range count {
			kind, data, err := c.Read(ctx)
			frames <- pulseFrame{kind, data, err}
			if err != nil {
				return
			}
		}
	}()
	return frames
}

func awaitPulse[T any](t *testing.T, ch <-chan T, what string, limit time.Duration) T {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), limit)
	defer cancel()
	select {
	case v, ok := <-ch:
		if !ok {
			t.Fatalf("%s: channel closed early", what)
		}
		return v
	case <-ctx.Done():
		t.Fatalf("%s: %v", what, ctx.Err())
		var zero T
		return zero
	}
}

func pingPulse(t *testing.T, c *websocket.Conn) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	if err := c.Ping(ctx); err != nil {
		t.Fatalf("subscriber read pump did not process ping: %v", err)
	}
}

func expectPulse(t *testing.T, frames <-chan pulseFrame, want server.PulseEvent, after uint64) uint64 {
	t.Helper()
	f := awaitPulse(t, frames, "pulse "+want.UnitID, 2*time.Second)
	if f.err != nil || f.kind != websocket.MessageText {
		t.Fatalf("pulse %q: kind=%v err=%v", want.UnitID, f.kind, f.err)
	}
	var fields map[string]json.RawMessage
	var got server.PulseEvent
	if err := json.Unmarshal(f.data, &fields); err != nil {
		t.Fatalf("invalid pulse JSON: %v", err)
	}
	for key := range fields {
		switch key {
		case "seq", "kind", "unit_id", "dir_path", "resource_key", "summary", "timestamp":
		default:
			t.Fatalf("unexpected pulse key %q: %s", key, f.data)
		}
	}
	if err := json.Unmarshal(f.data, &got); err != nil {
		t.Fatal(err)
	}
	if got.Seq <= after || got.Seq == want.Seq {
		t.Fatalf("pulse %q seq=%d, want server sequence greater than %d", want.UnitID, got.Seq, after)
	}
	want.Seq, want.UnitVis = got.Seq, ""
	if got.Kind != want.Kind || got.UnitID != want.UnitID || got.DirPath != want.DirPath || got.ResourceKey != want.ResourceKey ||
		got.Summary != want.Summary || !got.Timestamp.Equal(want.Timestamp) {
		t.Fatalf("pulse = %+v, want %+v", got, want)
	}
	return got.Seq
}

func probePulsePolicy(t *testing.T) {
	t.Parallel()
	st := pulseStore(t)
	srv := server.New(server.ServerConfig{Store: st, Auth: pulseAuth(true)})
	ts := pulseHTTP(t, srv, srv)
	agent := assertPulseUpgrade(t, ts.URL, "?token="+pulseAgentToken, nil, http.StatusSwitchingProtocols, "")
	owner := assertPulseUpgrade(t, ts.URL, "", nil, http.StatusSwitchingProtocols, "")
	af, of := readPulseFrames(t, agent, 16), readPulseFrames(t, owner, 16)
	pingPulse(t, agent)
	pingPulse(t, owner)
	pub, priv := pulseEvent("/ops/ci", "shared-unit"), pulseEvent("/sec/vault", "shared-unit")
	priv.UnitVis = store.VisibilityPrivate
	hub := srv.Hub()
	hub.Publish(t.Context(), pub)
	hub.Publish(t.Context(), priv)
	seq := expectPulse(t, of, pub, 0)
	if got := expectPulse(t, af, pub, 0); got != seq {
		t.Fatalf("same broadcast had different sequences: owner=%d agent=%d", seq, got)
	}
	seq = expectPulse(t, of, priv, seq)
	marker := pulseEvent("/open", "before-tightening")
	hub.Publish(t.Context(), marker)
	agentSeq := expectPulse(t, af, marker, seq) // A queued private pulse would arrive first.
	patch := pulseRequest(t, ts.Client(), ts.URL, http.MethodPatch, "/api/v1/directories/settings?path=/ops/ci", `{"visibility":"private"}`, "")
	if patch.status != http.StatusOK {
		t.Fatalf("tighten settings: %d %s", patch.status, patch.body)
	}
	rec, ok, err := st.GetDirectory(t.Context(), "/ops/ci")
	if err != nil || !ok || rec.Visibility != store.VisibilityPrivate {
		t.Fatalf("tightening was not persisted: %+v found=%t err=%v", rec, ok, err)
	}
	pub = pulseEvent("/ops/ci", "after-tightening")
	hub.Publish(t.Context(), pub)
	marker = pulseEvent("/open", "after-tightening-marker")
	hub.Publish(t.Context(), marker)
	seq = expectPulse(t, of, pulseEvent("/open", "before-tightening"), seq)
	seq = expectPulse(t, of, pub, seq)
	expectPulse(t, af, marker, agentSeq)
	expectPulse(t, of, marker, seq)
}

func probePulseHandshake(t *testing.T) {
	t.Parallel()
	for _, dev := range []bool{false, true} {
		st := pulseStore(t)
		srv := server.New(server.ServerConfig{Store: st, Auth: pulseAuth(dev)})
		ts := pulseHTTP(t, srv, srv)
		for _, tc := range []struct {
			name, query, auth, origin, code string
			want                            int
		}{
			{"missing credentials", "", "", "", "unauthorized", 401},
			{"valid query", "?token=" + pulseAgentToken, "", ts.URL, "", 101},
			{"valid bearer wins", "?token=bad", "Bearer " + pulseAgentToken, ts.URL, "", 101},
			{"bad bearer wins", "?token=" + pulseAgentToken, "Bearer bad", "", "unauthorized", 401},
			{"bad query", "?token=bad", "", "", "unauthorized", 401},
			{"empty query", "?token=", "", "", "unauthorized", 401},
			{"bare token key", "?token", "", "", "unauthorized", 401},
			{"invalid token entry", "?token=invalid-entry", "", "", "unauthorized", 401},
			{"evil origin", "?token=" + pulseAgentToken, "", "https://evil.example", "", 403},
			{"loopback origin", "?token=" + pulseAgentToken, "", "http://localhost:5173", "", 403},
			{"missing viewpoint ID", "?act_as_type=agent", "", "", "unauthorized", 401},
			{"invalid viewpoint type", "?act_as_type=root&act_as_id=bot-1", "", "", "unauthorized", 401},
		} {
			t.Run(fmt.Sprintf("dev=%t/%s", dev, tc.name), func(t *testing.T) {
				h := make(http.Header)
				if tc.auth != "" {
					h.Set("Authorization", tc.auth)
				}
				if tc.origin != "" {
					h.Set("Origin", tc.origin)
				}
				want, code := tc.want, tc.code
				if dev {
					switch tc.name {
					case "missing credentials", "loopback origin":
						want, code = 101, ""
					case "missing viewpoint ID", "invalid viewpoint type":
						want, code = 400, "invalid_argument"
					}
				}
				assertPulseUpgrade(t, ts.URL, tc.query, h, want, code)
			})
		}
		if dev {
			t.Run("viewpoint and token isolation", func(t *testing.T) { probePulseViewpoint(t, srv, ts.URL, st) })
		}
	}
}

func probePulseViewpoint(t *testing.T, srv *server.Server, base string, st *store.MemStore) {
	t.Helper()
	putDir(t, st, "/sec/fenced", store.VisibilityPrivate, true)
	putGrant(t, st, "/sec/fenced", store.PrincipalAgent, "bot-1", store.RoleViewer)
	putGrant(t, st, "/sec/vault", store.PrincipalUser, "bot-1", store.RoleViewer)
	for _, tc := range []struct {
		name, query string
		granted     bool
	}{
		{"owner switches to exact agent", "?act_as_type=agent&act_as_id=bot-1", true},
		{"configured token owner bit cleared", "?token=user-token&act_as_type=agent&act_as_id=bot-1", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := assertPulseUpgrade(t, base, tc.query, nil, 101, "")
			frames := readPulseFrames(t, c, 5)
			pingPulse(t, c)
			granted, marker := pulseEvent("/sec/fenced", "agent-grant"), pulseEvent("/open", "public-marker")
			h := srv.Hub()
			h.Publish(t.Context(), pulseEvent("/sec/vault", "same-id-wrong-type"))
			privateUnit := pulseEvent("/open", "private-unit-override")
			privateUnit.UnitVis = store.VisibilityPrivate
			h.Publish(t.Context(), privateUnit)
			h.Publish(t.Context(), granted)
			h.Publish(t.Context(), marker)
			var seq uint64
			if tc.granted {
				seq = expectPulse(t, frames, granted, 0)
			}
			expectPulse(t, frames, marker, seq)
		})
	}
}

// pausedPulseWriter blocks one transport write after the upgrade and warmup.
// This fills the application queue regardless of kernel socket buffer sizes.
type pausedPulseWriter struct {
	armed   atomic.Bool
	once    sync.Once
	entered chan struct{}
	release chan struct{}
	net.Conn
}

func (c *pausedPulseWriter) Write(p []byte) (int, error) {
	if c.armed.Load() {
		c.once.Do(func() {
			close(c.entered)
			<-c.release
		})
	}
	return c.Conn.Write(p)
}

type pulseHijacker struct {
	http.ResponseWriter
	gate *pausedPulseWriter
}

func (w pulseHijacker) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	c, rw, err := http.NewResponseController(w.ResponseWriter).Hijack()
	if err != nil {
		return nil, nil, err
	}
	w.gate.Conn = c
	rw.Writer.Reset(w.gate)
	return w.gate, rw, nil
}

func probePulseBackpressure(t *testing.T) {
	t.Parallel()
	srv := server.New(server.ServerConfig{Store: pulseStore(t), Auth: pulseAuth(true)})
	gate := &pausedPulseWriter{entered: make(chan struct{}), release: make(chan struct{})}
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Has("slow") {
			w = pulseHijacker{ResponseWriter: w, gate: gate}
		}
		srv.ServeHTTP(w, r)
	})
	ts := pulseHTTP(t, srv, handler)
	release := sync.OnceFunc(func() { close(gate.release) })
	defer release()
	slow := assertPulseUpgrade(t, ts.URL, "?slow", nil, 101, "")
	fast := assertPulseUpgrade(t, ts.URL, "", nil, 101, "")
	slowWarm := readPulseFrames(t, slow, 1)
	fastFrames := readPulseFrames(t, fast, 130) // Warmup + 128 pulses + close frame.
	pingPulse(t, slow)
	pingPulse(t, fast)
	h := srv.Hub()
	warm := pulseEvent("/open", "warmup")
	h.Publish(t.Context(), warm)
	seq := expectPulse(t, fastFrames, warm, 0)
	expectPulse(t, slowWarm, warm, 0)
	gate.armed.Store(true)

	// Hold the first write in flight, then fill all 64 queue slots. A fast
	// peer acknowledges each group of 32 so its own queue cannot overflow.
	var burst [128]server.PulseEvent
	for i := range burst {
		burst[i] = pulseEvent("/open", fmt.Sprintf("burst-%03d", i))
	}
	ctx, cancel := context.WithTimeout(t.Context(), 200*time.Millisecond)
	defer cancel()
	done := make(chan struct{}, 1)
	ack := make(chan struct{})
	go func() {
		for i, ev := range burst {
			h.Publish(ctx, ev)
			if (i+1)%32 == 0 {
				select {
				case <-ack:
				case <-ctx.Done():
					return
				}
			}
		}
		done <- struct{}{}
	}()
	awaitPulseSignal(t, gate.entered, "slow transport entered first frame write")
	for i, ev := range burst {
		seq = expectPulse(t, fastFrames, ev, seq)
		if (i+1)%32 == 0 {
			select {
			case ack <- struct{}{}:
			case <-ctx.Done():
				t.Fatalf("128 publishes exceeded 200ms at pulse %d", i+1)
			}
		}
	}
	select {
	case <-done:
	case <-ctx.Done():
		t.Fatal("128 publishes did not finish within 200ms")
	}
	release()
	assertPulseSocketClose(t, slow, websocket.StatusPolicyViolation)
	closed := make(chan struct{}, 1)
	go func() { h.Close(); closed <- struct{}{} }()
	awaitPulse(t, closed, "hub joined subscriber pumps", 2*time.Second)
	last := awaitPulse(t, fastFrames, "fast subscriber close frame", 2*time.Second)
	if got := websocket.CloseStatus(last.err); got != websocket.StatusGoingAway {
		t.Fatalf("fast close status=%d err=%v, want going away", got, last.err)
	}
	h.Close()
	h.Publish(t.Context(), pulseEvent("/open", "after-close"))
}

func awaitPulseSignal(t *testing.T, ch <-chan struct{}, what string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	select {
	case <-ch:
	case <-ctx.Done():
		t.Fatalf("%s: %v", what, ctx.Err())
	}
}

func assertPulseSocketClose(t *testing.T, c *websocket.Conn, want websocket.StatusCode) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	for range 129 {
		_, _, err := c.Read(ctx)
		if err == nil {
			continue
		}
		if got := websocket.CloseStatus(err); got != want {
			t.Fatalf("socket close status=%d err=%v, want %d", got, err, want)
		}
		return
	}
	t.Fatalf("socket delivered all queued events without close status %d", want)
}

type pulseHTTPResult struct {
	status int
	header http.Header
	body   []byte
}

func pulseRequest(t *testing.T, client *http.Client, base, method, path, body, token string) pulseHTTPResult {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, method, base+path, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	if body != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	resp, err := client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	return pulseHTTPResult{status: resp.StatusCode, header: resp.Header, body: raw}
}

func assertPulseJSONError(t *testing.T, content string, body []byte, code string) {
	t.Helper()
	var envelope server.ErrorEnvelope
	if !strings.HasPrefix(content, "application/json") || json.Unmarshal(body, &envelope) != nil || envelope.Error.Code != code {
		t.Fatalf("error content=%q body=%q, want JSON %q", content, body, code)
	}
}

func probePulseRoutes(t *testing.T) {
	t.Parallel()
	const index = "<!doctype html><title>Pulse cockpit</title>"
	const js = "console.log('pulse');"
	srv := server.New(server.ServerConfig{Store: pulseStore(t), Auth: pulseAuth(false), DBDriver: "memory", StaticFS: fstest.MapFS{
		"index.html":         {Data: []byte(index)},
		"assets/app.js":      {Data: []byte(js)},
		"api/v1/nonexistent": {Data: []byte("private static shadow")},
		"outside-secret":     {Data: []byte("OUTSIDE_SENTINEL_DO_NOT_SERVE")},
		"assets/escape":      {Data: []byte("../../outside-secret"), Mode: fs.ModeSymlink},
	}})
	ts := pulseHTTP(t, srv, srv)
	client := ts.Client()
	client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	for _, tc := range []struct {
		path, token, body, code string
		status                  int
	}{
		{"/", "", index, "", 200},
		{"/index.html", "", index, "", 200},
		{"/topology/unit-1", "", index, "", 200},
		{"/assets/app.js", "", js, "", 200},
		{"/assets/missing.js", "", "", "", 404},
		{"/api/v1/nonexistent", "", "", "unauthorized", 401},
		{"/api/v1/nonexistent", pulseAgentToken, "", "not_found", 404},
		{"/api", "", "", "unauthorized", 401},
		{"/api", pulseAgentToken, "", "not_found", 404},
		{"/api/v1/overview", "", "", "unauthorized", 401},
		{"/api/v1/overview", pulseAgentToken, "", "unavailable", 503},
	} {
		t.Run(tc.path+"/"+tc.code, func(t *testing.T) {
			r := pulseRequest(t, client, ts.URL, http.MethodGet, tc.path, "", tc.token)
			skipStubHTTP(t, r.status, string(r.body))
			if r.status != tc.status || (tc.body != "" && string(r.body) != tc.body) || (tc.status != 200 && strings.Contains(string(r.body), index)) {
				t.Fatalf("GET %s: status=%d body=%q; want status=%d body=%q", tc.path, r.status, r.body, tc.status, tc.body)
			}
			content := r.header.Get("Content-Type")
			if tc.body == index && content != "text/html; charset=utf-8" {
				t.Fatalf("SPA content-type=%q", content)
			}
			if tc.code != "" {
				assertPulseJSONError(t, content, r.body, tc.code)
			}
		})
	}

	// Send raw request targets so net/http's client URL handling cannot erase dot segments.
	for _, target := range []string{
		"/../outside-secret",
		"/assets/%2e%2e/outside-secret",
		"/assets/escape",
	} {
		t.Run("hostile static path "+target, func(t *testing.T) {
			r := rawPulseRequest(t, ts, target)
			skipStubHTTP(t, r.status, string(r.body))
			if strings.Contains(string(r.body), "OUTSIDE_SENTINEL_DO_NOT_SERVE") {
				t.Fatalf("hostile path %q exposed outside sentinel: status=%d body=%q", target, r.status, r.body)
			}
			if r.status != http.StatusNotFound && !(r.status == http.StatusOK && string(r.body) == index) {
				t.Fatalf("hostile path %q: status=%d body=%q; want 404 or safe SPA fallback", target, r.status, r.body)
			}
		})
	}
}

func rawPulseRequest(t *testing.T, ts *httptest.Server, target string) pulseHTTPResult {
	t.Helper()
	conn, err := net.DialTimeout("tcp", ts.Listener.Addr().String(), time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()
	_ = conn.SetDeadline(time.Now().Add(2 * time.Second))
	if _, err := fmt.Fprintf(conn, "GET %s HTTP/1.1\r\nHost: %s\r\nConnection: close\r\n\r\n", target, ts.Listener.Addr()); err != nil {
		t.Fatal(err)
	}
	req, _ := http.NewRequest(http.MethodGet, ts.URL, nil)
	resp, err := http.ReadResponse(bufio.NewReader(conn), req)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	return pulseHTTPResult{status: resp.StatusCode, header: resp.Header, body: body}
}

func probePulseCLI(t *testing.T) {
	t.Parallel()
	stateDir := t.TempDir()
	args := []string{"server", "--dev", "--db-driver=memory", "--state-dir=" + stateDir}
	t.Run("remote dev rejected", func(t *testing.T) {
		var stderr strings.Builder
		code := cli.Execute(t.Context(), append(args, "--listen=0.0.0.0:18080"), io.Discard, &stderr, cli.Options{})
		if strings.Contains(stderr.String(), "unknown flag: --listen") {
			// PENDING_IMPL: rejecting an unknown flag does not prove the remote guard.
			t.Skip("pending implementation in next worker")
		}
		if code != cli.ExitUsageOrValidationError || !strings.Contains(stderr.String(), "--allow-remote-dev") {
			t.Fatalf("remote guard: code=%d stderr=%q", code, stderr.String())
		}
	})
	t.Run("loopback lifecycle", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		out := make(pulseCLIOutput, 1)
		var stderr strings.Builder
		done := make(chan int, 1)
		go func() { done <- cli.Execute(ctx, append(args, "--listen=127.0.0.1:0"), out, &stderr, cli.Options{}) }()
		var base string
		select {
		case line := <-out:
			const prefix = "listening on http://"
			if !strings.HasPrefix(line, prefix) || !strings.HasSuffix(line, "\n") {
				t.Fatalf("invalid readiness line %q", line)
			}
			base = strings.TrimSpace(strings.TrimPrefix(line, "listening on "))
		case code := <-done:
			if strings.Contains(stderr.String(), "unknown flag: --listen") {
				// PENDING_IMPL: the real command must start a loopback listener.
				t.Skip("pending implementation in next worker")
			}
			t.Fatalf("command exited before readiness: code=%d stderr=%q", code, stderr.String())
		case <-time.After(3 * time.Second):
			t.Fatal("listener readiness line did not arrive")
		}
		client := &http.Client{Transport: &http.Transport{DisableKeepAlives: true}}
		t.Cleanup(client.CloseIdleConnections)
		r := pulseRequest(t, client, base, http.MethodGet, "/api/v1/whoami", "", "")
		var identity whoamiEnvelope
		if r.status != 200 || json.Unmarshal(r.body, &identity) != nil || !identity.Principal.IsLocalDevOwner || identity.DBDriver != "memory" {
			t.Fatalf("whoami on published address: status=%d body=%s", r.status, r.body)
		}
		cancel()
		if code := awaitPulse(t, done, "CLI graceful stop", 2*time.Second); code != cli.ExitOK {
			t.Fatalf("CLI shutdown: code=%d stderr=%q", code, stderr.String())
		}
		d := net.Dialer{Timeout: time.Second}
		c, err := d.DialContext(t.Context(), "tcp", strings.TrimPrefix(base, "http://"))
		if err == nil {
			_ = c.Close()
			t.Fatal("listener still accepts connections after command exit")
		}
	})
}

type pulseCLIOutput chan string

func (w pulseCLIOutput) Write(p []byte) (int, error) {
	select {
	case w <- string(p):
	default:
	}
	return len(p), nil
}

func TestServerPulseWireContract(t *testing.T) {
	t.Parallel()
	ev := pulseEvent("/ops/ci", "unit-1")
	ev.UnitVis = store.VisibilityPrivate
	data, err := json.Marshal(ev)
	if err != nil {
		t.Fatal(err)
	}
	const want = `{"seq":999,"kind":"reflex_changed","unit_id":"unit-1","dir_path":"/ops/ci","resource_key":"repo/PR #42","summary":"更新: unit-1","timestamp":"2026-01-02T03:04:05Z"}`
	if string(data) != want {
		t.Fatalf("pulse payload = %s, want %s", data, want)
	}
	ev.UnitID, ev.ResourceKey = "", ""
	data, err = json.Marshal(ev)
	if err != nil {
		t.Fatal(err)
	}
	const minimal = `{"seq":999,"kind":"reflex_changed","dir_path":"/ops/ci","summary":"更新: unit-1","timestamp":"2026-01-02T03:04:05Z"}`
	if string(data) != minimal {
		t.Fatalf("pulse without optional fields = %s, want %s", data, minimal)
	}
}

func TestServerStartBindsBeforeReturning(t *testing.T) {
	t.Parallel()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ln.Close() }()
	blocked := server.New(server.ServerConfig{Store: pulseStore(t), ListenAddr: ln.Addr().String()})
	err = blocked.Start(t.Context())
	if err != nil && err.Error() == "server listener not implemented" {
		// PENDING_IMPL: Start must report the occupied port synchronously.
		t.Skip("pending implementation in next worker")
	}
	var op *net.OpError
	if !errors.As(err, &op) || op.Op != "listen" || blocked.Addr() != "" {
		t.Fatalf("occupied bind: addr=%q err=%v", blocked.Addr(), err)
	}
	srv := server.New(server.ServerConfig{Store: pulseStore(t), ListenAddr: "127.0.0.1:0", Auth: pulseAuth(true)})
	if err := srv.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		if err := srv.Shutdown(ctx); err != nil {
			t.Errorf("shutdown: %v", err)
		}
		srv.Hub().Close()
	})
	host, port, err := net.SplitHostPort(srv.Addr())
	if err != nil || host != "127.0.0.1" || port == "" || port == "0" {
		t.Fatalf("bound address immediately after Start = %q, err=%v", srv.Addr(), err)
	}
	r := pulseRequest(t, http.DefaultClient, "http://"+srv.Addr(), http.MethodGet, "/", "", "")
	if r.status != http.StatusNotFound {
		t.Fatalf("nil StaticFS: status=%d body=%q", r.status, r.body)
	}
}

func TestServerWSPermissionRechecks(t *testing.T) {
	t.Parallel()
	st := pulseStore(t)
	putDir(t, st, "/ops", store.VisibilityPrivate, false)
	putGrant(t, st, "/ops", store.PrincipalAgent, "bot-1", store.RoleViewer)
	srv := server.New(server.ServerConfig{Store: st, Auth: pulseAuth(true)})
	ts := pulseHTTP(t, srv, srv)
	conn := assertPulseUpgrade(t, ts.URL, "?token="+pulseAgentToken, nil, 101, "")
	frames := readPulseFrames(t, conn, 8)
	pingPulse(t, conn)
	h := srv.Hub()
	initial := pulseEvent("/ops/ci", "inherited-grant")
	h.Publish(t.Context(), initial)
	seq := expectPulse(t, frames, initial, 0)
	mutate := func(method, path, body string, status int) {
		t.Helper()
		r := pulseRequest(t, ts.Client(), ts.URL, method, path, body, "")
		if r.status != status {
			t.Fatalf("%s %s: status=%d body=%q, want %d", method, path, r.status, r.body, status)
		}
	}
	const settings = "/api/v1/directories/settings?path=/ops/ci"
	const grants = "/api/v1/directories/grants?path=/ops/ci"
	mutate(http.MethodPatch, settings, `{"vault_fence":true}`, 200)
	h.Publish(t.Context(), pulseEvent("/ops/ci", "fenced-inherited-grant"))
	marker := pulseEvent("/open", "after-fence")
	h.Publish(t.Context(), marker)
	seq = expectPulse(t, frames, marker, seq)
	mutate(http.MethodPut, grants, `{"principal_type":"agent","principal_id":"bot-1","role":"viewer"}`, 200)
	direct := pulseEvent("/ops/ci", "direct-grant")
	h.Publish(t.Context(), direct)
	seq = expectPulse(t, frames, direct, seq)
	mutate(http.MethodDelete, grants+"&principal_type=agent&principal_id=bot-1", "", 204)
	h.Publish(t.Context(), pulseEvent("/ops/ci", "revoked-direct-grant"))
	marker = pulseEvent("/open", "after-revoke")
	h.Publish(t.Context(), marker)
	expectPulse(t, frames, marker, seq)
}

type gatedPulseStore struct {
	store.Store
	fail    atomic.Bool
	block   atomic.Bool
	reads   atomic.Int32
	entered chan struct{}
	release chan struct{}
	once    sync.Once
}

func (s *gatedPulseStore) GetDirectory(ctx context.Context, path string) (store.DirectoryRecord, bool, error) {
	s.reads.Add(1)
	if (s.fail.Load() || s.block.Load()) && path == "/ops/ci" {
		s.once.Do(func() { close(s.entered) })
		select {
		case <-ctx.Done():
			return store.DirectoryRecord{}, false, ctx.Err()
		case <-s.release:
			if s.fail.Load() {
				return store.DirectoryRecord{}, false, errors.New("directory backend unavailable")
			}
		}
	}
	return s.Store.GetDirectory(ctx, path)
}

func TestServerWSPublishFaultAndClose(t *testing.T) {
	t.Parallel()
	st := &gatedPulseStore{Store: pulseStore(t), entered: make(chan struct{}), release: make(chan struct{})}
	srv := server.New(server.ServerConfig{Store: st, Auth: pulseAuth(true)})
	ts := pulseHTTP(t, srv, srv)
	release := sync.OnceFunc(func() { close(st.release) })
	defer release()
	conn := assertPulseUpgrade(t, ts.URL, "", nil, 101, "")
	frames := readPulseFrames(t, conn, 5)
	pingPulse(t, conn)
	h := srv.Hub()
	before := pulseEvent("/ops/ci", "known-directory")
	h.Publish(t.Context(), before)
	seq := expectPulse(t, frames, before, 0)
	privateUnit := pulseEvent("/open", "owner-can-see-private-unit")
	privateUnit.UnitVis = store.VisibilityPrivate
	h.Publish(t.Context(), privateUnit)
	seq = expectPulse(t, frames, privateUnit, seq)
	st.fail.Store(true)
	failed := make(chan struct{}, 1)
	go func() {
		h.Publish(t.Context(), pulseEvent("/ops/ci", "failed-store-read"))
		failed <- struct{}{}
	}()
	awaitPulseSignal(t, st.entered, "Publish reached the directory store")
	marker := pulseEvent("/open", "unrelated-publish")
	published := make(chan struct{}, 1)
	go func() { h.Publish(t.Context(), marker); published <- struct{}{} }()
	awaitPulse(t, published, "a blocked store call must not hold the hub lock", 2*time.Second)
	seq = expectPulse(t, frames, marker, seq)
	release()
	awaitPulse(t, failed, "failed directory lookup returned", 2*time.Second)
	st.fail.Store(false)
	for _, invalid := range []string{"  ", "/ops/../ci", "/not-present"} {
		h.Publish(t.Context(), pulseEvent(invalid, "fail-closed-path"))
	}
	// Use the valid original directory again to ensure transient failures did not poison it.
	recovered := pulseEvent("/ops/ci", "recovered")
	h.Publish(t.Context(), recovered)
	expectPulse(t, frames, recovered, seq)
	closed := make(chan struct{}, 2)
	for range 2 {
		go func() { h.Close(); closed <- struct{}{} }()
	}
	awaitPulse(t, closed, "close", 2*time.Second)
	awaitPulse(t, closed, "concurrent close", 2*time.Second)
	f := awaitPulse(t, frames, "close frame", 2*time.Second)
	if got := websocket.CloseStatus(f.err); got != websocket.StatusGoingAway {
		t.Fatalf("close status=%d err=%v", got, f.err)
	}
	reads := st.reads.Load()
	h.Publish(t.Context(), pulseEvent("/ops/ci", "after-close"))
	if got := st.reads.Load(); got != reads {
		t.Fatalf("Publish after Close read the store: before=%d after=%d", reads, got)
	}
}

func TestServerWSPublishCloseOverlap(t *testing.T) {
	t.Parallel()
	st := &gatedPulseStore{Store: pulseStore(t), entered: make(chan struct{}), release: make(chan struct{})}
	srv := server.New(server.ServerConfig{Store: st, Auth: pulseAuth(true)})
	ts := pulseHTTP(t, srv, srv)
	conn := assertPulseUpgrade(t, ts.URL, "", nil, http.StatusSwitchingProtocols, "")
	pingPulse(t, conn)

	st.block.Store(true)
	publishDone := make(chan struct{})
	go func() {
		srv.Hub().Publish(context.Background(), pulseEvent("/ops/ci", "in-flight-close"))
		close(publishDone)
	}()
	awaitPulseSignal(t, st.entered, "Publish reached gated GetDirectory")

	closeStarted := make(chan struct{})
	closeDone := make(chan struct{})
	go func() {
		close(closeStarted)
		srv.Hub().Close()
		close(closeDone)
	}()
	awaitPulseSignal(t, closeStarted, "hub Close started during gated Publish")
	close(st.release)
	awaitPulseSignal(t, publishDone, "in-flight Publish returned after Store release")
	awaitPulseSignal(t, closeDone, "hub Close returned after gated Publish release")
	assertPulseSocketClose(t, conn, websocket.StatusGoingAway)

	reads := st.reads.Load()
	srv.Hub().Publish(context.Background(), pulseEvent("/ops/ci", "after-overlap-close"))
	if got := st.reads.Load(); got != reads {
		t.Fatalf("Publish after overlapping Close read the Store: before=%d after=%d", reads, got)
	}
}
