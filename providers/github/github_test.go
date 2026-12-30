package github_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hashicorp/hcl/v2"
	"github.com/lonegunmanb/nerv/internal/lang"
	"github.com/lonegunmanb/nerv/internal/protocol"
	"github.com/lonegunmanb/nerv/internal/spi"
	"github.com/lonegunmanb/nerv/pkg/plugin"
	gh "github.com/lonegunmanb/nerv/providers/github"
	"github.com/zclconf/go-cty/cty"
)

const (
	fixtureToken = "synthetic-loopback-credential"
	listPath     = "/repos/acme/nerv/issues/comments"
	baseline     = "2025-01-01T00:00:00Z"
	signalType   = "github_issue_comment"
	actionType   = "github_comment_issue"
)

func TestGitHubProvider_Adversarial(t *testing.T) {
	// Probe 1: watermark, envelope, pagination and echo drive repeated polls through saved cursors.
	// Probe 2: wire, repo, origin, body and redaction observe the real HTTP and credential seams.
	// Probe 3: rate_limit, action and reconcile distinguish success, refusal and ambiguous responses.
	// Probe 4: offload, defaults, fifo, lost_target and concurrent_targets exercise action isolation and recovery.
	// Probe 5: assembly installs both schemas and compiles .nerv.hcl with valid and invalid secret references.
	t.Run("watermark", testWatermark)
	t.Run("envelope", testEnvelope)
	t.Run("pagination", testPagination)
	t.Run("echo", testEcho)
	t.Run("wire", testWire)
	t.Run("repo", testRepo)
	t.Run("origin", testOrigin)
	t.Run("body", testBodyLimit)
	t.Run("redaction", testRedaction)
	t.Run("rate_limit", testRateLimit)
	t.Run("issue_client", testIssueClient)
	t.Run("action", testAction)
	t.Run("reconcile", testReconcile)
	t.Run("offload", testOffload)
	t.Run("defaults", testSecretPreflight)
	t.Run("fifo", testFIFO)
	t.Run("lost_target", testLostTarget)
	t.Run("concurrent_targets", testConcurrentTargets)
	t.Run("assembly", testAssembly)
}

// PENDING_IMPL: Remove the calls when implementing the slice. The opt-in lets the
// implementation worker run the assertions red before changing the provider.
func pending(t *testing.T) {
	t.Helper()
	if os.Getenv("NERV_GITHUB_TEST_PENDING") != "1" {
		t.Skip("pending implementation in next worker")
	}
}

func must[T any](t *testing.T, value T, err error) T {
	t.Helper()
	if err != nil {
		if strings.Contains(err.Error(), fixtureToken) {
			t.Fatal("error exposes the synthetic credential")
		}
		t.Fatal(err)
	}
	return value
}

func secrets(t *testing.T) plugin.SecretResolver {
	t.Helper()
	r, err := plugin.NewStaticSecretResolver(map[string]string{"github": fixtureToken})
	return must(t, r, err)
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func server(t *testing.T, handler http.HandlerFunc) *httptest.Server {
	t.Helper()
	s := httptest.NewServer(handler)
	t.Cleanup(s.Close)
	client := s.Client()
	client.Timeout = 8 * time.Second
	transport := client.Transport
	client.Transport = roundTripFunc(func(r *http.Request) (*http.Response, error) {
		if r.URL.Hostname() != "127.0.0.1" && r.URL.Hostname() != "::1" {
			return nil, errors.New("test client blocked a non-loopback request")
		}
		return transport.RoundTrip(r)
	})
	return s
}

func newClient(t *testing.T, s *httptest.Server, maxPages int) *gh.Client {
	t.Helper()
	c, err := gh.NewClient(gh.ClientConfig{BaseURL: s.URL, TokenRef: "github", Secrets: secrets(t), HTTPClient: s.Client(), MaxPages: maxPages})
	return must(t, c, err)
}

func config(s *httptest.Server, ref, origin string) []byte {
	return fmt.Appendf(nil, `{"repo":"acme/nerv","token_ref":%q,"base_url":%q,"origin_id":%q}`, ref, s.URL, origin)
}

func collector(s *httptest.Server, ref string) spi.CollectorSpec {
	return spi.CollectorSpec{ID: "issue-intake", Provider: "github", SignalType: signalType, Execution: spi.ExecutionPureNetworkIO,
		Guarantee: spi.DeliveryEvent, ConfigJSON: fmt.Appendf(nil, `{"repo":"acme/nerv","token_ref":%q,"base_url":%q}`, ref, s.URL)}
}

func deps(t *testing.T, s *httptest.Server) plugin.ProviderDeps {
	t.Helper()
	return plugin.ProviderDeps{Secrets: secrets(t), HTTPClient: s.Client(), Now: actionClock}
}

func poller(t *testing.T, s *httptest.Server, d plugin.ProviderDeps) plugin.PollFunc {
	t.Helper()
	p, err := gh.NewProvider().NewPoller(collector(s, "github"), d)
	return must(t, p, err)
}

func reply(w http.ResponseWriter, status int, body string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_, _ = io.WriteString(w, body)
}

func assertRequest(t *testing.T, r *http.Request, method, path string) {
	t.Helper()
	if r.Method != method || r.URL.Path != path {
		t.Errorf("request = %s %s; want %s %s", r.Method, r.URL.Path, method, path)
	}
}

func requireBearer(t *testing.T, r *http.Request, want string) {
	t.Helper()
	if r.Header.Get("Authorization") != "Bearer "+want {
		t.Error("request did not carry the expected bearer credential")
	}
}

func nextPage(w http.ResponseWriter, r *http.Request, n int) {
	query := r.URL.Query()
	query.Set("page", strconv.Itoa(n))
	w.Header().Set("Link", fmt.Sprintf(`<http://%s%s?%s>; rel="next"`, r.Host, r.URL.Path, query.Encode()))
}

// Use a wire fixture independent of the provider's IssueComment type.
func comment(id int, updated, login string, userID int, body string) string {
	return fmt.Sprintf(`{"id":%d,"issue_url":"https://api.github.com/repos/acme/nerv/issues/3","body":%s,"created_at":"2024-12-31T23:59:00Z","updated_at":%q,"html_url":"https://github.com/acme/nerv/issues/3#issuecomment-%d","author_association":"MEMBER","user":{"login":%q,"id":%d}}`, id, jsonString(body), updated, id, login, userID)
}

func jsonString(s string) string {
	b, _ := json.Marshal(s) // A string is always JSON encodable.
	return string(b)
}

func listing(comments ...string) string { return "[" + strings.Join(comments, ",") + "]" }

type cursor struct {
	Since  string `json:"since"`
	LastID int64  `json:"last_id"`
	ETag   string `json:"etag,omitempty"`
}

func savedCursor(since string, id int64, etag string) string {
	b, _ := json.Marshal(cursor{since, id, etag}) // Only JSON scalar fields.
	return string(b)
}

func assertCursor(t *testing.T, result plugin.PollResult, want cursor) {
	t.Helper()
	// Pointers distinguish a missing required cursor key from its legitimate zero value.
	var got struct {
		Since  *string `json:"since"`
		LastID *int64  `json:"last_id"`
		ETag   string  `json:"etag"`
	}
	if err := json.Unmarshal([]byte(result.NextCursor), &got); err != nil || got.Since == nil || got.LastID == nil {
		t.Fatalf("invalid serialized cursor %q: %v", result.NextCursor, err)
	}
	if actual := (cursor{*got.Since, *got.LastID, got.ETag}); actual != want {
		t.Fatalf("cursor = %+v; want %+v", actual, want)
	}
}

func assertIDs(t *testing.T, result plugin.PollResult, ids ...int64) {
	t.Helper()
	actual := make([]int64, 0, len(result.Events))
	for _, event := range result.Events {
		var payload struct {
			ID int64 `json:"comment_id"`
		}
		if err := json.Unmarshal(event.Payload, &payload); err != nil {
			t.Fatal(err)
		}
		actual = append(actual, payload.ID)
	}
	slices.Sort(actual)
	if !slices.Equal(actual, ids) {
		t.Fatalf("emitted IDs = %v; want %v", actual, ids)
	}
}

func runPoll(t *testing.T, p plugin.PollFunc, previous string) plugin.PollResult {
	t.Helper()
	got, err := p(t.Context(), previous)
	return must(t, got, err)
}

func testWatermark(t *testing.T) {
	const fraction = "2025-01-01T00:00:00.5Z"
	const offset = "2025-01-01T08:00:00.500+08:00"
	replay := listing(comment(99, "2025-01-01T00:00:00.499Z", "user", 1, "older"),
		comment(10, offset, "user", 1, "repeat"), comment(11, offset, "user", 1, "same instant"))
	steps := []struct{ since, body string }{
		{baseline, `[]`}, {baseline, listing(comment(10, "2025-01-01T00:00:00.500Z", "user", 1, "new"))},
		{fraction, replay}, {fraction, replay},
	}
	var calls atomic.Int32
	s := server(t, func(w http.ResponseWriter, r *http.Request) {
		i := int(calls.Add(1)) - 1
		if i >= len(steps) {
			t.Error("unexpected extra watermark request")
			reply(w, 500, `[]`)
			return
		}
		if got := r.URL.Query().Get("since"); got != steps[i].since {
			t.Errorf("poll %d since = %q; want %q", i+1, got, steps[i].since)
		}
		reply(w, 200, steps[i].body)
	})
	now := time.Date(2025, 1, 1, 8, 0, 0, 900_000_000, time.FixedZone("+08", 8*3600))
	d := deps(t, s)
	d.Now = func() time.Time { return now }
	p := poller(t, s, d)
	got := runPoll(t, p, "")
	pending(t)
	assertIDs(t, got)
	assertCursor(t, got, cursor{baseline, 0, ""})
	now = now.Add(24 * time.Hour)
	got = runPoll(t, p, got.NextCursor)
	assertIDs(t, got, 10)
	assertCursor(t, got, cursor{fraction, 10, ""})
	got = runPoll(t, p, got.NextCursor)
	assertIDs(t, got, 11)
	assertCursor(t, got, cursor{fraction, 11, ""})
	got = runPoll(t, p, got.NextCursor)
	assertIDs(t, got)
	assertCursor(t, got, cursor{fraction, 11, ""})
	if calls.Load() != 4 {
		t.Fatalf("watermark requests = %d; want 4", calls.Load())
	}
}

func testEnvelope(t *testing.T) {
	const updated = "2025-01-01T00:00:00.5Z"
	const body = "你好 \"réply\"\nnext line \\ end"
	wire := strings.Replace(comment(11, updated, "maintainer", 42, body), "你好", `\u4f60\u597d`, 1)
	s := server(t, func(w http.ResponseWriter, _ *http.Request) { reply(w, 200, listing(wire)) })
	got := runPoll(t, poller(t, s, deps(t, s)), savedCursor(baseline, 0, ""))
	pending(t)
	assertIDs(t, got, 11)
	event := got.Events[0]
	if err := event.Validate(); err != nil {
		t.Fatalf("invalid event envelope: %v", err)
	}
	if event.SignalType != signalType {
		t.Fatalf("signal type = %q; want %q", event.SignalType, signalType)
	}
	var p struct {
		ID          int64  `json:"comment_id"`
		Issue       int64  `json:"issue_number"`
		Author      string `json:"author"`
		AuthorID    int64  `json:"author_id"`
		Association string `json:"author_association"`
		Body        string `json:"body"`
		URL         string `json:"html_url"`
		Created     string `json:"created_at"`
		Updated     string `json:"updated_at"`
	}
	if err := json.Unmarshal(event.Payload, &p); err != nil {
		t.Fatal(err)
	}
	if p.ID != 11 || p.Issue != 3 || p.Author != "maintainer" || p.AuthorID != 42 || p.Association != "MEMBER" ||
		p.Body != body || p.URL != "https://github.com/acme/nerv/issues/3#issuecomment-11" ||
		p.Created != "2024-12-31T23:59:00Z" || p.Updated != updated {
		t.Fatalf("event payload differs from the GitHub fixture: %+v", p)
	}
}

func testPagination(t *testing.T) {
	t.Run("poll_lifecycle", testPollETag)
	t.Run("truncated_client", func(t *testing.T) { testClientPagination(t, 1, 1) })
	t.Run("complete_client", func(t *testing.T) { testClientPagination(t, 2, 2) })
}

func testPollETag(t *testing.T) {
	const advanced = "2025-01-01T00:00:01Z"
	const v1 = `"v1"`
	const first = `"first-page"`
	steps := []struct {
		page, since, tag, responseTag, body string
		status                              int
		next                                bool
	}{
		{"", baseline, "", v1, `[]`, 200, false},
		{"", baseline, v1, v1, `[]`, 304, false},
		{"", baseline, v1, `"advanced"`, listing(comment(20, advanced, "user", 1, "advance")), 200, false},
		{"", advanced, "", first, `[]`, 200, false},
		{"", advanced, first, first, `[]`, 200, true},
		{"2", advanced, "", `"second-page"`, listing(comment(21, advanced, "user", 1, "same since")), 200, false},
		{"", advanced, "", first, `[]`, 200, true},
		{"2", advanced, "", `"edited-second-page"`, listing(comment(21, "2025-01-01T00:00:02Z", "user", 1, "edited")), 200, false},
	}
	var calls atomic.Int32
	s := server(t, func(w http.ResponseWriter, r *http.Request) {
		i := int(calls.Add(1)) - 1
		if i >= len(steps) {
			t.Error("unexpected extra ETag request")
			reply(w, 500, `[]`)
			return
		}
		step := steps[i]
		assertRequest(t, r, http.MethodGet, listPath)
		if q := r.URL.Query(); q.Get("page") != step.page || q.Get("since") != step.since {
			t.Errorf("request %d query = %v; want page %q and since %q", i+1, q, step.page, step.since)
		}
		gotTag := r.Header.Get("If-None-Match")
		if gotTag != step.tag {
			t.Errorf("request %d validator = %q; want %q", i+1, gotTag, step.tag)
		}
		w.Header().Set("ETag", step.responseTag)
		if (step.status == 304 && gotTag == v1) || (i == 6 && gotTag == first) {
			w.WriteHeader(304)
			return
		}
		if step.next {
			nextPage(w, r, 2)
		}
		reply(w, 200, step.body)
	})
	p := poller(t, s, deps(t, s))
	got := runPoll(t, p, savedCursor(baseline, 0, ""))
	pending(t)
	assertIDs(t, got)
	assertCursor(t, got, cursor{baseline, 0, v1})
	got = runPoll(t, p, got.NextCursor)
	assertIDs(t, got)
	assertCursor(t, got, cursor{baseline, 0, v1})
	got = runPoll(t, p, got.NextCursor)
	assertIDs(t, got, 20)
	assertCursor(t, got, cursor{advanced, 20, ""})
	got = runPoll(t, p, got.NextCursor)
	assertIDs(t, got)
	assertCursor(t, got, cursor{advanced, 20, first})
	got = runPoll(t, p, got.NextCursor)
	assertIDs(t, got, 21)
	assertCursor(t, got, cursor{advanced, 21, ""})
	got = runPoll(t, p, got.NextCursor)
	assertIDs(t, got, 21)
	assertCursor(t, got, cursor{"2025-01-01T00:00:02Z", 21, ""})
	if n := calls.Load(); n != int32(len(steps)) {
		t.Fatalf("ETag requests = %d; want %d", n, len(steps))
	}
}

func testClientPagination(t *testing.T, capPages, wantPages int) {
	var calls atomic.Int32
	s := server(t, func(w http.ResponseWriter, r *http.Request) {
		assertRequest(t, r, http.MethodGet, listPath)
		page := calls.Add(1)
		w.Header().Set("ETag", `"page-validator"`)
		if page == 1 {
			nextPage(w, r, 2)
		}
		reply(w, 200, fmt.Sprintf(`[{"id":%d}]`, page))
	})
	rows, etag, unchanged, err := newClient(t, s, capPages).ListIssueComments(t.Context(), "acme", "nerv", baseline, "")
	pending(t)
	if err != nil || unchanged || etag != "" || len(rows) != wantPages || int(calls.Load()) != wantPages {
		t.Fatalf("pagination: err=%v unchanged=%t ETag=%q rows=%d requests=%d; want %d pages and no validator",
			err, unchanged, etag, len(rows), calls.Load(), wantPages)
	}
}

func marker(t *testing.T, origin, op string) string {
	t.Helper()
	m, err := plugin.FormatMarkers(origin, op)
	return must(t, m, err)
}

func guard(t *testing.T, origin string, senders ...string) *plugin.EchoGuard {
	t.Helper()
	g, err := plugin.NewEchoGuard(plugin.EchoGuardOptions{OriginID: origin, TrustedSenderIDs: senders})
	return must(t, g, err)
}

func testEcho(t *testing.T) {
	const newest = "2025-01-01T00:00:00.4Z"
	registered := marker(t, "nerv", "registered")
	unregistered := marker(t, "nerv", "unregistered")
	rows := listing(
		comment(1, "2025-01-01T00:00:00.1Z", "contributor", 11, "quoted "+registered),
		comment(2, "2025-01-01T00:00:00.2Z", "bot", 12, "other operation "+unregistered),
		comment(3, "2025-01-01T00:00:00.3Z", "bot", 12, "login match "+registered),
		comment(4, newest, "renamed-bot", 42, "numeric ID match "+registered),
	)
	var calls atomic.Int32
	s := server(t, func(w http.ResponseWriter, _ *http.Request) {
		calls.Add(1)
		reply(w, 200, rows)
	})
	d := deps(t, s)
	d.Echo = guard(t, "nerv", "bot", "42")
	if err := d.Echo.RecordOperation("registered"); err != nil {
		t.Fatal(err)
	}
	p := poller(t, s, d)
	got := runPoll(t, p, savedCursor(baseline, 0, ""))
	pending(t)
	assertIDs(t, got, 1, 2)
	assertCursor(t, got, cursor{newest, 4, ""})
	got = runPoll(t, p, got.NextCursor)
	assertIDs(t, got)
	assertCursor(t, got, cursor{newest, 4, ""})
	if calls.Load() != 2 {
		t.Fatalf("echo listing requests = %d; want 2", calls.Load())
	}
}

type rotatingResolver struct {
	mu   sync.Mutex
	refs []string
}

func (r *rotatingResolver) Resolve(_ context.Context, ref string) (plugin.SecretValue, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.refs = append(r.refs, ref)
	return plugin.NewSecretValue(fmt.Sprintf("%s-%d", fixtureToken, len(r.refs))), nil
}

func (r *rotatingResolver) seen() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.refs)
}

func testWire(t *testing.T) {
	const ref = "secret.github.ref"
	const since = "2025-01-01T00:00:00.5Z"
	var calls atomic.Int32
	s := server(t, func(w http.ResponseWriter, r *http.Request) {
		n := calls.Add(1)
		assertRequest(t, r, http.MethodGet, listPath)
		for key, want := range map[string]string{"per_page": "100", "sort": "updated", "direction": "asc", "since": since} {
			if got := r.URL.Query()[key]; !slices.Equal(got, []string{want}) {
				t.Errorf("query %s = %q; want [%s]", key, got, want)
			}
		}
		for key, want := range map[string]string{"Accept": "application/vnd.github+json", "X-GitHub-Api-Version": "2022-11-28", "User-Agent": "nerv-provider-github/0.1"} {
			if r.Header.Get(key) != want {
				t.Errorf("missing or incorrect %s", key)
			}
		}
		requireBearer(t, r, fmt.Sprintf("%s-%d", fixtureToken, n))
		reply(w, 200, fmt.Sprintf(`[{"id":%d}]`, n))
	})
	r := &rotatingResolver{}
	c, err := gh.NewClient(gh.ClientConfig{BaseURL: s.URL, TokenRef: ref, Secrets: r, HTTPClient: s.Client()})
	client := must(t, c, err)
	for i := int64(1); i <= 2; i++ {
		rows, _, unchanged, listErr := client.ListIssueComments(t.Context(), "acme", "nerv", since, "")
		if i == 1 {
			pending(t)
		}
		if listErr != nil || unchanged || len(rows) != 1 || rows[0].ID != i {
			t.Fatalf("request %d did not decode its expected comment", i)
		}
	}
	if calls.Load() != 2 || !slices.Equal(r.seen(), []string{ref, ref}) {
		t.Fatalf("wire requests = %d, resolver references = %v; want two requests resolving %q", calls.Load(), r.seen(), ref)
	}
}

func testRepo(t *testing.T) {
	owner, name, err := gh.ValidateRepo("acme/nerv")
	pending(t)
	if err != nil || owner != "acme" || name != "nerv" {
		t.Fatalf("ValidateRepo(acme/nerv) = %q, %q, %v", owner, name, err)
	}
	for _, input := range []string{"../evil/repo", "a/b/c", "../nerv", "acme/..", "./nerv", "acme/.", "acme/%2f", "/nerv", "acme/"} {
		if _, _, err := gh.ValidateRepo(input); err == nil {
			t.Errorf("ValidateRepo(%q) accepted an invalid repository", input)
		}
	}
}

func testOrigin(t *testing.T) {
	var foreignCalls, primaryCalls atomic.Int32
	var foreignAuth atomic.Bool
	foreign := server(t, func(w http.ResponseWriter, r *http.Request) {
		foreignCalls.Add(1)
		if r.Header.Get("Authorization") != "" {
			foreignAuth.Store(true)
		}
		reply(w, 200, `[]`)
	})
	primary := server(t, func(w http.ResponseWriter, r *http.Request) {
		primaryCalls.Add(1)
		assertRequest(t, r, http.MethodGet, listPath)
		requireBearer(t, r, fixtureToken)
		w.Header().Set("Link", "<"+foreign.URL+listPath+`?page=2>; rel="next"`)
		reply(w, 200, `[]`)
	})
	_, _, _, err := newClient(t, primary, 0).ListIssueComments(t.Context(), "acme", "nerv", baseline, "")
	pending(t)
	if err == nil || primaryCalls.Load() != 1 || foreignCalls.Load() != 0 || foreignAuth.Load() {
		t.Fatalf("foreign Link: error=%t primary requests=%d foreign requests=%d foreign authorization=%t",
			err != nil, primaryCalls.Load(), foreignCalls.Load(), foreignAuth.Load())
	}
}

type bodySpy struct {
	io.ReadCloser
	bytes  atomic.Int64
	closed atomic.Bool
}

func (b *bodySpy) Read(p []byte) (int, error) {
	n, err := b.ReadCloser.Read(p)
	b.bytes.Add(int64(n))
	return n, err
}

func (b *bodySpy) Close() error {
	b.closed.Store(true)
	return b.ReadCloser.Close()
}

func testBodyLimit(t *testing.T) {
	const limit = 4 << 20
	for _, tc := range []struct {
		name string
		size int
	}{{"exact_limit", limit}, {"over_limit", limit + (1 << 20)}} {
		t.Run(tc.name, func(t *testing.T) {
			s := server(t, func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				_, _ = io.WriteString(w, `[]`)
				// Stream a valid JSON document without Content-Length so rejection requires a bounded read.
				if err := http.NewResponseController(w).Flush(); err != nil {
					t.Error(err)
					return
				}
				_, _ = io.WriteString(w, strings.Repeat(" ", tc.size-2))
			})
			client := s.Client()
			transport := client.Transport
			var observed atomic.Pointer[bodySpy]
			client.Transport = roundTripFunc(func(r *http.Request) (*http.Response, error) {
				res, err := transport.RoundTrip(r)
				if err == nil {
					spy := &bodySpy{ReadCloser: res.Body}
					res.Body = spy
					if !observed.CompareAndSwap(nil, spy) {
						t.Error("expected only one response body")
					}
				}
				return res, err
			})
			rows, _, unchanged, err := newClient(t, s, 0).ListIssueComments(t.Context(), "acme", "nerv", "", "")
			pending(t)
			b := observed.Load()
			if b == nil || !b.closed.Load() {
				t.Fatal("the client did not read and close the real response body")
			}
			if tc.size == limit {
				if err != nil || unchanged || len(rows) != 0 || b.bytes.Load() != limit {
					t.Fatalf("valid 4 MiB JSON: err=%v unchanged=%t rows=%d bytes=%d", err, unchanged, len(rows), b.bytes.Load())
				}
			} else if err == nil || b.bytes.Load() != limit+1 {
				t.Fatalf("oversize JSON: error=%t, consumed %d bytes; want rejection after %d bytes", err != nil, b.bytes.Load(), limit+1)
			}
		})
	}
}

func testRedaction(t *testing.T) {
	for _, status := range []int{401, 500} {
		t.Run(strconv.Itoa(status), func(t *testing.T) {
			var calls atomic.Int32
			s := server(t, func(w http.ResponseWriter, r *http.Request) {
				calls.Add(1)
				requireBearer(t, r, fixtureToken)
				reply(w, status, `{"message":"upstream diagnostic: Bearer `+fixtureToken+`"}`)
			})
			_, _, _, err := newClient(t, s, 0).ListIssueComments(t.Context(), "acme", "nerv", "", "")
			pending(t)
			if calls.Load() != 1 || err == nil {
				t.Fatalf("HTTP %d: requests=%d error=%t; want one request and a status error", status, calls.Load(), err != nil)
			}
			if strings.Contains(err.Error(), fixtureToken) || strings.Contains(fmt.Sprintf("%+v", err), fixtureToken) {
				t.Fatalf("HTTP %d error exposes the synthetic credential", status)
			}
		})
	}
}

func testRateLimit(t *testing.T) {
	future := time.Date(2100, 1, 1, 0, 0, 0, 0, time.UTC)
	for _, tc := range []struct {
		name                    string
		status                  int
		retry, remaining, reset string
		exact                   time.Duration
		future                  bool
	}{
		{name: "429_retry_after", status: 429, retry: "7", exact: 7 * time.Second},
		{name: "403_retry_after", status: 403, remaining: "0", retry: "7", exact: 7 * time.Second},
		{name: "403_past_reset_floor", status: 403, remaining: "0", reset: "1", exact: time.Second},
		{name: "403_future_reset", status: 403, remaining: "0", reset: strconv.FormatInt(future.Unix(), 10), future: true},
		{name: "403_permission_denied", status: 403, remaining: "98"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var calls atomic.Int32
			s := server(t, func(w http.ResponseWriter, _ *http.Request) {
				calls.Add(1)
				for header, value := range map[string]string{"Retry-After": tc.retry, "X-RateLimit-Remaining": tc.remaining, "X-RateLimit-Reset": tc.reset} {
					if value != "" {
						w.Header().Set(header, value)
					}
				}
				reply(w, tc.status, `{}`)
			})
			_, _, _, err := newClient(t, s, 0).ListIssueComments(t.Context(), "acme", "nerv", "", "")
			pending(t)
			if calls.Load() != 1 || err == nil {
				t.Fatalf("rate fixture: requests=%d error=%t; want one request and an error", calls.Load(), err != nil)
			}
			var rate *gh.RateLimitError
			if tc.exact == 0 && !tc.future {
				if errors.As(err, &rate) {
					t.Fatal("ordinary 403 classified as throttling")
				}
				return
			}
			if !errors.As(err, &rate) || rate == nil {
				t.Fatalf("HTTP %d error type = %T; want *github.RateLimitError", tc.status, err)
			}
			if tc.future {
				// Check the reset epoch was converted to a duration, allowing clock sampling and rounding.
				if want := time.Until(future); (rate.RetryAfter - want).Abs() > time.Minute {
					t.Fatalf("reset retry delay = %v; want within a minute of %v", rate.RetryAfter, want)
				}
			} else if rate.RetryAfter != tc.exact {
				t.Fatalf("retry delay = %v; want %v", rate.RetryAfter, tc.exact)
			}
		})
	}
}

func actionClock() time.Time {
	return time.Date(2025, 1, 2, 8, 4, 5, 600, time.FixedZone("+08", 8*3600))
}

func newAction(t *testing.T, s *httptest.Server, d plugin.ProviderDeps, origin string) plugin.ActionHandler {
	t.Helper()
	h, err := gh.NewProvider().NewActionHandler(actionType, config(s, "github", origin), d)
	return must(t, h, err)
}

func issuePath(issue int) string { return fmt.Sprintf("/repos/acme/nerv/issues/%d/comments", issue) }
func remoteRef(issue, id int) string {
	return fmt.Sprintf("github.github_comment_issue:acme/nerv#%d:%d", issue, id)
}

func actionRequest(t *testing.T, issue int, op string) spi.ActionRequest {
	t.Helper()
	r := spi.ActionRequest{Provider: "github", ActionType: actionType, Execution: spi.ExecutionPureNetworkIO,
		Idempotency: spi.IdempotencyReconcilable, Timeout: 8 * time.Second,
		Causal: protocol.CausalEnvelope{OperationID: op, EventID: "fixture-event", ResourceKey: fmt.Sprintf("acme/nerv#%d", issue),
			PlanRevision: "fixture-plan", SnapshotRevision: 1, AuthzEpoch: 1},
		PayloadJSON: fmt.Appendf(nil, `{"issue_number":%d,"body":"hello"}`, issue)}
	if err := r.Validate(); err != nil {
		t.Fatalf("invalid action fixture: %v", err)
	}
	return r
}

func assertReceipt(t *testing.T, got spi.ActionReceipt, err error, status spi.ActionStatus, op, ref string) {
	t.Helper()
	want := actionClock().UTC()
	if err != nil || got.Status != status || got.OperationID != op || got.RemoteRef != ref || got.ObservedAt != want {
		t.Fatalf("receipt: error=%t status=%q op=%q ref=%q observed=%v; want %q, %q, %q at %v",
			err != nil, got.Status, got.OperationID, got.RemoteRef, got.ObservedAt, status, op, ref, want)
	}
}

func readPost(t *testing.T, r *http.Request) string {
	t.Helper()
	var data struct {
		Body string `json:"body"`
	}
	if err := json.NewDecoder(r.Body).Decode(&data); err != nil {
		t.Error("could not decode the posted JSON comment")
	}
	return data.Body
}

type requests struct{ gets, posts atomic.Int32 }

func (c *requests) assert(t *testing.T, gets, posts int32) {
	t.Helper()
	if c.gets.Load() != gets || c.posts.Load() != posts {
		t.Fatalf("requests GET=%d POST=%d; want GET=%d POST=%d", c.gets.Load(), c.posts.Load(), gets, posts)
	}
}

// postReplay stores the POST bytes even on an ambiguous response, as if GitHub committed the write.
type postReplay struct {
	requests
	mu     sync.Mutex
	posted string
}

func (p *postReplay) body() string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.posted
}

func (p *postReplay) serve(t *testing.T, w http.ResponseWriter, r *http.Request, status, id int, observe func(string)) {
	t.Helper()
	switch r.Method {
	case http.MethodPost:
		p.posts.Add(1)
		body := readPost(t, r)
		if observe != nil {
			observe(body)
		}
		p.mu.Lock()
		p.posted = body
		p.mu.Unlock()
		reply(w, status, fmt.Sprintf(`{"id":%d}`, id))
	case http.MethodGet:
		p.gets.Add(1)
		reply(w, 200, listing(comment(id, baseline, "nerv-bot", 42, p.body())))
	default:
		t.Errorf("unexpected HTTP method %q", r.Method)
		reply(w, 405, `{}`)
	}
}

func testAction(t *testing.T) {
	t.Run("nil_echo_restart", func(t *testing.T) { testActionReplay(t, "", nil) })
	t.Run("echo_records_before_post", func(t *testing.T) { testActionReplay(t, "fixture-origin", guard(t, "fixture-origin", "nerv-bot")) })
	t.Run("status", testActionStatuses)
}

func testActionReplay(t *testing.T, configuredOrigin string, echo *plugin.EchoGuard) {
	const op = "op-7"
	const issue = 7
	origin := configuredOrigin
	if origin == "" {
		origin = "nerv"
	}
	wantMarker := marker(t, origin, op)
	if echo != nil && echo.IsSelfEcho("nerv-bot", wantMarker) {
		t.Fatal("operation is already registered before Execute")
	}
	var replay postReplay
	s := server(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != issuePath(issue) {
			t.Errorf("action path = %q; want %q", r.URL.Path, issuePath(issue))
		}
		replay.serve(t, w, r, 201, 7, func(posted string) {
			if echo != nil && !echo.IsSelfEcho("nerv-bot", posted) {
				t.Error("the outgoing operation was not registered in the configured guard before POST")
			}
		})
	})
	d := deps(t, s)
	d.Echo = echo
	h := newAction(t, s, d, configuredOrigin)
	got, err := h.Execute(t.Context(), actionRequest(t, issue, op))
	pending(t)
	assertReceipt(t, got, err, spi.ActionStatusSucceeded, op, remoteRef(issue, 7))
	replay.assert(t, 0, 1)
	if body := replay.body(); !strings.HasSuffix(body, wantMarker) || strings.TrimSpace(strings.TrimSuffix(body, wantMarker)) != "hello" {
		t.Fatalf("POST body = %q; want hello followed by %q", body, wantMarker)
	}
	fresh := newAction(t, s, d, configuredOrigin)
	ref := got.RemoteRef
	got, err = fresh.Reconcile(t.Context(), op, ref)
	assertReceipt(t, got, err, spi.ActionStatusSucceeded, op, remoteRef(issue, 7))
	replay.assert(t, 1, 1)
}

func loseResponse(t *testing.T, w http.ResponseWriter) {
	t.Helper()
	conn, _, err := http.NewResponseController(w).Hijack()
	if err != nil {
		t.Errorf("could not induce transport loss: %v", err)
		return
	}
	if err := conn.Close(); err != nil {
		t.Errorf("could not close fixture connection: %v", err)
	}
}

func testActionStatuses(t *testing.T) {
	for _, tc := range []struct {
		status int
		want   spi.ActionStatus
	}{
		{409, spi.ActionStatusConflict}, {412, spi.ActionStatusConflict},
		{400, spi.ActionStatusFailed}, {401, spi.ActionStatusFailed}, {403, spi.ActionStatusFailed},
		{404, spi.ActionStatusFailed}, {422, spi.ActionStatusFailed}, {500, ""}, {0, ""},
	} {
		name := strconv.Itoa(tc.status)
		if tc.status == 0 {
			name = "transport_loss"
		}
		t.Run(name, func(t *testing.T) {
			var calls atomic.Int32
			s := server(t, func(w http.ResponseWriter, r *http.Request) {
				calls.Add(1)
				assertRequest(t, r, http.MethodPost, issuePath(7))
				if tc.status == 0 {
					loseResponse(t, w)
					return
				}
				reply(w, tc.status, `{"message":"fixture response"}`)
			})
			h := newAction(t, s, deps(t, s), "")
			got, err := h.Execute(t.Context(), actionRequest(t, 7, "op-status"))
			pending(t)
			if calls.Load() != 1 {
				t.Fatalf("action requests = %d; want one attempted POST", calls.Load())
			}
			if tc.want == "" {
				if err == nil {
					t.Fatal("ambiguous POST must return an error")
				}
				return
			}
			assertReceipt(t, got, err, tc.want, "op-status", "")
		})
	}
}

func testReconcile(t *testing.T) {
	const op = "op-searched"
	const issue = 3
	for _, tc := range []struct {
		name                 string
		pages                int
		status               int
		cold, hit, truncated bool
		want                 spi.ActionStatus
	}{
		{name: "cold_no_ref", cold: true, want: spi.ActionStatusUnknown},
		{name: "truncated", pages: 5, status: 200, truncated: true, want: spi.ActionStatusUnknown},
		{name: "complete_miss", pages: 2, status: 200, want: spi.ActionStatusFailed},
		{name: "complete_hit", pages: 2, status: 200, hit: true, want: spi.ActionStatusSucceeded},
		{name: "401_unknown", pages: 1, status: 401, want: spi.ActionStatusUnknown},
		{name: "403_unknown", pages: 1, status: 403, want: spi.ActionStatusUnknown},
		{name: "404_unknown", pages: 1, status: 404, want: spi.ActionStatusUnknown},
		{name: "429_pending", pages: 1, status: 429},
		{name: "500_pending", pages: 1, status: 500},
		{name: "transport_pending", pages: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			decoy := marker(t, "nerv", "other-op")
			hit := marker(t, "nerv", op)
			var calls requests
			s := server(t, func(w http.ResponseWriter, r *http.Request) {
				if r.Method == http.MethodPost {
					calls.posts.Add(1)
				}
				assertRequest(t, r, http.MethodGet, issuePath(issue))
				page := int(calls.gets.Add(1))
				if page > tc.pages {
					t.Errorf("unexpected reconciliation page %d", page)
					reply(w, 500, `[]`)
					return
				}
				assertIssuePage(t, r, page)
				if tc.status == 0 {
					loseResponse(t, w)
					return
				}
				if tc.status != 200 {
					if tc.status == 429 {
						w.Header().Set("Retry-After", "7")
					}
					reply(w, tc.status, `{}`)
					return
				}
				if page < tc.pages || tc.truncated {
					nextPage(w, r, page+1)
				}
				body, id := decoy, page
				if tc.hit && page == tc.pages {
					body, id = decoy+"\n"+hit, 27
				}
				reply(w, 200, listing(comment(id, baseline, "bot", 42, body)))
			})
			h := newAction(t, s, deps(t, s), "")
			inRef := remoteRef(issue, 7)
			if tc.cold {
				inRef = ""
			}
			got, err := h.Reconcile(t.Context(), op, inRef)
			pending(t)
			calls.assert(t, int32(tc.pages), 0)
			if tc.want == "" {
				if err == nil {
					t.Fatal("ambiguous GET must return an error")
				}
				return
			}
			outRef := ""
			if tc.hit {
				outRef = remoteRef(issue, 27)
			}
			if !tc.hit {
				// The contract does not specify whether failure/unknown echoes the input ref.
				got.RemoteRef = ""
			}
			assertReceipt(t, got, err, tc.want, op, outRef)
		})
	}
}

func assertIssuePage(t *testing.T, r *http.Request, page int) {
	t.Helper()
	q := r.URL.Query()
	if q.Get("per_page") != "100" || (page != 1 || q.Get("page") != "") && q.Get("page") != strconv.Itoa(page) {
		t.Errorf("issue comments query = %v; want per_page=100 and page %d", q, page)
	}
}

func testOffload(t *testing.T) {
	var calls atomic.Int32
	s := server(t, func(w http.ResponseWriter, _ *http.Request) {
		calls.Add(1)
		reply(w, 201, `{"id":7}`)
	})
	h := newAction(t, s, deps(t, s), "")
	r := actionRequest(t, 3, "op-offload")
	r.Execution = spi.ExecutionComplexOffload
	_, err := h.Execute(t.Context(), r)
	pending(t)
	if !errors.Is(err, spi.ErrNibRequired) || calls.Load() != 0 {
		t.Fatalf("offload: ErrNibRequired=%t requests=%d; want the sentinel and zero HTTP", errors.Is(err, spi.ErrNibRequired), calls.Load())
	}
}

func testSecretPreflight(t *testing.T) {
	for _, tc := range []struct {
		name, ref           string
		resolver, wantValid bool
	}{
		{"no_resolver", "github", false, false},
		{"empty_ref", "", true, false},
		{"whitespace_ref", " \t\n ", true, false},
		{"valid", "github", true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var calls atomic.Int32
			s := server(t, func(w http.ResponseWriter, _ *http.Request) {
				calls.Add(1)
				reply(w, 200, `[]`)
			})
			d := deps(t, s)
			if !tc.resolver {
				d.Secrets = nil
			}
			c, clientErr := gh.NewClient(gh.ClientConfig{BaseURL: s.URL, HTTPClient: s.Client(), Secrets: d.Secrets, TokenRef: tc.ref})
			p := gh.NewProvider()
			poll, pollErr := p.NewPoller(collector(s, tc.ref), d)
			action, actionErr := p.NewActionHandler(actionType, config(s, tc.ref, ""), d)
			if !tc.wantValid {
				pending(t)
			}
			for _, check := range []struct {
				name   string
				usable bool
				err    error
			}{
				{"NewClient", c != nil, clientErr}, {"NewPoller", poll != nil, pollErr}, {"NewActionHandler", action != nil, actionErr},
			} {
				if (check.err == nil) != tc.wantValid || (tc.wantValid && !check.usable) {
					t.Errorf("%s returned error=%t usable=%t for valid config=%t", check.name, check.err != nil, check.usable, tc.wantValid)
				}
			}
			if calls.Load() != 0 {
				t.Fatalf("construction sent %d requests; want zero", calls.Load())
			}
		})
	}
}

func fifoIssue(n int) int {
	switch n {
	case 1, 2:
		return n
	case 4097:
		return 3
	default:
		return n + 10
	}
}

func testFIFO(t *testing.T) {
	const capacity = 4096
	kept := map[string]string{
		issuePath(1): listing(comment(1, baseline, "bot", 42, marker(t, "nerv", "op-1"))),
		issuePath(2): listing(comment(2, baseline, "bot", 42, marker(t, "nerv", "op-2"))),
		issuePath(3): listing(comment(4097, baseline, "bot", 42, marker(t, "nerv", "op-4097"))),
	}
	var calls requests
	s := server(t, func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case http.MethodPost:
			n := int(calls.posts.Add(1))
			assertRequest(t, r, http.MethodPost, issuePath(fifoIssue(n)))
			if !strings.HasSuffix(readPost(t, r), fmt.Sprintf("nerv:op=op-%d -->", n)) {
				t.Errorf("POST %d does not carry its own operation marker", n)
			}
			reply(w, 201, fmt.Sprintf(`{"id":%d}`, n))
		case http.MethodGet:
			calls.gets.Add(1)
			rows, ok := kept[r.URL.Path]
			if !ok {
				t.Errorf("unexpected FIFO reconciliation path %q", r.URL.Path)
			}
			reply(w, 200, rows)
		default:
			t.Errorf("unexpected FIFO HTTP method %q", r.Method)
			reply(w, 405, `{}`)
		}
	})
	h := newAction(t, s, deps(t, s), "")
	insert := func(n int) {
		t.Helper()
		op, issue := fmt.Sprintf("op-%d", n), fifoIssue(n)
		got, err := h.Execute(t.Context(), actionRequest(t, issue, op))
		if n == 1 {
			pending(t)
		}
		assertReceipt(t, got, err, spi.ActionStatusSucceeded, op, remoteRef(issue, n))
	}
	for n := 1; n <= capacity; n++ {
		insert(n)
	}
	got, err := h.Reconcile(t.Context(), "op-1", "")
	assertReceipt(t, got, err, spi.ActionStatusSucceeded, "op-1", remoteRef(1, 1))
	calls.assert(t, 1, capacity)
	insert(capacity + 1)
	got, err = h.Reconcile(t.Context(), "op-1", "")
	assertReceipt(t, got, err, spi.ActionStatusUnknown, "op-1", "")
	calls.assert(t, 1, capacity+1)
	got, err = h.Reconcile(t.Context(), "op-2", "")
	assertReceipt(t, got, err, spi.ActionStatusSucceeded, "op-2", remoteRef(2, 2))
	calls.assert(t, 2, capacity+1)
	got, err = h.Reconcile(t.Context(), "op-4097", "")
	assertReceipt(t, got, err, spi.ActionStatusSucceeded, "op-4097", remoteRef(3, capacity+1))
	calls.assert(t, 3, capacity+1)
}

func testLostTarget(t *testing.T) {
	const op = "op-lost"
	const issue = 7
	var replay postReplay
	s := server(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != issuePath(issue) {
			t.Errorf("outcome recovery path = %q; want issue 7", r.URL.Path)
		}
		replay.serve(t, w, r, 500, 9, nil)
	})
	d := deps(t, s)
	h := newAction(t, s, d, "")
	_, err := h.Execute(t.Context(), actionRequest(t, issue, op))
	pending(t)
	if err == nil {
		t.Fatal("POST response was ambiguous; Execute must return an error")
	}
	replay.assert(t, 0, 1)
	if !strings.HasSuffix(replay.body(), marker(t, "nerv", op)) {
		t.Fatal("the ambiguous POST did not carry its operation marker")
	}
	got, err := h.Reconcile(t.Context(), op, "")
	assertReceipt(t, got, err, spi.ActionStatusSucceeded, op, remoteRef(issue, 9))
	replay.assert(t, 1, 1)
	got, err = newAction(t, s, d, "").Reconcile(t.Context(), op, "")
	assertReceipt(t, got, err, spi.ActionStatusUnknown, op, "")
	replay.assert(t, 1, 1)
}

func testConcurrentTargets(t *testing.T) {
	const writers = 4
	const first = "op-A"
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	var calls requests
	var mu sync.Mutex
	bodies := make(map[string]string)
	ops := make(map[string]int, writers)
	for i := range writers {
		ops[fmt.Sprintf("op-B%d", i)] = 20 + i
	}
	arrived := make(chan string, writers+1)
	release := make(chan struct{})
	awaitRelease := func(r *http.Request, key string) {
		select {
		case arrived <- key:
		case <-r.Context().Done():
			return
		}
		select {
		case <-release:
		case <-r.Context().Done():
		}
	}
	s := server(t, func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case http.MethodPost:
			calls.posts.Add(1)
			body := readPost(t, r)
			origin, op, ok := plugin.ExtractMarkers(body)
			id, isWriter := ops[op]
			if !ok || origin != "nerv" || (op != first && !isWriter) {
				t.Error("concurrent POST has no unique expected marker")
				reply(w, 400, `{}`)
				return
			}
			issue := 2
			if op == first {
				issue, id = 1, 19
			}
			assertRequest(t, r, http.MethodPost, issuePath(issue))
			mu.Lock()
			bodies[op] = body
			mu.Unlock()
			if op == first {
				reply(w, 500, `{}`)
				return
			}
			awaitRelease(r, op)
			reply(w, 201, fmt.Sprintf(`{"id":%d}`, id))
		case http.MethodGet:
			calls.gets.Add(1)
			switch r.URL.Path {
			case issuePath(1):
				awaitRelease(r, first)
				mu.Lock()
				row := comment(19, baseline, "bot", 42, bodies[first])
				mu.Unlock()
				reply(w, 200, listing(row))
			case issuePath(2):
				mu.Lock()
				rows := make([]string, 0, writers)
				for op, id := range ops {
					rows = append(rows, comment(id, baseline, "bot", 42, bodies[op]))
				}
				mu.Unlock()
				reply(w, 200, listing(rows...))
			default:
				t.Errorf("unexpected concurrent GET path %q", r.URL.Path)
				reply(w, 404, `{}`)
			}
		default:
			t.Errorf("unexpected concurrent HTTP method %q", r.Method)
			reply(w, 405, `{}`)
		}
	})
	h := newAction(t, s, deps(t, s), "")
	_, err := h.Execute(ctx, actionRequest(t, 1, first))
	pending(t)
	if err == nil {
		t.Fatal("initial POST should have an ambiguous result")
	}
	calls.assert(t, 0, 1)
	runConcurrentTargets(t, ctx, h, ops, arrived, release)
	calls.assert(t, 1, writers+1)
	for op, id := range ops {
		got, err := h.Reconcile(ctx, op, "")
		assertReceipt(t, got, err, spi.ActionStatusSucceeded, op, remoteRef(2, id))
	}
	calls.assert(t, writers+1, writers+1)
}

func runConcurrentTargets(t *testing.T, ctx context.Context, h plugin.ActionHandler, ops map[string]int, arrived <-chan string, release chan<- struct{}) {
	t.Helper()
	type result struct {
		op        string
		issue, id int
		got       spi.ActionReceipt
		err       error
	}
	start := make(chan struct{})
	done := make(chan result, len(ops)+1)
	var wg sync.WaitGroup
	for op, id := range ops {
		req := actionRequest(t, 2, op)
		wg.Go(func() {
			<-start
			got, err := h.Execute(ctx, req)
			done <- result{op, 2, id, got, err}
		})
	}
	wg.Go(func() {
		<-start
		got, err := h.Reconcile(ctx, "op-A", "")
		done <- result{"op-A", 1, 19, got, err}
	})
	close(start)
	defer wg.Wait() // The context bounds every request, including failure paths.
	seen := make(map[string]bool)
	for range len(ops) + 1 {
		select {
		case key := <-arrived:
			if seen[key] {
				t.Errorf("duplicate in-flight request for %q", key)
			}
			seen[key] = true
		case <-ctx.Done():
			close(release)
			t.Fatalf("GET for issue 1 and issue 2 POSTs failed to overlap; arrivals = %v", seen)
		}
	}
	close(release)
	for range len(ops) + 1 {
		select {
		case r := <-done:
			assertReceipt(t, r.got, r.err, spi.ActionStatusSucceeded, r.op, remoteRef(r.issue, r.id))
		case <-ctx.Done():
			t.Fatal("concurrent target operations did not finish")
		}
	}
}

const githubHCL = `
signal "github_issue_comment" "incoming" {
  repo = "acme/nerv"
  token_ref = %s
}

reflex "github_comment_issue" "reply" {
  on = signal.github_issue_comment.incoming
  when = self.event.author_association == "MEMBER"
  issue_number = self.event.issue_number
  body = "acknowledged"
  token_ref = %s
}
`

func compileFixture(t *testing.T, reg *lang.SchemaRegistry, src string) (*lang.CompiledPlan, hcl.Diagnostics) {
	t.Helper()
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "github.nerv.hcl"), []byte(src), 0o600); err != nil {
		t.Fatal(err)
	}
	plan, diags, err := lang.CompileDir(t.Context(), dir, reg, lang.ValidateOptions{})
	if err != nil {
		t.Fatal(err)
	}
	return plan, diags
}

func testAssembly(t *testing.T) {
	const ref = "secret.github.ref"
	const opaque = `"opaque fixture value"`
	provider := gh.NewProvider()
	registry := plugin.NewRegistry()
	if err := registry.Register(provider); err != nil {
		t.Fatal(err)
	}
	reg := lang.NewSchemaRegistry()
	if err := registry.RegisterSchemas(reg); err != nil {
		t.Fatal(err)
	}
	plan, diags := compileFixture(t, reg, fmt.Sprintf(githubHCL, ref, ref))
	pending(t)
	assertGitHubSchemas(t, provider, reg)
	if diags.HasErrors() || plan == nil || len(plan.Signals) != 1 || len(plan.Reflexes) != 1 || plan.NibRequired {
		t.Fatalf("expected one compiled local signal and reflex; diagnostics: %v", diags)
	}
	for _, tc := range []struct{ name, signal, action string }{
		{"signal_plaintext", opaque, ref}, {"reflex_plaintext", ref, opaque},
	} {
		t.Run(tc.name, func(t *testing.T) {
			src := fmt.Sprintf(githubHCL, tc.signal, tc.action)
			plan, diags := compileFixture(t, reg, src)
			if plan != nil || !diags.HasErrors() {
				t.Fatal("plaintext token_ref did not prevent plan creation")
			}
			before, _, found := strings.Cut(src, opaque)
			if !found {
				t.Fatal("negative fixture does not contain the replacement token_ref")
			}
			line := 1 + strings.Count(before, "\n")
			if !slices.ContainsFunc(diags, func(d *hcl.Diagnostic) bool {
				return d.Severity == hcl.DiagError && strings.HasPrefix(d.Summary, "[NERV006]") &&
					strings.Contains(d.Detail, `"token_ref"`) && d.Subject != nil && d.Subject.Start.Line == line
			}) {
				t.Fatalf("missing [NERV006] on token_ref at line %d; diagnostics: %v", line, diags)
			}
		})
	}
}

func assertGitHubSchemas(t *testing.T, provider plugin.Provider, reg *lang.SchemaRegistry) {
	t.Helper()
	if provider.Name() != "github" || len(provider.Schemas()) != 2 {
		t.Fatal("expected the GitHub provider to export exactly two schemas")
	}
	for _, tc := range []struct {
		kind               lang.BlockKind
		name               string
		required, optional []string
	}{
		{lang.KindSignal, signalType, []string{"repo"}, nil},
		{lang.KindReflex, actionType, []string{"issue_number", "body"}, []string{"repo", "origin_id"}},
	} {
		schema, ok := reg.Lookup(tc.kind, tc.name)
		if !ok || schema.Kind != tc.kind || schema.TypeName != tc.name || schema.Provider != "github" || schema.Execution != spi.ExecutionPureNetworkIO {
			t.Fatalf("missing or incorrect registered %s %s schema", tc.kind, tc.name)
		}
		if attr, ok := schema.Attributes["token_ref"]; !ok || !attr.SecretRef || !attr.Type.Equals(cty.String) {
			t.Errorf("%s does not declare token_ref as a string SecretRef", tc.name)
		}
		for _, name := range tc.required {
			if !schema.Attributes[name].Required {
				t.Errorf("%s must require %s", tc.name, name)
			}
		}
		for _, name := range tc.optional {
			if attr, ok := schema.Attributes[name]; !ok || attr.Required {
				t.Errorf("%s must declare %s as optional", tc.name, name)
			}
		}
		if tc.kind == lang.KindReflex {
			if schema.Idempotency != spi.IdempotencyReconcilable {
				t.Error("GitHub comment reflex must be reconcilable")
			}
			continue
		}
		for name, typ := range map[string]cty.Type{"comment_id": cty.Number, "issue_number": cty.Number, "author": cty.String, "author_association": cty.String, "body": cty.String} {
			if got, ok := schema.Outputs[name]; !ok || !got.Equals(typ) {
				t.Errorf("signal missing typed output %s", name)
			}
		}
	}
}

func testIssueClient(t *testing.T) {
	const issue = 7
	const body = "hello\n再见"
	t.Run("create", func(t *testing.T) {
		var calls atomic.Int32
		s := server(t, func(w http.ResponseWriter, r *http.Request) {
			calls.Add(1)
			assertRequest(t, r, http.MethodPost, issuePath(issue))
			if readPost(t, r) != body {
				t.Error("POST did not preserve the provided comment body")
			}
			reply(w, 201, `{"id":17}`)
		})
		got, status, err := newClient(t, s, 0).CreateIssueComment(t.Context(), "acme", "nerv", issue, body)
		pending(t)
		if err != nil || status != 201 || got.ID != 17 || calls.Load() != 1 {
			t.Fatalf("CreateIssueComment: error=%t status=%d comment ID=%d requests=%d; want one successful POST", err != nil, status, got.ID, calls.Load())
		}
	})
	t.Run("list_truncated", func(t *testing.T) {
		var calls atomic.Int32
		s := server(t, func(w http.ResponseWriter, r *http.Request) {
			calls.Add(1)
			assertRequest(t, r, http.MethodGet, issuePath(issue))
			assertIssuePage(t, r, 1)
			nextPage(w, r, 2)
			reply(w, 200, `[{"id":17}]`)
		})
		rows, status, truncated, err := newClient(t, s, 1).ListCommentsForIssue(t.Context(), "acme", "nerv", issue)
		pending(t)
		if err != nil || status != 200 || !truncated || len(rows) != 1 || rows[0].ID != 17 || calls.Load() != 1 {
			t.Fatalf("ListCommentsForIssue: error=%t status=%d truncated=%t rows=%d requests=%d; want a truncated first page", err != nil, status, truncated, len(rows), calls.Load())
		}
	})
}
