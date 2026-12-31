package github_test

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"reflect"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	gatedomain "github.com/lonegunmanb/nerv/internal/actor/gate/domain"
	"github.com/lonegunmanb/nerv/internal/lang"
	"github.com/lonegunmanb/nerv/internal/protocol"
	"github.com/lonegunmanb/nerv/internal/spi"
	"github.com/lonegunmanb/nerv/pkg/plugin"
	gh "github.com/lonegunmanb/nerv/providers/github"
	"github.com/zclconf/go-cty/cty"
)

const (
	prSignal       = "github_pr_state"
	prListPath     = "/repos/acme/nerv/pulls"
	prSignalID     = "pr-intake"
	prUpdated      = "2025-01-01T00:00:00.1234561Z"
	prSameMicro    = "2025-01-01T00:00:00.1234569Z"
	prOffset       = "2025-01-01T08:00:00.1234561+08:00"
	prNewer        = "2025-01-01T00:01:00Z"
	prOlder        = "2024-12-31T23:59:00Z"
	prStartRev     = uint64(1735689600123456)
	prValidator    = `"initial-representation"`
	prClientStub   = "github: pull request client pending implementation"
	prFactoryError = `github: unsupported signal type "github_pr_state"`
)

func TestGitHubPRState_Adversarial(t *testing.T) {
	t.Parallel()
	// Probe 1: transitions and pagination cover canonical labels, revisions, and cross-page deduplication.
	// Probe 2: fifo and cursor cover PR isolation, duplicate order entries, eviction, and corrupt state.
	// Probe 3: etag, multipage_etag and rate_limit inspect conditional requests and retry replay.
	// Probe 4: invalid_fields, cross_origin, body_limit and redaction prove failed polls/reads cannot publish partial state or credentials.
	// Probe 5: gate and schema exercise production provider registration and real latest_by_revision reduction.
	t.Run("transitions", testPRTransitions)
	t.Run("pagination", testPRPagination)
	t.Run("fifo", testPRFIFO)
	t.Run("cursor", testPRCursor)
	t.Run("etag", testPRETag)
	t.Run("multipage_etag", testPRMultipageETag)
	t.Run("rate_limit", testPRRateLimit)
	t.Run("invalid_fields", testPRInvalidFields)
	t.Run("cross_origin", testPRCrossOrigin)
	t.Run("body_limit", testPRBodyLimit)
	t.Run("redaction", testPRRedaction)
	t.Run("gate", testPRGate)
	t.Run("schema", testPRSchema)
}

// The response fixtures use GitHub's wire shape, independent of gh.PullRequest.
func prWire(number int64, state, updated, head, mergedAt string, draft bool, labels ...string) string {
	labelObjects := make([]map[string]string, 0, len(labels))
	for _, label := range labels {
		labelObjects = append(labelObjects, map[string]string{"name": label})
	}
	labelJSON, _ := json.Marshal(labelObjects) // Strings are always JSON encodable.
	return fmt.Sprintf(`{"number":%d,"state":%q,"updated_at":%q,"merged_at":%s,"draft":%t,"head":{"sha":%q,"ref":"feature"},"base":{"ref":"main"},"user":{"login":"maintainer"},"labels":%s}`,
		number, state, updated, mergedAt, draft, head, labelJSON)
}

func openPR(number int64, updated, head string, labels ...string) string {
	return prWire(number, "open", updated, head, "null", false, labels...)
}

type prReply struct {
	page, next, status int
	body, match, etag  string
	link, retry        string
}

type prScript struct {
	*httptest.Server
	calls atomic.Int32
}

func newPRScript(t *testing.T, responses ...prReply) *prScript {
	t.Helper()
	script := &prScript{}
	script.Server = server(t, func(w http.ResponseWriter, r *http.Request) {
		i := int(script.calls.Add(1)) - 1
		if i >= len(responses) {
			t.Errorf("unexpected PR request %d: %s %s", i+1, r.Method, r.URL.Path)
			reply(w, http.StatusInternalServerError, "")
			return
		}
		step := responses[i]
		assertPRListRequest(t, r, step.page, step.match)
		if step.next != 0 {
			nextPage(w, r, step.next)
		}
		for name, value := range map[string]string{"ETag": step.etag, "Link": step.link, "Retry-After": step.retry} {
			if value != "" {
				w.Header().Set(name, value)
			}
		}
		status := step.status
		if status == 0 {
			status = http.StatusOK
		}
		reply(w, status, step.body)
	})
	return script
}

func assertPRListRequest(t *testing.T, r *http.Request, page int, match string) {
	t.Helper()
	assertRequest(t, r, http.MethodGet, prListPath)
	requireBearer(t, r, fixtureToken)
	want := url.Values{"state": {"all"}, "sort": {"updated"}, "direction": {"desc"}, "per_page": {"100"}}
	if page != 0 {
		want.Set("page", strconv.Itoa(page))
	}
	if q := r.URL.Query(); !reflect.DeepEqual(q, want) {
		t.Errorf("PR query = %v; want %v", q, want)
	}
	if got := r.Header.Get("If-None-Match"); got != match {
		t.Errorf("page %d If-None-Match = %q; want %q", page, got, match)
	}
}

func (s *prScript) assertCalls(t *testing.T, want int32) {
	t.Helper()
	if got := s.calls.Load(); got != want {
		t.Fatalf("PR HTTP requests = %d; want %d", got, want)
	}
}

func prCollector(s *httptest.Server) spi.CollectorSpec {
	spec := collector(s, "github")
	spec.ID, spec.SignalType = prSignalID, prSignal
	return spec
}

func prPoller(t *testing.T, s *prScript) plugin.PollFunc {
	t.Helper()
	p, err := gh.NewProvider().NewPoller(prCollector(s.Server), deps(t, s.Server))
	if p == nil && err != nil && err.Error() == prFactoryError {
		s.assertCalls(t, 0)
		// PENDING_IMPL: the public provider factory routes github_pr_state.
		t.Skip("pending implementation in next worker")
	}
	if must(t, p, err) == nil {
		t.Fatal("PR poller factory returned a nil poller without error")
	}
	return p
}

type prPayload struct {
	Number    int64    `json:"pr_number"`
	State     string   `json:"state"`
	HeadSHA   string   `json:"head_sha"`
	HeadRef   string   `json:"head_ref"`
	BaseRef   string   `json:"base_ref"`
	Draft     bool     `json:"draft"`
	Merged    bool     `json:"merged"`
	Labels    []string `json:"labels"`
	Author    string   `json:"author"`
	Revision  uint64   `json:"revision"`
	UpdatedAt string   `json:"updated_at"`
}

func prReadJSON[T any](t *testing.T, raw []byte) T {
	t.Helper()
	var got T
	if err := json.Unmarshal(raw, &got); err != nil {
		t.Fatalf("decode PR state JSON: %v", err)
	}
	return got
}

func prOnlyEvent(t *testing.T, got plugin.PollResult) protocol.EventEnvelope {
	t.Helper()
	if len(got.Events) != 1 {
		t.Fatalf("PR events = %d; want one", len(got.Events))
	}
	return got.Events[0]
}

func prTime(t *testing.T, timestamp string) time.Time {
	t.Helper()
	parsed, err := time.Parse(time.RFC3339Nano, timestamp)
	return must(t, parsed, err)
}

func assertPRPayload(t *testing.T, event protocol.EventEnvelope, want prPayload) {
	t.Helper()
	if err := event.Validate(); err != nil {
		t.Fatalf("invalid PR envelope: %v", err)
	}
	if event.SignalName != prSignalID || event.SignalType != prSignal || !event.ObservedAt.Equal(actionClock()) {
		t.Fatalf("unexpected PR envelope signal or observation time: %+v", event)
	}
	if event.OccurredAt == nil || event.OccurredAt.Location() != time.UTC || !event.OccurredAt.Equal(prTime(t, want.UpdatedAt)) {
		t.Fatalf("PR occurred_at = %v; want %s (UTC)", event.OccurredAt, want.UpdatedAt)
	}
	fields := prReadJSON[map[string]json.RawMessage](t, event.Payload)
	for key := range prOutputTypes() {
		if raw, ok := fields[key]; !ok || string(raw) == "null" {
			t.Errorf("missing or null PR payload field: %s", key)
		}
	}
	want.HeadRef, want.BaseRef, want.Author = "feature", "main", "maintainer"
	if got := prReadJSON[prPayload](t, event.Payload); !reflect.DeepEqual(got, want) {
		t.Fatalf("PR payload = %+v; want %+v", got, want)
	}
}

func testPRTransitions(t *testing.T) {
	s := newPRScript(t,
		prReply{body: listing(prWire(7, "OPEN", prUpdated, "head-1", "null", true, "b", "a", "b"))},
		prReply{body: listing(prWire(7, "open", prOffset, "head-1", "null", true, "a", "b"))},
		prReply{body: listing(prWire(7, "open", prUpdated, "head-1", "null", true, "c", "b", "a"))},
		prReply{body: listing(prWire(7, "open", prSameMicro, "head-1", "null", false, "a", "c", "b"))},
		prReply{body: listing(prWire(7, "closed", prOlder, "head-1", "null", false))},
		prReply{body: listing(openPR(7, prOlder, "head-2"))},
		prReply{body: listing(prWire(7, "closed", prNewer, "head-2", `"2025-01-01T00:01:00Z"`, false))},
	)
	p := prPoller(t, s)
	first := runPoll(t, p, "")
	event := prOnlyEvent(t, first)
	assertPRPayload(t, event, prPayload{Number: 7, State: "open", HeadSHA: "head-1", Draft: true, Labels: []string{"a", "b"}, Revision: prStartRev, UpdatedAt: prUpdated})
	replay := runPoll(t, prPoller(t, s), first.NextCursor)
	if len(replay.Events) != 0 || !reflect.DeepEqual(prReadCursor(t, replay), prReadCursor(t, first)) {
		t.Fatal("reordered labels and equivalent timestamp advanced the PR snapshot")
	}
	cursor := replay.NextCursor
	ids := map[string]bool{event.EventID: true}
	for _, want := range []prPayload{
		{Number: 7, State: "open", HeadSHA: "head-1", Draft: true, Labels: []string{"a", "b", "c"}, Revision: prStartRev + 1, UpdatedAt: prUpdated},
		{Number: 7, State: "open", HeadSHA: "head-1", Labels: []string{"a", "b", "c"}, Revision: prStartRev + 2, UpdatedAt: prSameMicro},
		{Number: 7, State: "closed", HeadSHA: "head-1", Labels: []string{}, Revision: prStartRev + 3, UpdatedAt: prOlder},
		{Number: 7, State: "open", HeadSHA: "head-2", Labels: []string{}, Revision: prStartRev + 4, UpdatedAt: prOlder},
		{Number: 7, State: "merged", HeadSHA: "head-2", Merged: true, Labels: []string{}, Revision: 1735689660000000, UpdatedAt: prNewer},
	} {
		next := runPoll(t, p, cursor)
		changed := prOnlyEvent(t, next)
		assertPRPayload(t, changed, want)
		if changed.ResourceKey != event.ResourceKey || ids[changed.EventID] {
			t.Fatal("a PR transition changed the resource key or reused an event ID")
		}
		ids[changed.EventID] = true
		cursor = next.NextCursor
	}
	s.assertCalls(t, 7)
}

func testPRPagination(t *testing.T) {
	pages := []prReply{
		{next: 2, match: prValidator, etag: `"page-one"`, body: listing(openPR(9, prUpdated, "nine"), openPR(7, prOlder, "old"), openPR(1, prUpdated, "first"))},
		{page: 2, etag: `"page-two"`, body: listing(openPR(7, prNewer, "new", "z", "a", "a"), openPR(9, prOlder, "stale"), openPR(1, prUpdated, "tie"))},
	}
	t.Run("client", func(t *testing.T) {
		s := newPRScript(t, pages...)
		rows, etag, unchanged, err := newClient(t, s.Server, 0).ListPullRequests(t.Context(), "acme", "nerv", prValidator)
		if err != nil && err.Error() == prClientStub && len(rows) == 0 && etag == "" && !unchanged {
			s.assertCalls(t, 0)
			// PENDING_IMPL: list returns normalized and deduplicated snapshots across pages.
			t.Skip("pending implementation in next worker")
		}
		want := []gh.PullRequest{
			{Number: 1, State: "open", HeadSHA: "first", Labels: []string{}, UpdatedAt: prTime(t, prUpdated)},
			{Number: 7, State: "open", HeadSHA: "new", Labels: []string{"a", "z"}, UpdatedAt: prTime(t, prNewer)},
			{Number: 9, State: "open", HeadSHA: "nine", Labels: []string{}, UpdatedAt: prTime(t, prUpdated)},
		}
		for i := range want {
			want[i].HeadRef, want[i].BaseRef, want[i].Author = "feature", "main", "maintainer"
		}
		if err != nil || unchanged || etag != "" || !reflect.DeepEqual(rows, want) {
			t.Fatalf("list result = %+v, etag=%q, unchanged=%t, err=%v; want %+v with no ETag", rows, etag, unchanged, err, want)
		}
		s.assertCalls(t, 2)
	})
	t.Run("poller", func(t *testing.T) {
		pollPages := append([]prReply(nil), pages...)
		pollPages[0].match = ""
		s := newPRScript(t, pollPages...)
		got := runPoll(t, prPoller(t, s), "")
		if len(got.Events) != 3 {
			t.Fatalf("events = %d; want one each for PRs 1, 7 and 9", len(got.Events))
		}
		wantHeads := map[int64]string{1: "first", 7: "new", 9: "nine"}
		for _, event := range got.Events {
			payload := prReadJSON[prPayload](t, event.Payload)
			if want, ok := wantHeads[payload.Number]; !ok || payload.HeadSHA != want {
				t.Fatalf("unexpected or duplicate PR #%d with head %q", payload.Number, payload.HeadSHA)
			}
			delete(wantHeads, payload.Number)
		}
		s.assertCalls(t, 2)
	})
}

type prTestWatermark struct {
	Sig string `json:"sig"`
	Rev uint64 `json:"rev"`
}

type prTestCursor struct {
	Seen  map[string]prTestWatermark `json:"seen"`
	Order []string                   `json:"order"`
	ETag  string                     `json:"etag,omitempty"`
}

func prReadCursor(t *testing.T, result plugin.PollResult) prTestCursor {
	t.Helper()
	return prReadJSON[prTestCursor](t, []byte(result.NextCursor))
}

func prSaveCursor(t *testing.T, c prTestCursor) string {
	t.Helper()
	b, err := json.Marshal(c)
	return string(must(t, b, err))
}

func testPRFIFO(t *testing.T) {
	const capacity = 4096
	s := newPRScript(t,
		prReply{body: listing(openPR(1, prUpdated, "initial"))},
		prReply{body: listing(openPR(1, prUpdated, "changed"))},
		prReply{body: listing(openPR(2, prUpdated, "other"), openPR(1, prUpdated, "changed"))},
		prReply{body: listing(openPR(3, prUpdated, "new-arrival"))},
	)
	p := prPoller(t, s)
	first := runPoll(t, p, "")
	firstEvent := prOnlyEvent(t, first)
	changed := runPoll(t, p, first.NextCursor)
	other := runPoll(t, p, changed.NextCursor)
	otherEvent := prOnlyEvent(t, other)
	otherPayload := prReadJSON[prPayload](t, otherEvent.Payload)
	if otherPayload.Number != 2 || otherPayload.Revision != prStartRev || otherEvent.ResourceKey == firstEvent.ResourceKey {
		t.Fatalf("PR #2 inherited PR #1's identity or version: %+v", otherPayload)
	}
	cur := prReadCursor(t, other)
	if !reflect.DeepEqual(cur.Order, []string{"1", "2"}) || len(cur.Seen) != 2 || cur.Seen["1"].Rev != prStartRev+1 || cur.Seen["2"].Rev != prStartRev {
		t.Fatalf("updating PR #1 disturbed the two FIFO entries: %+v", cur)
	}
	// Fill the remaining slots in the persisted cursor, leaving #1 and #2 as the
	// oldest entries. This exercises the real capacity without a test-only API.
	otherMark := cur.Seen["2"]
	for i := 4; i <= capacity+1; i++ {
		key := strconv.Itoa(i)
		cur.Order = append(cur.Order, key)
		cur.Seen[key] = otherMark
	}
	next := runPoll(t, prPoller(t, s), prSaveCursor(t, cur))
	if got := prReadJSON[prPayload](t, prOnlyEvent(t, next).Payload); got.Number != 3 || got.Revision != prStartRev {
		t.Fatalf("incoming PR #3 lost its independent initial snapshot: %+v", got)
	}
	delete(cur.Seen, "1")
	cur.Order = cur.Order[1:]
	cur.Order = append(cur.Order, "3")
	got := prReadCursor(t, next)
	newMark := got.Seen["3"]
	if newMark.Sig == "" || newMark.Rev != prStartRev {
		t.Fatalf("missing or invalid PR #3 watermark: %+v", newMark)
	}
	cur.Seen["3"] = newMark
	if len(got.Seen) != capacity || !reflect.DeepEqual(got, cur) {
		t.Fatal("FIFO did not evict only PR #1 and append PR #3 at capacity")
	}
	s.assertCalls(t, 4)
}

func testPRCursor(t *testing.T) {
	s := newPRScript(t, prReply{body: listing(openPR(1, prUpdated, "a"), openPR(2, prUpdated, "b"))},
		prReply{body: listing(openPR(1, prUpdated, "a"), openPR(2, prUpdated, "b"))})
	p := prPoller(t, s)
	got, err := p(t.Context(), `{"order":[`)
	assertPRPollFailure(t, got, err, "")
	s.assertCalls(t, 0)

	first := runPoll(t, p, `{"seen":null,"order":null}`)
	if len(first.Events) != 2 {
		t.Fatalf("nil Seen initialization emitted %d events; want two", len(first.Events))
	}
	cur := prReadCursor(t, first)
	if !reflect.DeepEqual(cur.Order, []string{"1", "2"}) || len(cur.Seen) != 2 {
		t.Fatalf("unexpected initialized cursor: %+v", cur)
	}
	dirty := cur
	dirty.Order = []string{"999", "1", "1", "2", "2"}
	next := runPoll(t, p, prSaveCursor(t, dirty))
	if len(next.Events) != 0 || !reflect.DeepEqual(prReadCursor(t, next), cur) {
		t.Fatal("cursor replay did not clean duplicates and unknown keys while preserving watermarks")
	}
	s.assertCalls(t, 2)
}

func testPRETag(t *testing.T) {
	const replacement = `"replacement-representation"`
	initial := listing(openPR(7, prUpdated, "head"))
	s := newPRScript(t,
		prReply{body: initial, etag: prValidator},
		prReply{status: http.StatusNotModified, match: prValidator},
		prReply{status: http.StatusNotModified, match: prValidator, etag: replacement},
		prReply{body: initial, match: replacement, etag: replacement},
	)
	p := prPoller(t, s)
	first := runPoll(t, p, "")
	prOnlyEvent(t, first)
	want := prReadCursor(t, first)
	if want.ETag != prValidator || !reflect.DeepEqual(want.Order, []string{"7"}) || len(want.Seen) != 1 || want.Seen["7"].Rev != prStartRev || want.Seen["7"].Sig == "" {
		t.Fatalf("initial PR cursor is missing validator or watermark: %+v", want)
	}
	cursor := first.NextCursor
	for _, etag := range []string{prValidator, replacement} {
		result := runPoll(t, prPoller(t, s), cursor)
		want.ETag = etag
		if result.Events == nil || len(result.Events) != 0 || !reflect.DeepEqual(prReadCursor(t, result), want) {
			t.Fatalf("304 did not preserve the saved watermark and expected ETag %s", etag)
		}
		cursor = result.NextCursor
	}
	if got := runPoll(t, p, cursor); len(got.Events) != 0 || !reflect.DeepEqual(prReadCursor(t, got), want) {
		t.Fatal("unchanged 200 after two 304s reemitted the old PR or advanced its watermark")
	}
	s.assertCalls(t, 4)
}

func testPRMultipageETag(t *testing.T) {
	for _, tc := range []struct {
		name      string
		lastPage  int
		truncated bool
	}{{"complete", 2, false}, {"truncated", 5, true}} {
		t.Run(tc.name, func(t *testing.T) {
			initial := listing(openPR(7, prUpdated, "head"))
			responses := []prReply{{body: initial, etag: prValidator},
				{next: 2, body: initial, match: prValidator, etag: `"unsafe-first-page"`}}
			for page := 2; page <= tc.lastPage; page++ {
				step := prReply{page: page, body: listing(openPR(int64(10+page), prUpdated, "page-head")), etag: `"unsafe-later-page"`}
				if page < tc.lastPage || tc.truncated {
					step.next = page + 1
				}
				responses = append(responses, step)
			}
			responses = append(responses, prReply{body: initial})
			s := newPRScript(t, responses...)
			p := prPoller(t, s)
			first := runPoll(t, p, "")
			next := runPoll(t, p, first.NextCursor)
			s.assertCalls(t, int32(tc.lastPage+1))
			if got := prReadCursor(t, next); got.ETag != "" {
				t.Fatalf("unsafe ETag %q survived a %s paginated response", got.ETag, tc.name)
			}
			if got := runPoll(t, prPoller(t, s), next.NextCursor); len(got.Events) != 0 {
				t.Fatal("replay after clearing ETag emitted a duplicate")
			}
			s.assertCalls(t, int32(tc.lastPage+2))
		})
	}
}

func assertPRPollFailure(t *testing.T, got plugin.PollResult, err error, previous string) {
	t.Helper()
	if err == nil {
		t.Fatal("PR poll unexpectedly succeeded")
	}
	assertNoTokenInError(t, err)
	if len(got.Events) != 0 || (got.NextCursor != "" && got.NextCursor != previous) {
		t.Fatal("failed PR poll published events or advanced the cursor")
	}
}

func testPRRateLimit(t *testing.T) {
	firstBody := listing(openPR(7, prUpdated, "old"))
	changed := listing(openPR(7, prUpdated, "changed"))
	s := newPRScript(t, prReply{body: firstBody, etag: prValidator},
		prReply{body: changed, match: prValidator, etag: `"unsafe-rate-response"`, next: 2},
		prReply{page: 2, status: http.StatusTooManyRequests, retry: "5"},
		prReply{body: changed, match: prValidator})
	p := prPoller(t, s)
	first := runPoll(t, p, "")
	got, err := p(t.Context(), first.NextCursor)
	assertPRPollFailure(t, got, err, first.NextCursor)
	var rate *gh.RateLimitError
	if !errors.As(err, &rate) || rate == nil || rate.RetryAfter != 5*time.Second || got.RetryAfter != 5*time.Second {
		t.Fatalf("rate limit = %+v, poll retry = %v; want typed rate limit and 5s retry", rate, got.RetryAfter)
	}
	assertPRRecovered(t, runPoll(t, p, first.NextCursor))
	s.assertCalls(t, 4)
}

func assertPRRecovered(t *testing.T, result plugin.PollResult) {
	t.Helper()
	event := prOnlyEvent(t, result)
	assertPRPayload(t, event, prPayload{Number: 7, State: "open", HeadSHA: "changed", Labels: []string{}, Revision: prStartRev + 1, UpdatedAt: prUpdated})
}

func invalidPRFields(number int64) map[string]string {
	valid := openPR(number, prUpdated, "valid-head")
	return map[string]string{
		"missing_updated_at": strings.Replace(valid, `"updated_at":"`+prUpdated+`",`, "", 1),
		"zero_updated_at":    strings.Replace(valid, prUpdated, "0001-01-01T00:00:00Z", 1),
		"invalid_updated_at": strings.Replace(valid, prUpdated, "bad-timestamp", 1),
		"null_updated_at":    strings.Replace(valid, jsonString(prUpdated), "null", 1),
		"empty_head_sha":     openPR(number, prUpdated, ""),
		"blank_head_sha":     openPR(number, prUpdated, " \t "),
		"missing_head_sha":   strings.Replace(valid, `"sha":"valid-head",`, "", 1),
		"zero_number":        openPR(0, prUpdated, "valid-head"),
		"negative_number":    openPR(-1, prUpdated, "valid-head"),
	}
}

func testPRInvalidFields(t *testing.T) {
	for name, malformed := range invalidPRFields(8) {
		t.Run(name, func(t *testing.T) {
			if !json.Valid([]byte(malformed)) || malformed == openPR(8, prUpdated, "valid-head") {
				t.Fatal("invalid-field fixture must be valid JSON and differ from the valid PR")
			}
			changed := openPR(7, prUpdated, "changed")
			s := newPRScript(t,
				prReply{body: listing(openPR(7, prUpdated, "old")), etag: prValidator},
				prReply{body: listing(changed, malformed), match: prValidator, etag: `"unsafe-error-response"`},
				prReply{body: listing(changed), match: prValidator},
			)
			p := prPoller(t, s)
			first := runPoll(t, p, "")
			prOnlyEvent(t, first)
			got, err := p(t.Context(), first.NextCursor)
			assertPRPollFailure(t, got, err, first.NextCursor)
			s.assertCalls(t, 2)
			assertPRRecovered(t, runPoll(t, p, first.NextCursor))
			s.assertCalls(t, 3)
		})
	}
}

func testPRCrossOrigin(t *testing.T) {
	var foreignCalls, authCalls atomic.Int32
	foreign := server(t, func(w http.ResponseWriter, r *http.Request) {
		foreignCalls.Add(1)
		if r.Header.Get("Authorization") != "" {
			authCalls.Add(1)
		}
		reply(w, http.StatusOK, `[]`)
	})
	link := fmt.Sprintf(`<%s%s?page=2>; rel="next"`, foreign.URL, prListPath)
	s := newPRScript(t, prReply{body: listing(openPR(7, prUpdated, "valid")), link: link})
	result, err := prPoller(t, s)(t.Context(), "")
	assertPRPollFailure(t, result, err, "")
	s.assertCalls(t, 1)
	if requests, authorized := foreignCalls.Load(), authCalls.Load(); requests != 0 || authorized != 0 {
		t.Fatalf("foreign origin saw %d requests, %d with Authorization; want zero", requests, authorized)
	}
}

func testPRBodyLimit(t *testing.T) {
	const limit = 4 << 20
	for _, size := range []int{limit, limit + (1 << 20)} {
		t.Run(strconv.Itoa(size), func(t *testing.T) {
			sizeBody := `[]` + strings.Repeat(" ", size-2)
			var calls atomic.Int32
			s := server(t, func(w http.ResponseWriter, r *http.Request) {
				calls.Add(1)
				assertPRListRequest(t, r, 0, "")
				reply(w, http.StatusOK, sizeBody)
			})
			client := s.Client()
			transport := client.Transport
			var observed atomic.Pointer[bodySpy]
			client.Transport = roundTripFunc(func(r *http.Request) (*http.Response, error) {
				resp, err := transport.RoundTrip(r)
				if err == nil {
					spy := &bodySpy{ReadCloser: resp.Body}
					resp.Body = spy
					if !observed.CompareAndSwap(nil, spy) {
						t.Error("expected only one real response body")
					}
				}
				return resp, err
			})
			rows, etag, unchanged, err := newClient(t, s, 0).ListPullRequests(t.Context(), "acme", "nerv", "")
			if err != nil && err.Error() == prClientStub && observed.Load() == nil && calls.Load() == 0 {
				// PENDING_IMPL: PR response reads are bounded at 4 MiB.
				t.Skip("pending implementation in next worker")
			}
			body := observed.Load()
			if calls.Load() != 1 || body == nil || !body.closed.Load() || len(rows) != 0 || etag != "" || unchanged {
				t.Fatal("PR list did not close a single HTTP body or reported an unexpected result")
			}
			if size == limit {
				if err != nil || body.bytes.Load() != limit {
					t.Fatalf("valid 4 MiB JSON: err=%v, read=%d", err, body.bytes.Load())
				}
			} else if err == nil || body.bytes.Load() != limit+1 {
				t.Fatalf("oversize valid JSON: error=%t, read=%d; want rejection after %d bytes", err != nil, body.bytes.Load(), limit+1)
			}
		})
	}
}

func testPRRedaction(t *testing.T) {
	for _, status := range []int{http.StatusUnauthorized, http.StatusInternalServerError} {
		t.Run(strconv.Itoa(status), func(t *testing.T) {
			s := newPRScript(t, prReply{status: status, body: `{"message":` + jsonString("reflected credential: "+fixtureToken) + `}`})
			result, err := prPoller(t, s)(t.Context(), "")
			assertPRPollFailure(t, result, err, "")
			s.assertCalls(t, 1)
		})
	}
}

func testPRGate(t *testing.T) {
	s := newPRScript(t,
		prReply{body: listing(openPR(7, prUpdated, "old-head"))},
		prReply{body: listing(openPR(7, prUpdated, "new-head"))},
	)
	p := prPoller(t, s)
	first := runPoll(t, p, "")
	second := runPoll(t, p, first.NextCursor)
	earlier, later := prOnlyEvent(t, first), prOnlyEvent(t, second)
	s.assertCalls(t, 2)
	oldValue := prReadJSON[prPayload](t, earlier.Payload)
	newValue := prReadJSON[prPayload](t, later.Payload)
	if earlier.ResourceKey != later.ResourceKey || oldValue.Number != 7 || newValue.Number != 7 || oldValue.Revision >= newValue.Revision || oldValue.HeadSHA != "old-head" || newValue.HeadSHA != "new-head" {
		t.Fatal("gate fixture requires two successive revisions with distinct heads for PR #7")
	}
	for _, order := range [][]protocol.EventEnvelope{{earlier, later}, {later, earlier}} {
		var state gatedomain.GateState
		for _, event := range order {
			decoded := prReadJSON[prPayload](t, event.Payload)
			fields := prReadJSON[map[string]json.RawMessage](t, event.Payload)
			obs := gatedomain.SlotObservation{Slot: "head_sha", Op: gatedomain.OpLatestByRevision, Rev: decoded.Revision, ValueJSON: fields["head_sha"]}
			next, result, err := gatedomain.ApplyObservations(state, []gatedomain.SlotObservation{obs}, func(map[string]gatedomain.SlotState) gatedomain.DerivedResult {
				return gatedomain.DerivedResult{}
			}, actionClock())
			state = must(t, next, err)
			if result.Conflict || state.Conflict {
				t.Fatal("gate reported conflict while folding distinct PR revisions")
			}
		}
		slot, ok := state.Slots["head_sha"]
		if !ok || !slot.HasRev || slot.Conflict || slot.Rev != newValue.Revision || string(slot.ValueJSON) != `"new-head"` {
			t.Fatalf("gate failed to converge to the latest PR head/revision: %+v", slot)
		}
	}
}

func prOutputTypes() map[string]cty.Type {
	return map[string]cty.Type{
		"pr_number": cty.Number, "state": cty.String, "head_sha": cty.String, "head_ref": cty.String,
		"base_ref": cty.String, "draft": cty.Bool, "merged": cty.Bool, "labels": cty.List(cty.String),
		"author": cty.String, "revision": cty.Number, "updated_at": cty.String,
	}
}

func testPRSchema(t *testing.T) {
	s := newPRScript(t, prReply{body: listing(openPR(7, prUpdated, "valid"))})
	provider := gh.NewProvider()
	registry := plugin.NewRegistry()
	if err := registry.Register(provider); err != nil {
		t.Fatal(err)
	}
	reg := lang.NewSchemaRegistry()
	if err := registry.RegisterSchemas(reg); err != nil {
		t.Fatal(err)
	}
	schema, registered := reg.Lookup(lang.KindSignal, prSignal)
	if !registered {
		p, err := provider.NewPoller(prCollector(s.Server), deps(t, s.Server))
		if p == nil && err != nil && err.Error() == prFactoryError {
			s.assertCalls(t, 0)
			// PENDING_IMPL: provider registration publishes the typed PR signal schema.
			t.Skip("pending implementation in next worker")
		}
		t.Fatal("PR state signal schema is missing from the provider registry")
	}
	if schema.Kind != lang.KindSignal || schema.Provider != "github" || schema.TypeName != prSignal || schema.Execution != spi.ExecutionPureNetworkIO {
		t.Fatalf("unexpected PR state schema metadata: %+v", schema)
	}
	for _, attr := range []struct {
		name             string
		required, secret bool
	}{{"repo", true, false}, {"base_url", false, false}, {"token_ref", true, true}} {
		got, ok := schema.Attributes[attr.name]
		if !ok || !got.Type.Equals(cty.String) || got.Required != attr.required || got.SecretRef != attr.secret {
			t.Errorf("unexpected PR schema attribute %s: %+v", attr.name, got)
		}
	}
	for field, typ := range prOutputTypes() {
		if got, ok := schema.Outputs[field]; !ok || !got.Equals(typ) {
			t.Errorf("PR schema is missing correctly typed output %s", field)
		}
	}
	valid, goodDeps := prCollector(s.Server), deps(t, s.Server)
	noSecrets := goodDeps
	noSecrets.Secrets = nil
	badRepo := valid
	badRepo.ConfigJSON = []byte(strings.Replace(string(valid.ConfigJSON), "acme/nerv", "../acme/nerv", 1))
	for _, bad := range []struct {
		name string
		spec spi.CollectorSpec
		deps plugin.ProviderDeps
	}{{"missing secret resolver", valid, noSecrets}, {"invalid repository", badRepo, goodDeps}} {
		if p, err := provider.NewPoller(bad.spec, bad.deps); err == nil || p != nil {
			t.Errorf("factory accepted %s", bad.name)
		}
	}
	s.assertCalls(t, 0)
	goodDeps.Now = nil
	p, err := provider.NewPoller(valid, goodDeps)
	if p == nil || err != nil {
		t.Fatalf("valid PR poller with default clock failed: %v", err)
	}
	event := prOnlyEvent(t, runPoll(t, p, ""))
	if err := event.Validate(); err != nil {
		t.Fatalf("default clock produced an invalid envelope: %v", err)
	}
	s.assertCalls(t, 1)
}

func TestGitHubPRClient_GetPullRequest(t *testing.T) {
	t.Parallel()
	t.Run("snapshot", func(t *testing.T) {
		body := prWire(7, "closed", prOffset, "head", `"2025-01-01T00:00:00Z"`, true, "z", "a", "z")
		client, calls := prDetailClient(t, http.StatusOK, body)
		got, status, err := client.GetPullRequest(t.Context(), "acme", "nerv", 7)
		assertPRDetailAvailable(t, got, status, err, calls)
		want := gh.PullRequest{Number: 7, State: "closed", Merged: true, Draft: true, HeadSHA: "head", HeadRef: "feature",
			BaseRef: "main", Author: "maintainer", Labels: []string{"a", "z"}, UpdatedAt: prTime(t, prUpdated)}
		if err != nil || status != http.StatusOK || !reflect.DeepEqual(got, want) || calls.Load() != 1 {
			t.Fatalf("GET PR = %+v, status=%d, err=%v, calls=%d; want %+v with one HTTP 200", got, status, err, calls.Load(), want)
		}
	})
	t.Run("invalid_number", func(t *testing.T) {
		client, calls := prDetailClient(t, http.StatusOK, openPR(7, prUpdated, "valid"))
		got, status, err := client.GetPullRequest(t.Context(), "acme", "nerv", 0)
		assertPRDetailAvailable(t, got, status, err, calls)
		if err == nil || status != 0 || calls.Load() != 0 {
			t.Fatalf("invalid PR number: error=%t, status=%d, requests=%d; want preflight rejection", err != nil, status, calls.Load())
		}
	})
	t.Run("invalid_response", func(t *testing.T) {
		for name, body := range invalidPRFields(7) {
			t.Run(name, func(t *testing.T) {
				client, calls := prDetailClient(t, http.StatusOK, body)
				got, status, err := client.GetPullRequest(t.Context(), "acme", "nerv", 7)
				assertPRDetailAvailable(t, got, status, err, calls)
				if err == nil || got.Number != 0 || status != http.StatusOK || calls.Load() != 1 {
					t.Fatalf("invalid PR response: result=%+v, status=%d, error=%t, requests=%d", got, status, err != nil, calls.Load())
				}
			})
		}
	})
}

func prDetailClient(t *testing.T, status int, body string) (*gh.Client, *atomic.Int32) {
	t.Helper()
	var calls atomic.Int32
	s := server(t, func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		assertRequest(t, r, http.MethodGet, prListPath+"/7")
		requireBearer(t, r, fixtureToken)
		if r.URL.RawQuery != "" || r.Header.Get("If-None-Match") != "" {
			t.Error("PR detail unexpectedly sent list query parameters or a validator")
		}
		reply(w, status, body)
	})
	return newClient(t, s, 0), &calls
}

func assertPRDetailAvailable(t *testing.T, got gh.PullRequest, status int, err error, calls *atomic.Int32) {
	t.Helper()
	if err != nil && err.Error() == prClientStub && reflect.DeepEqual(got, gh.PullRequest{}) && status == 0 && calls.Load() == 0 {
		// PENDING_IMPL: GET validates the requested number and returns a normalized snapshot or a response error.
		t.Skip("pending implementation in next worker")
	}
}
