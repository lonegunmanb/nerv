package github_test

import (
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"net/url"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	gatedomain "github.com/lonegunmanb/nerv/internal/actor/gate/domain"
	"github.com/lonegunmanb/nerv/internal/protocol"
	"github.com/lonegunmanb/nerv/internal/spi"
	"github.com/lonegunmanb/nerv/pkg/plugin"
	gh "github.com/lonegunmanb/nerv/providers/github"
	"github.com/zclconf/go-cty/cty"
)

const (
	checksSignal = "github_checks_rollup"
	reviewSignal = "github_pr_review"
	checksIntake = "checks-review-intake"
	checksHead   = "head-current"
	oldHead      = "head-previous"
	checksPath   = "/repos/acme/nerv/commits/"
)

func TestGitHubChecksReview_Adversarial(t *testing.T) {
	t.Parallel()
	// Probe 1: open_scan, open_client and check_rollup cover sibling routes, scan limits, reruns, empty names and incomplete CI.
	// Probe 2: review_verdict and truncation cover self review, stale approvals, reviewer identity, dismissal and incomplete pages.
	// Probe 3: cursor and retry_after cover persisted replay, FIFO capacity, monotonic revisions and rollback after 429.
	// Probe 4: config, ref, invalid_input and client_pages cover validation, pagination origin and response bounds.
	// Probe 5: schema and gate cover production provider registration and all six gate arrival orders.
	t.Run("open_scan", testChecksReviewOpenScan)
	t.Run("open_client", testChecksReviewOpenClient)
	t.Run("check_rollup", testChecksRollup)
	t.Run("review_verdict", testReviewVerdict)
	t.Run("truncation", testChecksReviewTruncation)
	t.Run("cursor", testChecksReviewCursor)
	t.Run("retry_after", testChecksReviewRetry)
	t.Run("config", testChecksReviewConfig)
	t.Run("ref", testChecksReviewRef)
	t.Run("invalid_input", testChecksReviewInvalidInput)
	t.Run("client_pages", testChecksReviewClientPages)
	t.Run("schema", testChecksReviewSchema)
	t.Run("gate", testChecksReviewGate)
}

type checksReviewStep struct {
	path, body, state, link string
	page, next, status      int
}

func newChecksReviewServer(t *testing.T, steps ...checksReviewStep) *prScript {
	t.Helper()
	for i, step := range steps {
		if step.path == "" || !json.Valid([]byte(step.body)) {
			t.Fatalf("invalid HTTP fixture at step %d: path %q must have a valid JSON response", i+1, step.path)
		}
	}
	s := &prScript{}
	s.Server = server(t, func(w http.ResponseWriter, r *http.Request) {
		i := int(s.calls.Add(1)) - 1
		if i >= len(steps) {
			t.Errorf("unexpected request %d: %s %s", i+1, r.Method, r.URL.RequestURI())
			reply(w, http.StatusInternalServerError, `{}`)
			return
		}
		step := steps[i]
		assertRequest(t, r, http.MethodGet, step.path)
		requireBearer(t, r, fixtureToken)
		want := url.Values{"per_page": {"100"}}
		if step.state != "" {
			want.Set("state", step.state)
			want.Set("sort", "updated")
			want.Set("direction", "desc")
		}
		if step.page != 0 {
			want.Set("page", strconv.Itoa(step.page))
		}
		if !maps.EqualFunc(r.URL.Query(), want, slices.Equal[[]string]) {
			t.Errorf("%s query = %v; want %v", step.path, r.URL.Query(), want)
		}
		if step.next != 0 {
			nextPage(w, r, step.next)
		}
		if step.link != "" {
			w.Header().Set("Link", step.link)
		}
		if step.status == http.StatusTooManyRequests || step.status == http.StatusForbidden {
			w.Header().Set("Retry-After", "6")
		}
		if step.status == http.StatusForbidden {
			w.Header().Set("X-RateLimit-Remaining", "0")
		}
		status := step.status
		if status == 0 {
			status = http.StatusOK
		}
		reply(w, status, step.body)
	})
	return s
}

func openScanStep(rows ...string) checksReviewStep {
	return checksReviewStep{path: prListPath, state: "open", body: listing(rows...)}
}

func checksReviewPath(signal string, number int64, head string) string {
	if signal == checksSignal {
		return checksPath + head + "/check-runs"
	}
	return fmt.Sprintf("%s/%d/reviews", prListPath, number)
}

func checksReviewDetail(signal string, number int64, head, body string) checksReviewStep {
	return checksReviewStep{path: checksReviewPath(signal, number, head), body: body}
}

func checkWire(id int64, name, status, conclusion, head string) string {
	completed := "null"
	if strings.EqualFold(status, "completed") {
		completed = jsonString(prNewer)
	}
	return fmt.Sprintf(`{"id":%d,"name":%s,"status":%s,"conclusion":%s,"head_sha":%s,"completed_at":%s}`,
		id, jsonString(name), jsonString(status), jsonString(conclusion), jsonString(head), completed)
}

func checkList(rows ...string) string {
	return `{"total_count":` + strconv.Itoa(len(rows)) + `,"check_runs":` + listing(rows...) + `}`
}

func reviewWire(id int64, user, state, head, submitted string) string {
	return fmt.Sprintf(`{"id":%d,"user":{"login":%s},"state":%s,"commit_id":%s,"submitted_at":%s}`,
		id, jsonString(user), jsonString(state), jsonString(head), jsonString(submitted))
}

func approvedWire(head string) string {
	return listing(reviewWire(1, "A", "APPROVED", head, prUpdated))
}

func greenWire(head string) string {
	return checkList(checkWire(1, "unit-test", "completed", "success", head))
}

func checksReviewPR(number int64, head string) string {
	return strings.Replace(openPR(number, prOffset, head, "非关键路径"), `"login":"maintainer"`, `"login":"Alice"`, 1)
}

func checksReviewSpec(s *prScript, signal, options string) spi.CollectorSpec {
	spec := collector(s.Server, "github")
	spec.ID, spec.SignalType = checksIntake, signal
	cfg := strings.TrimSuffix(string(spec.ConfigJSON), "}") + options + "}"
	spec.ConfigJSON = []byte(cfg)
	return spec
}

func newChecksReviewPoller(t *testing.T, s *prScript, signal, options string) (plugin.PollFunc, error) {
	t.Helper()
	spec := checksReviewSpec(s, signal, options)
	if !json.Valid(spec.ConfigJSON) {
		t.Fatalf("invalid factory configuration fixture: %s", spec.ConfigJSON)
	}
	p, err := gh.NewProvider().NewPoller(spec, deps(t, s.Server))
	if err != nil && err.Error() == fmt.Sprintf("github: unsupported signal type %q", signal) {
		if p != nil {
			t.Fatal("unsupported signal returned a poller")
		}
		s.assertCalls(t, 0)
		// PENDING_IMPL: the real provider factory must route the new signal before its poll can run.
		t.Skip("pending implementation in next worker")
	}
	return p, err
}

func checksReviewPoller(t *testing.T, s *prScript, signal, options string) plugin.PollFunc {
	t.Helper()
	p, err := newChecksReviewPoller(t, s, signal, options)
	if p == nil || err != nil {
		t.Fatalf("construct %s poller: %v", signal, err)
	}
	return p
}

func pendingChecksReviewClient(t *testing.T, s *prScript, err error) {
	t.Helper()
	if err != nil && err.Error() == "github: checks and reviews client not implemented" {
		if s != nil {
			s.assertCalls(t, 0)
		}
		// PENDING_IMPL: client call reached its signature stub; the HTTP or validation assertions follow.
		t.Skip("pending implementation in next worker")
	}
}

type checksPayload struct {
	Number     int64  `json:"pr_number"`
	Head       string `json:"head_sha"`
	Conclusion string `json:"conclusion"`
	Total      int    `json:"total_checks"`
	Passed     int    `json:"passed_checks"`
	Failed     int    `json:"failed_checks"`
	Pending    int    `json:"pending_checks"`
	Revision   uint64 `json:"revision"`
}

type reviewPayload struct {
	Number           int64    `json:"pr_number"`
	Head             string   `json:"head_sha"`
	Verdict          string   `json:"verdict"`
	Approvals        int      `json:"approvals"`
	ChangesRequested int      `json:"changes_requested"`
	Reviewers        []string `json:"reviewers"`
	Revision         uint64   `json:"revision"`
}

func assertChecksReviewEvent(t *testing.T, event protocol.EventEnvelope, signal string, number int64) {
	t.Helper()
	assertChecksReviewEventAt(t, event, signal, number, prOffset)
}

func assertChecksReviewEventAt(t *testing.T, event protocol.EventEnvelope, signal string, number int64, updated string) {
	t.Helper()
	if err := event.Validate(); err != nil {
		t.Fatalf("invalid %s event: %v", signal, err)
	}
	if event.SignalType != signal || event.SignalName != checksIntake ||
		event.ResourceKey != fmt.Sprintf("acme/nerv#%d", number) || !event.ObservedAt.Equal(actionClock()) {
		t.Fatalf("unexpected %s envelope: %+v", signal, event)
	}
	if event.OccurredAt == nil || event.OccurredAt.Location() != time.UTC || !event.OccurredAt.Equal(prTime(t, updated)) {
		t.Fatalf("occurred_at = %v; want PR updated_at normalized to UTC", event.OccurredAt)
	}
	fields := prReadJSON[map[string]json.RawMessage](t, event.Payload)
	for key := range checksReviewOutputs(signal) {
		if raw, ok := fields[key]; !ok || string(raw) == "null" {
			t.Errorf("missing or null %s payload field: %s", signal, key)
		}
	}
}

func assertChecksPayload(t *testing.T, event protocol.EventEnvelope, want checksPayload) {
	t.Helper()
	assertChecksReviewEvent(t, event, checksSignal, want.Number)
	if got := prReadJSON[checksPayload](t, event.Payload); got != want {
		t.Fatalf("checks payload = %+v; want %+v", got, want)
	}
}

func assertReviewPayload(t *testing.T, event protocol.EventEnvelope, want reviewPayload) {
	t.Helper()
	assertChecksReviewEvent(t, event, reviewSignal, want.Number)
	if got := prReadJSON[reviewPayload](t, event.Payload); !reflect.DeepEqual(got, want) {
		t.Fatalf("review payload = %+v; want %+v", got, want)
	}
}

func testChecksReviewOpenScan(t *testing.T) {
	t.Run("event_time_is_per_pr", testChecksReviewMultiPROccurredAt)
	for _, signal := range []string{checksSignal, reviewSignal} {
		t.Run(signal, func(t *testing.T) {
			for _, tc := range []struct {
				name, options string
				limit         int
			}{{"explicit", `,"max_open_prs":2`, 2}, {"default", "", 50}} {
				t.Run(tc.name, func(t *testing.T) { assertChecksReviewScan(t, signal, tc.options, tc.limit) })
			}
		})
	}
}

func testChecksReviewMultiPROccurredAt(t *testing.T) {
	const firstTime = "2025-01-02T03:04:05.000000006Z"
	const secondTime = "2025-01-02T09:04:05.000000006+05:00"
	for _, signal := range []string{checksSignal, reviewSignal} {
		t.Run(signal, func(t *testing.T) {
			first, second := checksReviewPR(7, checksHead), checksReviewPR(2, "head-two")
			first = strings.Replace(first, prOffset, firstTime, 1)
			second = strings.Replace(second, prOffset, secondTime, 1)
			bodyFor := func(head string) string {
				if signal == checksSignal {
					return greenWire(head)
				}
				return approvedWire(head)
			}
			s := newChecksReviewServer(t, openScanStep(first, second),
				checksReviewDetail(signal, 7, checksHead, bodyFor(checksHead)),
				checksReviewDetail(signal, 2, "head-two", bodyFor("head-two")))
			got := runPoll(t, checksReviewPoller(t, s, signal, ""), "")
			s.assertCalls(t, 3)
			want := map[int64]string{7: firstTime, 2: secondTime}
			seen := map[int64]bool{}
			for _, event := range got.Events {
				var payload struct {
					Number int64 `json:"pr_number"`
				}
				if err := event.Validate(); err != nil || json.Unmarshal(event.Payload, &payload) != nil {
					t.Fatalf("invalid event/payload: %v %+v", err, event)
				}
				if event.ResourceKey != fmt.Sprintf("acme/nerv#%d", payload.Number) || seen[payload.Number] || event.OccurredAt == nil || event.OccurredAt.Location() != time.UTC || !event.OccurredAt.Equal(prTime(t, want[payload.Number])) {
					t.Fatalf("PR #%d event envelope = %+v; want resource and UTC time %s", payload.Number, event, want[payload.Number])
				}
				seen[payload.Number] = true
			}
			if len(got.Events) != 2 || len(seen) != 2 {
				t.Fatalf("events = %+v; want both PR snapshots", got.Events)
			}
		})
	}
}

func assertChecksReviewScan(t *testing.T, signal, options string, limit int) {
	t.Helper()
	prs := make([]string, 0, limit+1)
	for n := limit + 1; n > 0; n-- {
		prs = append(prs, checksReviewPR(int64(n), fmt.Sprintf("head-%d", n)))
	}
	steps := []checksReviewStep{openScanStep(prs...)}
	for n := 1; n <= limit; n++ {
		head := fmt.Sprintf("head-%d", n)
		body := greenWire(head)
		if signal == reviewSignal {
			body = approvedWire(head)
		}
		steps = append(steps, checksReviewDetail(signal, int64(n), head, body))
	}
	s := newChecksReviewServer(t, steps...)
	got := runPoll(t, checksReviewPoller(t, s, signal, options), "")
	s.assertCalls(t, int32(len(steps)))
	if len(got.Events) != limit {
		t.Fatalf("events = %d; want %d open PRs", len(got.Events), limit)
	}
	seen := make(map[int64]bool, limit)
	for _, event := range got.Events {
		got := prReadJSON[checksPayload](t, event.Payload)
		if got.Number <= 0 || got.Number > int64(limit) || seen[got.Number] || got.Head != fmt.Sprintf("head-%d", got.Number) || got.Revision != 1 {
			t.Fatalf("unexpected first snapshot for PR #%d: %+v", got.Number, event)
		}
		seen[got.Number] = true
	}
}

func testChecksReviewOpenClient(t *testing.T) {
	t.Run("preserves_all_and_deduplicates_open", func(t *testing.T) {
		all := checksReviewStep{path: prListPath, state: "all", body: listing(prWire(3, "closed", prUpdated, "closed-head", "null", false))}
		first := openScanStep(openPR(7, prOlder, oldHead), openPR(2, prUpdated, "other"))
		first.next = 2
		last := openScanStep(openPR(7, prNewer, checksHead), openPR(2, prOlder, "stale-other"))
		last.page = 2
		s := newChecksReviewServer(t, all, first, last, all)
		client := newClient(t, s.Server, 0)
		assertStillListsClosed := func() {
			t.Helper()
			got, _, _, err := client.ListPullRequests(t.Context(), "acme", "nerv", "")
			if err != nil || len(got) != 1 || got[0].Number != 3 || got[0].State != "closed" {
				t.Fatalf("existing all-PR list = %+v, err=%v; want closed PR #3", got, err)
			}
		}
		assertStillListsClosed()
		got, err := client.ListOpenPullRequests(t.Context(), "acme", "nerv")
		if err != nil && err.Error() == "github: checks and reviews client not implemented" {
			s.assertCalls(t, 1)
			// PENDING_IMPL: open listing must leave the existing all-PR listing intact.
			t.Skip("pending implementation in next worker")
		}
		if err != nil || len(got) != 2 || got[0].Number != 2 || got[0].HeadSHA != "other" || got[1].Number != 7 || got[1].HeadSHA != checksHead {
			t.Fatalf("open PR list = %+v, err=%v; want PRs #2 and #7 with their newest heads", got, err)
		}
		assertStillListsClosed()
		s.assertCalls(t, 4)
	})
	t.Run("rejects_malformed_prs_without_partial_results", func(t *testing.T) {
		for name, bad := range invalidPRFields(8) {
			t.Run(name, func(t *testing.T) {
				s := newChecksReviewServer(t, openScanStep(openPR(7, prUpdated, checksHead), bad))
				got, err := newClient(t, s.Server, 0).ListOpenPullRequests(t.Context(), "acme", "nerv")
				pendingChecksReviewClient(t, s, err)
				if err == nil || len(got) != 0 {
					t.Fatalf("malformed open PR response = %+v, err=%v; want rejection", got, err)
				}
				s.assertCalls(t, 1)
			})
		}
	})
}

func testChecksRollup(t *testing.T) {
	check := func(id int64, name, status, conclusion string) string {
		return checkWire(id, name, status, conclusion, checksHead)
	}
	failed, passed := check(1, "unit-test", "completed", "failure"), check(2, "unit-test", "COMPLETED", "SUCCESS")
	for _, tc := range []struct {
		name, body, conclusion         string
		total, passed, failed, pending int
	}{
		{"rerun_overrides_failure", checkList(failed, passed), "success", 1, 1, 0, 0},
		{"highest_id_wins_even_if_first", checkList(passed, failed), "success", 1, 1, 0, 0},
		{"newer_failure_wins_forward", checkList(check(100, "unit-test", "completed", "success"), check(101, "unit-test", "completed", "failure")), "failure", 1, 0, 1, 0},
		{"newer_failure_wins_reverse", checkList(check(101, "unit-test", "completed", "failure"), check(100, "unit-test", "completed", "success")), "failure", 1, 0, 1, 0},
		{"timed_out_is_not_passing", checkList(check(100, "unit-test", "completed", "success"), check(101, "unit-test", "completed", "timed_out")), "failure", 1, 0, 1, 0},
		{"trimmed_name_is_same_check", checkList(failed, check(2, " unit-test ", "completed", "success")), "success", 1, 1, 0, 0},
		{"empty_names_are_independent", checkList(check(1, "", "completed", "failure"), check(2, "", "completed", "success")), "failure", 2, 1, 1, 0},
		{"blank_name_is_also_unnamed", checkList(check(1, "", "completed", "failure"), check(2, " \t", "completed", "success")), "failure", 2, 1, 1, 0},
		{"zero_checks", checkList(), "pending", 0, 0, 0, 0},
		{"pending_overrides_failure", checkList(failed, check(2, "integration", "in_progress", "")), "pending", 2, 0, 1, 1},
		{"only_passing_conclusions", checkList(passed, check(3, "lint", "completed", "neutral"), check(4, "docs", "completed", "skipped")), "success", 3, 3, 0, 0},
		{"completed_cancelled_fails", checkList(check(1, "unit-test", "completed", "cancelled")), "failure", 1, 0, 1, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := newChecksReviewServer(t, openScanStep(checksReviewPR(7, checksHead)), checksReviewDetail(checksSignal, 7, checksHead, tc.body))
			got := runPoll(t, checksReviewPoller(t, s, checksSignal, ""), "")
			s.assertCalls(t, 2)
			assertChecksPayload(t, prOnlyEvent(t, got), checksPayload{Number: 7, Head: checksHead, Revision: 1,
				Conclusion: tc.conclusion, Total: tc.total, Passed: tc.passed, Failed: tc.failed, Pending: tc.pending})
		})
	}
}

func testReviewVerdict(t *testing.T) {
	a := reviewWire(20, "A", "APPROVED", checksHead, prUpdated)
	b := reviewWire(30, "B", "CHANGES_REQUESTED", oldHead, prUpdated)
	for _, tc := range []struct {
		name, options, body, verdict string
		requested                    int
		reviewers                    []string
	}{
		{"self_approval_case_folded", "", listing(reviewWire(1, "alice", "APPROVED", checksHead, prUpdated)), "PENDING", 0, []string{}},
		{"blank_reviewer", "", listing(reviewWire(1, " \t", "APPROVED", checksHead, prUpdated)), "PENDING", 0, []string{}},
		{"old_head_blocks", "", listing(b, a), "CHANGES_REQUESTED", 1, []string{"a"}},
		{"comment_and_pending_do_not_undo_block", "", listing(a, b, reviewWire(40, "b", "COMMENTED", checksHead, prNewer),
			reviewWire(50, "B", "PENDING", checksHead, prNewer)), "CHANGES_REQUESTED", 1, []string{"a"}},
		{"deduplicated_sorted_independent_reviewers", `,"min_approvals":2`, listing(reviewWire(2, "Z", "APPROVED", checksHead, prOlder), a,
			reviewWire(21, "a", "APPROVED", checksHead, prUpdated)), "APPROVED", 0, []string{"a", "z"}},
		{"duplicate_case_does_not_meet_quorum", `,"min_approvals":2`, listing(a, reviewWire(21, "a", "APPROVED", checksHead, prUpdated)), "PENDING", 0, []string{"a"}},
		{"approval_can_lapse_after_dismissal", "", listing(reviewWire(21, "a", "DISMISSED", checksHead, prUpdated), a), "PENDING", 0, []string{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := newChecksReviewServer(t, openScanStep(checksReviewPR(7, checksHead)), checksReviewDetail(reviewSignal, 7, checksHead, tc.body))
			got := runPoll(t, checksReviewPoller(t, s, reviewSignal, tc.options), "")
			s.assertCalls(t, 2)
			assertReviewPayload(t, prOnlyEvent(t, got), reviewPayload{Number: 7, Head: checksHead, Revision: 1,
				Verdict: tc.verdict, Approvals: len(tc.reviewers), ChangesRequested: tc.requested, Reviewers: tc.reviewers})
		})
	}
	t.Run("push_block_and_dismissal", testReviewPushAndDismissal)
	t.Run("latest_decision_per_reviewer", testReviewLatestDecision)
}

func testReviewPushAndDismissal(t *testing.T) {
	stale := reviewWire(10, "A", "APPROVED", oldHead, prOlder)
	fresh := reviewWire(20, "a", "APPROVED", checksHead, prUpdated)
	block := reviewWire(40, "B", "CHANGES_REQUESTED", oldHead, prUpdated)
	// A newer timestamp wins even with a lower ID; wire order puts the old block last.
	dismiss := reviewWire(30, "b", "DISMISSED", checksHead, prNewer)
	s := newChecksReviewServer(t,
		openScanStep(checksReviewPR(7, oldHead)), checksReviewDetail(reviewSignal, 7, oldHead, listing(stale)),
		openScanStep(checksReviewPR(7, checksHead)), checksReviewDetail(reviewSignal, 7, checksHead, listing(stale)),
		openScanStep(checksReviewPR(7, checksHead)), checksReviewDetail(reviewSignal, 7, checksHead, listing(fresh, stale, block)),
		openScanStep(checksReviewPR(7, checksHead)), checksReviewDetail(reviewSignal, 7, checksHead, listing(dismiss, stale, fresh, block)),
	)
	p := checksReviewPoller(t, s, reviewSignal, "")
	cursor := ""
	for _, want := range []reviewPayload{
		{7, oldHead, "APPROVED", 1, 0, []string{"a"}, 1},
		{7, checksHead, "PENDING", 0, 0, []string{}, 2},
		{7, checksHead, "CHANGES_REQUESTED", 1, 1, []string{"a"}, 3},
		{7, checksHead, "APPROVED", 1, 0, []string{"a"}, 4},
	} {
		got := runPoll(t, p, cursor)
		assertReviewPayload(t, prOnlyEvent(t, got), want)
		cursor = got.NextCursor
	}
	s.assertCalls(t, 8)
}

func testReviewLatestDecision(t *testing.T) {
	firstA := reviewWire(10, "A", "APPROVED", checksHead, prOlder)
	blockA := reviewWire(11, "a", "CHANGES_REQUESTED", checksHead, prUpdated)
	approveB := reviewWire(12, "B", "APPROVED", checksHead, prUpdated)
	approveA := reviewWire(13, "A", "APPROVED", checksHead, prNewer)
	s := newChecksReviewServer(t,
		openScanStep(checksReviewPR(7, checksHead)), checksReviewDetail(reviewSignal, 7, checksHead, listing(firstA, blockA, approveB)),
		openScanStep(checksReviewPR(7, checksHead)), checksReviewDetail(reviewSignal, 7, checksHead, listing(firstA, blockA, approveB, approveA)),
	)
	p := checksReviewPoller(t, s, reviewSignal, "")
	one := runPoll(t, p, "")
	assertReviewPayload(t, prOnlyEvent(t, one), reviewPayload{Number: 7, Head: checksHead, Verdict: "CHANGES_REQUESTED", Approvals: 1, ChangesRequested: 1, Reviewers: []string{"b"}, Revision: 1})
	two := runPoll(t, p, one.NextCursor)
	assertReviewPayload(t, prOnlyEvent(t, two), reviewPayload{Number: 7, Head: checksHead, Verdict: "APPROVED", Approvals: 2, ChangesRequested: 0, Reviewers: []string{"a", "b"}, Revision: 2})
	s.assertCalls(t, 4)
}

func testChecksReviewTruncation(t *testing.T) {
	t.Run("saved_cursor_and_negative_prefix", testChecksReviewTruncationTransition)
	for _, signal := range []string{checksSignal, reviewSignal} {
		t.Run(signal, func(t *testing.T) {
			const pageLimit = 5 // Existing default ClientConfig.MaxPages.
			for _, truncated := range []bool{false, true} {
				t.Run(fmt.Sprintf("next_at_cap_%t", truncated), func(t *testing.T) {
					steps := []checksReviewStep{openScanStep(checksReviewPR(7, checksHead))}
					for page := 1; page <= pageLimit; page++ {
						body := checkList(checkWire(int64(page), fmt.Sprintf("ci-%d", page), "completed", "success", checksHead))
						if signal == reviewSignal {
							body = approvedWire(checksHead)
						}
						step := checksReviewDetail(signal, 7, checksHead, body)
						if page > 1 {
							step.page = page
						}
						if page < pageLimit || truncated {
							step.next = page + 1
						}
						steps = append(steps, step)
					}
					s := newChecksReviewServer(t, steps...)
					got := runPoll(t, checksReviewPoller(t, s, signal, ""), "")
					s.assertCalls(t, pageLimit+1)
					assertChecksReviewPageVerdict(t, signal, prOnlyEvent(t, got), pageLimit, truncated)
				})
			}
		})
	}
}

func testChecksReviewTruncationTransition(t *testing.T) {
	const pageLimit = 5
	for _, signal := range []string{checksSignal, reviewSignal} {
		t.Run(signal, func(t *testing.T) {
			greenPage := eligibleChecksReview(signal, checksHead)
			failurePage := blockedChecksReview(signal, checksHead)
			makePages := func(body string, truncated bool) []checksReviewStep {
				steps := make([]checksReviewStep, 0, pageLimit+1)
				for page := 1; page <= pageLimit; page++ {
					step := checksReviewDetail(signal, 7, checksHead, body)
					if page > 1 {
						step.page = page
					}
					if page < pageLimit || truncated {
						step.next = page + 1
					}
					steps = append(steps, step)
				}
				return steps
			}
			// First publish a complete positive snapshot, then expose the same page rows with a continuation at the cap.
			steps := []checksReviewStep{openScanStep(checksReviewPR(7, checksHead))}
			steps = append(steps, makePages(greenPage, false)...)
			steps = append(steps, openScanStep(checksReviewPR(7, checksHead)))
			steps = append(steps, makePages(greenPage, true)...)
			// A visible negative result still yields a pending verdict when the last allowed page has a continuation.
			steps = append(steps, openScanStep(checksReviewPR(7, checksHead)))
			steps = append(steps, makePages(failurePage, true)...)
			s := newChecksReviewServer(t, steps...)
			p := checksReviewPoller(t, s, signal, "")
			first := runPoll(t, p, "")
			assertChecksReviewRevision(t, first, signal, 7, 1)
			second := runPoll(t, p, first.NextCursor)
			if signal == checksSignal {
				assertChecksPayload(t, prOnlyEvent(t, second), checksPayload{Number: 7, Head: checksHead, Conclusion: "pending", Total: 1, Passed: 1, Revision: 2})
			} else {
				assertReviewPayload(t, prOnlyEvent(t, second), reviewPayload{Number: 7, Head: checksHead, Verdict: "PENDING", Approvals: 1, Reviewers: []string{"a"}, Revision: 2})
			}
			third := runPoll(t, p, second.NextCursor)
			if signal == checksSignal {
				assertChecksPayload(t, prOnlyEvent(t, third), checksPayload{Number: 7, Head: checksHead, Conclusion: "pending", Total: 1, Failed: 1, Revision: 3})
			} else {
				assertReviewPayload(t, prOnlyEvent(t, third), reviewPayload{Number: 7, Head: checksHead, Verdict: "PENDING", ChangesRequested: 1, Reviewers: []string{}, Revision: 3})
			}
			s.assertCalls(t, 3*(pageLimit+1))
		})
	}
}

func assertChecksReviewPageVerdict(t *testing.T, signal string, event protocol.EventEnvelope, pages int, truncated bool) {
	t.Helper()
	if signal == checksSignal {
		want := checksPayload{Number: 7, Head: checksHead, Conclusion: "success", Total: pages, Passed: pages, Revision: 1}
		if truncated {
			want.Conclusion = "pending"
		}
		assertChecksPayload(t, event, want)
		return
	}
	want := reviewPayload{Number: 7, Head: checksHead, Verdict: "APPROVED", Approvals: 1, Reviewers: []string{"a"}, Revision: 1}
	if truncated {
		want.Verdict = "PENDING"
	}
	assertReviewPayload(t, event, want)
}

func eligibleChecksReview(signal, head string) string {
	if signal == checksSignal {
		return greenWire(head)
	}
	return approvedWire(head)
}

func blockedChecksReview(signal, head string) string {
	if signal == checksSignal {
		return checkList(checkWire(1, "unit-test", "completed", "failure", head))
	}
	return listing(reviewWire(1, "A", "CHANGES_REQUESTED", head, prUpdated))
}

func testChecksReviewCursor(t *testing.T) {
	t.Run("signature_fields_transition_independently", testChecksReviewSignatureFields)
	for _, signal := range []string{checksSignal, reviewSignal} {
		t.Run(signal, func(t *testing.T) {
			base := checksReviewDetail(signal, 7, checksHead, eligibleChecksReview(signal, checksHead))
			changed := checksReviewDetail(signal, 7, checksHead, blockedChecksReview(signal, checksHead))
			scan := openScanStep(checksReviewPR(7, checksHead))
			s := newChecksReviewServer(t, scan, base, scan, base, scan, changed,
				openScanStep(checksReviewPR(8, checksHead)), checksReviewDetail(signal, 8, checksHead, base.body))
			p := checksReviewPoller(t, s, signal, "")
			bad, err := p(t.Context(), `{"order":[`)
			assertPRPollFailure(t, bad, err, "")
			s.assertCalls(t, 0)

			first := runPoll(t, p, "")
			before := assertChecksReviewRevision(t, first, signal, 7, 1)
			assertChecksReviewPageVerdict(t, signal, before, 1, false)
			p = checksReviewPoller(t, s, signal, "")
			replay := runPoll(t, p, first.NextCursor)
			if len(replay.Events) != 0 || !reflect.DeepEqual(prReadCursor(t, replay), prReadCursor(t, first)) {
				t.Fatal("unchanged snapshot emitted events or changed the saved cursor after a restart")
			}
			next := runPoll(t, p, replay.NextCursor)
			after := assertChecksReviewRevision(t, next, signal, 7, 2)
			assertBlockedChecksReview(t, signal, after, 2)
			if before.EventID == after.EventID {
				t.Fatal("a new revision reused the old event ID")
			}
			assertChecksReviewFIFO(t, s, signal, prReadCursor(t, next))
			s.assertCalls(t, 8)
		})
	}
}

func testChecksReviewSignatureFields(t *testing.T) {
	for _, signal := range []string{checksSignal, reviewSignal} {
		t.Run(signal, func(t *testing.T) {
			base := eligibleChecksReview(signal, checksHead)
			newHead := eligibleChecksReview(signal, "head-next")
			changed := newHead
			if signal == checksSignal {
				changed = checkList(checkWire(1, "unit-test", "completed", "success", "head-next"), checkWire(2, "lint", "completed", "success", "head-next"))
			} else {
				changed = listing(reviewWire(2, "B", "APPROVED", "head-next", prUpdated))
			}
			step := func(head, body string) []checksReviewStep {
				return []checksReviewStep{openScanStep(checksReviewPR(7, head)), checksReviewDetail(signal, 7, head, body)}
			}
			steps := append(step(checksHead, base), step("head-next", newHead)...)
			steps = append(steps, step("head-next", changed)...)
			steps = append(steps, step("head-next", changed)...)
			s := newChecksReviewServer(t, steps...)
			p := checksReviewPoller(t, s, signal, "")
			one := runPoll(t, p, "")
			two := runPoll(t, p, one.NextCursor)
			three := runPoll(t, p, two.NextCursor)
			replay := runPoll(t, p, three.NextCursor)
			if len(replay.Events) != 0 || !reflect.DeepEqual(prReadCursor(t, replay), prReadCursor(t, three)) {
				t.Fatal("identical signature replay emitted an event or changed the cursor")
			}
			assertChecksReviewRevision(t, one, signal, 7, 1)
			second := assertChecksReviewRevision(t, two, signal, 7, 2)
			third := assertChecksReviewRevision(t, three, signal, 7, 3)
			if signal == checksSignal {
				assertChecksPayload(t, second, checksPayload{Number: 7, Head: "head-next", Conclusion: "success", Total: 1, Passed: 1, Revision: 2})
				assertChecksPayload(t, third, checksPayload{Number: 7, Head: "head-next", Conclusion: "success", Total: 2, Passed: 2, Revision: 3})
			} else {
				assertReviewPayload(t, second, reviewPayload{Number: 7, Head: "head-next", Verdict: "APPROVED", Approvals: 1, Reviewers: []string{"a"}, Revision: 2})
				assertReviewPayload(t, third, reviewPayload{Number: 7, Head: "head-next", Verdict: "APPROVED", Approvals: 1, Reviewers: []string{"b"}, Revision: 3})
			}
			s.assertCalls(t, 8)
		})
	}
}

func assertChecksReviewRevision(t *testing.T, result plugin.PollResult, signal string, number int64, revision uint64) protocol.EventEnvelope {
	t.Helper()
	event := prOnlyEvent(t, result)
	assertChecksReviewEvent(t, event, signal, number)
	payload := prReadJSON[map[string]json.RawMessage](t, event.Payload)
	gotNumber := prReadJSON[int64](t, payload["pr_number"])
	gotRevision := prReadJSON[uint64](t, payload["revision"])
	if gotNumber != number || gotRevision != revision {
		t.Fatalf("event carries PR #%d revision %d; want #%d revision %d", gotNumber, gotRevision, number, revision)
	}
	return event
}

func assertBlockedChecksReview(t *testing.T, signal string, event protocol.EventEnvelope, revision uint64) {
	t.Helper()
	if signal == checksSignal {
		assertChecksPayload(t, event, checksPayload{Number: 7, Head: checksHead, Conclusion: "failure", Total: 1, Failed: 1, Revision: revision})
	} else {
		assertReviewPayload(t, event, reviewPayload{Number: 7, Head: checksHead, Verdict: "CHANGES_REQUESTED", ChangesRequested: 1, Reviewers: []string{}, Revision: revision})
	}
}

func assertChecksReviewFIFO(t *testing.T, s *prScript, signal string, cur prTestCursor) {
	t.Helper()
	const capacity = 4096
	mark := cur.Seen["7"]
	if mark.Rev != 2 || mark.Sig == "" || len(cur.Seen) != 1 || !slices.Equal(cur.Order, []string{"7"}) {
		t.Fatalf("PR #7 update did not preserve a single FIFO entry: %+v", cur)
	}
	for i := 9; i < 8+capacity; i++ {
		key := strconv.Itoa(i)
		cur.Order = append(cur.Order, key)
		cur.Seen[key] = mark
	}
	result := runPoll(t, checksReviewPoller(t, s, signal, ""), prSaveCursor(t, cur))
	assertChecksReviewRevision(t, result, signal, 8, 1)
	got := prReadCursor(t, result)
	delete(cur.Seen, "7")
	cur.Order = append(cur.Order[1:], "8")
	incoming := got.Seen["8"]
	if incoming.Rev != 1 || incoming.Sig == "" {
		t.Fatalf("missing initial watermark for PR #8: %+v", incoming)
	}
	cur.Seen["8"] = incoming
	if len(got.Seen) != capacity || !reflect.DeepEqual(got, cur) {
		t.Fatal("full FIFO did not evict only PR #7 and append PR #8")
	}
}

func testChecksReviewRetry(t *testing.T) {
	for _, signal := range []string{checksSignal, reviewSignal} {
		for _, status := range []int{http.StatusTooManyRequests, http.StatusForbidden} {
			name := strconv.Itoa(status)
			t.Run(signal+"/"+name, func(t *testing.T) {
				initial := openScanStep(checksReviewPR(7, checksHead))
				changed := openScanStep(checksReviewPR(7, checksHead), checksReviewPR(8, oldHead), checksReviewPR(9, "head-nine"))
				ready := checksReviewDetail(signal, 7, checksHead, eligibleChecksReview(signal, checksHead))
				blocked := checksReviewDetail(signal, 7, checksHead, blockedChecksReview(signal, checksHead))
				limited := checksReviewDetail(signal, 8, oldHead, `{"message":"rate limit"}`)
				limited.status = status
				s := newChecksReviewServer(t, initial, ready, changed, blocked, limited, initial, blocked)
				p := checksReviewPoller(t, s, signal, "")
				first := runPoll(t, p, "")
				assertChecksReviewRevision(t, first, signal, 7, 1)
				got, err := p(t.Context(), first.NextCursor)
				assertPRPollFailure(t, got, err, first.NextCursor)
				var rate *gh.RateLimitError
				if !errors.As(err, &rate) || rate.RetryAfter != 6*time.Second || got.RetryAfter != 6*time.Second {
					t.Fatalf("error=%v, retry=%v; want typed RateLimitError with 6s on both results", err, got.RetryAfter)
				}
				s.assertCalls(t, 5) // #9 was not requested after #8 throttled.
				assertChecksReviewRevision(t, runPoll(t, p, first.NextCursor), signal, 7, 2)
				s.assertCalls(t, 7)
			})
		}
	}
	t.Run("open_list_exhausted_quota", func(t *testing.T) {
		step := openScanStep(checksReviewPR(7, checksHead))
		step.status = http.StatusForbidden
		s := newChecksReviewServer(t, step)
		got, err := newClient(t, s.Server, 0).ListOpenPullRequests(t.Context(), "acme", "nerv")
		pendingChecksReviewClient(t, s, err)
		if err == nil || len(got) != 0 {
			t.Fatalf("throttled open list = %+v, err=%v; want no partial result", got, err)
		}
		var rate *gh.RateLimitError
		if !errors.As(err, &rate) || rate.RetryAfter != 6*time.Second {
			t.Fatalf("open-list error = %v; want typed 6s rate limit", err)
		}
		s.assertCalls(t, 1)
	})
}

func testChecksReviewConfig(t *testing.T) {
	for _, tc := range []struct{ signal, attr string }{
		{checksSignal, "max_open_prs"}, {reviewSignal, "max_open_prs"}, {reviewSignal, "min_approvals"},
	} {
		for _, value := range []int{0, -1} {
			t.Run(fmt.Sprintf("%s/%s=%d", tc.signal, tc.attr, value), func(t *testing.T) {
				s := newChecksReviewServer(t)
				p, err := newChecksReviewPoller(t, s, tc.signal, fmt.Sprintf(`,%q:%d`, tc.attr, value))
				if err == nil || p != nil {
					t.Fatalf("factory accepted explicit %s=%d", tc.attr, value)
				}
				s.assertCalls(t, 0)
			})
		}
	}
}

func testChecksReviewRef(t *testing.T) {
	for _, tc := range []struct {
		ref   string
		valid bool
	}{
		{".", false}, {"..", false}, {"../main", false}, {"a..b", false}, {"a/b", false},
		{"", false}, {"%2e", false}, {"main branch", false}, {"主", false}, {strings.Repeat("a", 129), false},
		{"a", true}, {"v1.2_release-main", true}, {strings.Repeat("A", 128), true},
	} {
		t.Run(fmt.Sprintf("%q", tc.ref), func(t *testing.T) {
			err := gh.ValidateRef(tc.ref)
			pendingChecksReviewClient(t, nil, err)
			if (err == nil) != tc.valid {
				t.Fatalf("ValidateRef(%q) error = %v; want accepted=%t", tc.ref, err, tc.valid)
			}
		})
	}
}

func testChecksReviewInvalidInput(t *testing.T) {
	for _, ref := range []string{".", "../main", "a/b", ""} {
		t.Run(fmt.Sprintf("check_ref_%q", ref), func(t *testing.T) {
			s := newChecksReviewServer(t)
			got, _, err := newClient(t, s.Server, 0).ListCheckRunsForRef(t.Context(), "acme", "nerv", ref)
			pendingChecksReviewClient(t, s, err)
			assertChecksReviewListError(t, len(got), err)
			s.assertCalls(t, 0)
		})
	}
	for _, id := range []int64{0, -1} {
		t.Run(fmt.Sprintf("check_id_%d", id), func(t *testing.T) {
			body := checkList(checkWire(7, "valid", "completed", "success", checksHead), checkWire(id, "invalid", "completed", "success", checksHead))
			s := newChecksReviewServer(t, checksReviewDetail(checksSignal, 7, checksHead, body))
			got, _, err := newClient(t, s.Server, 0).ListCheckRunsForRef(t.Context(), "acme", "nerv", checksHead)
			pendingChecksReviewClient(t, s, err)
			assertChecksReviewListError(t, len(got), err)
			s.assertCalls(t, 1)
		})
		t.Run(fmt.Sprintf("review_pr_%d", id), func(t *testing.T) {
			s := newChecksReviewServer(t)
			got, _, err := newClient(t, s.Server, 0).ListPullReviews(t.Context(), "acme", "nerv", id)
			pendingChecksReviewClient(t, s, err)
			assertChecksReviewListError(t, len(got), err)
			s.assertCalls(t, 0)
		})
	}
}

func assertChecksReviewListError(t *testing.T, count int, err error) {
	t.Helper()
	if err == nil || count != 0 {
		t.Fatalf("failed list returned %d rows with error %v; want rejection without partial results", count, err)
	}
	assertNoTokenInError(t, err)
}

func testChecksReviewClientPages(t *testing.T) {
	for _, signal := range []string{checksSignal, reviewSignal} {
		t.Run(signal, func(t *testing.T) {
			t.Run("dto_and_page_budget", func(t *testing.T) { testChecksReviewPageBudget(t, signal) })
			t.Run("cross_origin_link", func(t *testing.T) { testChecksReviewForeignLink(t, signal) })
			t.Run("body_limit", func(t *testing.T) { testChecksReviewBodyLimit(t, signal) })
		})
	}
}

func testChecksReviewPageBudget(t *testing.T, signal string) {
	for _, cap := range []int{1, 2} {
		t.Run(fmt.Sprintf("max_pages_%d", cap), func(t *testing.T) {
			firstBody, secondBody := greenWire(checksHead), checkList(checkWire(2, "lint", "in_progress", "", checksHead))
			if signal == reviewSignal {
				firstBody, secondBody = approvedWire(checksHead), listing(reviewWire(2, "B", "CHANGES_REQUESTED", oldHead, prNewer))
			}
			first := checksReviewDetail(signal, 7, checksHead, firstBody)
			first.next = 2
			steps := []checksReviewStep{first}
			if cap == 2 {
				second := checksReviewDetail(signal, 7, checksHead, secondBody)
				second.page = 2
				steps = append(steps, second)
			}
			s := newChecksReviewServer(t, steps...)
			assertChecksReviewPageDTOs(t, s, signal, cap)
			s.assertCalls(t, int32(cap))
		})
	}
}

func assertChecksReviewPageDTOs(t *testing.T, s *prScript, signal string, cap int) {
	t.Helper()
	client := newClient(t, s.Server, cap)
	if signal == checksSignal {
		got, truncated, err := client.ListCheckRunsForRef(t.Context(), "acme", "nerv", checksHead)
		pendingChecksReviewClient(t, s, err)
		completed := prTime(t, prNewer)
		want := []gh.CheckRun{
			{ID: 1, Name: "unit-test", Status: "completed", Conclusion: "success", HeadSHA: checksHead, CompletedAt: &completed},
			{ID: 2, Name: "lint", Status: "in_progress", HeadSHA: checksHead},
		}
		if err != nil || truncated != (cap == 1) || !reflect.DeepEqual(got, want[:cap]) {
			t.Fatalf("check list = %+v, truncated=%t, err=%v; want %+v and truncated=%t", got, truncated, err, want[:cap], cap == 1)
		}
		return
	}
	got, truncated, err := client.ListPullReviews(t.Context(), "acme", "nerv", 7)
	pendingChecksReviewClient(t, s, err)
	want := []gh.PullReview{
		{ID: 1, UserLogin: "A", State: "APPROVED", CommitID: checksHead, SubmittedAt: prTime(t, prUpdated)},
		{ID: 2, UserLogin: "B", State: "CHANGES_REQUESTED", CommitID: oldHead, SubmittedAt: prTime(t, prNewer)},
	}
	if err != nil || truncated != (cap == 1) || !slices.Equal(got, want[:cap]) {
		t.Fatalf("review list = %+v, truncated=%t, err=%v; want %+v and truncated=%t", got, truncated, err, want[:cap], cap == 1)
	}
}

func checksReviewClientCount(t *testing.T, s *prScript, signal string, cap int) (int, error) {
	t.Helper()
	client := newClient(t, s.Server, cap)
	if signal == checksSignal {
		got, _, err := client.ListCheckRunsForRef(t.Context(), "acme", "nerv", checksHead)
		return len(got), err
	}
	got, _, err := client.ListPullReviews(t.Context(), "acme", "nerv", 7)
	return len(got), err
}

func testChecksReviewForeignLink(t *testing.T, signal string) {
	var foreignCalls atomic.Int32
	foreign := server(t, func(w http.ResponseWriter, _ *http.Request) {
		foreignCalls.Add(1)
		reply(w, http.StatusOK, eligibleChecksReview(signal, checksHead))
	})
	first := checksReviewDetail(signal, 7, checksHead, eligibleChecksReview(signal, checksHead))
	first.link = fmt.Sprintf(`<%s%s?page=2&per_page=100>; rel="next"`, foreign.URL, first.path)
	for _, cap := range []int{1, 2} {
		t.Run(fmt.Sprintf("max_pages_%d", cap), func(t *testing.T) {
			s := newChecksReviewServer(t, first)
			count, err := checksReviewClientCount(t, s, signal, cap)
			pendingChecksReviewClient(t, s, err)
			assertChecksReviewListError(t, count, err)
			s.assertCalls(t, 1)
			if n := foreignCalls.Load(); n != 0 {
				t.Fatalf("cross-origin continuation sent %d requests to the foreign server", n)
			}
		})
	}
}

func testChecksReviewBodyLimit(t *testing.T, signal string) {
	const limit = 4 << 20
	for _, size := range []int{limit, limit + (1 << 20)} {
		t.Run(strconv.Itoa(size), func(t *testing.T) {
			body := eligibleChecksReview(signal, checksHead)
			step := checksReviewDetail(signal, 7, checksHead, body+strings.Repeat(" ", size-len(body)))
			s := newChecksReviewServer(t, step)
			client := s.Client()
			transport := client.Transport
			var seen atomic.Pointer[bodySpy]
			client.Transport = roundTripFunc(func(r *http.Request) (*http.Response, error) {
				resp, err := transport.RoundTrip(r)
				if err == nil {
					spy := &bodySpy{ReadCloser: resp.Body}
					resp.Body = spy
					if !seen.CompareAndSwap(nil, spy) {
						t.Error("expected only one response body")
					}
				}
				return resp, err
			})
			count, err := checksReviewClientCount(t, s, signal, 0)
			pendingChecksReviewClient(t, s, err)
			s.assertCalls(t, 1)
			spy := seen.Load()
			if spy == nil || !spy.closed.Load() {
				t.Fatal("real response body was not observed and closed")
			}
			if size == limit {
				if err != nil || count != 1 || spy.bytes.Load() != limit {
					t.Fatalf("exactly 4 MiB: rows=%d, read=%d, err=%v", count, spy.bytes.Load(), err)
				}
				return
			}
			assertChecksReviewListError(t, count, err)
			if got := spy.bytes.Load(); got != limit+1 {
				t.Fatalf("oversize HTTP body: read %d bytes; want bounded read of %d", got, limit+1)
			}
		})
	}
}

func checksReviewOutputs(signal string) map[string]cty.Type {
	fields := map[string]cty.Type{"pr_number": cty.Number, "head_sha": cty.String, "revision": cty.Number}
	if signal == checksSignal {
		fields["conclusion"] = cty.String
		for _, key := range []string{"total_checks", "passed_checks", "failed_checks", "pending_checks"} {
			fields[key] = cty.Number
		}
	} else {
		fields["verdict"], fields["reviewers"] = cty.String, cty.List(cty.String)
		fields["approvals"], fields["changes_requested"] = cty.Number, cty.Number
	}
	return fields
}

func testChecksReviewSchema(t *testing.T) {
	for _, signal := range []string{checksSignal, reviewSignal} {
		t.Run(signal, func(t *testing.T) {
			s := newChecksReviewServer(t)
			var schema plugin.BlockSchema
			count := 0
			for _, entry := range gh.NewProvider().Schemas() {
				if entry.TypeName == signal {
					schema, count = entry, count+1
				}
			}
			checksReviewPoller(t, s, signal, "")
			if count != 1 || schema.Kind != plugin.KindSignal || schema.Provider != "github" || schema.Execution != spi.ExecutionPureNetworkIO {
				t.Fatalf("unexpected %s schema registration (count=%d): %+v", signal, count, schema)
			}
			for attr, typ := range map[string]cty.Type{"repo": cty.String, "token_ref": cty.String, "base_url": cty.String, "max_open_prs": cty.Number} {
				entry, ok := schema.Attributes[attr]
				required := attr == "repo" || attr == "token_ref"
				if !ok || !entry.Type.Equals(typ) || entry.Required != required || entry.SecretRef != (attr == "token_ref") {
					t.Errorf("unexpected %s attribute %s: %+v", signal, attr, entry)
				}
			}
			entry, minApprovals := schema.Attributes["min_approvals"]
			if (signal == reviewSignal) != minApprovals || (minApprovals && (!entry.Type.Equals(cty.Number) || entry.Required || entry.SecretRef)) {
				t.Errorf("unexpected %s min_approvals attribute: %+v", signal, entry)
			}
			if want := checksReviewOutputs(signal); !maps.EqualFunc(schema.Outputs, want, cty.Type.Equals) {
				t.Errorf("%s outputs = %v; want %v", signal, schema.Outputs, want)
			}
			s.assertCalls(t, 0)
		})
	}
}

func testChecksReviewGate(t *testing.T) {
	row := checksReviewPR(7, checksHead)
	pr := newPRScript(t, prReply{body: listing(row)})
	prEvent := prOnlyEvent(t, runPoll(t, prPoller(t, pr), ""))
	pr.assertCalls(t, 1)
	if got := prReadJSON[prPayload](t, prEvent.Payload); got.Number != 7 || got.HeadSHA != checksHead || got.State != "open" || !slices.Contains(got.Labels, "非关键路径") {
		t.Fatalf("unexpected PR state fixture: %+v", got)
	}
	s := newChecksReviewServer(t,
		openScanStep(row), checksReviewDetail(checksSignal, 7, checksHead, greenWire(checksHead)),
		openScanStep(row), checksReviewDetail(reviewSignal, 7, checksHead, approvedWire(checksHead)))
	checks := checksReviewPoller(t, s, checksSignal, "")
	reviews := checksReviewPoller(t, s, reviewSignal, "")
	checkEvent := prOnlyEvent(t, runPoll(t, checks, ""))
	reviewEvent := prOnlyEvent(t, runPoll(t, reviews, ""))
	s.assertCalls(t, 4)
	assertChecksReviewPageVerdict(t, checksSignal, checkEvent, 1, false)
	assertChecksReviewPageVerdict(t, reviewSignal, reviewEvent, 1, false)
	assertChecksReviewGateOrders(t, [3]protocol.EventEnvelope{prEvent, checkEvent, reviewEvent})
}

func assertChecksReviewGateOrders(t *testing.T, events [3]protocol.EventEnvelope) {
	t.Helper()
	for _, event := range events {
		if event.ResourceKey != events[0].ResourceKey {
			t.Fatalf("gate inputs use different resource keys: %q and %q", events[0].ResourceKey, event.ResourceKey)
		}
	}
	orders := [][3]int{{0, 1, 2}, {0, 2, 1}, {1, 0, 2}, {1, 2, 0}, {2, 0, 1}, {2, 1, 0}}
	var expected gatedomain.GateState
	for i, order := range orders {
		var state gatedomain.GateState
		rises := 0
		for j, index := range order {
			event := events[index]
			var raw map[string]json.RawMessage
			if err := json.Unmarshal(event.Payload, &raw); err != nil {
				t.Fatal(err)
			}
			rev := prReadJSON[uint64](t, raw["revision"])
			obs := gatedomain.SlotObservation{Slot: event.SignalType, Op: gatedomain.OpLatestByRevision, Rev: rev, ValueJSON: event.Payload}
			next, result, err := gatedomain.ApplyObservations(state, []gatedomain.SlotObservation{obs}, checksReviewGateReady, actionClock())
			state = must(t, next, err)
			if state.Conflict || (j < 2 && state.Pins["ready"] == gatedomain.TriTrue) {
				t.Fatalf("order %v after step %d: gate conflicted or became ready without all three signals", order, j)
			}
			if slices.Contains(result.Rising, "ready") {
				rises++
			}
		}
		if rises != 1 || state.Pins["ready"] != gatedomain.TriTrue || len(state.Slots) != 3 {
			t.Fatalf("order %v: gate did not converge to ready with a single rising edge: %+v", order, state)
		}
		if i == 0 {
			expected = state
		} else if !reflect.DeepEqual(state, expected) {
			t.Fatalf("order %v changed the final gate state: %+v", order, state)
		}
	}
}

func checksReviewGateReady(slots map[string]gatedomain.SlotState) gatedomain.DerivedResult {
	ready := gatedomain.TriUnknown
	if len(slots) == 3 {
		var pr prPayload
		var checks checksPayload
		var review reviewPayload
		ready = gatedomain.TriFalse
		if json.Unmarshal(slots[prSignal].ValueJSON, &pr) == nil &&
			json.Unmarshal(slots[checksSignal].ValueJSON, &checks) == nil &&
			json.Unmarshal(slots[reviewSignal].ValueJSON, &review) == nil &&
			pr.State == "open" && pr.HeadSHA != "" && slices.Contains(pr.Labels, "非关键路径") &&
			pr.HeadSHA == checks.Head && pr.HeadSHA == review.Head && checks.Conclusion == "success" && review.Verdict == "APPROVED" {
			ready = gatedomain.TriTrue
		}
	}
	return gatedomain.DerivedResult{Pins: map[string]gatedomain.TriBool{"ready": ready}}
}
