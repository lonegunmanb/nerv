package github_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/lonegunmanb/nerv/pkg/plugin"
	gh "github.com/lonegunmanb/nerv/providers/github"
)

const mergeTestToken = "merge-pr-test-token"

func mergeTestClient(t *testing.T, server *httptest.Server) *gh.Client {
	t.Helper()
	secrets, err := plugin.NewStaticSecretResolver(map[string]string{"github": mergeTestToken})
	if err != nil {
		t.Fatal(err)
	}
	client, err := gh.NewClient(gh.ClientConfig{BaseURL: server.URL, TokenRef: "github", Secrets: secrets, HTTPClient: server.Client()})
	if err != nil {
		t.Fatal(err)
	}
	return client
}

func mergePRBody(state, sha string, draft, merged bool, labels ...string) string {
	labelRows := make([]map[string]string, 0, len(labels))
	for _, label := range labels {
		labelRows = append(labelRows, map[string]string{"name": label})
	}
	labelJSON, _ := json.Marshal(labelRows)
	mergedAt := "null"
	if merged {
		mergedAt = `"2025-01-01T00:00:00Z"`
	}
	return `{"number":42,"state":"` + state + `","draft":` + boolText(draft) + `,"merged_at":` + mergedAt + `,"updated_at":"2025-01-01T00:00:00Z","head":{"sha":"` + sha + `"},"base":{"ref":"main"},"labels":` + string(labelJSON) + `}`
}

func boolText(v bool) string {
	if v {
		return "true"
	}
	return "false"
}

func TestGitHubMergePR_Adversarial(t *testing.T) {
	// Probe 1: cas_success, cas_status_matrix, merge_not_merged
	// Probe 2: read_before_act_drift, read_before_act_draft, read_before_act_closed, verify_labels_removed, missing_expected_sha
	// Probe 3: rate_limit_priority, reconcile_read_only_branches, reconcile_cold_restart, malformed_remote_ref
	// Probe 4: complex_offload, op_target_fifo, token_redaction
	// Probe 5: reflex_actor_conflict_and_outcome_lost

	t.Run("cas_success_and_merge_outcomes", func(t *testing.T) {
		var puts int
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodGet {
				w.Header().Set("Content-Type", "application/json")
				_, _ = w.Write([]byte(mergePRBody("open", "expectedsha", false, false, "safe-to-merge")))
				return
			}
			if r.Method == http.MethodPut {
				puts++
				var body map[string]any
				_ = json.NewDecoder(r.Body).Decode(&body)
				if body["sha"] != "expectedsha" || body["merge_method"] != "squash" {
					t.Errorf("merge request body = %#v", body)
				}
				w.Header().Set("Content-Type", "application/json")
				_, _ = w.Write([]byte(`{"merged":true,"sha":"expectedsha"}`))
				return
			}
			http.NotFound(w, r)
		}))
		defer server.Close()
		client := mergeTestClient(t, server)
		_, _, readErr := client.GetPullRequest(context.Background(), "acme", "nerv", 42)
		if readErr != nil {
			t.Fatal(readErr)
		}
		_, _, mergeErr := client.MergePullRequest(context.Background(), "acme", "nerv", 42, gh.MergePRRequest{ExpectedHeadSHA: "expectedsha"})
		// PENDING_IMPL: MergePullRequest sends a sha-conditional PUT after the authoritative PR read.
		t.Skip("pending implementation in next worker")
		if mergeErr != nil || puts != 1 {
			t.Fatalf("mergeErr=%v puts=%d", mergeErr, puts)
		}
	})

	for _, tc := range []struct {
		name   string
		status int
	}{{"409", 409}, {"412", 412}, {"405", 405}} {
		t.Run("cas_status_"+tc.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method == http.MethodGet {
					_, _ = w.Write([]byte(mergePRBody("open", "expectedsha", false, false)))
					return
				}
				http.Error(w, "conflict", tc.status)
			}))
			defer server.Close()
			client := mergeTestClient(t, server)
			_, _, readErr := client.GetPullRequest(context.Background(), "acme", "nerv", 42)
			if readErr != nil {
				t.Fatal(readErr)
			}
			_, status, mergeErr := client.MergePullRequest(context.Background(), "acme", "nerv", 42, gh.MergePRRequest{ExpectedHeadSHA: "expectedsha"})
			_ = status
			// PENDING_IMPL: 409, 412, and 405 map to ActionStatusConflict.
			t.Skip("pending implementation in next worker")
			if mergeErr == nil {
				t.Fatal("expected status error")
			}
		})
	}

	for _, tc := range []struct {
		name, state, sha string
		draft            bool
		labels           []string
	}{
		{"head_drift", "open", "newsha", false, []string{"safe-to-merge"}},
		{"draft", "open", "expectedsha", true, []string{"safe-to-merge"}},
		{"closed", "closed", "expectedsha", false, []string{"safe-to-merge"}},
		{"verify_label_removed", "open", "expectedsha", false, nil},
	} {
		t.Run("read_before_act_"+tc.name, func(t *testing.T) {
			var puts int
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method == http.MethodGet {
					_, _ = w.Write([]byte(mergePRBody(tc.state, tc.sha, tc.draft, false, tc.labels...)))
					return
				}
				if r.Method == http.MethodPut {
					puts++
					_, _ = w.Write([]byte(`{"merged":true}`))
					return
				}
				http.NotFound(w, r)
			}))
			defer server.Close()
			client := mergeTestClient(t, server)
			_, _, readErr := client.GetPullRequest(context.Background(), "acme", "nerv", 42)
			if readErr != nil {
				t.Fatal(readErr)
			}
			_, _, mergeErr := client.MergePullRequest(context.Background(), "acme", "nerv", 42, gh.MergePRRequest{ExpectedHeadSHA: "expectedsha"})
			// PENDING_IMPL: Read-Before-Act returns Conflict and issues zero PUTs for stale PR state or removed verify_labels.
			t.Skip("pending implementation in next worker")
			if mergeErr == nil || puts != 0 {
				t.Fatalf("mergeErr=%v puts=%d", mergeErr, puts)
			}
		})
	}

	t.Run("merge_not_merged_fail_closed", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodGet {
				_, _ = w.Write([]byte(mergePRBody("open", "expectedsha", false, false)))
				return
			}
			_, _ = w.Write([]byte(`{"merged":false,"message":"blocked"}`))
		}))
		defer server.Close()
		client := mergeTestClient(t, server)
		_, _, readErr := client.GetPullRequest(context.Background(), "acme", "nerv", 42)
		if readErr != nil {
			t.Fatal(readErr)
		}
		result, _, mergeErr := client.MergePullRequest(context.Background(), "acme", "nerv", 42, gh.MergePRRequest{ExpectedHeadSHA: "expectedsha"})
		// PENDING_IMPL: HTTP 200 with merged=false becomes ActionStatusFailed and preserves message.
		t.Skip("pending implementation in next worker")
		if mergeErr != nil || result.Merged {
			t.Fatalf("result=%+v err=%v", result, mergeErr)
		}
	})

	t.Run("rate_limit_priority", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("X-RateLimit-Remaining", "0")
			http.Error(w, "rate limited", http.StatusForbidden)
		}))
		defer server.Close()
		client := mergeTestClient(t, server)
		_, status, err := client.GetPullRequest(context.Background(), "acme", "nerv", 42)
		// PENDING_IMPL: 403 with remaining=0 yields *RateLimitError before ordinary forbidden handling.
		t.Skip("pending implementation in next worker")
		if status != http.StatusForbidden || err == nil || !strings.Contains(err.Error(), "rate limited") {
			t.Fatalf("status=%d err=%v", status, err)
		}
	})

	t.Run("read_only_reconcile_and_malformed_remote_ref", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method != http.MethodGet {
				t.Errorf("unexpected write: %s %s", r.Method, r.URL.Path)
			}
			_, _ = w.Write([]byte(mergePRBody("open", "expectedsha", false, false)))
		}))
		defer server.Close()
		secrets, err := plugin.NewStaticSecretResolver(map[string]string{"github": mergeTestToken})
		if err != nil {
			t.Fatal(err)
		}
		_, actionErr := gh.NewProvider().NewActionHandler("github_merge_pr", []byte(`{"repo":"acme/nerv","token_ref":"github","base_url":"`+server.URL+`"}`), plugin.ProviderDeps{Secrets: secrets, HTTPClient: server.Client()})
		// PENDING_IMPL: Reconcile performs GET-only state inspection; malformed non-empty remoteRef returns Unknown without fallback.
		t.Skip("pending implementation in next worker")
		if actionErr != nil {
			t.Fatal(actionErr)
		}
	})

	t.Run("missing_sha_and_bad_method_fail_closed", func(t *testing.T) {
		calls := 0
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { calls++; http.NotFound(w, r) }))
		defer server.Close()
		client := mergeTestClient(t, server)
		_, _, missingErr := client.MergePullRequest(context.Background(), "acme", "nerv", 42, gh.MergePRRequest{})
		_, _, methodErr := client.MergePullRequest(context.Background(), "acme", "nerv", 42, gh.MergePRRequest{ExpectedHeadSHA: "expectedsha", MergeMethod: "force"})
		// PENDING_IMPL: invalid SHA and merge method fail before any network request.
		t.Skip("pending implementation in next worker")
		if missingErr == nil || methodErr == nil || calls != 0 {
			t.Fatalf("missing=%v method=%v calls=%d", missingErr, methodErr, calls)
		}
	})

	t.Run("provider_action_route_pending", func(t *testing.T) {
		secrets, err := plugin.NewStaticSecretResolver(map[string]string{"github": mergeTestToken})
		if err != nil {
			t.Fatal(err)
		}
		_, triggerErr := gh.NewProvider().NewActionHandler("github_merge_pr", []byte(`{"repo":"acme/nerv","token_ref":"github"}`), plugin.ProviderDeps{Secrets: secrets})
		// PENDING_IMPL: github_merge_pr is registered and constructs a reconcilable action handler.
		t.Skip("pending implementation in next worker")
		if triggerErr != nil {
			t.Fatal(triggerErr)
		}
	})
}
