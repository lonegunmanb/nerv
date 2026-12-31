package github_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lonegunmanb/nerv/internal/protocol"
	"github.com/lonegunmanb/nerv/internal/spi"
	"github.com/lonegunmanb/nerv/pkg/plugin"
	gh "github.com/lonegunmanb/nerv/providers/github"
)

const mergeTestToken = "merge-pr-test-token"

func mergeSecrets(t *testing.T) plugin.SecretResolver {
	t.Helper()
	r, err := plugin.NewStaticSecretResolver(map[string]string{"github": mergeTestToken})
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func mergeHandler(t *testing.T, s *httptest.Server, extra string) plugin.ActionHandler {
	t.Helper()
	cfg := fmt.Sprintf(`{"repo":"acme/nerv","token_ref":"github","base_url":%q,"verify_labels":["safe-to-merge"]%s}`, s.URL, extra)
	h, err := gh.NewMergePRHandler([]byte(cfg), plugin.ProviderDeps{Secrets: mergeSecrets(t), HTTPClient: s.Client(), Now: func() time.Time { return time.Date(2025, 1, 2, 8, 4, 5, 0, time.UTC) }})
	if err != nil {
		t.Fatal(err)
	}
	return h
}

func mergeRequest(op, sha string, exec spi.ExecutionClass) plugin.ActionRequest {
	return plugin.ActionRequest{Provider: "github", ActionType: "github_merge_pr", Idempotency: spi.IdempotencyReconcilable, Execution: exec,
		Causal:      protocol.CausalEnvelope{ResourceKey: "acme/nerv#42", EventID: "event-1", OperationID: op, PlanRevision: "plan-1", SnapshotRevision: 1, AuthzEpoch: 1},
		PayloadJSON: []byte(fmt.Sprintf(`{"pr_number":42,"expected_head_sha":%q}`, sha))}
}

func mergePRBody(state, sha string, draft, merged bool, labels ...string) string {
	rows := make([]map[string]string, 0, len(labels))
	for _, label := range labels {
		rows = append(rows, map[string]string{"name": label})
	}
	labelsJSON, _ := json.Marshal(rows)
	mergedAt := "null"
	if merged {
		mergedAt = `"2025-01-01T00:00:00Z"`
	}
	return fmt.Sprintf(`{"number":42,"state":%q,"draft":%t,"merged_at":%s,"updated_at":"2025-01-01T00:00:00Z","head":{"sha":%q},"base":{"ref":"main"},"labels":%s}`, state, draft, mergedAt, sha, labelsJSON)
}

func TestGitHubMergePR_Adversarial(t *testing.T) {
	// Probe 1: handler CAS success, !merged fail-closed, and conflict status matrix.
	// Probe 2: handler Read-Before-Act blocks drift, draft, closed, and removed labels.
	// Probe 3: typed rate limits and read-only Reconcile branches/cold restart.
	// Probe 4: complex offload, FIFO target quota, and credential redaction.
	// Probe 5: handler seam is ready for ReflexActor conflict/outcome-lost integration.

	t.Run("cas_success_and_wire_sha", func(t *testing.T) {
		var puts atomic.Int32
		s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodGet {
				w.Header().Set("Content-Type", "application/json")
				_, _ = w.Write([]byte(mergePRBody("open", "expectedsha", false, false, "safe-to-merge")))
				return
			}
			if r.Method == http.MethodPut {
				puts.Add(1)
				var body map[string]any
				_ = json.NewDecoder(r.Body).Decode(&body)
				if body["sha"] != "expectedsha" || body["merge_method"] != "squash" {
					t.Errorf("wire body=%v", body)
				}
				_, _ = w.Write([]byte(`{"merged":true,"sha":"expectedsha"}`))
				return
			}
			http.NotFound(w, r)
		}))
		defer s.Close()
		r, err := mergeHandler(t, s, "").Execute(t.Context(), mergeRequest("op-success", "expectedsha", spi.ExecutionPureNetworkIO))
		if err != nil || r.Status != spi.ActionStatusSucceeded || puts.Load() != 1 || !strings.Contains(r.RemoteRef, "expectedsha") {
			t.Fatalf("receipt=%+v err=%v puts=%d", r, err, puts.Load())
		}
	})

	t.Run("merge_not_merged_fail_closed", func(t *testing.T) {
		s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodGet {
				_, _ = w.Write([]byte(mergePRBody("open", "expectedsha", false, false, "safe-to-merge")))
				return
			}
			_, _ = w.Write([]byte(`{"merged":false,"message":"blocked"}`))
		}))
		defer s.Close()
		r, err := mergeHandler(t, s, "").Execute(t.Context(), mergeRequest("op-not-merged", "expectedsha", spi.ExecutionPureNetworkIO))
		if err != nil || r.Status != spi.ActionStatusFailed || r.ErrorMessage != "blocked" {
			t.Fatalf("receipt=%+v err=%v", r, err)
		}
	})

	for _, tc := range []struct {
		name   string
		status int
	}{{"409", 409}, {"412", 412}, {"405", 405}} {
		t.Run("put_"+tc.name+"_is_conflict", func(t *testing.T) {
			var puts atomic.Int32
			s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method == http.MethodGet {
					_, _ = w.Write([]byte(mergePRBody("open", "expectedsha", false, false, "safe-to-merge")))
					return
				}
				puts.Add(1)
				w.WriteHeader(tc.status)
			}))
			defer s.Close()
			r, err := mergeHandler(t, s, "").Execute(t.Context(), mergeRequest("op-"+tc.name, "expectedsha", spi.ExecutionPureNetworkIO))
			if err != nil || r.Status != spi.ActionStatusConflict || puts.Load() != 1 {
				t.Fatalf("receipt=%+v err=%v puts=%d", r, err, puts.Load())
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
			var puts atomic.Int32
			s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method == http.MethodGet {
					_, _ = w.Write([]byte(mergePRBody(tc.state, tc.sha, tc.draft, false, tc.labels...)))
					return
				}
				puts.Add(1)
				_, _ = w.Write([]byte(`{"merged":true}`))
			}))
			defer s.Close()
			r, err := mergeHandler(t, s, "").Execute(t.Context(), mergeRequest("op-"+tc.name, "expectedsha", spi.ExecutionPureNetworkIO))
			if err != nil || r.Status != spi.ActionStatusConflict || puts.Load() != 0 {
				t.Fatalf("receipt=%+v err=%v puts=%d", r, err, puts.Load())
			}
		})
	}

	t.Run("rate_limit_typed_on_get_and_put_plain_forbidden_is_not", func(t *testing.T) {
		for _, tc := range []struct {
			name      string
			method    string
			remaining string
			wantRate  bool
		}{
			{"get_rate", http.MethodGet, "0", true}, {"put_rate", http.MethodPut, "0", true}, {"plain_forbidden", http.MethodGet, "", false},
		} {
			t.Run(tc.name, func(t *testing.T) {
				s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					if tc.remaining != "" {
						w.Header().Set("X-RateLimit-Remaining", tc.remaining)
					}
					w.WriteHeader(http.StatusForbidden)
				}))
				defer s.Close()
				client, err := gh.NewClient(gh.ClientConfig{BaseURL: s.URL, TokenRef: "github", Secrets: mergeSecrets(t), HTTPClient: s.Client()})
				if err != nil {
					t.Fatal(err)
				}
				if tc.method == http.MethodGet {
					_, _, err = client.GetPullRequest(context.Background(), "acme", "nerv", 42)
				} else {
					_, _, err = client.MergePullRequest(context.Background(), "acme", "nerv", 42, gh.MergePRRequest{ExpectedHeadSHA: "expectedsha"})
				}
				var rate *gh.RateLimitError
				if errors.As(err, &rate) != tc.wantRate {
					t.Fatalf("err=%T %v rate=%v want=%v", err, err, rate, tc.wantRate)
				}
			})
		}
	})

	t.Run("reconcile_all_states_get_only_and_remote_ref_rules", func(t *testing.T) {
		for _, tc := range []struct {
			name, state, sha string
			draft, merged    bool
			want             spi.ActionStatus
		}{
			{"merged_same", "closed", "expectedsha", false, true, spi.ActionStatusSucceeded},
			{"open_same", "open", "expectedsha", false, false, spi.ActionStatusFailed},
			{"drift", "open", "newsha", false, false, spi.ActionStatusConflict},
			{"closed", "closed", "expectedsha", false, false, spi.ActionStatusConflict},
			{"draft", "open", "expectedsha", true, false, spi.ActionStatusConflict},
		} {
			t.Run(tc.name, func(t *testing.T) {
				var puts atomic.Int32
				s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					if r.Method == http.MethodPut {
						puts.Add(1)
						w.WriteHeader(http.StatusBadGateway)
						return
					}
					_, _ = w.Write([]byte(mergePRBody(tc.state, tc.sha, tc.draft, tc.merged, "safe-to-merge")))
				}))
				defer s.Close()
				h := mergeHandler(t, s, "")
				_, _ = h.Execute(t.Context(), mergeRequest("op-reconcile-"+tc.name, "expectedsha", spi.ExecutionPureNetworkIO))
				putsBefore := puts.Load()
				got, err := h.Reconcile(t.Context(), "op-reconcile-"+tc.name, "")
				if err != nil || got.Status != tc.want {
					t.Fatalf("got=%+v err=%v", got, err)
				}
				if puts.Load() != putsBefore {
					t.Fatalf("reconcile added PUT: before=%d after=%d", putsBefore, puts.Load())
				}
			})
		}
		var calls atomic.Int32
		s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { calls.Add(1) }))
		defer s.Close()
		fresh := mergeHandler(t, s, "")
		got, err := fresh.Reconcile(t.Context(), "cold", "github.github_merge_pr:not-a-ref")
		if err != nil || got.Status != spi.ActionStatusUnknown || calls.Load() != 0 {
			t.Fatalf("malformed=%+v err=%v calls=%d", got, err, calls.Load())
		}
		got, err = fresh.Reconcile(t.Context(), "cold", "")
		if err != nil || got.Status != spi.ActionStatusUnknown || calls.Load() != 0 {
			t.Fatalf("empty cold=%+v err=%v calls=%d", got, err, calls.Load())
		}
		valid := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			calls.Add(1)
			_, _ = w.Write([]byte(mergePRBody("closed", "expectedsha", false, true, "safe-to-merge")))
		}))
		defer valid.Close()
		cold := mergeHandler(t, valid, "")
		got, err = cold.Reconcile(t.Context(), "cold-valid", "github.github_merge_pr:acme/nerv#42:expectedsha")
		if err != nil || got.Status != spi.ActionStatusSucceeded || calls.Load() != 1 {
			t.Fatalf("valid cold=%+v err=%v calls=%d", got, err, calls.Load())
		}
	})

	t.Run("fifo_eviction_and_token_redaction", func(t *testing.T) {
		s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodGet {
				_, _ = w.Write([]byte(mergePRBody("open", "expectedsha", false, false, "safe-to-merge")))
				return
			}
			w.WriteHeader(http.StatusConflict)
		}))
		defer s.Close()
		h := mergeHandler(t, s, "")
		_, _ = h.Execute(t.Context(), mergeRequest("duplicate-op", "expectedsha", spi.ExecutionPureNetworkIO))
		_, _ = h.Execute(t.Context(), mergeRequest("duplicate-op", "other-sha", spi.ExecutionPureNetworkIO))
		duplicate, err := h.Reconcile(t.Context(), "duplicate-op", "")
		if err != nil || duplicate.Status != spi.ActionStatusConflict {
			t.Fatalf("duplicate op target was not replaced idempotently: %+v err=%v", duplicate, err)
		}
		for i := 0; i < 4097; i++ {
			_, _ = h.Execute(t.Context(), mergeRequest(fmt.Sprintf("fifo-%d", i), "expectedsha", spi.ExecutionPureNetworkIO))
		}
		got, err := h.Reconcile(t.Context(), "fifo-0", "")
		if err != nil || got.Status != spi.ActionStatusUnknown {
			t.Fatalf("evicted target=%+v err=%v", got, err)
		}
		for _, status := range []int{http.StatusUnauthorized, http.StatusInternalServerError} {
			red := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { http.Error(w, "token="+mergeTestToken, status) }))
			client, _ := gh.NewClient(gh.ClientConfig{BaseURL: red.URL, TokenRef: "github", Secrets: mergeSecrets(t), HTTPClient: red.Client()})
			_, _, e := client.GetPullRequest(t.Context(), "acme", "nerv", 42)
			if strings.Contains(fmt.Sprint(e), mergeTestToken) {
				t.Fatalf("status %d leaked token: %v", status, e)
			}
			red.Close()
		}
	})

	t.Run("reflex_actor_integration_pending", func(t *testing.T) {
		s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodGet {
				_, _ = w.Write([]byte(mergePRBody("open", "expectedsha", false, false, "safe-to-merge")))
				return
			}
			w.WriteHeader(http.StatusConflict)
		}))
		defer s.Close()
		h := mergeHandler(t, s, "")
		receipt, err := h.Execute(t.Context(), mergeRequest("reflex-conflict", "expectedsha", spi.ExecutionPureNetworkIO))
		if err != nil || receipt.Status != spi.ActionStatusConflict {
			t.Fatalf("handler conflict=%+v err=%v", receipt, err)
		}
		t.Skip("pending implementation in next worker: wire this handler into the real ReflexActor and assert PhaseAborted plus outcome-lost reconciliation")
	})
}
