package github_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lonegunmanb/nerv/contracts/actors"
	"github.com/lonegunmanb/nerv/internal/actor/gen/reflex"
	"github.com/lonegunmanb/nerv/internal/actor/reflex/domain"
	"github.com/lonegunmanb/nerv/internal/actorrt"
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
	// Probe 5: real ReflexActor converges conflict to ABORTED and outcome-lost reconcile to SUCCEEDED.

	t.Run("cas_success_and_wire_sha", func(t *testing.T) {
		var puts atomic.Int32
		var mu sync.Mutex
		var sequence []string
		s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			mu.Lock()
			sequence = append(sequence, r.Method+" "+r.URL.Path)
			mu.Unlock()
			if r.Method == http.MethodGet {
				if r.URL.Path != "/repos/acme/nerv/pulls/42" {
					t.Errorf("GET path=%q", r.URL.Path)
				}
				w.Header().Set("Content-Type", "application/json")
				_, _ = w.Write([]byte(mergePRBody("open", "expectedsha", false, false, "safe-to-merge")))
				return
			}
			if r.Method == http.MethodPut {
				puts.Add(1)
				if r.URL.Path != "/repos/acme/nerv/pulls/42/merge" {
					t.Errorf("PUT path=%q", r.URL.Path)
				}
				var body map[string]any
				_ = json.NewDecoder(r.Body).Decode(&body)
				if body["sha"] != "expectedsha" || body["merge_method"] != "squash" {
					t.Errorf("wire body=%v", body)
				}
				_, _ = w.Write([]byte(`{"merged":true,"sha":"merge-result-sha"}`))
				return
			}
			http.NotFound(w, r)
		}))
		defer s.Close()
		r, err := mergeHandler(t, s, "").Execute(t.Context(), mergeRequest("op-success", "expectedsha", spi.ExecutionPureNetworkIO))
		wantRef := "github.github_merge_pr:acme/nerv#42:expectedsha"
		if err != nil || r.Status != spi.ActionStatusSucceeded || puts.Load() != 1 || r.RemoteRef != wantRef {
			t.Fatalf("receipt=%+v err=%v puts=%d", r, err, puts.Load())
		}
		mu.Lock()
		defer mu.Unlock()
		if len(sequence) != 2 || sequence[0] != "GET /repos/acme/nerv/pulls/42" || sequence[1] != "PUT /repos/acme/nerv/pulls/42/merge" {
			t.Fatalf("request sequence=%v", sequence)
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

	t.Run("merge_refusal_redacts_put_credential", func(t *testing.T) {
		var received atomic.Value
		s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodGet {
				_, _ = w.Write([]byte(mergePRBody("open", "expectedsha", false, false, "safe-to-merge")))
				return
			}
			auth := r.Header.Get("Authorization")
			received.Store(strings.TrimPrefix(auth, "Bearer "))
			_, _ = fmt.Fprintf(w, `{"merged":false,"message":"blocked because %s"}`, auth)
		}))
		defer s.Close()
		r, err := mergeHandler(t, s, "").Execute(t.Context(), mergeRequest("op-refusal-redact", "expectedsha", spi.ExecutionPureNetworkIO))
		if err != nil || r.Status != spi.ActionStatusFailed {
			t.Fatalf("receipt=%+v err=%v", r, err)
		}
		if !strings.Contains(r.ErrorMessage, "blocked") {
			t.Fatalf("refusal message lost: %q", r.ErrorMessage)
		}
		token, _ := received.Load().(string)
		if token != mergeTestToken {
			t.Fatalf("PUT bearer=%q", token)
		}
		if strings.Contains(r.ErrorMessage, token) || strings.Contains(r.ErrorMessage, mergeTestToken) {
			t.Fatalf("refusal leaked credential: %q", r.ErrorMessage)
		}
	})

	t.Run("merge_refusal_redacts_credential_after_rotation", func(t *testing.T) {
		const rotatedToken = "rotated-merge-token"
		resolver := &rotatingSecretResolver{tokens: []string{mergeTestToken, rotatedToken, "post-rotation-token"}}
		s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodGet {
				_, _ = w.Write([]byte(mergePRBody("open", "expectedsha", false, false, "safe-to-merge")))
				return
			}
			auth := r.Header.Get("Authorization")
			_, _ = fmt.Fprintf(w, `{"merged":false,"message":"blocked %s"}`, auth)
		}))
		defer s.Close()
		cfg := fmt.Sprintf(`{"repo":"acme/nerv","token_ref":"github","base_url":%q,"verify_labels":["safe-to-merge"]}`, s.URL)
		h, err := gh.NewMergePRHandler([]byte(cfg), plugin.ProviderDeps{Secrets: resolver, HTTPClient: s.Client(), Now: func() time.Time { return time.Date(2025, 1, 2, 8, 4, 5, 0, time.UTC) }})
		if err != nil {
			t.Fatal(err)
		}
		r, err := h.Execute(t.Context(), mergeRequest("op-rotated", "expectedsha", spi.ExecutionPureNetworkIO))
		if err != nil || r.Status != spi.ActionStatusFailed || !strings.Contains(r.ErrorMessage, "blocked") {
			t.Fatalf("receipt=%+v err=%v", r, err)
		}
		if strings.Contains(r.ErrorMessage, rotatedToken) || strings.Contains(r.ErrorMessage, mergeTestToken) || strings.Contains(r.ErrorMessage, "post-rotation-token") {
			t.Fatalf("rotated refusal leaked credential: %q", r.ErrorMessage)
		}
		if resolver.callCount() != 2 {
			t.Fatalf("secret resolved %d times, want 2 (GET and PUT)", resolver.callCount())
		}
	})

	t.Run("merge_put_errors_redact_credential", func(t *testing.T) {
		for _, status := range []int{http.StatusUnauthorized, http.StatusInternalServerError} {
			t.Run(fmt.Sprintf("put_%d", status), func(t *testing.T) {
				var received atomic.Value
				s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					if r.Method == http.MethodGet {
						_, _ = w.Write([]byte(mergePRBody("open", "expectedsha", false, false, "safe-to-merge")))
						return
					}
					auth := r.Header.Get("Authorization")
					received.Store(strings.TrimPrefix(auth, "Bearer "))
					http.Error(w, "upstream diagnostic: "+auth, status)
				}))
				defer s.Close()
				r, err := mergeHandler(t, s, "").Execute(t.Context(), mergeRequest(fmt.Sprintf("op-put-err-%d", status), "expectedsha", spi.ExecutionPureNetworkIO))
				token, _ := received.Load().(string)
				if token != mergeTestToken {
					t.Fatalf("PUT bearer=%q", token)
				}
				if strings.Contains(r.ErrorMessage, token) {
					t.Fatalf("status %d leaked credential in receipt: %+v", status, r)
				}
				for current := err; current != nil; current = errors.Unwrap(current) {
					if strings.Contains(current.Error(), token) {
						t.Fatalf("status %d leaked credential in error chain: %v", status, current)
					}
				}
				if err != nil && strings.Contains(err.Error(), token) {
					t.Fatalf("status %d leaked credential: %v", status, err)
				}
				if status == http.StatusUnauthorized {
					if err != nil || r.Status != spi.ActionStatusFailed {
						t.Fatalf("401 receipt=%+v err=%v", r, err)
					}
				} else if err == nil || r.Status != spi.ActionStatusUnknown {
					t.Fatalf("500 receipt=%+v err=%v", r, err)
				}
			})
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

	t.Run("invalid_payload_and_config_fail_closed_without_http", func(t *testing.T) {
		var calls atomic.Int32
		s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { calls.Add(1) }))
		defer s.Close()
		h := mergeHandler(t, s, "")
		r, err := h.Execute(t.Context(), mergeRequest("op-missing-sha", "", spi.ExecutionPureNetworkIO))
		if err != nil || r.Status != spi.ActionStatusFailed || r.ErrorMessage == "" || calls.Load() != 0 {
			t.Fatalf("missing sha receipt=%+v err=%v calls=%d", r, err, calls.Load())
		}
		invalid := mergeRequest("op-invalid-method", "expectedsha", spi.ExecutionPureNetworkIO)
		invalid.PayloadJSON = []byte(`{"pr_number":42,"expected_head_sha":"expectedsha","merge_method":"force"}`)
		r, err = h.Execute(t.Context(), invalid)
		if err != nil || r.Status != spi.ActionStatusFailed || r.ErrorMessage == "" || calls.Load() != 0 {
			t.Fatalf("invalid method receipt=%+v err=%v calls=%d", r, err, calls.Load())
		}
		if _, err := gh.NewMergePRHandler([]byte(`{"repo":"acme/nerv","token_ref":"github","merge_method":"force"}`), plugin.ProviderDeps{Secrets: mergeSecrets(t)}); err == nil {
			t.Fatal("invalid config merge_method was accepted")
		}
		if calls.Load() != 0 {
			t.Fatalf("validation made HTTP calls: %d", calls.Load())
		}
	})

	t.Run("client_validation_fails_closed_without_http", func(t *testing.T) {
		var calls atomic.Int32
		s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			calls.Add(1)
			w.WriteHeader(http.StatusInternalServerError)
		}))
		defer s.Close()
		client, err := gh.NewClient(gh.ClientConfig{BaseURL: s.URL, TokenRef: "github", Secrets: mergeSecrets(t), HTTPClient: s.Client()})
		if err != nil {
			t.Fatal(err)
		}
		if _, _, err := client.MergePullRequest(t.Context(), "acme", "nerv", 42, gh.MergePRRequest{}); err == nil {
			t.Fatal("MergePullRequest accepted a missing expected_head_sha")
		}
		if _, _, err := client.MergePullRequest(t.Context(), "acme", "nerv", 42, gh.MergePRRequest{ExpectedHeadSHA: "expectedsha", MergeMethod: "force"}); err == nil {
			t.Fatal("MergePullRequest accepted an invalid merge_method")
		}
		if calls.Load() != 0 {
			t.Fatalf("client validation made HTTP calls: %d", calls.Load())
		}
	})

	t.Run("provider_action_route", func(t *testing.T) {
		s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodGet {
				_, _ = w.Write([]byte(mergePRBody("closed", "expectedsha", false, true, "safe-to-merge")))
				return
			}
			w.WriteHeader(http.StatusInternalServerError)
		}))
		defer s.Close()
		cfg := fmt.Sprintf(`{"repo":"acme/nerv","token_ref":"github","base_url":%q,"verify_labels":["safe-to-merge"]}`, s.URL)
		h, err := gh.NewProvider().NewActionHandler("github_merge_pr", []byte(cfg), plugin.ProviderDeps{Secrets: mergeSecrets(t), HTTPClient: s.Client(), Now: func() time.Time { return time.Date(2025, 1, 2, 8, 4, 5, 0, time.UTC) }})
		if err != nil {
			t.Fatalf("provider route: %v", err)
		}
		r, err := h.Execute(t.Context(), mergeRequest("op-provider-route", "expectedsha", spi.ExecutionPureNetworkIO))
		if err != nil || r.Status != spi.ActionStatusSucceeded {
			t.Fatalf("provider route receipt=%+v err=%v", r, err)
		}
	})

	t.Run("production_plan_verify_labels_wire", func(t *testing.T) {
		var gets, puts atomic.Int32
		var labelPresent atomic.Bool
		labelPresent.Store(true)
		s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch r.Method {
			case http.MethodGet:
				gets.Add(1)
				if r.URL.Path != "/repos/acme/nerv/pulls/42" {
					t.Errorf("GET path=%q", r.URL.Path)
				}
				if labelPresent.Load() {
					_, _ = w.Write([]byte(mergePRBody("open", "expectedsha", false, false, "非关键路径")))
				} else {
					_, _ = w.Write([]byte(mergePRBody("open", "expectedsha", false, false)))
				}
			case http.MethodPut:
				puts.Add(1)
				if r.URL.Path != "/repos/acme/nerv/pulls/42/merge" {
					t.Errorf("PUT path=%q", r.URL.Path)
				}
				var body map[string]any
				_ = json.NewDecoder(r.Body).Decode(&body)
				if body["sha"] != "expectedsha" {
					t.Errorf("wire body=%v", body)
				}
				_, _ = w.Write([]byte(`{"merged":true,"sha":"merge-result-sha"}`))
			default:
				http.NotFound(w, r)
			}
		}))
		defer s.Close()
		// Mirror the production plan loader: compiled attributes are marshaled
		// from map[string]string, so the literal HCL list arrives as a string.
		raw, err := json.Marshal(map[string]string{
			"repo":          "acme/nerv",
			"token_ref":     "github",
			"base_url":      s.URL,
			"verify_labels": `["非关键路径"]`,
		})
		if err != nil {
			t.Fatal(err)
		}
		h, err := gh.NewProvider().NewActionHandler("github_merge_pr", raw, plugin.ProviderDeps{
			Secrets:    mergeSecrets(t),
			HTTPClient: s.Client(),
			Now:        func() time.Time { return time.Date(2025, 1, 2, 8, 4, 5, 0, time.UTC) },
		})
		if err != nil {
			t.Fatalf("production config rejected: %v", err)
		}
		r, err := h.Execute(t.Context(), mergeRequest("op-plan-label", "expectedsha", spi.ExecutionPureNetworkIO))
		if err != nil || r.Status != spi.ActionStatusSucceeded || gets.Load() != 1 || puts.Load() != 1 {
			t.Fatalf("labeled merge receipt=%+v err=%v gets=%d puts=%d", r, err, gets.Load(), puts.Load())
		}
		labelPresent.Store(false)
		r, err = h.Execute(t.Context(), mergeRequest("op-plan-label-removed", "expectedsha", spi.ExecutionPureNetworkIO))
		if err != nil || r.Status != spi.ActionStatusConflict || gets.Load() != 2 || puts.Load() != 1 {
			t.Fatalf("removed-label merge receipt=%+v err=%v gets=%d puts=%d", r, err, gets.Load(), puts.Load())
		}
		for _, unreadable := range []string{`local.labels`, `["${local.label}"]`, `["a"`} {
			raw, err := json.Marshal(map[string]string{
				"repo":          "acme/nerv",
				"token_ref":     "github",
				"base_url":      s.URL,
				"verify_labels": unreadable,
			})
			if err != nil {
				t.Fatal(err)
			}
			if _, err := gh.NewProvider().NewActionHandler("github_merge_pr", raw, plugin.ProviderDeps{Secrets: mergeSecrets(t), HTTPClient: s.Client()}); err == nil {
				t.Fatalf("unreadable verify_labels %q was accepted", unreadable)
			}
		}
	})

	t.Run("empty_payload_verify_labels_uses_block_default", func(t *testing.T) {
		var puts atomic.Int32
		s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodGet {
				_, _ = w.Write([]byte(mergePRBody("open", "expectedsha", false, false)))
				return
			}
			puts.Add(1)
			_, _ = w.Write([]byte(`{"merged":true}`))
		}))
		defer s.Close()
		req := mergeRequest("op-label-fallback", "expectedsha", spi.ExecutionPureNetworkIO)
		req.PayloadJSON = []byte(`{"pr_number":42,"expected_head_sha":"expectedsha","verify_labels":[]}`)
		r, err := mergeHandler(t, s, "").Execute(t.Context(), req)
		if err != nil || r.Status != spi.ActionStatusConflict || puts.Load() != 0 {
			t.Fatalf("receipt=%+v err=%v puts=%d", r, err, puts.Load())
		}
	})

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

	t.Run("handler_rate_limit_priority_and_plain_forbidden", func(t *testing.T) {
		t.Run("get_rate_limit", func(t *testing.T) {
			s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("X-RateLimit-Remaining", "0")
				w.WriteHeader(http.StatusForbidden)
			}))
			defer s.Close()
			r, err := mergeHandler(t, s, "").Execute(t.Context(), mergeRequest("op-get-rate", "expectedsha", spi.ExecutionPureNetworkIO))
			var rate *gh.RateLimitError
			if !errors.As(err, &rate) || r.Status != spi.ActionStatusUnknown {
				t.Fatalf("receipt=%+v err=%v", r, err)
			}
		})
		t.Run("put_rate_limit", func(t *testing.T) {
			s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method == http.MethodGet {
					_, _ = w.Write([]byte(mergePRBody("open", "expectedsha", false, false, "safe-to-merge")))
					return
				}
				w.Header().Set("X-RateLimit-Remaining", "0")
				w.WriteHeader(http.StatusForbidden)
			}))
			defer s.Close()
			r, err := mergeHandler(t, s, "").Execute(t.Context(), mergeRequest("op-put-rate", "expectedsha", spi.ExecutionPureNetworkIO))
			var rate *gh.RateLimitError
			if !errors.As(err, &rate) || r.Status != spi.ActionStatusUnknown {
				t.Fatalf("receipt=%+v err=%v", r, err)
			}
		})
		t.Run("plain_forbidden_execute", func(t *testing.T) {
			var puts atomic.Int32
			s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method == http.MethodPut {
					puts.Add(1)
				}
				w.WriteHeader(http.StatusForbidden)
			}))
			defer s.Close()
			r, err := mergeHandler(t, s, "").Execute(t.Context(), mergeRequest("op-plain-403", "expectedsha", spi.ExecutionPureNetworkIO))
			if err != nil || r.Status != spi.ActionStatusFailed || puts.Load() != 0 {
				t.Fatalf("receipt=%+v err=%v puts=%d", r, err, puts.Load())
			}
		})
		t.Run("plain_forbidden_reconcile", func(t *testing.T) {
			var calls atomic.Int32
			s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				calls.Add(1)
				w.WriteHeader(http.StatusForbidden)
			}))
			defer s.Close()
			r, err := mergeHandler(t, s, "").Reconcile(t.Context(), "op-reconcile-403", "github.github_merge_pr:acme/nerv#42:expectedsha")
			if err != nil || r.Status != spi.ActionStatusUnknown || calls.Load() != 1 {
				t.Fatalf("receipt=%+v err=%v calls=%d", r, err, calls.Load())
			}
		})
		t.Run("reconcile_rate_limit_and_5xx_are_errors", func(t *testing.T) {
			for _, tc := range []struct {
				name   string
				status int
				rate   bool
			}{
				{"rate_limit", http.StatusForbidden, true},
				{"bad_gateway", http.StatusBadGateway, false},
			} {
				t.Run(tc.name, func(t *testing.T) {
					s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
						if tc.rate {
							w.Header().Set("X-RateLimit-Remaining", "0")
						}
						w.WriteHeader(tc.status)
					}))
					defer s.Close()
					r, err := mergeHandler(t, s, "").Reconcile(t.Context(), "op-reconcile-err", "github.github_merge_pr:acme/nerv#42:expectedsha")
					if err == nil || r.Status != spi.ActionStatusUnknown {
						t.Fatalf("receipt=%+v err=%v", r, err)
					}
					if tc.rate {
						var rate *gh.RateLimitError
						if !errors.As(err, &rate) {
							t.Fatalf("err=%T %v, want RateLimitError", err, err)
						}
					}
				})
			}
		})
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
				var gets, puts atomic.Int32
				var lost atomic.Bool
				s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					if r.Method == http.MethodPut {
						puts.Add(1)
						lost.Store(true)
						w.WriteHeader(http.StatusBadGateway)
						return
					}
					gets.Add(1)
					if lost.Load() {
						_, _ = w.Write([]byte(mergePRBody(tc.state, tc.sha, tc.draft, tc.merged, "safe-to-merge")))
						return
					}
					_, _ = w.Write([]byte(mergePRBody("open", "expectedsha", false, false, "safe-to-merge")))
				}))
				defer s.Close()
				h := mergeHandler(t, s, "")
				opID := "op-reconcile-" + tc.name
				execReceipt, err := h.Execute(t.Context(), mergeRequest(opID, "expectedsha", spi.ExecutionPureNetworkIO))
				if err == nil || execReceipt.Status != spi.ActionStatusUnknown || gets.Load() != 1 || puts.Load() != 1 {
					t.Fatalf("execute receipt=%+v err=%v gets=%d puts=%d", execReceipt, err, gets.Load(), puts.Load())
				}
				malformed, err := h.Reconcile(t.Context(), opID, "github.github_merge_pr:not-a-ref")
				if err != nil || malformed.Status != spi.ActionStatusUnknown || gets.Load() != 1 || puts.Load() != 1 {
					t.Fatalf("malformed live ref=%+v err=%v gets=%d puts=%d", malformed, err, gets.Load(), puts.Load())
				}
				got, err := h.Reconcile(t.Context(), opID, "")
				if err != nil || got.Status != tc.want {
					t.Fatalf("got=%+v err=%v", got, err)
				}
				if gets.Load() != 2 || puts.Load() != 1 {
					t.Fatalf("reconcile HTTP gets=%d puts=%d, want 2 and 1", gets.Load(), puts.Load())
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

	t.Run("fifo_eviction_boundary", func(t *testing.T) {
		var gets atomic.Int32
		s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodGet {
				gets.Add(1)
				_, _ = w.Write([]byte(mergePRBody("closed", "expectedsha", false, true, "safe-to-merge")))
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
		for i := 1; i <= 4096; i++ {
			_, _ = h.Execute(t.Context(), mergeRequest(fmt.Sprintf("op-%d", i), "expectedsha", spi.ExecutionPureNetworkIO))
		}
		for _, id := range []string{"op-1", "op-2"} {
			before := gets.Load()
			got, err := h.Reconcile(t.Context(), id, "")
			if err != nil || got.Status != spi.ActionStatusSucceeded || gets.Load() != before+1 {
				t.Fatalf("boundary target %s=%+v err=%v gets=%d before=%d", id, got, err, gets.Load(), before)
			}
		}
		_, _ = h.Execute(t.Context(), mergeRequest("op-1", "expectedsha", spi.ExecutionPureNetworkIO))
		_, _ = h.Execute(t.Context(), mergeRequest("op-4097", "expectedsha", spi.ExecutionPureNetworkIO))
		before := gets.Load()
		evicted, err := h.Reconcile(t.Context(), "op-1", "")
		if err != nil || evicted.Status != spi.ActionStatusUnknown || gets.Load() != before {
			t.Fatalf("evicted target=%+v err=%v gets=%d before=%d", evicted, err, gets.Load(), before)
		}
		for _, id := range []string{"op-2", "op-4097"} {
			before := gets.Load()
			got, err := h.Reconcile(t.Context(), id, "")
			if err != nil || got.Status != spi.ActionStatusSucceeded || gets.Load() != before+1 {
				t.Fatalf("surviving target %s=%+v err=%v gets=%d before=%d", id, got, err, gets.Load(), before)
			}
		}
	})

	t.Run("token_redaction", func(t *testing.T) {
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

	t.Run("complex_offload_fails_closed_without_http", func(t *testing.T) {
		var calls atomic.Int32
		s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { calls.Add(1) }))
		defer s.Close()
		r, err := mergeHandler(t, s, "").Execute(t.Context(), mergeRequest("op-offload", "expectedsha", spi.ExecutionComplexOffload))
		if !errors.Is(err, spi.ErrNibRequired) || calls.Load() != 0 {
			t.Fatalf("receipt=%+v err=%v calls=%d", r, err, calls.Load())
		}
	})

	t.Run("invalid_payload_manual_review_no_http", func(t *testing.T) {
		for _, tc := range []struct {
			name    string
			payload string
			wantMsg string
		}{
			{"absent_expected_head_sha", `{"pr_number":42}`, "expected_head_sha"},
			{"empty_expected_head_sha", `{"pr_number":42,"expected_head_sha":""}`, "expected_head_sha"},
			{"invalid_merge_method", `{"pr_number":42,"expected_head_sha":"expectedsha","merge_method":"force"}`, "merge method"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				var calls atomic.Int32
				s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					calls.Add(1)
					w.WriteHeader(http.StatusInternalServerError)
				}))
				defer s.Close()
				actor, sm, pub := newMergeReflexActor(t, &mergeTestRunner{handler: mergeHandler(t, s, "")})
				req := mergeRequest("reflex-invalid-"+tc.name, "expectedsha", spi.ExecutionPureNetworkIO)
				req.PayloadJSON = []byte(tc.payload)
				dispatch := actors.ReflexDispatchReq{
					ActionSpec: req,
					Require:    domain.RequireSnapshot{ActiveAuthzEpoch: 1, ConditionMet: true},
				}
				if err := dispatch.ActionSpec.Validate(); err != nil {
					t.Fatalf("action spec: %v", err)
				}
				decision, err := actor.EvaluateAndDispatch(t.Context(), dispatch)
				if err != nil || decision.Kind != domain.DecisionExecute {
					t.Fatalf("dispatch decision=%+v err=%v", decision, err)
				}
				if err := actor.RunStep(t.Context()); err != nil {
					t.Fatalf("RunStep: %v", err)
				}
				env, dom := mergeReflexState(t, sm)
				if env.Control.Phase != actors.ReflexManualReview || dom.State.Phase != domain.PhaseManualReview {
					t.Fatalf("phase control=%s domain=%s, want MANUAL_REVIEW", env.Control.Phase, dom.State.Phase)
				}
				if !strings.Contains(dom.State.LastError, tc.wantMsg) {
					t.Fatalf("last error=%q, want validation message containing %q", dom.State.LastError, tc.wantMsg)
				}
				if dom.State.Attempt != 1 || calls.Load() != 0 || len(env.Outbox) != 0 || pub.outboxCount() != 0 {
					t.Fatalf("attempt=%d calls=%d outbox=%d pub=%d", dom.State.Attempt, calls.Load(), len(env.Outbox), pub.outboxCount())
				}
				if err := actor.RunStep(t.Context()); !errors.Is(err, actorrt.ErrPreconditionFailed) {
					t.Fatalf("second RunStep err=%v, want precondition failed", err)
				}
				env, dom = mergeReflexState(t, sm)
				if env.Control.Phase != actors.ReflexManualReview || dom.State.Phase != domain.PhaseManualReview || dom.State.Attempt != 1 || calls.Load() != 0 || pub.outboxCount() != 0 {
					t.Fatalf("manual review retried: phase=%s/%s attempt=%d calls=%d outbox=%d", env.Control.Phase, dom.State.Phase, dom.State.Attempt, calls.Load(), pub.outboxCount())
				}
			})
		}
	})

	t.Run("reflex_actor_conflict_and_outcome_lost_reconcile", func(t *testing.T) {
		t.Run("409_aborts", func(t *testing.T) {
			var gets, puts atomic.Int32
			s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method == http.MethodGet {
					gets.Add(1)
					_, _ = w.Write([]byte(mergePRBody("open", "expectedsha", false, false, "safe-to-merge")))
					return
				}
				puts.Add(1)
				w.WriteHeader(http.StatusConflict)
			}))
			defer s.Close()
			actor, sm, pub := newMergeReflexActor(t, &mergeTestRunner{handler: mergeHandler(t, s, "")})
			dispatchMergeReflex(t, actor, "reflex-conflict", "expectedsha")
			if err := actor.RunStep(t.Context()); err != nil {
				t.Fatalf("RunStep: %v", err)
			}
			env, dom := mergeReflexState(t, sm)
			if env.Control.Phase != actors.ReflexAborted || dom.State.Phase != domain.PhaseAborted {
				t.Fatalf("phase control=%s domain=%s, want ABORTED", env.Control.Phase, dom.State.Phase)
			}
			if len(env.Outbox) != 0 || pub.outboxCount() != 0 {
				t.Fatalf("conflict emitted outbox: env=%+v published=%d", env.Outbox, pub.outboxCount())
			}
			if gets.Load() != 1 || puts.Load() != 1 {
				t.Fatalf("GET=%d PUT=%d, want 1 and 1", gets.Load(), puts.Load())
			}
		})

		t.Run("502_reconcile_succeeds_and_emits", func(t *testing.T) {
			var merged atomic.Bool
			var puts atomic.Int32
			s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method == http.MethodGet {
					if merged.Load() {
						_, _ = w.Write([]byte(mergePRBody("closed", "expectedsha", false, true, "safe-to-merge")))
					} else {
						_, _ = w.Write([]byte(mergePRBody("open", "expectedsha", false, false, "safe-to-merge")))
					}
					return
				}
				puts.Add(1)
				merged.Store(true)
				w.WriteHeader(http.StatusBadGateway)
			}))
			defer s.Close()
			actor, sm, pub := newMergeReflexActor(t, &mergeTestRunner{handler: mergeHandler(t, s, "")})
			dispatchMergeReflex(t, actor, "reflex-lost", "expectedsha")
			if err := actor.RunStep(t.Context()); err != nil {
				t.Fatalf("first RunStep: %v", err)
			}
			env, dom := mergeReflexState(t, sm)
			if env.Control.Phase != actors.ReflexReconciling || dom.State.Phase != domain.PhaseReconciling {
				t.Fatalf("after 502 phase control=%s domain=%s, want RECONCILING", env.Control.Phase, dom.State.Phase)
			}
			if len(env.Outbox) != 0 || pub.outboxCount() != 0 {
				t.Fatalf("outcome-lost emitted outbox: %+v", env.Outbox)
			}
			if err := actor.RunStep(t.Context()); err != nil {
				t.Fatalf("reconcile RunStep: %v", err)
			}
			env, dom = mergeReflexState(t, sm)
			if env.Control.Phase != actors.ReflexSucceeded || dom.State.Phase != domain.PhaseSucceeded {
				t.Fatalf("after reconcile phase control=%s domain=%s, want SUCCEEDED", env.Control.Phase, dom.State.Phase)
			}
			wantRef := "github.github_merge_pr:acme/nerv#42:expectedsha"
			if dom.State.RemoteRef != wantRef {
				t.Fatalf("remote ref=%q want %q", dom.State.RemoteRef, wantRef)
			}
			if len(env.Outbox) != 1 || pub.outboxCount() != 1 {
				t.Fatalf("success emit must be atomic in one turn: env outbox=%d published=%d", len(env.Outbox), pub.outboxCount())
			}
			head := env.Outbox[0]
			if head.Boundary != protocol.BoundaryReflexToDownstream || head.TargetActorType != "gate" || head.TargetActorID != "downstream" || head.TargetMethod != "ApplyEvent" {
				t.Fatalf("success outbox route=%+v", head)
			}
			var payload struct {
				Kind string `json:"event_kind"`
			}
			if err := json.Unmarshal(head.Payload, &payload); err != nil || payload.Kind != "reflex.succeeded" {
				t.Fatalf("success payload=%s err=%v", head.Payload, err)
			}
			if puts.Load() != 1 {
				t.Fatalf("reconcile added PUT: puts=%d", puts.Load())
			}
		})
	})
}

type mergeTestPublisher struct {
	mu     sync.Mutex
	outbox []protocol.OutboxEnvelope
	wakes  []protocol.WakeEnvelope
}

type rotatingSecretResolver struct {
	mu     sync.Mutex
	tokens []string
	calls  int
}

func (r *rotatingSecretResolver) Resolve(context.Context, string) (plugin.SecretValue, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	token := r.tokens[r.calls%len(r.tokens)]
	r.calls++
	return plugin.NewSecretValue(token), nil
}

func (r *rotatingSecretResolver) callCount() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.calls
}

func (p *mergeTestPublisher) PublishOutbox(_ context.Context, env protocol.OutboxEnvelope) error {
	if err := env.Validate(); err != nil {
		return err
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	p.outbox = append(p.outbox, env)
	return nil
}

func (p *mergeTestPublisher) PublishWake(_ context.Context, env protocol.WakeEnvelope) error {
	if err := env.Validate(); err != nil {
		return err
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	p.wakes = append(p.wakes, env)
	return nil
}

func (p *mergeTestPublisher) outboxCount() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.outbox)
}

type mergeTestReminders struct{}

func (mergeTestReminders) Schedule(context.Context, string, string, string, time.Duration) error {
	return nil
}

func (mergeTestReminders) Cancel(context.Context, string, string, string) error {
	return nil
}

type mergeTestRunner struct {
	handler plugin.ActionHandler
}

func (r *mergeTestRunner) Execute(ctx context.Context, req spi.ActionRequest) (spi.ActionReceipt, error) {
	return r.handler.Execute(ctx, req)
}

func (r *mergeTestRunner) Reconcile(ctx context.Context, operationID, remoteRef string) (spi.ActionReceipt, error) {
	return r.handler.Reconcile(ctx, operationID, remoteRef)
}

func (*mergeTestRunner) Kind() string { return "local" }

func newMergeReflexActor(t *testing.T, runner spi.ActionRunner) (*reflex.ReflexActor, *actorrt.MemStateManager, *mergeTestPublisher) {
	t.Helper()
	pub := &mergeTestPublisher{}
	harness := actorrt.NewMemHarness(func(_ string, sm *actorrt.MemStateManager) *reflex.ReflexActor {
		fx := &reflex.ReflexEffectsAdapter{State: sm, Runner: runner}
		return reflex.NewReflexActor("merge-reflex", reflex.ReflexActorConfig{
			State:     sm,
			Publisher: pub,
			Reminders: mergeTestReminders{},
			Domain:    reflex.ReflexDomainAdapter{State: sm, LogicalNow: func() time.Time { return time.Date(2025, 1, 2, 8, 4, 5, 0, time.UTC) }},
			Effects:   fx.ActorEffects(),
		})
	})
	sm := harness.State("merge-reflex")
	actor := harness.GetOrCreate("merge-reflex")
	return actor, sm, pub
}

func dispatchMergeReflex(t *testing.T, actor *reflex.ReflexActor, operationID, sha string) {
	t.Helper()
	req := actors.ReflexDispatchReq{
		ActionSpec: mergeRequest(operationID, sha, spi.ExecutionPureNetworkIO),
		Require:    domain.RequireSnapshot{ActiveAuthzEpoch: 1, ConditionMet: true},
	}
	if err := req.ActionSpec.Validate(); err != nil {
		t.Fatalf("action spec: %v", err)
	}
	decision, err := actor.EvaluateAndDispatch(t.Context(), req)
	if err != nil {
		t.Fatalf("dispatch: %v", err)
	}
	if decision.Kind != domain.DecisionExecute {
		t.Fatalf("decision=%+v, want EXECUTE", decision)
	}
}

func mergeReflexState(t *testing.T, sm actorrt.StateManager) (actorrt.PersistedEnvelope[actors.ReflexControl, struct{}], reflex.PersistedReflexDomain) {
	t.Helper()
	var env actorrt.PersistedEnvelope[actors.ReflexControl, struct{}]
	var dom reflex.PersistedReflexDomain
	if err := sm.Get(t.Context(), actorrt.KeyActorEnvelope, &env); err != nil {
		t.Fatalf("read envelope: %v", err)
	}
	if err := sm.Get(t.Context(), reflex.KeyReflexDomainState, &dom); err != nil {
		t.Fatalf("read domain: %v", err)
	}
	return env, dom
}
