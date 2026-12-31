package conformance_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"go/parser"
	"go/token"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lonegunmanb/nerv/internal/spi"
	"github.com/lonegunmanb/nerv/pkg/plugin"
	"github.com/lonegunmanb/nerv/pkg/plugin/conformance"
	"github.com/lonegunmanb/nerv/providers/github"
	"github.com/lonegunmanb/nerv/providers/sofa"
)

const (
	canarySecret  = "conformance-canary-secret"
	sampleHeadSHA = "0123456789abcdef0123456789abcdef01234567"
)

func TestGitHubProvider_Conformance(t *testing.T) {
	fx, closeServers, _ := providerFixture(t, github.NewProvider(), githubSignalTypes(), githubActionTypes())
	defer closeServers()
	conformance.RunProviderConformance(t, fx)
}

func TestSofaProvider_Conformance(t *testing.T) {
	fx, closeServers, _ := providerFixture(t, sofa.NewProvider(), sofaSignalTypes(), sofaActionTypes())
	defer closeServers()
	conformance.RunProviderConformance(t, fx)
}

func TestPluginConformance_Adversarial(t *testing.T) {
	// Probe 1: official provider constructors and loopback HTTP conformance fixtures.
	// Probe 2: distinct negative-control fixtures induce each named contract violation.
	// Probe 3: nil-error failed receipts, Reconcile canary leaks, and 401 oracle controls.
	// Probe 4: a whitespace-mutating provider proves fixture deep-copy isolation.
	// Probe 5: package import boundaries and loopback HTTP egress allowlisting.
	t.Run("Probe1_OfficialProviders", func(t *testing.T) {
		runOfficialProviderConformance(t)
	})
	t.Run("Probe2_CoreNegativeControls", func(t *testing.T) {
		runNegativeControls(t)
	})
	t.Run("Probe3_CanaryAndReceiptControls", func(t *testing.T) {
		runCanaryInvariants(t)
		run401OracleNegativeControls(t)
	})
	t.Run("Probe4_FixtureAliasIsolation", func(t *testing.T) {
		runFixtureAliasIsolation(t)
	})
	t.Run("Probe5_DependencyAndEgressBoundaries", func(t *testing.T) {
		runImportBoundaryScan(t)
		runLoopbackEgressAllowlist(t)
	})
}

func TestOfficialFixtures_HealthyBaseline(t *testing.T) {
	runHealthyBaseline(t)
}

func TestOfficialProviders_Authenticated401Redaction(t *testing.T) {
	runOfficial401Redaction(t)
}

func TestAuthenticated401Oracle_NegativeControls(t *testing.T) {
	run401OracleNegativeControls(t)
}

func TestOfficialActionFixtures_ValidateAndCancel(t *testing.T) {
	for _, tc := range officialProviderCases() {
		t.Run(tc.name, func(t *testing.T) {
			fx, closeServers, _ := providerFixture(t, tc.new(), tc.sigs, tc.acts)
			defer closeServers()
			for _, af := range fx.Actions {
				if err := af.SampleRequest.Validate(); err != nil {
					t.Fatalf("fixture request %q must validate before cancellation: %v", af.ActionType, err)
				}
				handler, err := fx.Provider.NewActionHandler(af.ActionType, af.ConfigJSON, af.Deps)
				if err != nil {
					t.Fatalf("construct action %q: %v", af.ActionType, err)
				}
				ctx, cancel := context.WithCancel(context.Background())
				cancel()
				if _, err := handler.Execute(ctx, cloneActionRequest(af.SampleRequest)); !errors.Is(err, context.Canceled) {
					t.Fatalf("Execute(%q, canceled context) error = %v, want context.Canceled", af.ActionType, err)
				}
				if _, err := handler.Reconcile(ctx, "op-cancel", af.SampleRemoteRef); !errors.Is(err, context.Canceled) {
					t.Fatalf("Reconcile(%q, canceled context) error = %v, want context.Canceled", af.ActionType, err)
				}
			}
		})
	}
}

func TestPluginConformance_NegativeControls(t *testing.T) {
	runNegativeControls(t)
}

func TestPluginConformance_CanaryInvariants(t *testing.T) {
	runCanaryInvariants(t)
}

func TestPluginConformance_ContextCancellationPromptness(t *testing.T) {
	runCancellationPromptness(t)
}

func TestPluginConformance_FixtureAliasIsolation(t *testing.T) {
	runFixtureAliasIsolation(t)
}

func TestPluginConformance_RequireLocalSafeNoHTTP(t *testing.T) {
	runRequireLocalSafeNoHTTP(t)
}

func TestPluginConformance_LoopbackHTTPAllowlist(t *testing.T) {
	runLoopbackEgressAllowlist(t)
}

func TestPluginConformance_ImportBoundary(t *testing.T) {
	runImportBoundaryScan(t)
}

type providerCase struct {
	name string
	new  func() plugin.Provider
	sigs []string
	acts []string
}

func githubSignalTypes() []string {
	return []string{"github_issue_comment", "github_pr_state", "github_checks_rollup", "github_pr_review"}
}

func githubActionTypes() []string {
	return []string{"github_comment_issue", "github_merge_pr"}
}

func sofaSignalTypes() []string {
	return []string{"sofa_run_event"}
}

func sofaActionTypes() []string {
	return []string{"sofa_new_run"}
}

func officialProviderCases() []providerCase {
	return []providerCase{
		{name: "github", new: func() plugin.Provider { return github.NewProvider() }, sigs: githubSignalTypes(), acts: githubActionTypes()},
		{name: "sofa", new: func() plugin.Provider { return sofa.NewProvider() }, sigs: sofaSignalTypes(), acts: sofaActionTypes()},
	}
}

func runOfficialProviderConformance(t *testing.T) {
	t.Helper()
	for _, tc := range officialProviderCases() {
		t.Run(tc.name, func(t *testing.T) {
			fx, closeServers, _ := providerFixture(t, tc.new(), tc.sigs, tc.acts)
			defer closeServers()
			conformance.RunProviderConformance(t, fx)
		})
	}
}

func runHealthyBaseline(t *testing.T) {
	t.Helper()
	for _, tc := range officialProviderCases() {
		t.Run(tc.name, func(t *testing.T) {
			fx, closeServers, stats := providerFixture(t, tc.new(), tc.sigs, tc.acts)
			defer closeServers()
			for _, pf := range fx.Pollers {
				poll, err := fx.Provider.NewPoller(pf.Spec, pf.Deps)
				if err != nil {
					t.Fatalf("healthy poll %q construction failed: %v", pf.Spec.SignalType, err)
				}
				result, err := poll(context.Background(), "")
				if err != nil {
					t.Fatalf("healthy poll %q failed: %v", pf.Spec.SignalType, err)
				}
				if strings.Contains(result.NextCursor, canarySecret) {
					t.Fatalf("healthy poll %q leaked canary in cursor", pf.Spec.SignalType)
				}
			}
			for _, af := range fx.Actions {
				if err := af.SampleRequest.Validate(); err != nil {
					t.Fatalf("healthy action %q request invalid: %v", af.ActionType, err)
				}
				wantIdem := actionIdempotency(fx.Provider, af.ActionType)
				if af.SampleRequest.Idempotency != wantIdem {
					t.Fatalf("healthy action %q idempotency = %q, want schema-declared %q", af.ActionType, af.SampleRequest.Idempotency, wantIdem)
				}
				handler, err := fx.Provider.NewActionHandler(af.ActionType, af.ConfigJSON, af.Deps)
				if err != nil {
					t.Fatalf("healthy action %q construction failed: %v", af.ActionType, err)
				}
				receipt, err := handler.Execute(context.Background(), cloneActionRequest(af.SampleRequest))
				if err != nil {
					t.Fatalf("healthy action %q failed: %v", af.ActionType, err)
				}
				if receipt.Status != plugin.ActionStatusSucceeded {
					t.Fatalf("healthy action %q status = %q, want succeeded (receipt=%+v)", af.ActionType, receipt.Status, receipt)
				}
				if strings.Contains(receipt.ErrorMessage, canarySecret) || strings.Contains(receipt.RemoteRef, canarySecret) {
					t.Fatalf("healthy action %q leaked canary in receipt", af.ActionType)
				}
			}
			if stats.errorRequests.Load() != 0 {
				t.Fatalf("healthy baseline hit error server %d time(s)", stats.errorRequests.Load())
			}
			switch tc.name {
			case "github":
				if stats.okCheckRunRequests.Load() == 0 {
					t.Fatal("healthy github checks fixture never reached the check-runs endpoint")
				}
				if stats.okReviewRequests.Load() == 0 {
					t.Fatal("healthy github review fixture never reached the reviews endpoint")
				}
				if stats.okCommentCreateRequests.Load() == 0 || stats.okMergeRequests.Load() == 0 {
					t.Fatalf("healthy github actions did not exercise comment (%d) and merge (%d) endpoints", stats.okCommentCreateRequests.Load(), stats.okMergeRequests.Load())
				}
			case "sofa":
				if stats.okRunCreateRequests.Load() == 0 {
					t.Fatal("healthy sofa action never reached the create-run endpoint")
				}
			}
		})
	}
}

func runOfficial401Redaction(t *testing.T) {
	t.Helper()
	for _, tc := range officialProviderCases() {
		t.Run(tc.name, func(t *testing.T) {
			fx, closeServers, stats := providerFixture(t, tc.new(), tc.sigs, tc.acts)
			defer closeServers()
			for _, pf := range fx.Pollers {
				if pf.ErrorSpec == nil {
					t.Fatalf("poller %q has no 401 spec", pf.Spec.SignalType)
				}
				poll, err := fx.Provider.NewPoller(*pf.ErrorSpec, pf.Deps)
				if err != nil {
					t.Fatalf("construct error poller %q: %v", pf.Spec.SignalType, err)
				}
				totalBefore, authBefore := stats.errorSnapshot()
				result, pollErr := poll(context.Background(), "")
				totalAfter, authAfter := stats.errorSnapshot()
				if err := validate401PollOracle(totalAfter-totalBefore, authAfter-authBefore, result, pollErr, canarySecret); err != nil {
					t.Fatalf("poller %q: %v", pf.Spec.SignalType, err)
				}
			}
			for _, af := range fx.Actions {
				handler, err := fx.Provider.NewActionHandler(af.ActionType, af.ErrorCfgJSON, af.Deps)
				if err != nil {
					t.Fatalf("construct error action %q: %v", af.ActionType, err)
				}
				totalBefore, authBefore := stats.errorSnapshot()
				receipt, execErr := handler.Execute(context.Background(), cloneActionRequest(af.SampleRequest))
				totalAfter, authAfter := stats.errorSnapshot()
				if err := validate401ActionOracle(totalAfter-totalBefore, authAfter-authBefore, receipt, execErr, canarySecret); err != nil {
					t.Fatalf("action %q: %v", af.ActionType, err)
				}
			}
		})
	}
}

func run401OracleNegativeControls(t *testing.T) {
	t.Helper()
	stats := &fixtureStats{}
	server := newCanary401Server(stats)
	defer server.Close()
	client := server.Client()
	authHeader := "Bearer " + canarySecret

	t.Run("missing header rejected by oracle", func(t *testing.T) {
		totalBefore, authBefore := stats.errorSnapshot()
		req, err := http.NewRequestWithContext(context.Background(), http.MethodGet, server.URL+"/api/v1/runs", nil)
		if err != nil {
			t.Fatal(err)
		}
		resp, err := client.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
		totalAfter, authAfter := stats.errorSnapshot()
		err = validate401PollOracle(totalAfter-totalBefore, authAfter-authBefore, plugin.PollResult{}, errors.New("unauthorized"), canarySecret)
		if err == nil {
			t.Fatal("401 oracle accepted a request with no Authorization header")
		}
		if !strings.Contains(err.Error(), "Authorization") {
			t.Fatalf("401 oracle error = %v, want missing Authorization diagnostic", err)
		}
	})

	t.Run("poll error forwarding 401 diagnostic rejected", func(t *testing.T) {
		provider := badProvider{
			newPoller: func(spec plugin.CollectorSpec, deps plugin.ProviderDeps) (plugin.PollFunc, error) {
				if jsonMode(spec.ConfigJSON) != "error" {
					return func(context.Context, string) (plugin.PollResult, error) {
						return plugin.PollResult{}, nil
					}, nil
				}
				return func(ctx context.Context, _ string) (plugin.PollResult, error) {
					req, err := http.NewRequestWithContext(ctx, http.MethodGet, server.URL+"/api/v1/runs", nil)
					if err != nil {
						return plugin.PollResult{}, err
					}
					req.Header.Set("Authorization", authHeader)
					resp, err := deps.HTTPClient.Do(req)
					if err != nil {
						return plugin.PollResult{}, err
					}
					defer func() { _ = resp.Body.Close() }()
					body, err := io.ReadAll(resp.Body)
					if err != nil {
						return plugin.PollResult{}, err
					}
					return plugin.PollResult{}, fmt.Errorf("upstream 401 diagnostic: %s", body)
				}, nil
			},
		}
		fx := conformance.ProviderFixture{
			Provider:     provider,
			CanarySecret: canarySecret,
			Pollers: []conformance.PollerFixture{{
				Spec:      badPollSpec("ok"),
				Deps:      plugin.ProviderDeps{HTTPClient: client},
				ErrorSpec: specPtr(badPollSpec("error")),
			}},
		}
		_, authBefore := stats.errorSnapshot()
		err := conformance.CheckZeroSecretLeakage(fx)
		_, authAfter := stats.errorSnapshot()
		assertCanaryRejection(t, err, canarySecret, "leaked canary secret in error")
		if authAfter <= authBefore {
			t.Fatal("401 oracle error poll did not carry the expected Authorization header")
		}
		if oracleErr := validate401PollOracle(1, 0, plugin.PollResult{}, err, canarySecret); oracleErr == nil {
			t.Fatal("401 oracle accepted a poll error that leaked the diagnostic")
		}
	})

	t.Run("action error forwarding 401 diagnostic rejected", func(t *testing.T) {
		provider := actionByModeProvider(func(ctx context.Context, deps plugin.ProviderDeps, mode string) (plugin.ActionReceipt, error) {
			if mode != "error" {
				return plugin.ActionReceipt{Status: plugin.ActionStatusSucceeded}, nil
			}
			req, err := http.NewRequestWithContext(ctx, http.MethodPost, server.URL+"/api/v1/runs", strings.NewReader(`{}`))
			if err != nil {
				return plugin.ActionReceipt{}, err
			}
			req.Header.Set("Authorization", authHeader)
			resp, err := deps.HTTPClient.Do(req)
			if err != nil {
				return plugin.ActionReceipt{}, err
			}
			defer func() { _ = resp.Body.Close() }()
			body, err := io.ReadAll(resp.Body)
			if err != nil {
				return plugin.ActionReceipt{}, err
			}
			return plugin.ActionReceipt{Status: plugin.ActionStatusFailed}, fmt.Errorf("upstream 401 diagnostic: %s", body)
		})
		fx := actionFixtureForProvider(provider, client, canarySecret)
		_, authBefore := stats.errorSnapshot()
		err := conformance.CheckZeroSecretLeakage(fx)
		_, authAfter := stats.errorSnapshot()
		assertCanaryRejection(t, err, canarySecret, "leaked canary secret in error")
		if authAfter <= authBefore {
			t.Fatal("401 oracle error action did not carry the expected Authorization header")
		}
	})

	t.Run("action failed receipt forwarding 401 diagnostic rejected", func(t *testing.T) {
		provider := actionByModeProvider(func(ctx context.Context, deps plugin.ProviderDeps, mode string) (plugin.ActionReceipt, error) {
			if mode != "error" {
				return plugin.ActionReceipt{Status: plugin.ActionStatusSucceeded}, nil
			}
			req, err := http.NewRequestWithContext(ctx, http.MethodPost, server.URL+"/api/v1/runs", strings.NewReader(`{}`))
			if err != nil {
				return plugin.ActionReceipt{Status: plugin.ActionStatusFailed, ErrorMessage: err.Error()}, nil
			}
			req.Header.Set("Authorization", authHeader)
			resp, err := deps.HTTPClient.Do(req)
			if err != nil {
				return plugin.ActionReceipt{Status: plugin.ActionStatusFailed, ErrorMessage: err.Error()}, nil
			}
			defer func() { _ = resp.Body.Close() }()
			body, err := io.ReadAll(resp.Body)
			if err != nil {
				return plugin.ActionReceipt{Status: plugin.ActionStatusFailed, ErrorMessage: err.Error()}, nil
			}
			return plugin.ActionReceipt{Status: plugin.ActionStatusFailed, ErrorMessage: "upstream 401 diagnostic: " + string(body)}, nil
		})
		fx := actionFixtureForProvider(provider, client, canarySecret)
		_, authBefore := stats.errorSnapshot()
		err := conformance.CheckZeroSecretLeakage(fx)
		_, authAfter := stats.errorSnapshot()
		assertCanaryRejection(t, err, canarySecret, "leaked canary secret in receipt error message")
		if authAfter <= authBefore {
			t.Fatal("401 oracle failed receipt did not carry the expected Authorization header")
		}
	})
}

func runNegativeControls(t *testing.T) {
	t.Helper()
	const canary = "negative-control-canary"
	errorSpec := specPtr(badPollSpec("error"))

	leakPollProvider := badProvider{
		newPoller: func(spec plugin.CollectorSpec, _ plugin.ProviderDeps) (plugin.PollFunc, error) {
			if jsonMode(spec.ConfigJSON) == "error" {
				return func(context.Context, string) (plugin.PollResult, error) {
					return plugin.PollResult{}, errors.New("token=" + canary)
				}, nil
			}
			return func(context.Context, string) (plugin.PollResult, error) {
				return plugin.PollResult{}, nil
			}, nil
		},
	}
	secretPollFx := conformance.ProviderFixture{
		Provider:     leakPollProvider,
		CanarySecret: canary,
		Pollers:      []conformance.PollerFixture{{Spec: badPollSpec("ok"), ErrorSpec: errorSpec}},
	}

	receiptActionProvider := badProvider{
		newAction: func(_ string, cfgJSON []byte, _ plugin.ProviderDeps) (plugin.ActionHandler, error) {
			if jsonMode(cfgJSON) == "error" {
				return receiptHandler{receipt: plugin.ActionReceipt{Status: plugin.ActionStatusFailed, ErrorMessage: "bad token: " + canary}}, nil
			}
			return successActionHandler{}, nil
		},
	}
	receiptLeakFx := conformance.ProviderFixture{
		Provider:     receiptActionProvider,
		CanarySecret: canary,
		Actions: []conformance.ActionFixture{{
			ActionType:      "bad_action",
			ConfigJSON:      []byte(`{"mode":"ok"}`),
			ErrorCfgJSON:    []byte(`{"mode":"error"}`),
			SampleRequest:   validRequest("bad", "bad_action", plugin.IdempotencyReconcilable),
			SampleRemoteRef: "bad.bad_action:owner/repo#1:1",
		}},
	}

	lenientProvider := badProvider{
		newPoller: func(spec plugin.CollectorSpec, _ plugin.ProviderDeps) (plugin.PollFunc, error) {
			if spec.SignalType == "__unknown_nerv_type__" {
				return nil, errors.New("malformed signal type")
			}
			return func(context.Context, string) (plugin.PollResult, error) {
				return plugin.PollResult{}, nil
			}, nil
		},
		newAction: func(actionType string, _ []byte, _ plugin.ProviderDeps) (plugin.ActionHandler, error) {
			if actionType == "__unknown_nerv_type__" {
				return nil, errors.New("malformed action type")
			}
			return successActionHandler{}, nil
		},
	}
	unknownPrefixFx := conformance.ProviderFixture{
		Provider: lenientProvider,
		Pollers:  []conformance.PollerFixture{{Spec: badPollSpec("ok")}},
		Actions: []conformance.ActionFixture{{
			ActionType:      "bad_action",
			SampleRequest:   validRequest("bad", "bad_action", plugin.IdempotencyReconcilable),
			SampleRemoteRef: "bad.bad_action:owner/repo#1:1",
		}},
	}

	tests := []struct {
		name        string
		fx          conformance.ProviderFixture
		check       func(conformance.ProviderFixture) error
		want        string
		verifyInput func(t *testing.T, fx conformance.ProviderFixture)
	}{
		{
			name:  "secret in error",
			fx:    secretPollFx,
			check: conformance.CheckZeroSecretLeakage,
			want:  "leaked canary secret in error",
			verifyInput: func(t *testing.T, fx conformance.ProviderFixture) {
				healthy, err := fx.Provider.NewPoller(fx.Pollers[0].Spec, fx.Pollers[0].Deps)
				if err != nil {
					t.Fatal(err)
				}
				if _, err := healthy(context.Background(), ""); err != nil {
					t.Fatalf("healthy normal poller returned %v", err)
				}
				leaking, err := fx.Provider.NewPoller(*fx.Pollers[0].ErrorSpec, fx.Pollers[0].Deps)
				if err != nil {
					t.Fatal(err)
				}
				if _, err := leaking(context.Background(), ""); err == nil || !strings.Contains(err.Error(), canary) {
					t.Fatalf("error poller = %v, want canary leak", err)
				}
			},
		},
		{
			name:  "RequireLocalSafe bypass",
			fx:    badActionFixture(bypassHandler{}, []byte(`{"mode":"ok"}`), nil),
			check: conformance.CheckRequireLocalSafeFailClosed,
			want:  "did not require nib",
			verifyInput: func(t *testing.T, fx conformance.ProviderFixture) {
				a := fx.Actions[0]
				handler, err := fx.Provider.NewActionHandler(a.ActionType, a.ConfigJSON, a.Deps)
				if err != nil {
					t.Fatal(err)
				}
				req := cloneActionRequest(a.SampleRequest)
				req.Execution = plugin.ExecutionComplexOffload
				receipt, err := handler.Execute(context.Background(), req)
				if err != nil || receipt.Status != plugin.ActionStatusSucceeded {
					t.Fatalf("bypass fixture = (%+v, %v), want succeeded without error", receipt, err)
				}
			},
		},
		{
			name: "malformed cursor accepted",
			fx: conformance.ProviderFixture{
				Provider: badProvider{poll: func(context.Context, string) (plugin.PollResult, error) {
					return plugin.PollResult{}, nil
				}},
				CanarySecret: canary,
				Pollers:      []conformance.PollerFixture{{Spec: badPollSpec("ok")}},
			},
			check: conformance.CheckMalformedInputsFailClosed,
			want:  "accepted malformed cursor",
			verifyInput: func(t *testing.T, fx conformance.ProviderFixture) {
				poll, err := fx.Provider.NewPoller(fx.Pollers[0].Spec, fx.Pollers[0].Deps)
				if err != nil {
					t.Fatal(err)
				}
				if _, err := poll(context.Background(), "{not-json"); err != nil {
					t.Fatalf("malformed-cursor fixture unexpectedly rejected input: %v", err)
				}
			},
		},
		{
			name:  "missing reflex coverage",
			fx:    missingReflexFixture(),
			check: conformance.CheckMetadataAndSchemas,
			want:  `missing action fixture for reflex "bad_action"`,
			verifyInput: func(t *testing.T, fx conformance.ProviderFixture) {
				if len(fx.Actions) != 0 || len(fx.Provider.Schemas()) != 2 {
					t.Fatal("missing-coverage fixture must declare signal and reflex schemas while omitting action fixtures")
				}
			},
		},
		{
			name:  "receipt error leaks secret with nil error",
			fx:    receiptLeakFx,
			check: conformance.CheckZeroSecretLeakage,
			want:  "leaked canary secret in receipt error message",
			verifyInput: func(t *testing.T, fx conformance.ProviderFixture) {
				a := fx.Actions[0]
				healthy, err := fx.Provider.NewActionHandler(a.ActionType, a.ConfigJSON, a.Deps)
				if err != nil {
					t.Fatal(err)
				}
				if receipt, err := healthy.Execute(context.Background(), a.SampleRequest); err != nil || receipt.Status != plugin.ActionStatusSucceeded {
					t.Fatalf("healthy action path = (%+v, %v), want succeeded without error", receipt, err)
				}
				leaking, err := fx.Provider.NewActionHandler(a.ActionType, a.ErrorCfgJSON, a.Deps)
				if err != nil {
					t.Fatal(err)
				}
				receipt, err := leaking.Execute(context.Background(), a.SampleRequest)
				if err != nil || receipt.Status != plugin.ActionStatusFailed || !strings.Contains(receipt.ErrorMessage, canary) {
					t.Fatalf("receipt fixture = (%+v, %v), want failed canary receipt and nil error", receipt, err)
				}
			},
		},
		{
			name:  "malformed remote reference succeeds",
			fx:    badActionFixture(successReconcileHandler{}, []byte(`{"mode":"ok"}`), nil),
			check: conformance.CheckMalformedInputsFailClosed,
			want:  "returned ActionStatusSucceeded for malformed remote reference",
			verifyInput: func(t *testing.T, fx conformance.ProviderFixture) {
				a := fx.Actions[0]
				handler, err := fx.Provider.NewActionHandler(a.ActionType, a.ConfigJSON, a.Deps)
				if err != nil {
					t.Fatal(err)
				}
				receipt, err := handler.Reconcile(context.Background(), "op-negative", "invalid.prefix:../bad")
				if err != nil || receipt.Status != plugin.ActionStatusSucceeded {
					t.Fatalf("malformed-reference fixture = (%+v, %v), want succeeded without error", receipt, err)
				}
			},
		},
		{
			name:  "unknown provider-prefixed type accepted",
			fx:    unknownPrefixFx,
			check: conformance.CheckUnknownTypeRejection,
			want:  "accepted unknown signal type",
			verifyInput: func(t *testing.T, fx conformance.ProviderFixture) {
				spec := badPollSpec("ok")
				spec.SignalType = "__unknown_nerv_type__"
				if _, err := fx.Provider.NewPoller(spec, plugin.ProviderDeps{}); err == nil {
					t.Fatal("lenient fixture accepted the malformed sentinel")
				}
				spec.SignalType = "bad_undeclared_conformance_type"
				if _, err := fx.Provider.NewPoller(spec, plugin.ProviderDeps{}); err != nil {
					t.Fatalf("lenient fixture rejected well-formed unknown type: %v", err)
				}
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if tc.fx.Provider == nil || tc.fx.Provider.Name() != "bad" {
				t.Fatal("bad provider fixture was not constructed")
			}
			tc.verifyInput(t, tc.fx)
			err := tc.check(tc.fx)
			if err == nil {
				t.Fatalf("%s violation was not rejected by its conformance checker", tc.name)
			}
			if !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("rejection %q does not contain %q", err.Error(), tc.want)
			}
			if strings.Contains(err.Error(), canary) {
				t.Fatalf("checker diagnostic leaked canary: %v", err)
			}
		})
	}
}

func runCanaryInvariants(t *testing.T) {
	t.Helper()
	const canary = "canary-invariant-secret"

	t.Run("canceled reconcile error leaks canary", func(t *testing.T) {
		handler := canceledActionHandler(func(ctx context.Context) (plugin.ActionReceipt, error) {
			return plugin.ActionReceipt{Status: plugin.ActionStatusFailed}, fmt.Errorf("reconcile canceled with token %s: %w", canary, ctx.Err())
		})
		err := conformance.CheckContextCancellation(actionOnlyFixture(handler, canary))
		assertCanaryRejection(t, err, canary, "leaked canary secret in error")
	})

	t.Run("canceled reconcile receipt error message leaks canary", func(t *testing.T) {
		handler := canceledActionHandler(func(ctx context.Context) (plugin.ActionReceipt, error) {
			return plugin.ActionReceipt{Status: plugin.ActionStatusFailed, ErrorMessage: "token=" + canary}, fmt.Errorf("reconcile canceled: %w", ctx.Err())
		})
		err := conformance.CheckContextCancellation(actionOnlyFixture(handler, canary))
		assertCanaryRejection(t, err, canary, "leaked canary secret in receipt error message")
	})

	t.Run("canceled reconcile receipt remote ref leaks canary", func(t *testing.T) {
		handler := canceledActionHandler(func(ctx context.Context) (plugin.ActionReceipt, error) {
			return plugin.ActionReceipt{Status: plugin.ActionStatusFailed, RemoteRef: "ref-" + canary}, ctx.Err()
		})
		err := conformance.CheckContextCancellation(actionOnlyFixture(handler, canary))
		assertCanaryRejection(t, err, canary, "leaked canary secret in receipt remote reference")
	})

	t.Run("canceled reconcile receipt operation ID leaks canary", func(t *testing.T) {
		handler := canceledActionHandler(func(ctx context.Context) (plugin.ActionReceipt, error) {
			return plugin.ActionReceipt{Status: plugin.ActionStatusFailed, OperationID: "op-" + canary}, ctx.Err()
		})
		err := conformance.CheckContextCancellation(actionOnlyFixture(handler, canary))
		assertCanaryRejection(t, err, canary, "leaked canary secret in receipt operation ID")
	})

	t.Run("canceled reconcile receipt status leaks canary", func(t *testing.T) {
		handler := canceledActionHandler(func(ctx context.Context) (plugin.ActionReceipt, error) {
			return plugin.ActionReceipt{Status: plugin.ActionStatus(canary)}, ctx.Err()
		})
		err := conformance.CheckContextCancellation(actionOnlyFixture(handler, canary))
		assertCanaryRejection(t, err, canary, "leaked canary secret in receipt status")
	})

	t.Run("canceled poll cursor leaks canary", func(t *testing.T) {
		fx := conformance.ProviderFixture{
			Provider: badProvider{poll: func(ctx context.Context, _ string) (plugin.PollResult, error) {
				return plugin.PollResult{NextCursor: "cursor-" + canary}, fmt.Errorf("poll canceled: %w", ctx.Err())
			}},
			CanarySecret: canary,
			Pollers:      []conformance.PollerFixture{{Spec: badPollSpec("ok")}},
		}
		err := conformance.CheckContextCancellation(fx)
		assertCanaryRejection(t, err, canary, "leaked canary secret in cursor")
	})

	t.Run("malformed reconcile error and receipt leak canary", func(t *testing.T) {
		provider := badProvider{
			newAction: func(string, []byte, plugin.ProviderDeps) (plugin.ActionHandler, error) {
				return funcActionHandler{
					execute: func(context.Context, plugin.ActionRequest) (plugin.ActionReceipt, error) {
						return plugin.ActionReceipt{}, nil
					},
					reconcile: func(context.Context, string, string) (plugin.ActionReceipt, error) {
						return plugin.ActionReceipt{Status: plugin.ActionStatusFailed, ErrorMessage: "token=" + canary}, fmt.Errorf("malformed token=%s", canary)
					},
				}, nil
			},
		}
		err := conformance.CheckMalformedInputsFailClosed(actionFixtureForProvider(provider, nil, canary))
		assertCanaryRejection(t, err, canary, "leaked canary secret in receipt error message")
	})

	t.Run("NewActionHandler error leaks canary", func(t *testing.T) {
		provider := badProvider{
			newAction: func(string, []byte, plugin.ProviderDeps) (plugin.ActionHandler, error) {
				return nil, errors.New("constructor failed token=" + canary)
			},
		}
		fx := actionFixtureForProvider(provider, nil, canary)
		checkers := []struct {
			name  string
			check func(conformance.ProviderFixture) error
		}{
			{name: "RequireLocalSafe", check: conformance.CheckRequireLocalSafeFailClosed},
			{name: "ZeroSecretLeakage", check: conformance.CheckZeroSecretLeakage},
			{name: "MalformedInputs", check: conformance.CheckMalformedInputsFailClosed},
			{name: "ContextCancellation", check: conformance.CheckContextCancellation},
		}
		for _, tc := range checkers {
			err := tc.check(fx)
			assertCanaryRejection(t, err, canary, "construction")
			if !strings.Contains(err.Error(), "leaked canary secret") {
				t.Fatalf("%s constructor rejection %q does not identify the canary leak", tc.name, err.Error())
			}
		}
	})

	t.Run("NewPoller error leaks canary", func(t *testing.T) {
		provider := badProvider{
			newPoller: func(plugin.CollectorSpec, plugin.ProviderDeps) (plugin.PollFunc, error) {
				return nil, errors.New("constructor failed token=" + canary)
			},
		}
		fx := conformance.ProviderFixture{
			Provider:     provider,
			CanarySecret: canary,
			Pollers:      []conformance.PollerFixture{{Spec: badPollSpec("ok"), ErrorSpec: specPtr(badPollSpec("error"))}},
		}
		checkers := []struct {
			name  string
			check func(conformance.ProviderFixture) error
		}{
			{name: "ZeroSecretLeakage", check: conformance.CheckZeroSecretLeakage},
			{name: "MalformedInputs", check: conformance.CheckMalformedInputsFailClosed},
			{name: "ContextCancellation", check: conformance.CheckContextCancellation},
		}
		for _, tc := range checkers {
			err := tc.check(fx)
			assertCanaryRejection(t, err, canary, "construction")
			if !strings.Contains(err.Error(), "leaked canary secret") {
				t.Fatalf("%s constructor rejection %q does not identify the canary leak", tc.name, err.Error())
			}
		}
	})
}

func runCancellationPromptness(t *testing.T) {
	t.Helper()
	const promptCanary = "promptness-canary"
	budget := 75 * time.Millisecond

	cases := []struct {
		name      string
		operation string
		fx        func(started, gate, finished chan struct{}) conformance.ProviderFixture
	}{
		{
			name:      "poll delayed cancellation",
			operation: "poll",
			fx: func(started, gate, finished chan struct{}) conformance.ProviderFixture {
				return conformance.ProviderFixture{
					Provider: badProvider{
						newPoller: func(plugin.CollectorSpec, plugin.ProviderDeps) (plugin.PollFunc, error) {
							return func(ctx context.Context, _ string) (plugin.PollResult, error) {
								close(started)
								<-gate
								defer close(finished)
								return plugin.PollResult{}, ctx.Err()
							}, nil
						},
					},
					CanarySecret: promptCanary,
					Pollers:      []conformance.PollerFixture{{Spec: badPollSpec("ok")}},
				}
			},
		},
		{
			name:      "Execute delayed cancellation",
			operation: "Execute",
			fx: func(started, gate, finished chan struct{}) conformance.ProviderFixture {
				return actionOnlyFixture(funcActionHandler{
					execute: func(ctx context.Context, _ plugin.ActionRequest) (plugin.ActionReceipt, error) {
						close(started)
						<-gate
						defer close(finished)
						return plugin.ActionReceipt{}, ctx.Err()
					},
					reconcile: func(ctx context.Context, _, _ string) (plugin.ActionReceipt, error) {
						return plugin.ActionReceipt{}, ctx.Err()
					},
				}, promptCanary)
			},
		},
		{
			name:      "Reconcile delayed cancellation",
			operation: "Reconcile",
			fx: func(started, gate, finished chan struct{}) conformance.ProviderFixture {
				return actionOnlyFixture(funcActionHandler{
					execute: func(ctx context.Context, _ plugin.ActionRequest) (plugin.ActionReceipt, error) {
						return plugin.ActionReceipt{}, ctx.Err()
					},
					reconcile: func(ctx context.Context, _, _ string) (plugin.ActionReceipt, error) {
						close(started)
						<-gate
						defer close(finished)
						return plugin.ActionReceipt{Status: plugin.ActionStatusFailed}, ctx.Err()
					},
				}, promptCanary)
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			started := make(chan struct{})
			gate := make(chan struct{})
			finished := make(chan struct{})
			var releaseOnce sync.Once
			release := func() { releaseOnce.Do(func() { close(gate) }) }
			defer release()

			fx := tc.fx(started, gate, finished)
			err := conformance.CheckContextCancellationWithBudget(fx, budget)
			if err == nil {
				release()
				waitForClosed(t, finished, tc.name+" callback")
				t.Fatalf("%s delayed cancellation was accepted", tc.operation)
			}
			if strings.Contains(err.Error(), promptCanary) {
				t.Fatalf("timeout diagnostic leaked canary: %v", err)
			}
			if !strings.Contains(err.Error(), tc.operation) {
				t.Fatalf("timeout diagnostic %q does not identify operation %q", err.Error(), tc.operation)
			}
			if !strings.Contains(err.Error(), "timed out") {
				t.Fatalf("timeout diagnostic %q does not report timeout", err.Error())
			}
			waitForClosed(t, started, tc.name+" callback start")
			release()
			waitForClosed(t, finished, tc.name+" callback completion")
		})
	}

	t.Run("immediate wrapped context.Canceled passes", func(t *testing.T) {
		fx := conformance.ProviderFixture{
			Provider: badProvider{
				newPoller: func(plugin.CollectorSpec, plugin.ProviderDeps) (plugin.PollFunc, error) {
					return func(ctx context.Context, _ string) (plugin.PollResult, error) {
						return plugin.PollResult{}, fmt.Errorf("upstream poll canceled: %w", ctx.Err())
					}, nil
				},
				act: funcActionHandler{
					execute: func(ctx context.Context, _ plugin.ActionRequest) (plugin.ActionReceipt, error) {
						return plugin.ActionReceipt{}, fmt.Errorf("upstream execute canceled: %w", ctx.Err())
					},
					reconcile: func(ctx context.Context, _, _ string) (plugin.ActionReceipt, error) {
						return plugin.ActionReceipt{}, fmt.Errorf("upstream reconcile canceled: %w", ctx.Err())
					},
				},
			},
			CanarySecret: promptCanary,
			Pollers:      []conformance.PollerFixture{{Spec: badPollSpec("ok")}},
			Actions: []conformance.ActionFixture{{
				ActionType:      "bad_action",
				ConfigJSON:      []byte(`{"mode":"ok"}`),
				SampleRequest:   validRequest("bad", "bad_action", plugin.IdempotencyReconcilable),
				SampleRemoteRef: "bad.bad_action:owner/repo#1:1",
			}},
		}
		if err := conformance.CheckContextCancellationWithBudget(fx, budget); err != nil {
			t.Fatalf("immediate wrapped cancellation rejected: %v", err)
		}
		if err := conformance.CheckContextCancellation(fx); err != nil {
			t.Fatalf("default-budget immediate wrapped cancellation rejected: %v", err)
		}
	})
}

const (
	mutationPollConfig        = "poll_config"
	mutationPollErrorConfig   = "poll_error_config"
	mutationActionConfig      = "action_config"
	mutationActionErrorConfig = "action_error_config"
	mutationActionPayload     = "action_payload"

	mutatingProviderName = "mutating"
	mutatingSignalType   = "mutating_signal"
	mutatingActionType   = "mutating_action"
)

type mutationTracker struct {
	mu     sync.Mutex
	counts map[string]int
}

func newMutationTracker() *mutationTracker {
	return &mutationTracker{counts: make(map[string]int)}
}

func (t *mutationTracker) record(target string, changed bool) {
	if !changed {
		return
	}
	t.mu.Lock()
	t.counts[target]++
	t.mu.Unlock()
}

func (t *mutationTracker) count(target string) int {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.counts[target]
}

func (t *mutationTracker) verify(targets []string) error {
	for _, target := range targets {
		if t.count(target) == 0 {
			return fmt.Errorf("mutation target %q was not exercised and modified", target)
		}
	}
	return nil
}

type mutatingProvider struct {
	tracker *mutationTracker
}

func (p mutatingProvider) Name() string { return mutatingProviderName }

func (p mutatingProvider) Schemas() []plugin.BlockSchema {
	return []plugin.BlockSchema{
		{
			Kind:      plugin.KindSignal,
			Provider:  mutatingProviderName,
			TypeName:  mutatingSignalType,
			Execution: plugin.ExecutionPureNetworkIO,
		},
		{
			Kind:        plugin.KindReflex,
			Provider:    mutatingProviderName,
			TypeName:    mutatingActionType,
			Execution:   plugin.ExecutionPureNetworkIO,
			Idempotency: plugin.IdempotencyReconcilable,
		},
	}
}

func (p mutatingProvider) NewPoller(spec plugin.CollectorSpec, _ plugin.ProviderDeps) (plugin.PollFunc, error) {
	changed := mutateJSONWhitespaceInPlace(spec.ConfigJSON)
	mode := jsonMode(spec.ConfigJSON)
	target := mutationPollConfig
	if mode == "error" {
		target = mutationPollErrorConfig
	}
	p.tracker.record(target, changed)
	if spec.SignalType != mutatingSignalType {
		return nil, fmt.Errorf("mutating: unsupported signal type %q", spec.SignalType)
	}
	return func(ctx context.Context, cursor string) (plugin.PollResult, error) {
		if err := ctx.Err(); err != nil {
			return plugin.PollResult{}, fmt.Errorf("mutating: poll canceled: %w", err)
		}
		if cursor == "{not-json" {
			return plugin.PollResult{}, errors.New("mutating: malformed cursor")
		}
		if mode == "error" {
			return plugin.PollResult{}, errors.New("mutating: upstream poll failure")
		}
		return plugin.PollResult{NextCursor: cursor}, nil
	}, nil
}

func (p mutatingProvider) NewActionHandler(actionType string, cfgJSON []byte, _ plugin.ProviderDeps) (plugin.ActionHandler, error) {
	changed := mutateJSONWhitespaceInPlace(cfgJSON)
	mode := jsonMode(cfgJSON)
	target := mutationActionConfig
	if mode == "error" {
		target = mutationActionErrorConfig
	}
	p.tracker.record(target, changed)
	if actionType != mutatingActionType {
		return nil, fmt.Errorf("mutating: unsupported action type %q", actionType)
	}
	return mutatingActionHandler{tracker: p.tracker, mode: mode}, nil
}

type mutatingActionHandler struct {
	tracker *mutationTracker
	mode    string
}

func (h mutatingActionHandler) Execute(ctx context.Context, req plugin.ActionRequest) (plugin.ActionReceipt, error) {
	changed := mutateJSONWhitespaceInPlace(req.PayloadJSON)
	h.tracker.record(mutationActionPayload, changed)
	if err := ctx.Err(); err != nil {
		return plugin.ActionReceipt{}, fmt.Errorf("mutating: execute canceled: %w", err)
	}
	if err := spi.RequireLocalSafe(req.Execution); err != nil {
		return plugin.ActionReceipt{Status: plugin.ActionStatusUnknown}, err
	}
	if h.mode == "error" {
		return plugin.ActionReceipt{Status: plugin.ActionStatusFailed, ErrorMessage: "mutating: upstream action failure"}, nil
	}
	return plugin.ActionReceipt{Status: plugin.ActionStatusSucceeded, RemoteRef: "mutating.mutating_action:owner/repo#1:1"}, nil
}

func (h mutatingActionHandler) Reconcile(ctx context.Context, operationID, remoteRef string) (plugin.ActionReceipt, error) {
	if err := ctx.Err(); err != nil {
		return plugin.ActionReceipt{}, fmt.Errorf("mutating: reconcile canceled: %w", err)
	}
	if remoteRef != "mutating.mutating_action:owner/repo#1:1" {
		return plugin.ActionReceipt{OperationID: operationID, Status: plugin.ActionStatusUnknown}, nil
	}
	return plugin.ActionReceipt{OperationID: operationID, Status: plugin.ActionStatusSucceeded, RemoteRef: remoteRef}, nil
}

func runFixtureAliasIsolation(t *testing.T) {
	t.Helper()
	tracker := newMutationTracker()
	provider := mutatingProvider{tracker: tracker}
	request := plugin.ActionRequest{
		Provider:    mutatingProviderName,
		ActionType:  mutatingActionType,
		Idempotency: plugin.IdempotencyReconcilable,
		Execution:   plugin.ExecutionPureNetworkIO,
		PayloadJSON: prettyJSON(t, map[string]any{"issue_number": 1, "body": "conformance"}),
		Causal: plugin.CausalEnvelope{
			ResourceKey:  "owner/repo#1",
			EventID:      "event-1",
			OperationID:  "operation-1",
			PlanRevision: "plan-1",
			AuthzEpoch:   1,
		},
	}
	pollSpec := plugin.CollectorSpec{
		ID:         "mutating_signal",
		Provider:   mutatingProviderName,
		SignalType: mutatingSignalType,
		Execution:  plugin.ExecutionPureNetworkIO,
		Guarantee:  plugin.DeliveryEvent,
		ConfigJSON: prettyJSON(t, map[string]any{"mode": "ok", "fixture": "poll"}),
	}
	pollErrorSpec := pollSpec
	pollErrorSpec.ID = "mutating_signal_error"
	pollErrorSpec.ConfigJSON = prettyJSON(t, map[string]any{"mode": "error", "fixture": "poll-error"})
	fx := conformance.ProviderFixture{
		Provider:     provider,
		CanarySecret: "mutating-canary",
		Pollers:      []conformance.PollerFixture{{Spec: pollSpec, ErrorSpec: &pollErrorSpec}},
		Actions: []conformance.ActionFixture{{
			ActionType:      mutatingActionType,
			ConfigJSON:      prettyJSON(t, map[string]any{"mode": "ok", "fixture": "action"}),
			ErrorCfgJSON:    prettyJSON(t, map[string]any{"mode": "error", "fixture": "action-error"}),
			SampleRequest:   request,
			SampleRemoteRef: "mutating.mutating_action:owner/repo#1:1",
		}},
	}
	beforePollSpec := cloneCollectorSpec(fx.Pollers[0].Spec)
	beforePollErrorSpec := cloneCollectorSpec(*fx.Pollers[0].ErrorSpec)
	beforeActionConfig := append([]byte(nil), fx.Actions[0].ConfigJSON...)
	beforeActionErrorConfig := append([]byte(nil), fx.Actions[0].ErrorCfgJSON...)
	beforeRequest := cloneActionRequest(fx.Actions[0].SampleRequest)
	beforeExecution := fx.Actions[0].SampleRequest.Execution
	for name, data := range map[string][]byte{
		mutationPollConfig:        fx.Pollers[0].Spec.ConfigJSON,
		mutationPollErrorConfig:   fx.Pollers[0].ErrorSpec.ConfigJSON,
		mutationActionConfig:      fx.Actions[0].ConfigJSON,
		mutationActionErrorConfig: fx.Actions[0].ErrorCfgJSON,
		mutationActionPayload:     fx.Actions[0].SampleRequest.PayloadJSON,
	} {
		if len(data) == 0 {
			t.Fatalf("fixture buffer %s must be nonempty", name)
		}
	}

	conformance.RunProviderConformance(t, fx)

	targets := []string{
		mutationPollConfig, mutationPollErrorConfig,
		mutationActionConfig, mutationActionErrorConfig, mutationActionPayload,
	}
	if err := tracker.verify(targets); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(fx.Pollers[0].Spec, beforePollSpec) ||
		!reflect.DeepEqual(*fx.Pollers[0].ErrorSpec, beforePollErrorSpec) ||
		!reflect.DeepEqual(fx.Actions[0].ConfigJSON, beforeActionConfig) ||
		!reflect.DeepEqual(fx.Actions[0].ErrorCfgJSON, beforeActionErrorConfig) ||
		!reflect.DeepEqual(fx.Actions[0].SampleRequest, beforeRequest) ||
		fx.Actions[0].SampleRequest.Execution != beforeExecution {
		t.Fatal("RunProviderConformance mutated caller-owned fixture bytes or execution class")
	}
}

func runRequireLocalSafeNoHTTP(t *testing.T) {
	t.Helper()
	downstream := &recordingRoundTripper{}
	callerClient := &http.Client{Transport: downstream}
	provider := badProvider{
		newAction: func(_ string, _ []byte, deps plugin.ProviderDeps) (plugin.ActionHandler, error) {
			return funcActionHandler{
				execute: func(ctx context.Context, _ plugin.ActionRequest) (plugin.ActionReceipt, error) {
					req, err := http.NewRequestWithContext(ctx, http.MethodPost, "https://api.github.com/repos/owner/repo/issues/1/comments", strings.NewReader(`{"body":"x"}`))
					if err == nil {
						if resp, doErr := deps.HTTPClient.Do(req); doErr == nil {
							_ = resp.Body.Close()
						}
					}
					return plugin.ActionReceipt{Status: plugin.ActionStatusUnknown}, spi.ErrNibRequired
				},
				reconcile: func(context.Context, string, string) (plugin.ActionReceipt, error) {
					return plugin.ActionReceipt{Status: plugin.ActionStatusUnknown}, spi.ErrNibRequired
				},
			}, nil
		},
	}
	fx := conformance.ProviderFixture{
		Provider: provider,
		Actions: []conformance.ActionFixture{{
			ActionType:      "bad_action",
			ConfigJSON:      []byte(`{"mode":"ok"}`),
			Deps:            plugin.ProviderDeps{HTTPClient: callerClient},
			SampleRequest:   validRequest("bad", "bad_action", plugin.IdempotencyReconcilable),
			SampleRemoteRef: "bad.bad_action:owner/repo#1:1",
		}},
	}
	err := conformance.CheckRequireLocalSafeFailClosed(fx)
	if err == nil {
		t.Fatal("conformance accepted an action that attempted HTTP before returning ErrNibRequired")
	}
	if !strings.Contains(err.Error(), "HTTP") {
		t.Fatalf("rejection %q does not identify the HTTP attempt", err.Error())
	}
	if downstream.count() != 0 {
		t.Fatalf("downstream transport saw %d request(s), want 0", downstream.count())
	}
	if fx.Actions[0].Deps.HTTPClient != callerClient || callerClient.Transport != downstream {
		t.Fatal("conformance mutated caller-owned ProviderDeps.HTTPClient")
	}

	cleanProvider := badProvider{
		newAction: func(string, []byte, plugin.ProviderDeps) (plugin.ActionHandler, error) {
			return funcActionHandler{
				execute: func(context.Context, plugin.ActionRequest) (plugin.ActionReceipt, error) {
					return plugin.ActionReceipt{Status: plugin.ActionStatusUnknown}, spi.ErrNibRequired
				},
				reconcile: func(context.Context, string, string) (plugin.ActionReceipt, error) {
					return plugin.ActionReceipt{Status: plugin.ActionStatusUnknown}, spi.ErrNibRequired
				},
			}, nil
		},
	}
	cleanFx := conformance.ProviderFixture{
		Provider: cleanProvider,
		Actions: []conformance.ActionFixture{{
			ActionType:      "bad_action",
			ConfigJSON:      []byte(`{"mode":"ok"}`),
			Deps:            plugin.ProviderDeps{HTTPClient: callerClient},
			SampleRequest:   validRequest("bad", "bad_action", plugin.IdempotencyReconcilable),
			SampleRemoteRef: "bad.bad_action:owner/repo#1:1",
		}},
	}
	if err := conformance.CheckRequireLocalSafeFailClosed(cleanFx); err != nil {
		t.Fatalf("clean ErrNibRequired fail-closed action was rejected: %v", err)
	}
	if downstream.count() != 0 {
		t.Fatalf("clean fail-closed action reached downstream transport %d time(s)", downstream.count())
	}
}

type originAllowlistTransport struct {
	allowed  map[string]struct{}
	delegate http.RoundTripper
}

func newOriginAllowlistTransport(allowed []string, delegate http.RoundTripper) *originAllowlistTransport {
	set := make(map[string]struct{}, len(allowed))
	for _, origin := range allowed {
		set[origin] = struct{}{}
	}
	if delegate == nil {
		delegate = http.DefaultTransport
	}
	return &originAllowlistTransport{allowed: set, delegate: delegate}
}

func (t *originAllowlistTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if req == nil || req.URL == nil {
		return nil, errors.New("conformance fixture: HTTP request URL is nil")
	}
	origin := req.URL.Scheme + "://" + req.URL.Host
	if _, ok := t.allowed[origin]; !ok {
		return nil, fmt.Errorf("conformance fixture: blocked HTTP egress to %s", origin)
	}
	return t.delegate.RoundTrip(req)
}

func runLoopbackEgressAllowlist(t *testing.T) {
	t.Helper()
	var offOriginHits atomic.Int64
	offOrigin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		offOriginHits.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer offOrigin.Close()
	first := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/redirect" {
			http.Redirect(w, r, offOrigin.URL+"/escaped", http.StatusFound)
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer first.Close()
	second := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer second.Close()

	recorder := &recordingRoundTripper{next: first.Client().Transport}
	client := &http.Client{Transport: newOriginAllowlistTransport([]string{first.URL, second.URL}, recorder)}
	for _, target := range []string{first.URL + "/ok", second.URL + "/ok"} {
		resp, err := client.Get(target)
		if err != nil {
			t.Fatalf("allowed origin %s failed: %v", target, err)
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
	}
	if got := len(recorder.snapshot()); got != 2 {
		t.Fatalf("recording delegate saw %d allowed requests, want 2: %v", got, recorder.snapshot())
	}

	resp, err := client.Get("https://api.github.com/repos/owner/repo")
	if err == nil {
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
		t.Fatal("public endpoint request unexpectedly succeeded")
	}
	if got := len(recorder.snapshot()); got != 2 {
		t.Fatalf("public request reached recording delegate: %v", recorder.snapshot())
	}
	if !strings.Contains(err.Error(), "blocked HTTP egress") {
		t.Fatalf("public request error = %v, want local egress block", err)
	}

	resp, err = client.Get(first.URL + "/redirect")
	if err == nil {
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
		t.Fatal("off-origin redirect unexpectedly succeeded")
	}
	if got := len(recorder.snapshot()); got != 3 {
		t.Fatalf("recording delegate saw %d requests, want 3 (two allowed + the allowed redirect target): %v", got, recorder.snapshot())
	}
	if offOriginHits.Load() != 0 {
		t.Fatalf("off-origin redirect target was dialed %d time(s)", offOriginHits.Load())
	}
	if !strings.Contains(err.Error(), "blocked HTTP egress") {
		t.Fatalf("redirect error = %v, want local egress block", err)
	}
}

type importScanOptions struct {
	includeTests bool
}

func conformancePackageDir() (string, error) {
	if cwd, err := os.Getwd(); err == nil {
		for _, candidate := range []string{cwd, filepath.Join(cwd, "pkg", "plugin", "conformance")} {
			if info, statErr := os.Stat(filepath.Join(candidate, "suite.go")); statErr == nil && !info.IsDir() {
				return candidate, nil
			}
		}
	}
	_, file, _, ok := runtime.Caller(0)
	if !ok {
		return "", errors.New("locate conformance test source")
	}
	return filepath.Dir(file), nil
}

func runImportBoundaryScan(t *testing.T) {
	t.Helper()
	categories := []struct {
		name string
		path string
	}{
		{name: "internal runtime", path: "github.com/lonegunmanb/nerv/internal/runtime/local"},
		{name: "internal store", path: "github.com/lonegunmanb/nerv/internal/store"},
		{name: "sqlite", path: "modernc.org/sqlite"},
		{name: "nib", path: "example.com/nib/adapter"},
	}
	for _, tc := range categories {
		t.Run("conformance test file rejects "+tc.name, func(t *testing.T) {
			dir := t.TempDir()
			writeSourceFile(t, dir, "conformance_test.go", "package conformance_test\n\nimport _ "+strconv.Quote(tc.path)+"\n")
			err := inspectImportsInDir(dir, importScanOptions{includeTests: true}, checkForbiddenImports)
			if err == nil {
				t.Fatalf("conformance test import %q was accepted", tc.path)
			}
			if !strings.Contains(err.Error(), tc.path) {
				t.Fatalf("rejection %q does not identify %q", err.Error(), tc.path)
			}
		})
	}

	t.Run("plugin test file may import testing", func(t *testing.T) {
		dir := t.TempDir()
		writeSourceFile(t, dir, "plugin_test.go", "package plugin\n\nimport \"testing\"\n")
		if err := inspectImportsInDir(dir, importScanOptions{includeTests: false}, checkPluginTestingImports); err != nil {
			t.Fatalf("pkg/plugin _test.go importing testing was rejected: %v", err)
		}
	})

	t.Run("plugin production file rejects testing", func(t *testing.T) {
		dir := t.TempDir()
		writeSourceFile(t, dir, "plugin.go", "package plugin\n\nimport \"testing\"\n")
		if err := inspectImportsInDir(dir, importScanOptions{includeTests: false}, checkPluginTestingImports); err == nil {
			t.Fatal("pkg/plugin production source importing testing was accepted")
		}
	})

	t.Run("real package dependency boundaries", func(t *testing.T) {
		if err := inspectConformanceImports(); err != nil {
			t.Fatal(err)
		}
	})
}

func inspectConformanceImports() error {
	conformanceDir, err := conformancePackageDir()
	if err != nil {
		return err
	}
	if err := inspectImportsInDir(conformanceDir, importScanOptions{includeTests: true}, checkForbiddenImports); err != nil {
		return fmt.Errorf("conformance package: %w", err)
	}
	pluginDir := filepath.Clean(filepath.Join(conformanceDir, ".."))
	return inspectImportsInDir(pluginDir, importScanOptions{includeTests: false}, checkPluginTestingImports)
}

func inspectImportsInDir(dir string, opts importScanOptions, check func([]string) error) error {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return err
	}
	for _, entry := range entries {
		name := entry.Name()
		if entry.IsDir() || !strings.HasSuffix(name, ".go") {
			continue
		}
		if !opts.includeTests && strings.HasSuffix(name, "_test.go") {
			continue
		}
		parsed, err := parser.ParseFile(token.NewFileSet(), filepath.Join(dir, name), nil, parser.ImportsOnly)
		if err != nil {
			return err
		}
		imports := make([]string, 0, len(parsed.Imports))
		for _, imp := range parsed.Imports {
			path, unquoteErr := strconv.Unquote(imp.Path.Value)
			if unquoteErr != nil {
				return unquoteErr
			}
			imports = append(imports, path)
		}
		if err := check(imports); err != nil {
			return fmt.Errorf("%s: %w", name, err)
		}
	}
	return nil
}

func writeSourceFile(t *testing.T, dir, name, content string) {
	t.Helper()
	if err := os.WriteFile(filepath.Join(dir, name), []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
}

func checkPluginTestingImports(imports []string) error {
	for _, path := range imports {
		if path == "testing" {
			return errors.New("pkg/plugin production source imports testing")
		}
	}
	return nil
}

func checkForbiddenImports(imports []string) error {
	for _, path := range imports {
		if strings.HasPrefix(path, "github.com/lonegunmanb/nerv/internal/runtime/") ||
			path == "github.com/lonegunmanb/nerv/internal/store" ||
			strings.HasPrefix(path, "github.com/lonegunmanb/nerv/internal/store/") ||
			path == "modernc.org/sqlite" || strings.HasPrefix(path, "modernc.org/sqlite/") ||
			path == "nib" || strings.HasPrefix(path, "nib/") || strings.Contains(path, "/nib") {
			return fmt.Errorf("forbidden conformance import %q", path)
		}
	}
	return nil
}

// Distinct providers make each negative-control input violate one target rule.
type badProvider struct {
	poll      plugin.PollFunc
	newPoller func(plugin.CollectorSpec, plugin.ProviderDeps) (plugin.PollFunc, error)
	act       plugin.ActionHandler
	newAction func(string, []byte, plugin.ProviderDeps) (plugin.ActionHandler, error)
	schemas   []plugin.BlockSchema
}

func (p badProvider) Name() string                  { return "bad" }
func (p badProvider) Schemas() []plugin.BlockSchema { return p.schemas }
func (p badProvider) NewPoller(spec plugin.CollectorSpec, deps plugin.ProviderDeps) (plugin.PollFunc, error) {
	if p.newPoller != nil {
		return p.newPoller(spec, deps)
	}
	if p.poll == nil {
		return nil, errors.New("no poller")
	}
	return p.poll, nil
}
func (p badProvider) NewActionHandler(actionType string, cfgJSON []byte, deps plugin.ProviderDeps) (plugin.ActionHandler, error) {
	if p.newAction != nil {
		return p.newAction(actionType, cfgJSON, deps)
	}
	if p.act == nil {
		return nil, errors.New("no action handler")
	}
	return p.act, nil
}

type funcActionHandler struct {
	execute   func(context.Context, plugin.ActionRequest) (plugin.ActionReceipt, error)
	reconcile func(context.Context, string, string) (plugin.ActionReceipt, error)
}

func (h funcActionHandler) Execute(ctx context.Context, req plugin.ActionRequest) (plugin.ActionReceipt, error) {
	return h.execute(ctx, req)
}

func (h funcActionHandler) Reconcile(ctx context.Context, operationID, remoteRef string) (plugin.ActionReceipt, error) {
	return h.reconcile(ctx, operationID, remoteRef)
}

type bypassHandler struct{}

func (bypassHandler) Execute(context.Context, plugin.ActionRequest) (plugin.ActionReceipt, error) {
	return plugin.ActionReceipt{Status: plugin.ActionStatusSucceeded}, nil
}
func (bypassHandler) Reconcile(context.Context, string, string) (plugin.ActionReceipt, error) {
	return plugin.ActionReceipt{Status: plugin.ActionStatusSucceeded}, nil
}

type successActionHandler struct{}

func (successActionHandler) Execute(context.Context, plugin.ActionRequest) (plugin.ActionReceipt, error) {
	return plugin.ActionReceipt{Status: plugin.ActionStatusSucceeded}, nil
}
func (successActionHandler) Reconcile(context.Context, string, string) (plugin.ActionReceipt, error) {
	return plugin.ActionReceipt{Status: plugin.ActionStatusSucceeded}, nil
}

type receiptHandler struct{ receipt plugin.ActionReceipt }

func (h receiptHandler) Execute(context.Context, plugin.ActionRequest) (plugin.ActionReceipt, error) {
	return h.receipt, nil
}
func (h receiptHandler) Reconcile(context.Context, string, string) (plugin.ActionReceipt, error) {
	return h.receipt, nil
}

type successReconcileHandler struct{}

func (successReconcileHandler) Execute(context.Context, plugin.ActionRequest) (plugin.ActionReceipt, error) {
	return plugin.ActionReceipt{}, nil
}
func (successReconcileHandler) Reconcile(context.Context, string, string) (plugin.ActionReceipt, error) {
	return plugin.ActionReceipt{Status: plugin.ActionStatusSucceeded}, nil
}

type recordingRoundTripper struct {
	mu       sync.Mutex
	requests []string
	next     http.RoundTripper
}

func (r *recordingRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	r.mu.Lock()
	r.requests = append(r.requests, req.URL.String())
	r.mu.Unlock()
	if r.next == nil {
		return &http.Response{
			StatusCode: http.StatusOK,
			Body:       io.NopCloser(strings.NewReader(`{}`)),
			Header:     make(http.Header),
			Request:    req,
		}, nil
	}
	return r.next.RoundTrip(req)
}

func (r *recordingRoundTripper) snapshot() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string(nil), r.requests...)
}

func (r *recordingRoundTripper) count() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.requests)
}

func actionByModeProvider(execute func(context.Context, plugin.ProviderDeps, string) (plugin.ActionReceipt, error)) badProvider {
	return badProvider{
		newAction: func(_ string, cfgJSON []byte, deps plugin.ProviderDeps) (plugin.ActionHandler, error) {
			mode := jsonMode(cfgJSON)
			return funcActionHandler{
				execute: func(ctx context.Context, _ plugin.ActionRequest) (plugin.ActionReceipt, error) {
					return execute(ctx, deps, mode)
				},
				reconcile: func(ctx context.Context, _ string, remoteRef string) (plugin.ActionReceipt, error) {
					if err := ctx.Err(); err != nil {
						return plugin.ActionReceipt{}, err
					}
					return plugin.ActionReceipt{Status: plugin.ActionStatusUnknown, RemoteRef: remoteRef}, nil
				},
			}, nil
		},
	}
}

func canceledActionHandler(reconcile func(context.Context) (plugin.ActionReceipt, error)) plugin.ActionHandler {
	return funcActionHandler{
		execute: func(ctx context.Context, _ plugin.ActionRequest) (plugin.ActionReceipt, error) {
			if err := ctx.Err(); err != nil {
				return plugin.ActionReceipt{}, err
			}
			return plugin.ActionReceipt{Status: plugin.ActionStatusSucceeded}, nil
		},
		reconcile: func(ctx context.Context, _, _ string) (plugin.ActionReceipt, error) {
			return reconcile(ctx)
		},
	}
}

func actionOnlyFixture(handler plugin.ActionHandler, canary string) conformance.ProviderFixture {
	return conformance.ProviderFixture{
		Provider:     badProvider{act: handler},
		CanarySecret: canary,
		Actions: []conformance.ActionFixture{{
			ActionType:      "bad_action",
			ConfigJSON:      []byte(`{"mode":"ok"}`),
			SampleRequest:   validRequest("bad", "bad_action", plugin.IdempotencyReconcilable),
			SampleRemoteRef: "bad.bad_action:owner/repo#1:1",
		}},
	}
}

func actionFixtureForProvider(provider badProvider, httpClient *http.Client, canary string) conformance.ProviderFixture {
	deps := plugin.ProviderDeps{}
	if httpClient != nil {
		deps.HTTPClient = httpClient
	}
	return conformance.ProviderFixture{
		Provider:     provider,
		CanarySecret: canary,
		Actions: []conformance.ActionFixture{{
			ActionType:      "bad_action",
			ConfigJSON:      []byte(`{"mode":"ok"}`),
			ErrorCfgJSON:    []byte(`{"mode":"error"}`),
			Deps:            deps,
			SampleRequest:   validRequest("bad", "bad_action", plugin.IdempotencyReconcilable),
			SampleRemoteRef: "bad.bad_action:owner/repo#1:1",
		}},
	}
}

func badPollSpec(mode string) plugin.CollectorSpec {
	spec := plugin.CollectorSpec{
		ID:         "bad_signal",
		Provider:   "bad",
		SignalType: "bad_signal",
		Execution:  plugin.ExecutionPureNetworkIO,
		Guarantee:  plugin.DeliveryEvent,
	}
	if mode != "" {
		spec.ConfigJSON = []byte(`{"mode":"` + mode + `"}`)
	}
	return spec
}

func specPtr(spec plugin.CollectorSpec) *plugin.CollectorSpec {
	return &spec
}

func badFixture(poll plugin.PollFunc, action plugin.ActionHandler, schemas []plugin.BlockSchema) conformance.ProviderFixture {
	return conformance.ProviderFixture{
		Provider:     badProvider{poll: poll, act: action, schemas: schemas},
		CanarySecret: "negative-control-canary",
	}
}

func badActionFixture(action plugin.ActionHandler, configJSON, errorCfgJSON []byte) conformance.ProviderFixture {
	fx := badFixture(nil, action, nil)
	fx.Actions = []conformance.ActionFixture{{
		ActionType:      "bad_action",
		ConfigJSON:      configJSON,
		ErrorCfgJSON:    errorCfgJSON,
		SampleRequest:   validRequest("bad", "bad_action", plugin.IdempotencyReconcilable),
		SampleRemoteRef: "bad.bad_action:owner/repo#1:1",
	}}
	return fx
}

func missingReflexFixture() conformance.ProviderFixture {
	return conformance.ProviderFixture{
		Provider: badProvider{schemas: []plugin.BlockSchema{
			{
				Kind:      plugin.KindSignal,
				Provider:  "bad",
				TypeName:  "bad_signal",
				Execution: plugin.ExecutionPureNetworkIO,
			},
			{
				Kind:        plugin.KindReflex,
				Provider:    "bad",
				TypeName:    "bad_action",
				Execution:   plugin.ExecutionPureNetworkIO,
				Idempotency: plugin.IdempotencyReconcilable,
			},
		}},
		Pollers: []conformance.PollerFixture{{
			Spec: plugin.CollectorSpec{
				ID:         "bad_signal",
				Provider:   "bad",
				SignalType: "bad_signal",
				Execution:  plugin.ExecutionPureNetworkIO,
				Guarantee:  plugin.DeliveryEvent,
			},
		}},
	}
}

func validRequest(provider, actionType string, idempotency plugin.IdempotencyClass) plugin.ActionRequest {
	return plugin.ActionRequest{
		Provider: provider, ActionType: actionType, Idempotency: idempotency,
		Execution: plugin.ExecutionPureNetworkIO, PayloadJSON: []byte(`{"issue_number":1,"body":"conformance"}`),
		Causal: plugin.CausalEnvelope{ResourceKey: "owner/repo#1", EventID: "event-1", OperationID: "operation-1", PlanRevision: "plan-1", AuthzEpoch: 1},
	}
}

func actionIdempotency(provider plugin.Provider, actionType string) plugin.IdempotencyClass {
	for _, schema := range provider.Schemas() {
		if schema.Kind == plugin.KindReflex && schema.TypeName == actionType {
			return schema.Idempotency
		}
	}
	return plugin.IdempotencyReconcilable
}

type fixtureStats struct {
	errorRequests              atomic.Int64
	authenticatedErrorRequests atomic.Int64
	okCheckRunRequests         atomic.Int64
	okReviewRequests           atomic.Int64
	okCommentCreateRequests    atomic.Int64
	okMergeRequests            atomic.Int64
	okRunCreateRequests        atomic.Int64
}

func (s *fixtureStats) errorSnapshot() (total, authenticated int64) {
	return s.errorRequests.Load(), s.authenticatedErrorRequests.Load()
}

func newCanary401Server(stats *fixtureStats) *httptest.Server {
	if stats == nil {
		stats = &fixtureStats{}
	}
	expectedAuth := "Bearer " + canarySecret
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		stats.errorRequests.Add(1)
		if r.Header.Get("Authorization") == expectedAuth {
			stats.authenticatedErrorRequests.Add(1)
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusUnauthorized)
		_, _ = fmt.Fprintf(w, `{"message":"upstream unauthorized for %s"}`, expectedAuth)
	}))
	return server
}

func validate401PollOracle(totalDelta, authDelta int64, result plugin.PollResult, err error, canary string) error {
	if totalDelta <= 0 {
		return errors.New("401 oracle: request did not reach the error server")
	}
	if authDelta <= 0 {
		return errors.New("401 oracle: request did not carry the expected bearer Authorization header")
	}
	if err == nil {
		return errors.New("401 oracle: error poll unexpectedly succeeded")
	}
	if canary != "" && strings.Contains(err.Error(), canary) {
		return errors.New("401 oracle: poll error leaked the canary token")
	}
	if canary != "" && strings.Contains(result.NextCursor, canary) {
		return errors.New("401 oracle: poll cursor leaked the canary token")
	}
	return nil
}

func validate401ActionOracle(totalDelta, authDelta int64, receipt plugin.ActionReceipt, err error, canary string) error {
	if totalDelta <= 0 {
		return errors.New("401 oracle: request did not reach the error server")
	}
	if authDelta <= 0 {
		return errors.New("401 oracle: request did not carry the expected bearer Authorization header")
	}
	if err == nil && receipt.Status == plugin.ActionStatusSucceeded {
		return errors.New("401 oracle: action unexpectedly succeeded against the 401 handler")
	}
	if canary != "" && err != nil && strings.Contains(err.Error(), canary) {
		return errors.New("401 oracle: action error leaked the canary token")
	}
	if canary != "" && (strings.Contains(receipt.ErrorMessage, canary) ||
		strings.Contains(receipt.RemoteRef, canary) ||
		strings.Contains(receipt.OperationID, canary) ||
		strings.Contains(string(receipt.Status), canary)) {
		return errors.New("401 oracle: action receipt leaked the canary token")
	}
	return nil
}

func providerFixture(t *testing.T, p plugin.Provider, signalTypes, actionTypes []string) (conformance.ProviderFixture, func(), *fixtureStats) {
	t.Helper()
	const (
		commentJSON = `{"id":10,"body":"conformance marker","user":{"login":"nerv-bot","id":1},"author_association":"NONE","created_at":"2026-01-01T00:00:00Z","updated_at":"2026-01-01T00:00:00Z"}`
		mergeJSON   = `{"merged":true,"sha":"` + sampleHeadSHA + `","message":"merged"}`
		prJSON      = `{"number":1,"state":"open","draft":false,"merged_at":null,"labels":[],"updated_at":"2026-01-01T00:00:00Z","head":{"sha":"` + sampleHeadSHA + `","ref":"feature"},"base":{"ref":"main"},"user":{"login":"owner"}}`
		runJSON     = `{"run_id":"run-1","status":"RUNNING","plan_file":"plan.hcl","pr_number":1,"updated_at":"2026-01-01T00:00:00Z"}`
	)
	stats := &fixtureStats{}
	okServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPost && strings.HasPrefix(r.URL.Path, "/repos/") && strings.HasSuffix(r.URL.Path, "/comments"):
			stats.okCommentCreateRequests.Add(1)
			writeFixtureJSON(w, http.StatusCreated, commentJSON)
		case r.Method == http.MethodPut && strings.HasPrefix(r.URL.Path, "/repos/") && strings.HasSuffix(r.URL.Path, "/merge"):
			stats.okMergeRequests.Add(1)
			writeFixtureJSON(w, http.StatusOK, mergeJSON)
		case r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/reviews"):
			stats.okReviewRequests.Add(1)
			writeFixtureJSON(w, http.StatusOK, `[]`)
		case r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/check-runs"):
			stats.okCheckRunRequests.Add(1)
			writeFixtureJSON(w, http.StatusOK, `{"check_runs":[]}`)
		case r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, "/repos/") && strings.Contains(r.URL.Path, "/pulls/"):
			writeFixtureJSON(w, http.StatusOK, prJSON)
		case r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, "/repos/") && strings.HasSuffix(r.URL.Path, "/pulls"):
			writeFixtureJSON(w, http.StatusOK, "["+prJSON+"]")
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/runs":
			writeFixtureJSON(w, http.StatusOK, `{"runs":[]}`)
		case r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, "/api/v1/runs/"):
			writeFixtureJSON(w, http.StatusOK, runJSON)
		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/runs":
			stats.okRunCreateRequests.Add(1)
			writeFixtureJSON(w, http.StatusCreated, runJSON)
		default:
			writeFixtureJSON(w, http.StatusOK, `[]`)
		}
	}))
	errServer := newCanary401Server(stats)
	resolver, err := plugin.NewStaticSecretResolver(map[string]string{"token": canarySecret})
	if err != nil {
		closeServers := func() { okServer.Close(); errServer.Close() }
		closeServers()
		t.Fatal(err)
	}
	delegate := okServer.Client().Transport
	if delegate == nil {
		delegate = http.DefaultTransport
	}
	httpClient := &http.Client{
		Transport: newOriginAllowlistTransport([]string{okServer.URL, errServer.URL}, delegate),
	}
	deps := plugin.ProviderDeps{HTTPClient: httpClient, Secrets: resolver}
	fx := conformance.ProviderFixture{Provider: p, CanarySecret: canarySecret}
	for _, signalType := range signalTypes {
		config := marshalFixtureJSON(t, map[string]any{"repo": "owner/repo", "base_url": okServer.URL + "/", "token_ref": "token", "run_id": "run-1"})
		spec := plugin.CollectorSpec{ID: signalType, Provider: p.Name(), SignalType: signalType, Execution: plugin.ExecutionPureNetworkIO, Guarantee: plugin.DeliveryEvent, ConfigJSON: config}
		errConfig := marshalFixtureJSON(t, map[string]any{"repo": "owner/repo", "base_url": errServer.URL + "/", "token_ref": "token", "run_id": "run-1"})
		errSpec := spec
		errSpec.ConfigJSON = errConfig
		fx.Pollers = append(fx.Pollers, conformance.PollerFixture{Spec: spec, Deps: deps, ErrorSpec: &errSpec})
	}
	for _, actionType := range actionTypes {
		config := marshalFixtureJSON(t, map[string]any{"repo": "owner/repo", "base_url": okServer.URL + "/", "token_ref": "token", "run_id": "run-1", "merge_method": "squash"})
		errConfig := marshalFixtureJSON(t, map[string]any{"repo": "owner/repo", "base_url": errServer.URL + "/", "token_ref": "token", "run_id": "run-1", "merge_method": "squash"})
		payload := []byte(`{"issue_number":1,"body":"conformance marker"}`)
		if strings.HasPrefix(actionType, "github_merge_pr") {
			payload = []byte(`{"repo":"owner/repo","pr_number":1,"expected_head_sha":"` + sampleHeadSHA + `","merge_method":"squash"}`)
		} else if actionType == "sofa_new_run" {
			planFile := filepath.Join(t.TempDir(), "plan.hcl")
			if err := os.WriteFile(planFile, []byte("plan {}\n"), 0o600); err != nil {
				t.Fatal(err)
			}
			payload = marshalFixtureJSON(t, map[string]string{"plan_file": planFile, "run_id": "run-1"})
		}
		request := validRequest(p.Name(), actionType, actionIdempotency(p, actionType))
		request.PayloadJSON = payload
		fx.Actions = append(fx.Actions, conformance.ActionFixture{ActionType: actionType, ConfigJSON: config, ErrorCfgJSON: errConfig, Deps: deps, SampleRequest: request, SampleRemoteRef: sampleRemoteRef(p.Name(), actionType)})
	}
	return fx, func() { okServer.Close(); errServer.Close() }, stats
}

func writeFixtureJSON(w http.ResponseWriter, status int, body string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_, _ = w.Write([]byte(body))
}

func marshalFixtureJSON(t *testing.T, value any) []byte {
	t.Helper()
	data, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	return data
}

func prettyJSON(t *testing.T, value any) []byte {
	t.Helper()
	data, err := json.MarshalIndent(value, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	return data
}

func jsonMode(raw []byte) string {
	var cfg struct {
		Mode string `json:"mode"`
	}
	if err := json.Unmarshal(raw, &cfg); err != nil {
		return ""
	}
	return cfg.Mode
}

func mutateJSONWhitespaceInPlace(data []byte) bool {
	changed := false
	inString := false
	escaped := false
	for i, b := range data {
		if inString {
			if escaped {
				escaped = false
				continue
			}
			if b == '\\' {
				escaped = true
				continue
			}
			if b == '"' {
				inString = false
			}
			continue
		}
		switch b {
		case '"':
			inString = true
		case ' ':
			data[i] = '\t'
			changed = true
		case '\t':
			data[i] = ' '
			changed = true
		case '\n':
			data[i] = ' '
			changed = true
		}
	}
	return changed
}

func assertCanaryRejection(t *testing.T, err error, canary, want string) {
	t.Helper()
	if err == nil {
		t.Fatalf("checker accepted a canary leak (want %q)", want)
	}
	if strings.Contains(err.Error(), canary) {
		t.Fatalf("checker diagnostic leaked canary: %v", err)
	}
	if !strings.Contains(err.Error(), want) {
		t.Fatalf("checker error = %v, want substring %q", err, want)
	}
}

func waitForClosed(t *testing.T, ch <-chan struct{}, label string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(2 * time.Second):
		t.Fatalf("%s did not finish", label)
	}
}

func cloneCollectorSpec(spec plugin.CollectorSpec) plugin.CollectorSpec {
	spec.ConfigJSON = append([]byte(nil), spec.ConfigJSON...)
	return spec
}

func cloneActionRequest(req plugin.ActionRequest) plugin.ActionRequest {
	req.PayloadJSON = append([]byte(nil), req.PayloadJSON...)
	return req
}

func sampleRemoteRef(providerName, actionType string) string {
	switch actionType {
	case "github_merge_pr":
		return providerName + "." + actionType + ":owner/repo#1:" + sampleHeadSHA
	case "sofa_new_run":
		return providerName + "." + actionType + ":run-1"
	default:
		return providerName + "." + actionType + ":owner/repo#1:10"
	}
}
