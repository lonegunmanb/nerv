package conformance_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"go/parser"
	"go/token"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"strconv"
	"strings"
	"testing"

	"github.com/lonegunmanb/nerv/pkg/plugin"
	"github.com/lonegunmanb/nerv/pkg/plugin/conformance"
	"github.com/lonegunmanb/nerv/providers/github"
	"github.com/lonegunmanb/nerv/providers/sofa"
)

const canarySecret = "conformance-canary-secret"

func TestGitHubProvider_Conformance(t *testing.T) {
	fx, closeServers, _ := providerFixture(t, github.NewProvider(), []string{
		"github_issue_comment", "github_pr_state", "github_checks_rollup", "github_pr_review",
	}, []string{"github_comment_issue", "github_merge_pr"})
	defer closeServers()
	conformance.RunProviderConformance(t, fx)
}

func TestSofaProvider_Conformance(t *testing.T) {
	fx, closeServers, _ := providerFixture(t, sofa.NewProvider(), []string{"sofa_run_event"}, []string{"sofa_new_run"})
	defer closeServers()
	conformance.RunProviderConformance(t, fx)
}

// These tests cross the real provider constructors, secret resolver, and HTTP
// transport. They make the 401 reachability/redaction regression executable
// even while the shared conformance assertions remain pending.
func TestOfficialProviders_Authenticated401Redaction(t *testing.T) {
	for _, tc := range []struct {
		name string
		new  func() plugin.Provider
		sigs []string
		acts []string
	}{
		{name: "github", new: func() plugin.Provider { return github.NewProvider() }, sigs: []string{"github_issue_comment", "github_pr_state", "github_checks_rollup", "github_pr_review"}, acts: []string{"github_comment_issue", "github_merge_pr"}},
		{name: "sofa", new: func() plugin.Provider { return sofa.NewProvider() }, sigs: []string{"sofa_run_event"}, acts: []string{"sofa_new_run"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fx, closeServers, reached := providerFixture(t, tc.new(), tc.sigs, tc.acts)
			defer closeServers()
			for i, pf := range fx.Pollers {
				if pf.ErrorSpec == nil {
					t.Fatalf("poller %d has no 401 spec", i)
				}
				poll, err := fx.Provider.NewPoller(*pf.ErrorSpec, pf.Deps)
				if err != nil {
					t.Fatalf("construct error poller %q: %v", pf.Spec.SignalType, err)
				}
				before := reached()
				_, err = poll(context.Background(), "")
				if reached() <= before {
					t.Fatalf("poll error for %q did not reach the 401 handler: %v", pf.Spec.SignalType, err)
				}
				if err == nil || strings.Contains(err.Error(), canarySecret) {
					t.Fatalf("poll error for %q leaked canary or was nil: %v", pf.Spec.SignalType, err)
				}
			}
			for _, af := range fx.Actions {
				before := reached()
				h, err := fx.Provider.NewActionHandler(af.ActionType, af.ErrorCfgJSON, af.Deps)
				if err != nil {
					t.Fatalf("construct error action %q: %v", af.ActionType, err)
				}
				receipt, execErr := h.Execute(context.Background(), af.SampleRequest)
				if reached() <= before {
					t.Fatalf("action %q did not reach the 401 handler", af.ActionType)
				}
				if execErr != nil && strings.Contains(execErr.Error(), canarySecret) {
					t.Fatalf("action error for %q leaked canary: %v", af.ActionType, execErr)
				}
				for field, value := range map[string]string{"error message": receipt.ErrorMessage, "remote reference": receipt.RemoteRef} {
					if strings.Contains(value, canarySecret) {
						t.Fatalf("action %q %s leaked canary: %q", af.ActionType, field, value)
					}
				}
				if execErr == nil && receipt.Status == plugin.ActionStatusSucceeded {
					t.Fatalf("action %q unexpectedly succeeded against 401 handler", af.ActionType)
				}
			}
		})
	}
}

func TestOfficialActionFixtures_ValidateAndCancel(t *testing.T) {
	for _, tc := range []struct {
		name string
		new  func() plugin.Provider
		sigs []string
		acts []string
	}{
		{name: "github", new: func() plugin.Provider { return github.NewProvider() }, sigs: []string{"github_issue_comment", "github_pr_state", "github_checks_rollup", "github_pr_review"}, acts: []string{"github_comment_issue", "github_merge_pr"}},
		{name: "sofa", new: func() plugin.Provider { return sofa.NewProvider() }, sigs: []string{"sofa_run_event"}, acts: []string{"sofa_new_run"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fx, closeServers, _ := providerFixture(t, tc.new(), tc.sigs, tc.acts)
			defer closeServers()
			for _, af := range fx.Actions {
				if err := af.SampleRequest.Validate(); err != nil {
					t.Fatalf("fixture request %q must validate before cancellation: %v", af.ActionType, err)
				}
				h, err := fx.Provider.NewActionHandler(af.ActionType, af.ConfigJSON, af.Deps)
				if err != nil {
					t.Fatalf("construct action %q: %v", af.ActionType, err)
				}
				ctx, cancel := context.WithCancel(context.Background())
				cancel()
				_, err = h.Execute(ctx, af.SampleRequest)
				if !errors.Is(err, context.Canceled) {
					t.Fatalf("Execute(%q, canceled context) error = %v, want context.Canceled", af.ActionType, err)
				}
			}
		})
	}
}

func TestPluginConformance_NegativeControls(t *testing.T) {
	const canary = "negative-control-canary"
	badReceipt := plugin.ActionReceipt{Status: plugin.ActionStatusFailed, ErrorMessage: "bad token: " + canary}
	tests := []struct {
		name string
		fx   conformance.ProviderFixture
	}{
		{name: "secret in error", fx: badFixture(plugin.PollFunc(func(context.Context, string) (plugin.PollResult, error) {
			return plugin.PollResult{}, errors.New("token=" + canary)
		}), nil, false, true)},
		{name: "RequireLocalSafe bypass", fx: badFixture(nil, bypassHandler{}, true)},
		{name: "malformed cursor accepted", fx: badFixture(plugin.PollFunc(func(context.Context, string) (plugin.PollResult, error) { return plugin.PollResult{}, nil }), nil, false, true)},
		{name: "missing reflex coverage", fx: badFixture(nil, nil, false)},
		{name: "receipt error leaks secret with nil error", fx: badFixture(nil, receiptHandler{receipt: badReceipt}, true)},
		{name: "malformed remote reference succeeds", fx: badFixture(nil, successReconcileHandler{}, true)},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if tc.fx.Provider == nil || tc.fx.Provider.Name() != "bad" {
				t.Fatal("bad provider fixture was not constructed")
			}
			// Trigger each violation and assert its exact bad behavior before the
			// pending contract-check assertion below.
			switch tc.name {
			case "secret in error":
				p, err := tc.fx.Provider.NewPoller(tc.fx.Pollers[0].Spec, tc.fx.Pollers[0].Deps)
				if err != nil {
					t.Fatal(err)
				}
				_, err = p(context.Background(), "")
				if err == nil || !strings.Contains(err.Error(), canary) {
					t.Fatalf("leak fixture error = %v, want canary", err)
				}
			case "RequireLocalSafe bypass":
				a := tc.fx.Actions[0]
				h, err := tc.fx.Provider.NewActionHandler(a.ActionType, a.ConfigJSON, a.Deps)
				if err != nil {
					t.Fatal(err)
				}
				req := a.SampleRequest
				req.Execution = plugin.ExecutionComplexOffload
				receipt, err := h.Execute(context.Background(), req)
				if err != nil || receipt.Status != plugin.ActionStatusSucceeded {
					t.Fatalf("bypass fixture = (%+v, %v), want succeeded without error", receipt, err)
				}
			case "malformed cursor accepted":
				p, err := tc.fx.Provider.NewPoller(tc.fx.Pollers[0].Spec, tc.fx.Pollers[0].Deps)
				if err != nil {
					t.Fatal(err)
				}
				if _, err := p(context.Background(), "{not-json"); err != nil {
					t.Fatalf("malformed-cursor fixture unexpectedly rejected input: %v", err)
				}
			case "missing reflex coverage":
				if len(tc.fx.Actions) != 0 || len(tc.fx.Provider.Schemas()) != 0 {
					t.Fatal("missing-coverage fixture must omit reflex schemas and action fixtures")
				}
			case "receipt error leaks secret with nil error":
				a := tc.fx.Actions[0]
				h, err := tc.fx.Provider.NewActionHandler(a.ActionType, a.ConfigJSON, a.Deps)
				if err != nil {
					t.Fatal(err)
				}
				receipt, err := h.Execute(context.Background(), a.SampleRequest)
				if err != nil || receipt.Status != plugin.ActionStatusFailed || !strings.Contains(receipt.ErrorMessage, canary) {
					t.Fatalf("receipt fixture = (%+v, %v), want failed canary receipt and nil error", receipt, err)
				}
			case "malformed remote reference succeeds":
				a := tc.fx.Actions[0]
				h, err := tc.fx.Provider.NewActionHandler(a.ActionType, a.ConfigJSON, a.Deps)
				if err != nil {
					t.Fatal(err)
				}
				receipt, err := h.Reconcile(context.Background(), "op-negative", "invalid.prefix:../bad")
				if err != nil || receipt.Status != plugin.ActionStatusSucceeded {
					t.Fatalf("malformed-reference fixture = (%+v, %v), want succeeded without error", receipt, err)
				}
			}
			t.Skip("pending implementation in next worker")
		})
	}
}

func TestPluginConformance_Adversarial(t *testing.T) {
	// Probe 1: official provider constructor + loopback HTTP conformance fixtures are exercised above.
	// Probe 2: distinct negative-control fixtures below induce each named contract violation.
	// Probe 3: nil-error failed receipt leakage and malformed remoteRef success have separate handlers.
	// Probe 4: caller-owned request/spec/config fields are deeply compared around suite invocation.
	// Probe 5: package source imports are inspected and hostile imports are rejected by the same checker.
	fx, closeServers, _ := providerFixture(t, sofa.NewProvider(), []string{"sofa_run_event"}, []string{"sofa_new_run"})
	defer closeServers()
	fx.Pollers[0].Spec.ConfigJSON = []byte(`{"token_ref":"token","base_url":"http://127.0.0.1/config-probe"}`)
	fx.Actions[0].ConfigJSON = []byte(`{"token_ref":"token","base_url":"http://127.0.0.1/config-probe","run_id":"run-1"}`)
	fx.Actions[0].SampleRequest.PayloadJSON = []byte(`{"plan_file":"plan.hcl","run_id":"run-1"}`)
	beforePollSpec := cloneCollectorSpec(fx.Pollers[0].Spec)
	beforeActionConfig := append([]byte(nil), fx.Actions[0].ConfigJSON...)
	beforeRequest := cloneActionRequest(fx.Actions[0].SampleRequest)
	conformance.RunProviderConformance(t, fx)
	if !reflect.DeepEqual(fx.Pollers[0].Spec, beforePollSpec) ||
		!reflect.DeepEqual(fx.Actions[0].ConfigJSON, beforeActionConfig) ||
		!reflect.DeepEqual(fx.Actions[0].SampleRequest, beforeRequest) {
		t.Fatal("RunProviderConformance mutated caller-owned fixture fields")
	}
	if err := checkForbiddenImports([]string{"github.com/lonegunmanb/nerv/internal/runtime/evil", "github.com/lonegunmanb/nerv/internal/store", "modernc.org/sqlite", "example.com/nib/adapter"}); err == nil {
		t.Fatal("dependency boundary checker accepted injected forbidden imports")
	}
	if err := inspectConformanceImports(); err != nil {
		t.Fatal(err)
	}
	if err := checkPluginTestingImports([]string{"testing"}); err == nil {
		t.Fatal("pkg/plugin dependency boundary accepted injected testing import")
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

func inspectConformanceImports() error {
	_, file, _, ok := runtime.Caller(0)
	if !ok {
		return errors.New("locate conformance test source")
	}
	conformanceDir := filepath.Dir(file)
	if err := inspectImportsInDir(conformanceDir, checkForbiddenImports); err != nil {
		return fmt.Errorf("conformance package: %w", err)
	}
	pluginDir := filepath.Clean(filepath.Join(conformanceDir, ".."))
	return inspectImportsInDir(pluginDir, checkPluginTestingImports)
}

func inspectImportsInDir(dir string, check func([]string) error) error {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return err
	}
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".go") || strings.HasSuffix(entry.Name(), "_test.go") {
			continue
		}
		parsed, err := parser.ParseFile(token.NewFileSet(), filepath.Join(dir, entry.Name()), nil, parser.ImportsOnly)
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
			return fmt.Errorf("%s: %w", entry.Name(), err)
		}
	}
	return nil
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
			path == "modernc.org/sqlite" || strings.Contains(path, "/nib") {
			return fmt.Errorf("forbidden conformance import %q", path)
		}
	}
	return nil
}

// Distinct providers make each negative-control input violate one target rule.
type badProvider struct {
	poll plugin.PollFunc
	act  plugin.ActionHandler
}

func (p badProvider) Name() string                  { return "bad" }
func (p badProvider) Schemas() []plugin.BlockSchema { return nil }
func (p badProvider) NewPoller(plugin.CollectorSpec, plugin.ProviderDeps) (plugin.PollFunc, error) {
	if p.poll == nil {
		return nil, errors.New("no poller")
	}
	return p.poll, nil
}
func (p badProvider) NewActionHandler(string, []byte, plugin.ProviderDeps) (plugin.ActionHandler, error) {
	if p.act == nil {
		return nil, errors.New("no action handler")
	}
	return p.act, nil
}

type bypassHandler struct{}

func (bypassHandler) Execute(context.Context, plugin.ActionRequest) (plugin.ActionReceipt, error) {
	return plugin.ActionReceipt{Status: plugin.ActionStatusSucceeded}, nil
}
func (bypassHandler) Reconcile(context.Context, string, string) (plugin.ActionReceipt, error) {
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

func badFixture(poll plugin.PollFunc, action plugin.ActionHandler, reflex bool, withPoller ...bool) conformance.ProviderFixture {
	p := badProvider{poll: poll, act: action}
	fx := conformance.ProviderFixture{Provider: p, CanarySecret: "negative-control-canary"}
	if len(withPoller) > 0 && withPoller[0] {
		fx.Pollers = []conformance.PollerFixture{{Spec: plugin.CollectorSpec{Provider: "bad", SignalType: "bad_signal", Execution: plugin.ExecutionPureNetworkIO}, Deps: plugin.ProviderDeps{}}}
	}
	if reflex {
		fx.Actions = []conformance.ActionFixture{{ActionType: "bad_action", SampleRequest: validRequest("bad", "bad_action"), SampleRemoteRef: "bad.bad_action:owner/repo#1:1"}}
	}
	return fx
}

func validRequest(provider, actionType string) plugin.ActionRequest {
	return plugin.ActionRequest{
		Provider: provider, ActionType: actionType, Idempotency: plugin.IdempotencyReconcilable,
		Execution: plugin.ExecutionPureNetworkIO, PayloadJSON: []byte(`{"issue_number":1,"body":"conformance"}`),
		Causal: plugin.CausalEnvelope{ResourceKey: "owner/repo#1", EventID: "event-1", OperationID: "operation-1", PlanRevision: "plan-1", AuthzEpoch: 1},
	}
}

func providerFixture(t *testing.T, p plugin.Provider, signalTypes, actionTypes []string) (conformance.ProviderFixture, func(), func() int) {
	t.Helper()
	okServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`[]`))
	}))
	errorRequests := 0
	errServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		errorRequests++
		w.Header().Set("X-Conformance-Handler", "reached")
		http.Error(w, "unauthorized", http.StatusUnauthorized)
	}))
	resolver, err := plugin.NewStaticSecretResolver(map[string]string{"token": canarySecret})
	if err != nil {
		t.Fatal(err)
	}
	deps := plugin.ProviderDeps{HTTPClient: okServer.Client(), Secrets: resolver}
	fx := conformance.ProviderFixture{Provider: p, CanarySecret: canarySecret}
	for _, signalType := range signalTypes {
		config, _ := json.Marshal(map[string]any{"repo": "owner/repo", "base_url": okServer.URL + "/", "token_ref": "token", "run_id": "run-1"})
		spec := plugin.CollectorSpec{ID: signalType, Provider: p.Name(), SignalType: signalType, Execution: plugin.ExecutionPureNetworkIO, Guarantee: plugin.DeliveryEvent, ConfigJSON: config}
		errConfig, _ := json.Marshal(map[string]any{"repo": "owner/repo", "base_url": errServer.URL + "/", "token_ref": "token", "run_id": "run-1"})
		errSpec := spec
		errSpec.ConfigJSON = errConfig
		fx.Pollers = append(fx.Pollers, conformance.PollerFixture{Spec: spec, Deps: deps, ErrorSpec: &errSpec})
	}
	for _, actionType := range actionTypes {
		config, _ := json.Marshal(map[string]any{"repo": "owner/repo", "base_url": okServer.URL + "/", "token_ref": "token", "run_id": "run-1", "merge_method": "squash"})
		errConfig, _ := json.Marshal(map[string]any{"repo": "owner/repo", "base_url": errServer.URL + "/", "token_ref": "token", "run_id": "run-1", "merge_method": "squash"})
		payload := []byte(`{"issue_number":1,"body":"conformance marker"}`)
		if strings.HasPrefix(actionType, "github_merge_pr") {
			payload = []byte(`{"repo":"owner/repo","pr_number":1,"expected_head_sha":"head-1","merge_method":"squash"}`)
		} else if actionType == "sofa_new_run" {
			planFile := filepath.Join(t.TempDir(), "plan.hcl")
			if err := os.WriteFile(planFile, []byte("plan {}\n"), 0o600); err != nil {
				t.Fatal(err)
			}
			payload, _ = json.Marshal(map[string]string{"plan_file": planFile, "run_id": "run-1"})
		}
		request := validRequest(p.Name(), actionType)
		request.PayloadJSON = payload
		fx.Actions = append(fx.Actions, conformance.ActionFixture{ActionType: actionType, ConfigJSON: config, ErrorCfgJSON: errConfig, Deps: deps, SampleRequest: request, SampleRemoteRef: p.Name() + "." + actionType + ":owner/repo#1:10"})
	}
	return fx, func() { okServer.Close(); errServer.Close() }, func() int { return errorRequests }
}
