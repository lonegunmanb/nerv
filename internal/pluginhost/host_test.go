package pluginhost_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/lonegunmanb/nerv/internal/pluginhost"
	"github.com/lonegunmanb/nerv/internal/protocol"
	"github.com/lonegunmanb/nerv/internal/spi"
	"github.com/lonegunmanb/nerv/pkg/plugin"
	"github.com/lonegunmanb/nerv/pkg/plugin/conformance"
	"github.com/lonegunmanb/nerv/pkg/plugin/rpc"
	"github.com/lonegunmanb/nerv/providers/github"
	"github.com/zclconf/go-cty/cty"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	helperFlag = "--pluginhost-test-helper"

	crashHelperProviderName = "crash"
	crashHelperActionType   = "crash_helper_action"

	mergeHeadSHA = "0123456789abcdef0123456789abcdef01234567"
)

var (
	buildOnce sync.Once
	buildDir  string
	buildPath string
	buildErr  error
)

func TestMain(m *testing.M) {
	if len(os.Args) > 1 && os.Args[1] == helperFlag {
		runHelperPlugin(os.Args[2:])
		os.Exit(0)
	}
	if len(os.Args) == 1 && isScannedHelperExecutable(filepath.Base(os.Args[0])) {
		runScannedHelper()
		os.Exit(0)
	}
	ensureGithubPluginBuilt()
	code := m.Run()
	if buildDir != "" {
		_ = os.RemoveAll(buildDir)
	}
	os.Exit(code)
}

func runHelperPlugin(args []string) {
	if len(args) == 0 {
		os.Exit(2)
	}
	switch args[0] {
	case "env":
		if len(args) < 2 {
			os.Exit(2)
		}
		probe := map[string]string{
			"GITHUB_TOKEN":      os.Getenv("GITHUB_TOKEN"),
			"OPENAI_API_KEY":    os.Getenv("OPENAI_API_KEY"),
			"AWS_ACCESS_KEY":    os.Getenv("AWS_ACCESS_KEY"),
			"NERV_TEST_KEY":     os.Getenv("NERV_TEST_KEY"),
			"NERV_TEST_SECRET":  os.Getenv("NERV_TEST_SECRET"),
			"NERV_TEST_ALLOWED": os.Getenv("NERV_TEST_ALLOWED"),
		}
		data, err := json.Marshal(probe)
		if err != nil {
			os.Exit(2)
		}
		if err := os.WriteFile(args[1], data, 0o600); err != nil {
			os.Exit(2)
		}
		rpc.Serve(github.NewProvider())
	case "crash":
		rpc.Serve(crashHelperProvider{})
	case "selfpath":
		if len(args) < 2 {
			os.Exit(2)
		}
		exe, err := os.Executable()
		if err != nil {
			os.Exit(2)
		}
		if err := os.WriteFile(args[1], []byte(exe), 0o600); err != nil {
			os.Exit(2)
		}
		rpc.Serve(crashHelperProvider{})
	case "gate":
		if len(args) < 3 {
			os.Exit(2)
		}
		writePIDFile(args[1])
		if !waitForFile(args[2], 15*time.Second) {
			os.Exit(18)
		}
		rpc.Serve(crashHelperProvider{})
	case "slowmeta":
		if len(args) < 4 {
			os.Exit(2)
		}
		delay, err := time.ParseDuration(args[3])
		if err != nil {
			os.Exit(2)
		}
		writePIDFile(args[2])
		rpc.Serve(&slowMetaProvider{markerPath: args[1], delay: delay})
	case "flaky":
		if len(args) < 4 {
			os.Exit(2)
		}
		if _, err := os.Stat(args[3]); err != nil {
			os.Exit(17)
		}
		writePIDFile(args[2])
		rpc.Serve(namedHelperProvider{name: args[1]})
	case "failrestart":
		if len(args) < 4 {
			os.Exit(2)
		}
		if _, err := os.Stat(args[1]); err == nil {
			appendLine(args[2], strconv.Itoa(os.Getpid()))
			os.Exit(19)
		}
		if err := os.WriteFile(args[1], []byte("started"), 0o600); err != nil {
			os.Exit(2)
		}
		writePIDFile(args[3])
		rpc.Serve(crashHelperProvider{})
	case "judge":
		if len(args) < 6 {
			os.Exit(2)
		}
		writePIDFile(args[4])
		rpc.Serve(&judgeHelperProvider{
			modePath:   args[1],
			prepareLog: args[2],
			evalLog:    args[3],
			delayPath:  args[5],
		})
	case "identity":
		if len(args) < 4 {
			os.Exit(2)
		}
		mode, err := os.ReadFile(args[1])
		if err != nil {
			os.Exit(2)
		}
		writePIDFile(args[3])
		rpc.Serve(&identityHelperProvider{name: strings.TrimSpace(string(mode)), pollLog: args[2]})
	default:
		os.Exit(2)
	}
	os.Exit(0)
}

func isScannedHelperExecutable(base string) bool {
	if strings.HasSuffix(strings.ToLower(base), ".exe") {
		base = base[:len(base)-len(".exe")]
	}
	return strings.HasPrefix(base, "nerv-provider-") && len(base) > len("nerv-provider-")
}

func runScannedHelper() {
	if marker := os.Getenv("NERV_TEST_MARKER"); marker != "" {
		exe, _ := os.Executable()
		_ = os.WriteFile(marker, []byte(fmt.Sprintf("started:%d:%s", os.Getpid(), exe)), 0o600)
	}
	rpc.Serve(crashHelperProvider{})
}

func writePIDFile(path string) {
	if path == "" {
		return
	}
	tmp := fmt.Sprintf("%s.%d.tmp", path, os.Getpid())
	if err := os.WriteFile(tmp, []byte(strconv.Itoa(os.Getpid())), 0o600); err != nil {
		os.Exit(2)
	}
	if err := os.Rename(tmp, path); err != nil {
		_ = os.Remove(path)
		if err := os.Rename(tmp, path); err != nil {
			os.Exit(2)
		}
	}
}

func appendLine(path, line string) {
	file, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		os.Exit(2)
	}
	defer func() { _ = file.Close() }()
	_, _ = file.WriteString(line + "\n")
}

func waitForFile(path string, timeout time.Duration) bool {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if _, err := os.Stat(path); err == nil {
			return true
		}
		time.Sleep(5 * time.Millisecond)
	}
	return false
}

func TestPluginHost_Adversarial(t *testing.T) {
	t.Run("probe1_conformance", testProbeConformance)
	t.Run("probe2_crash_restart", testProbeCrashRestart)
	t.Run("probe2_no_replay", testProbeNoReplayOnCrash)
	t.Run("probe3_env_stripping", testProbeEnvStripping)
	t.Run("probe3_path_guards", testProbePathGuards)
	t.Run("probe4_concurrent_close", testProbeConcurrentClose)
	t.Run("probe4_start_canceled_context", testProbeStartCanceledContext)
	t.Run("probe5_layout", testProbeLayout)
}

func testProbeConformance(t *testing.T) {
	pluginPath := githubPluginBinary(t)
	fake := newFakeGitHub(t)
	host := startHost(t, pluginhost.HostConfig{
		Plugins: []pluginhost.PluginSpec{{Name: "github", Path: pluginPath}},
	})
	provider := registeredProvider(t, host, "github")

	canary := "canary-secret-061"
	deps := secretDeps(t, map[string]string{"github": canary})
	pollerCfg := fmt.Appendf(nil, `{"repo":"acme/nerv","token_ref":"github","base_url":%q}`, fake.server.URL)

	t.Run("collectors_emit_signals", func(t *testing.T) {
		for _, signalType := range []string{
			"github_pr_state",
			"github_checks_rollup",
			"github_pr_review",
			"github_issue_comment",
		} {
			t.Run(signalType, func(t *testing.T) {
				spec := spi.CollectorSpec{
					ID:         "probe-" + signalType,
					Provider:   "github",
					SignalType: signalType,
					Execution:  spi.ExecutionPureNetworkIO,
					Guarantee:  spi.DeliveryEvent,
					ConfigJSON: pollerCfg,
				}
				poller, err := provider.NewPoller(spec, deps)
				if err != nil {
					t.Fatalf("NewPoller(%s): %v", signalType, err)
				}
				result, err := poller(context.Background(), "")
				if err != nil {
					t.Fatalf("Poll(%s): %v", signalType, err)
				}
				if len(result.Events) != 1 {
					t.Fatalf("Poll(%s) emitted %d events, want 1", signalType, len(result.Events))
				}
				event := result.Events[0]
				if event.SignalType != signalType {
					t.Fatalf("SignalType = %q, want %q", event.SignalType, signalType)
				}
				if event.ResourceKey != "acme/nerv#7" {
					t.Fatalf("ResourceKey = %q, want acme/nerv#7", event.ResourceKey)
				}
				assertGitHubSignalPayload(t, signalType, event.Payload)
			})
		}
	})

	t.Run("actions_and_reconcile", func(t *testing.T) {
		actionCfg := fmt.Appendf(nil, `{"repo":"acme/nerv","token_ref":"github","base_url":%q,"origin_id":"nerv"}`, fake.server.URL)
		commentHandler, err := provider.NewActionHandler("github_comment_issue", actionCfg, deps)
		if err != nil {
			t.Fatalf("NewActionHandler(comment): %v", err)
		}
		commentReq := sampleActionRequest("github_comment_issue")
		commentReceipt, err := commentHandler.Execute(context.Background(), commentReq)
		if err != nil || commentReceipt.Status != spi.ActionStatusSucceeded {
			t.Fatalf("comment Execute = (%q, %v), want succeeded", commentReceipt.Status, err)
		}
		wantCommentRef := "github.github_comment_issue:acme/nerv#7:501"
		if commentReceipt.RemoteRef != wantCommentRef {
			t.Fatalf("comment RemoteRef = %q, want %q", commentReceipt.RemoteRef, wantCommentRef)
		}
		if !fake.hasEndpoint(http.MethodPost, "/repos/acme/nerv/issues/7/comments") {
			t.Fatal("comment Execute did not POST /repos/acme/nerv/issues/7/comments")
		}

		mergeHandler, err := provider.NewActionHandler("github_merge_pr", actionCfg, deps)
		if err != nil {
			t.Fatalf("NewActionHandler(merge): %v", err)
		}
		mergeReq := sampleActionRequest("github_merge_pr")
		mergeReceipt, err := mergeHandler.Execute(context.Background(), mergeReq)
		if err != nil || mergeReceipt.Status != spi.ActionStatusSucceeded {
			t.Fatalf("merge Execute = (%q, %v), want succeeded", mergeReceipt.Status, err)
		}
		wantMergeRef := "github.github_merge_pr:acme/nerv#7:" + mergeHeadSHA
		if mergeReceipt.RemoteRef != wantMergeRef {
			t.Fatalf("merge RemoteRef = %q, want %q", mergeReceipt.RemoteRef, wantMergeRef)
		}
		if !fake.hasEndpoint(http.MethodGet, "/repos/acme/nerv/pulls/7") {
			t.Fatal("merge Execute did not GET /repos/acme/nerv/pulls/7")
		}
		if !fake.hasEndpoint(http.MethodPut, "/repos/acme/nerv/pulls/7/merge") {
			t.Fatal("merge Execute did not PUT /repos/acme/nerv/pulls/7/merge")
		}

		commentReconciled, err := commentHandler.Reconcile(context.Background(), commentReq.Causal.OperationID, commentReceipt.RemoteRef)
		if err != nil || commentReconciled.Status != spi.ActionStatusSucceeded || commentReconciled.RemoteRef != wantCommentRef {
			t.Fatalf("comment Reconcile = (%q, %q, %v), want succeeded %q", commentReconciled.Status, commentReconciled.RemoteRef, err, wantCommentRef)
		}
		mergeReconciled, err := mergeHandler.Reconcile(context.Background(), mergeReq.Causal.OperationID, mergeReceipt.RemoteRef)
		if err != nil || mergeReconciled.Status != spi.ActionStatusSucceeded || mergeReconciled.RemoteRef != wantMergeRef {
			t.Fatalf("merge Reconcile = (%q, %q, %v), want succeeded %q", mergeReconciled.Status, mergeReconciled.RemoteRef, err, wantMergeRef)
		}
	})

	conformanceFake := newFakeGitHub(t)
	fx := githubProviderFixture(t, provider, conformanceFake.server.URL, canary)
	conformance.RunProviderConformance(t, fx)

	t.Run("offload_zero_requests", func(t *testing.T) {
		for _, actionType := range []string{"github_comment_issue", "github_merge_pr"} {
			before := fake.requests.Load()
			cfg := fmt.Appendf(nil, `{"repo":"acme/nerv","token_ref":"github","base_url":%q,"origin_id":"nerv"}`, fake.server.URL)
			handler, err := provider.NewActionHandler(actionType, cfg, deps)
			if err != nil {
				t.Fatalf("NewActionHandler(%s): %v", actionType, err)
			}
			req := sampleActionRequest(actionType)
			req.Execution = spi.ExecutionComplexOffload
			receipt, err := handler.Execute(context.Background(), req)
			if !errors.Is(err, spi.ErrNibRequired) {
				t.Fatalf("%s offload error = %v, want ErrNibRequired", actionType, err)
			}
			if receipt.Status == spi.ActionStatusSucceeded {
				t.Fatalf("%s returned succeeded while requiring nib", actionType)
			}
			if got := fake.requests.Load() - before; got != 0 {
				t.Fatalf("%s offload produced %d fake GitHub requests, want 0", actionType, got)
			}
		}
	})

	t.Run("echo_suppression", func(t *testing.T) {
		secrets := deps
		echo, err := plugin.NewEchoGuard(plugin.EchoGuardOptions{
			OriginID:         "nerv",
			TrustedSenderIDs: []string{"nerv-bot"},
		})
		if err != nil {
			t.Fatal(err)
		}
		deps := plugin.ProviderDeps{Secrets: secrets.Secrets, Echo: echo}
		cfg := fmt.Appendf(nil, `{"repo":"acme/nerv","token_ref":"github","base_url":%q,"origin_id":"nerv"}`, fake.server.URL)
		handler, err := provider.NewActionHandler("github_comment_issue", cfg, deps)
		if err != nil {
			t.Fatalf("NewActionHandler: %v", err)
		}
		req := spi.ActionRequest{
			Causal: protocol.CausalEnvelope{
				ResourceKey:  "acme/nerv#7",
				EventID:      "evt-echo",
				OperationID:  "op-echo-061",
				PlanRevision: "rev-061",
				AuthzEpoch:   1,
			},
			Provider:    "github",
			ActionType:  "github_comment_issue",
			Idempotency: spi.IdempotencyReconcilable,
			Execution:   spi.ExecutionPureNetworkIO,
			PayloadJSON: []byte(`{"issue_number":7,"body":"echo probe"}`),
		}
		receipt, err := handler.Execute(context.Background(), req)
		if err != nil || receipt.Status != spi.ActionStatusSucceeded {
			t.Fatalf("Execute = (%q, %v), want succeeded", receipt.Status, err)
		}

		poller, err := provider.NewPoller(issueCommentSpec(fake.server.URL), deps)
		if err != nil {
			t.Fatalf("NewPoller: %v", err)
		}
		result, err := poller(context.Background(), "")
		if err != nil {
			t.Fatalf("Poll: %v", err)
		}
		if len(result.Events) != 0 {
			t.Fatalf("self echo was not suppressed: %d events", len(result.Events))
		}

		controlDeps := plugin.ProviderDeps{Secrets: secrets.Secrets, Echo: &plugin.EchoGuard{}}
		controlPoller, err := provider.NewPoller(issueCommentSpec(fake.server.URL), controlDeps)
		if err != nil {
			t.Fatalf("control NewPoller: %v", err)
		}
		control, err := controlPoller(context.Background(), "")
		if err != nil {
			t.Fatalf("control Poll: %v", err)
		}
		if len(control.Events) != 1 {
			t.Fatalf("control poll got %d events, want 1", len(control.Events))
		}
	})
}

func testProbeCrashRestart(t *testing.T) {
	pluginPath := githubPluginBinary(t)
	fake := newFakeGitHub(t)
	host := startHost(t, pluginhost.HostConfig{
		Plugins: []pluginhost.PluginSpec{{Name: "github", Path: pluginPath}},
	})
	provider := registeredProvider(t, host, "github")
	deps := secretDeps(t, map[string]string{"github": "restart-secret"})
	poller, err := provider.NewPoller(issueCommentSpec(fake.server.URL), deps)
	if err != nil {
		t.Fatalf("NewPoller: %v", err)
	}
	oldPID, ok := host.PluginPID("github")
	if !ok || oldPID <= 0 {
		t.Fatalf("PluginPID = (%d, %v), want a live PID", oldPID, ok)
	}
	killProcess(t, oldPID)

	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			if i%2 == 0 {
				_, _ = poller(ctx, "")
				return
			}
			_ = host.Health(ctx)
		}(i)
	}
	wg.Wait()

	waitForHealthAndNewPID(t, host, "github", oldPID, 5*time.Second)
	if restarts, ok := host.Restarts("github"); !ok || restarts != 1 {
		t.Fatalf("Restarts = (%d, %v), want exactly 1 restart", restarts, ok)
	}
	if _, err := poller(context.Background(), ""); err != nil {
		t.Fatalf("Poll after restart: %v", err)
	}

	exhaustionHost := startHost(t, pluginhost.HostConfig{
		Plugins:     []pluginhost.PluginSpec{{Name: "github", Path: pluginPath}},
		MaxRestarts: 2,
	})
	exhaustionProvider := registeredProvider(t, exhaustionHost, "github")
	exhaustionPoller, err := exhaustionProvider.NewPoller(issueCommentSpec(fake.server.URL), deps)
	if err != nil {
		t.Fatalf("NewPoller: %v", err)
	}
	currentPID, ok := exhaustionHost.PluginPID("github")
	if !ok {
		t.Fatal("missing initial PID")
	}
	for i := 0; i < 2; i++ {
		killProcess(t, currentPID)
		currentPID = waitForHealthAndNewPID(t, exhaustionHost, "github", currentPID, 5*time.Second)
	}
	killProcess(t, currentPID)
	waitForRestartExhausted(t, exhaustionHost, exhaustionPoller, 5*time.Second)
	if restarts, _ := exhaustionHost.Restarts("github"); restarts != 2 {
		t.Fatalf("Restarts after exhaustion = %d, want 2", restarts)
	}
}

func testProbeNoReplayOnCrash(t *testing.T) {
	var backendRequests atomic.Int64
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		backendRequests.Add(1)
		w.WriteHeader(http.StatusNoContent)
	}))
	t.Cleanup(backend.Close)

	host := startHost(t, pluginhost.HostConfig{
		Plugins: []pluginhost.PluginSpec{{
			Name: crashHelperProviderName,
			Path: os.Args[0],
			Args: []string{helperFlag, "crash"},
		}},
	})
	provider := registeredProvider(t, host, crashHelperProviderName)
	cfg := fmt.Appendf(nil, `{"backend_url":%q}`, backend.URL)
	handler, err := provider.NewActionHandler(crashHelperActionType, cfg, plugin.ProviderDeps{})
	if err != nil {
		t.Fatalf("NewActionHandler: %v", err)
	}
	req := spi.ActionRequest{
		Causal: protocol.CausalEnvelope{
			ResourceKey:  "crash#1",
			EventID:      "evt-crash",
			OperationID:  "op-crash-061",
			PlanRevision: "rev-061",
			AuthzEpoch:   1,
		},
		Provider:    crashHelperProviderName,
		ActionType:  crashHelperActionType,
		Idempotency: spi.IdempotencyReconcilable,
		Execution:   spi.ExecutionPureNetworkIO,
	}
	before := backendRequests.Load()
	_, err = handler.Execute(context.Background(), req)
	if err == nil {
		t.Fatal("Execute succeeded despite plugin crash, want error")
	}
	if got := backendRequests.Load() - before; got != 1 {
		t.Fatalf("backend received %d requests, want exactly 1 (no replay)", got)
	}
	if restarts, ok := host.Restarts(crashHelperProviderName); !ok || restarts != 1 {
		t.Fatalf("Restarts = (%d, %v), want 1 recovery restart", restarts, ok)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if health := host.Health(ctx); health[crashHelperProviderName] != nil {
		t.Fatalf("Health after crash restart = %v, want nil", health[crashHelperProviderName])
	}
}

func testProbeEnvStripping(t *testing.T) {
	t.Setenv("GITHUB_TOKEN", "super-secret-leak-test")
	t.Setenv("OPENAI_API_KEY", "openai-secret-leak-test")
	t.Setenv("AWS_ACCESS_KEY", "aws-access-key-leak-test")
	t.Setenv("NERV_TEST_KEY", "nerv-test-key-leak-test")
	t.Setenv("NERV_TEST_SECRET", "canary-secret-leak-test")
	t.Setenv("NERV_TEST_ALLOWED", "allowed-value")
	probePath := filepath.Join(t.TempDir(), "env-probe.json")
	startHost(t, pluginhost.HostConfig{
		Plugins: []pluginhost.PluginSpec{{
			Name: "github",
			Path: os.Args[0],
			Args: []string{helperFlag, "env", probePath},
		}},
		ExtraAllowedEnv: []string{
			"GITHUB_TOKEN", "OPENAI_API_KEY", "AWS_ACCESS_KEY", "NERV_TEST_KEY",
			"NERV_TEST_SECRET", "NERV_TEST_ALLOWED",
		},
	})
	raw, err := os.ReadFile(probePath)
	if err != nil {
		t.Fatalf("read env probe: %v", err)
	}
	var probe map[string]string
	if err := json.Unmarshal(raw, &probe); err != nil {
		t.Fatalf("decode env probe: %v", err)
	}
	if probe["GITHUB_TOKEN"] != "" {
		t.Fatalf("child process inherited GITHUB_TOKEN=%q", probe["GITHUB_TOKEN"])
	}
	if probe["OPENAI_API_KEY"] != "" {
		t.Fatalf("child process inherited OPENAI_API_KEY=%q", probe["OPENAI_API_KEY"])
	}
	if probe["AWS_ACCESS_KEY"] != "" {
		t.Fatalf("child process inherited AWS_ACCESS_KEY=%q", probe["AWS_ACCESS_KEY"])
	}
	if probe["NERV_TEST_KEY"] != "" {
		t.Fatalf("child process inherited NERV_TEST_KEY=%q", probe["NERV_TEST_KEY"])
	}
	if probe["NERV_TEST_SECRET"] != "" {
		t.Fatalf("child process inherited NERV_TEST_SECRET=%q", probe["NERV_TEST_SECRET"])
	}
	if probe["NERV_TEST_ALLOWED"] != "allowed-value" {
		t.Fatalf("ExtraAllowedEnv not forwarded: got %q", probe["NERV_TEST_ALLOWED"])
	}
}

func testProbePathGuards(t *testing.T) {
	dir := t.TempDir()
	fakePlugin := filepath.Join(dir, "nerv-provider-demo"+exeSuffix())
	writeRegularFile(t, fakePlugin)

	t.Run("explicit_name_traversal", func(t *testing.T) {
		_, err := pluginhost.NewHost(pluginhost.HostConfig{
			Plugins: []pluginhost.PluginSpec{{Name: "../escape", Path: fakePlugin}},
		})
		if err == nil {
			t.Fatal("NewHost accepted traversal plugin name")
		}
	})
	t.Run("explicit_path_traversal", func(t *testing.T) {
		traversal := dir + string(os.PathSeparator) + "nested" + string(os.PathSeparator) + ".." + string(os.PathSeparator) + filepath.Base(fakePlugin)
		_, err := pluginhost.NewHost(pluginhost.HostConfig{
			Plugins: []pluginhost.PluginSpec{{Name: "demo", Path: traversal}},
		})
		if err == nil {
			t.Fatal("NewHost accepted parent traversal in plugin path")
		}
	})
	t.Run("explicit_directory", func(t *testing.T) {
		_, err := pluginhost.NewHost(pluginhost.HostConfig{
			Plugins: []pluginhost.PluginSpec{{Name: "demo", Path: dir}},
		})
		if err == nil {
			t.Fatal("NewHost accepted a directory as plugin path")
		}
	})
	t.Run("explicit_missing", func(t *testing.T) {
		_, err := pluginhost.NewHost(pluginhost.HostConfig{
			Plugins: []pluginhost.PluginSpec{{Name: "demo", Path: filepath.Join(dir, "missing")}},
		})
		if err == nil {
			t.Fatal("NewHost accepted a missing plugin path")
		}
	})
	t.Run("directory_entry", func(t *testing.T) {
		scanDir := t.TempDir()
		if err := os.Mkdir(filepath.Join(scanDir, "nerv-provider-dirplugin"+exeSuffix()), 0o700); err != nil {
			t.Fatal(err)
		}
		_, err := pluginhost.NewHost(pluginhost.HostConfig{PluginDir: scanDir})
		if err == nil {
			t.Fatal("NewHost accepted a directory plugin entry")
		}
	})
	t.Run("invalid_filename", func(t *testing.T) {
		scanDir := t.TempDir()
		writeRegularFile(t, filepath.Join(scanDir, "nerv-provider-"))
		_, err := pluginhost.NewHost(pluginhost.HostConfig{PluginDir: scanDir})
		if err == nil {
			t.Fatal("NewHost accepted an empty plugin name filename")
		}
	})
	t.Run("invalid_characters", func(t *testing.T) {
		scanDir := t.TempDir()
		writeRegularFile(t, filepath.Join(scanDir, "nerv-provider-bad name"))
		_, err := pluginhost.NewHost(pluginhost.HostConfig{PluginDir: scanDir})
		if err == nil {
			t.Fatal("NewHost accepted an invalid plugin filename")
		}
	})
	t.Run("duplicate_name", func(t *testing.T) {
		scanDir := t.TempDir()
		dirPlugin := filepath.Join(scanDir, "nerv-provider-demo"+exeSuffix())
		writeRegularFile(t, dirPlugin)
		_, err := pluginhost.NewHost(pluginhost.HostConfig{
			PluginDir: scanDir,
			Plugins:   []pluginhost.PluginSpec{{Name: "demo", Path: fakePlugin}},
		})
		if err == nil {
			t.Fatal("NewHost accepted duplicate plugin names")
		}
	})
	t.Run("valid_directory_scan", func(t *testing.T) {
		scanDir := t.TempDir()
		writeRegularFile(t, filepath.Join(scanDir, "README.txt"))
		writeRegularFile(t, filepath.Join(scanDir, "nerv-provider-demo"+exeSuffix()))
		if _, err := pluginhost.NewHost(pluginhost.HostConfig{PluginDir: scanDir}); err != nil {
			t.Fatalf("NewHost valid directory scan: %v", err)
		}
	})
	t.Run("symlink_escape", func(t *testing.T) {
		scanDir := t.TempDir()
		outsideDir := t.TempDir()
		outside := filepath.Join(outsideDir, "nerv-provider-escape"+exeSuffix())
		writeRegularFile(t, outside)
		link := filepath.Join(scanDir, "nerv-provider-escape"+exeSuffix())
		if err := os.Symlink(outside, link); err != nil {
			t.Skipf("symlink creation unavailable on this host: %v", err)
		}
		_, err := pluginhost.NewHost(pluginhost.HostConfig{PluginDir: scanDir})
		if err == nil {
			t.Fatal("NewHost followed a symlink escaping the plugin directory")
		}
	})
	t.Run("scan_path_parent_traversal", func(t *testing.T) {
		scanDir := t.TempDir()
		traversal := scanDir + string(os.PathSeparator) + "nested" + string(os.PathSeparator) + ".."
		_, err := pluginhost.NewHost(pluginhost.HostConfig{PluginDir: traversal})
		if err == nil {
			t.Fatal("NewHost accepted parent traversal in PluginDir")
		}
	})
}

func testProbeConcurrentClose(t *testing.T) {
	pluginPath := githubPluginBinary(t)
	fake := newFakeGitHub(t)
	host := startHost(t, pluginhost.HostConfig{
		Plugins: []pluginhost.PluginSpec{{Name: "github", Path: pluginPath}},
	})
	provider := registeredProvider(t, host, "github")
	deps := secretDeps(t, map[string]string{"github": "close-secret"})
	poller, err := provider.NewPoller(issueCommentSpec(fake.server.URL), deps)
	if err != nil {
		t.Fatalf("NewPoller: %v", err)
	}
	var pidsMu sync.Mutex
	pids := make(map[int]struct{})
	recordPID := func() {
		if pid, ok := host.PluginPID("github"); ok {
			pidsMu.Lock()
			pids[pid] = struct{}{}
			pidsMu.Unlock()
		}
	}
	recordPID()
	initialPID, _ := host.PluginPID("github")
	killProcess(t, initialPID)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 15; j++ {
				recordPID()
				_, _ = poller(ctx, "")
				_ = host.Health(ctx)
				if ctx.Err() != nil {
					return
				}
			}
		}()
	}
	closeDone := make(chan error, 2)
	go func() {
		time.Sleep(15 * time.Millisecond)
		closeDone <- host.Close(ctx)
	}()
	go func() {
		time.Sleep(20 * time.Millisecond)
		closeDone <- host.Close(ctx)
	}()
	wg.Wait()
	for i := 0; i < 2; i++ {
		if err := <-closeDone; err != nil {
			t.Fatalf("Close: %v", err)
		}
	}
	if err := host.Close(ctx); err != nil {
		t.Fatalf("repeated Close: %v", err)
	}
	pidsMu.Lock()
	observed := make([]int, 0, len(pids))
	for pid := range pids {
		observed = append(observed, pid)
	}
	pidsMu.Unlock()
	for _, pid := range observed {
		if processAlive(pid) {
			t.Fatalf("orphan plugin process %d still alive after Close", pid)
		}
	}
}

func testProbeStartCanceledContext(t *testing.T) {
	host, err := pluginhost.NewHost(pluginhost.HostConfig{})
	if err != nil {
		t.Fatalf("NewHost: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := host.Start(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("Start(canceled) = %v, want context.Canceled", err)
	}
	if health := host.Health(context.Background()); len(health) != 0 {
		t.Fatalf("empty host Health = %v, want empty map", health)
	}
	if err := host.Close(context.Background()); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if err := host.Close(context.Background()); err != nil {
		t.Fatalf("repeated Close: %v", err)
	}
}

func testProbeLayout(t *testing.T) {
	root := moduleRoot(t)
	entries, err := os.ReadDir(filepath.Join(root, "cmd"))
	if err != nil {
		t.Fatalf("read cmd/: %v", err)
	}
	if len(entries) != 1 || entries[0].Name() != "nerv" || !entries[0].IsDir() {
		t.Fatalf("cmd/ must contain only cmd/nerv, got %v", entryNames(entries))
	}
	if _, err := os.Stat(filepath.Join(root, "plugins", "nerv-provider-github", "main.go")); err != nil {
		t.Fatalf("missing plugin wrapper entrypoint: %v", err)
	}
	_ = githubPluginBinary(t)
}

func TestPluginHost_QC002_ExplicitPathShadowing(t *testing.T) {
	cwdDir := t.TempDir()
	pathDir := t.TempDir()
	filename := "nerv-provider-crash" + exeSuffix()
	cwdExe := filepath.Join(cwdDir, filename)
	pathExe := filepath.Join(pathDir, filename)
	copyExecutable(t, cwdExe)
	copyExecutable(t, pathExe)

	oldwd, err := os.Getwd()
	if err != nil {
		t.Fatalf("Getwd: %v", err)
	}
	if err := os.Chdir(cwdDir); err != nil {
		t.Fatalf("Chdir(%s): %v", cwdDir, err)
	}
	defer func() { _ = os.Chdir(oldwd) }()
	t.Setenv("PATH", pathDir+string(os.PathListSeparator)+os.Getenv("PATH"))

	for _, tc := range []struct {
		name     string
		specPath string
	}{
		{name: "dot_slash", specPath: "." + string(os.PathSeparator) + filename},
		{name: "bare_relative", specPath: filename},
	} {
		t.Run(tc.name, func(t *testing.T) {
			marker := filepath.Join(t.TempDir(), "startup.txt")
			host, err := pluginhost.NewHost(pluginhost.HostConfig{
				Plugins: []pluginhost.PluginSpec{{
					Name: "crash",
					Path: tc.specPath,
					Args: []string{helperFlag, "selfpath", marker},
				}},
				StartupTimeout: 5 * time.Second,
			})
			if err != nil {
				t.Fatalf("NewHost: %v", err)
			}
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			if err := host.Start(ctx); err != nil {
				t.Fatalf("Start: %v", err)
			}
			t.Cleanup(func() {
				closeCtx, closeCancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer closeCancel()
				_ = host.Close(closeCtx)
			})
			raw, err := os.ReadFile(marker)
			if err != nil {
				t.Fatalf("read startup marker: %v", err)
			}
			gotExe := strings.TrimSpace(string(raw))
			if !sameFilePath(gotExe, cwdExe) {
				t.Fatalf("launched executable = %q, want working-directory build %q", gotExe, cwdExe)
			}
			if sameFilePath(gotExe, pathExe) {
				t.Fatalf("launched PATH-shadowed executable %q", pathExe)
			}
		})
	}
}

func TestPluginHost_QC003_ScanPathRevalidation(t *testing.T) {
	filename := "nerv-provider-crash" + exeSuffix()

	t.Run("start", func(t *testing.T) {
		scanDir := t.TempDir()
		outsideDir := t.TempDir()
		entry := filepath.Join(scanDir, filename)
		outside := filepath.Join(outsideDir, filename)
		copyExecutable(t, entry)
		copyExecutable(t, outside)
		marker := filepath.Join(t.TempDir(), "started.txt")
		t.Setenv("NERV_TEST_MARKER", marker)

		host, err := pluginhost.NewHost(pluginhost.HostConfig{
			PluginDir:       scanDir,
			ExtraAllowedEnv: []string{"NERV_TEST_MARKER"},
			StartupTimeout:  5 * time.Second,
		})
		if err != nil {
			t.Fatalf("NewHost: %v", err)
		}
		if err := os.Remove(entry); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(outside, entry); err != nil {
			t.Skipf("symlink creation unavailable on this host: %v", err)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := host.Start(ctx); err == nil {
			t.Fatal("Start succeeded after scanned plugin was replaced by an out-of-root symlink")
		}
		if _, err := os.Stat(marker); err == nil {
			t.Fatal("out-of-root plugin binary reported startup")
		}
		_ = host.Close(context.Background())
	})

	t.Run("restart", func(t *testing.T) {
		scanDir := t.TempDir()
		outsideDir := t.TempDir()
		entry := filepath.Join(scanDir, filename)
		outside := filepath.Join(outsideDir, filename)
		copyExecutable(t, entry)
		copyExecutable(t, outside)
		marker := filepath.Join(t.TempDir(), "started.txt")
		t.Setenv("NERV_TEST_MARKER", marker)

		host := startHost(t, pluginhost.HostConfig{
			PluginDir:       scanDir,
			ExtraAllowedEnv: []string{"NERV_TEST_MARKER"},
			StartupTimeout:  5 * time.Second,
		})
		initialPID, ok := host.PluginPID("crash")
		if !ok || initialPID <= 0 {
			t.Fatalf("PluginPID = (%d, %v), want live PID", initialPID, ok)
		}
		if _, err := os.Stat(marker); err != nil {
			t.Fatalf("initial scanned plugin did not report startup: %v", err)
		}
		if err := os.Remove(marker); err != nil {
			t.Fatal(err)
		}
		if err := os.Remove(entry); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(outside, entry); err != nil {
			t.Skipf("symlink creation unavailable on this host: %v", err)
		}
		killProcess(t, initialPID)
		waitForCondition(t, 5*time.Second, "initial scanned plugin exit", func() bool {
			return !processAlive(initialPID)
		})

		var restartErr error
		waitForCondition(t, 5*time.Second, "scanned restart rejection", func() bool {
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			health := host.Health(ctx)
			cancel()
			restartErr = health["crash"]
			return restartErr != nil
		})
		if restartErr == nil {
			t.Fatal("restart did not report scan containment error")
		}
		if _, err := os.Stat(marker); err == nil {
			t.Fatal("out-of-root replacement binary reported startup during restart")
		}
	})
}

func TestPluginHost_QC004_CloseWaitsForLaunches(t *testing.T) {
	t.Run("initial_startup", func(t *testing.T) {
		dir := t.TempDir()
		pidPath := filepath.Join(dir, "initial.pid")
		gatePath := filepath.Join(dir, "initial.gate")
		host, err := pluginhost.NewHost(pluginhost.HostConfig{
			Plugins: []pluginhost.PluginSpec{{
				Name: "crash",
				Path: os.Args[0],
				Args: []string{helperFlag, "gate", pidPath, gatePath},
			}},
			StartupTimeout: 10 * time.Second,
		})
		if err != nil {
			t.Fatalf("NewHost: %v", err)
		}
		startDone := make(chan error, 1)
		go func() { startDone <- host.Start(context.Background()) }()
		pid := waitForPIDFile(t, pidPath, 5*time.Second)

		expired, cancel := context.WithCancel(context.Background())
		cancel()
		if err := host.Close(expired); !errors.Is(err, context.Canceled) {
			t.Fatalf("first Close = %v, want context.Canceled", err)
		}
		liveCtx, liveCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer liveCancel()
		if err := host.Close(liveCtx); err != nil {
			t.Fatalf("retry Close: %v", err)
		}
		if processAlive(pid) {
			t.Fatalf("Close returned nil while child PID %d is still alive", pid)
		}
		select {
		case err := <-startDone:
			if err == nil {
				t.Fatal("Start succeeded while Close raced initial handshake")
			}
		case <-time.After(5 * time.Second):
			t.Fatal("Start did not return after Close")
		}
	})

	t.Run("recovery", func(t *testing.T) {
		dir := t.TempDir()
		pidPath := filepath.Join(dir, "recovery.pid")
		gatePath := filepath.Join(dir, "recovery.gate")
		writeTextFile(t, gatePath, "open")
		host, err := pluginhost.NewHost(pluginhost.HostConfig{
			Plugins: []pluginhost.PluginSpec{{
				Name: "crash",
				Path: os.Args[0],
				Args: []string{helperFlag, "gate", pidPath, gatePath},
			}},
			StartupTimeout: 10 * time.Second,
		})
		if err != nil {
			t.Fatalf("NewHost: %v", err)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := host.Start(ctx); err != nil {
			t.Fatalf("Start: %v", err)
		}
		initialPID := waitForPIDFile(t, pidPath, 5*time.Second)
		if err := os.Remove(gatePath); err != nil {
			t.Fatal(err)
		}
		killProcess(t, initialPID)
		waitForCondition(t, 5*time.Second, "initial process exit", func() bool {
			return !processAlive(initialPID)
		})

		healthDone := make(chan struct{}, 1)
		go func() {
			healthCtx, healthCancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer healthCancel()
			_ = host.Health(healthCtx)
			healthDone <- struct{}{}
		}()
		replacementPID := waitForPIDFileDifferent(t, pidPath, initialPID, 5*time.Second)
		if !processAlive(replacementPID) {
			t.Fatalf("replacement PID %d is not alive", replacementPID)
		}

		expired, expiredCancel := context.WithCancel(context.Background())
		expiredCancel()
		if err := host.Close(expired); !errors.Is(err, context.Canceled) {
			t.Fatalf("first Close = %v, want context.Canceled", err)
		}
		liveCtx, liveCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer liveCancel()
		if err := host.Close(liveCtx); err != nil {
			t.Fatalf("retry Close: %v", err)
		}
		for _, pid := range []int{initialPID, replacementPID} {
			if processAlive(pid) {
				t.Fatalf("Close returned nil while child PID %d is still alive", pid)
			}
		}
		select {
		case <-healthDone:
		case <-time.After(5 * time.Second):
			t.Fatal("Health did not return after Close")
		}
	})
}

func TestPluginHost_QC005_StartDeadlineBoundsMetadata(t *testing.T) {
	t.Run("startup_timeout", func(t *testing.T) {
		dir := t.TempDir()
		markerPath := filepath.Join(dir, "metadata.marker")
		pidPath := filepath.Join(dir, "slow.pid")
		host, err := pluginhost.NewHost(pluginhost.HostConfig{
			Plugins: []pluginhost.PluginSpec{{
				Name: "crash",
				Path: os.Args[0],
				Args: []string{helperFlag, "slowmeta", markerPath, pidPath, "3s"},
			}},
			StartupTimeout: 800 * time.Millisecond,
		})
		if err != nil {
			t.Fatalf("NewHost: %v", err)
		}
		started := time.Now()
		startDone := make(chan error, 1)
		go func() { startDone <- host.Start(context.Background()) }()
		if !waitForFile(markerPath, 2*time.Second) {
			t.Fatal("helper did not reach metadata loading")
		}
		select {
		case err := <-startDone:
			if !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("Start = %v, want context.DeadlineExceeded", err)
			}
			if elapsed := time.Since(started); elapsed >= 2*time.Second {
				t.Fatalf("Start blocked %s, past short startup timeout", elapsed)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("Start did not honor StartupTimeout during metadata loading")
		}
		pid := waitForPIDFile(t, pidPath, 2*time.Second)
		waitForCondition(t, 2*time.Second, "timed-out child reaped", func() bool { return !processAlive(pid) })
		_ = host.Close(context.Background())
	})

	t.Run("caller_cancel", func(t *testing.T) {
		dir := t.TempDir()
		markerPath := filepath.Join(dir, "metadata.marker")
		pidPath := filepath.Join(dir, "slow.pid")
		host, err := pluginhost.NewHost(pluginhost.HostConfig{
			Plugins: []pluginhost.PluginSpec{{
				Name: "crash",
				Path: os.Args[0],
				Args: []string{helperFlag, "slowmeta", markerPath, pidPath, "3s"},
			}},
			StartupTimeout: 5 * time.Second,
		})
		if err != nil {
			t.Fatalf("NewHost: %v", err)
		}
		ctx, cancel := context.WithCancel(context.Background())
		startDone := make(chan error, 1)
		go func() { startDone <- host.Start(ctx) }()
		if !waitForFile(markerPath, 2*time.Second) {
			t.Fatal("helper did not reach metadata loading")
		}
		cancel()
		select {
		case err := <-startDone:
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("Start = %v, want context.Canceled", err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("Start did not honor caller cancellation during metadata loading")
		}
		pid := waitForPIDFile(t, pidPath, 2*time.Second)
		waitForCondition(t, 2*time.Second, "canceled child reaped", func() bool { return !processAlive(pid) })
		_ = host.Close(context.Background())
	})

	t.Run("post_start_cancel_keeps_child", func(t *testing.T) {
		dir := t.TempDir()
		markerPath := filepath.Join(dir, "metadata.marker")
		pidPath := filepath.Join(dir, "slow.pid")
		host, err := pluginhost.NewHost(pluginhost.HostConfig{
			Plugins: []pluginhost.PluginSpec{{
				Name: "crash",
				Path: os.Args[0],
				Args: []string{helperFlag, "slowmeta", markerPath, pidPath, "50ms"},
			}},
			StartupTimeout: 5 * time.Second,
		})
		if err != nil {
			t.Fatalf("NewHost: %v", err)
		}
		ctx, cancel := context.WithCancel(context.Background())
		if err := host.Start(ctx); err != nil {
			t.Fatalf("Start: %v", err)
		}
		t.Cleanup(func() {
			closeCtx, closeCancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer closeCancel()
			_ = host.Close(closeCtx)
		})
		pid, ok := host.PluginPID("crash")
		if !ok || pid <= 0 {
			t.Fatalf("PluginPID = (%d, %v), want live PID", pid, ok)
		}
		cancel()
		waitForCondition(t, time.Second, "child remains alive after Start context cancellation", func() bool {
			if !processAlive(pid) {
				return false
			}
			checkCtx, checkCancel := context.WithTimeout(context.Background(), time.Second)
			defer checkCancel()
			return host.Health(checkCtx)["crash"] == nil
		})
	})
}

func TestPluginHost_QC006_FailedStartCanRetry(t *testing.T) {
	dir := t.TempDir()
	alphaPIDPath := filepath.Join(dir, "alpha.pid")
	betaPIDPath := filepath.Join(dir, "beta.pid")
	alphaReady := filepath.Join(dir, "alpha.ready")
	betaReady := filepath.Join(dir, "beta.ready")
	writeTextFile(t, alphaReady, "ready")

	host, err := pluginhost.NewHost(pluginhost.HostConfig{
		Plugins: []pluginhost.PluginSpec{
			{Name: "alpha", Path: os.Args[0], Args: []string{helperFlag, "flaky", "alpha", alphaPIDPath, alphaReady}},
			{Name: "beta", Path: os.Args[0], Args: []string{helperFlag, "flaky", "beta", betaPIDPath, betaReady}},
		},
		InitialBackoff: 10 * time.Millisecond,
		MaxBackoff:     50 * time.Millisecond,
		StartupTimeout: 5 * time.Second,
	})
	if err != nil {
		t.Fatalf("NewHost: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := host.Start(ctx); err == nil {
		t.Fatal("Start succeeded while second provider was configured to fail")
	}
	firstAlphaPID := waitForPIDFile(t, alphaPIDPath, 5*time.Second)
	waitForCondition(t, 5*time.Second, "first provider rollback", func() bool {
		return !processAlive(firstAlphaPID)
	})
	registry := plugin.NewRegistry()
	if err := host.RegisterAll(registry); err == nil {
		t.Fatal("RegisterAll succeeded after failed Start")
	}
	if _, ok := registry.Get("alpha"); ok {
		t.Fatal("alpha remained registered after failed Start")
	}
	if _, ok := registry.Get("beta"); ok {
		t.Fatal("beta remained registered after failed Start")
	}

	writeTextFile(t, betaReady, "ready")
	if err := host.Start(ctx); err != nil {
		t.Fatalf("retry Start: %v", err)
	}
	t.Cleanup(func() {
		closeCtx, closeCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer closeCancel()
		_ = host.Close(closeCtx)
	})
	newAlphaPID := waitForPIDFile(t, alphaPIDPath, 5*time.Second)
	betaPID := waitForPIDFile(t, betaPIDPath, 5*time.Second)
	if !processAlive(newAlphaPID) || !processAlive(betaPID) {
		t.Fatalf("live PIDs after retry = alpha:%d beta:%d", newAlphaPID, betaPID)
	}
	if err := host.RegisterAll(registry); err != nil {
		t.Fatalf("RegisterAll after retry: %v", err)
	}
	for _, name := range []string{"alpha", "beta"} {
		provider, ok := registry.Get(name)
		if !ok || provider.Name() != name {
			t.Fatalf("registry provider %q = (%v, %v)", name, provider, ok)
		}
	}
	health := host.Health(ctx)
	for _, name := range []string{"alpha", "beta"} {
		if health[name] != nil {
			t.Fatalf("Health(%s) = %v, want nil", name, health[name])
		}
	}
}

func TestPluginHost_QC007_FailedRestartsConsumeBudget(t *testing.T) {
	dir := t.TempDir()
	markerPath := filepath.Join(dir, "started.marker")
	launchLog := filepath.Join(dir, "restarts.log")
	pidPath := filepath.Join(dir, "crash.pid")
	host := startHost(t, pluginhost.HostConfig{
		Plugins: []pluginhost.PluginSpec{{
			Name: "crash",
			Path: os.Args[0],
			Args: []string{helperFlag, "failrestart", markerPath, launchLog, pidPath},
		}},
		MaxRestarts:        2,
		InitialBackoff:     10 * time.Millisecond,
		MaxBackoff:         50 * time.Millisecond,
		StartupTimeout:     3 * time.Second,
		HealthCheckTimeout: 2 * time.Second,
	})
	pid := waitForPIDFile(t, pidPath, 5*time.Second)
	killProcess(t, pid)
	waitForCondition(t, 5*time.Second, "initial process exit", func() bool { return !processAlive(pid) })

	start := make(chan struct{})
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			_ = host.Health(ctx)
		}()
	}
	close(start)
	wg.Wait()

	waitForCondition(t, 5*time.Second, "restart exhaustion", func() bool {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		health := host.Health(ctx)
		return errors.Is(health["crash"], pluginhost.ErrPluginRestartExhausted)
	})
	if got := lineCount(launchLog); got != 2 {
		t.Fatalf("replacement launch attempts = %d, want 2", got)
	}
	for i := 0; i < 5; i++ {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		health := host.Health(ctx)
		cancel()
		if !errors.Is(health["crash"], pluginhost.ErrPluginRestartExhausted) {
			t.Fatalf("Health after exhaustion = %v, want ErrPluginRestartExhausted", health["crash"])
		}
	}
	if got := lineCount(launchLog); got != 2 {
		t.Fatalf("replacement launch attempts after exhaustion = %d, want 2", got)
	}
	if restarts, ok := host.Restarts("crash"); !ok || restarts != 2 {
		t.Fatalf("Restarts = (%d, %v), want 2", restarts, ok)
	}
}

func TestPluginHost_QC008_ResolverErrorDoesNotRestart(t *testing.T) {
	pluginPath := githubPluginBinary(t)
	fake := newFakeGitHub(t)
	host := startHost(t, pluginhost.HostConfig{
		Plugins: []pluginhost.PluginSpec{{Name: "github", Path: pluginPath}},
	})
	provider := registeredProvider(t, host, "github")
	poller, err := provider.NewPoller(issueCommentSpec(fake.server.URL), plugin.ProviderDeps{
		Secrets: unavailableSecretResolver{},
	})
	if err != nil {
		t.Fatalf("NewPoller: %v", err)
	}
	pid, ok := host.PluginPID("github")
	if !ok || pid <= 0 {
		t.Fatalf("PluginPID = (%d, %v), want live PID", pid, ok)
	}
	before := fake.requests.Load()
	if _, err := poller(context.Background(), ""); err == nil {
		t.Fatal("Poll succeeded despite unavailable host credential resolver")
	}
	if got := fake.requests.Load() - before; got != 0 {
		t.Fatalf("backend received %d requests during resolver outage, want 0", got)
	}
	if after, ok := host.PluginPID("github"); !ok || after != pid {
		t.Fatalf("PluginPID changed during resolver outage: got (%d, %v), want %d", after, ok, pid)
	}
	if restarts, _ := host.Restarts("github"); restarts != 0 {
		t.Fatalf("Restarts = %d during resolver outage, want 0", restarts)
	}
	healthCtx, healthCancel := context.WithTimeout(context.Background(), 2*time.Second)
	if health := host.Health(healthCtx); health["github"] != nil {
		healthCancel()
		t.Fatalf("Health during resolver outage = %v, want nil", health["github"])
	}
	healthCancel()

	killProcess(t, pid)
	newPID := waitForHealthAndNewPID(t, host, "github", pid, 5*time.Second)
	if !processAlive(newPID) {
		t.Fatalf("recovered PID %d is not alive", newPID)
	}
	if restarts, _ := host.Restarts("github"); restarts != 1 {
		t.Fatalf("Restarts after real child loss = %d, want 1", restarts)
	}
}

func TestPluginHost_QC009_JudgeEvaluationContext(t *testing.T) {
	dir := t.TempDir()
	modePath := filepath.Join(dir, "mode")
	prepareLog := filepath.Join(dir, "prepare.log")
	evalLog := filepath.Join(dir, "eval.log")
	pidPath := filepath.Join(dir, "judge.pid")
	delayPath := filepath.Join(dir, "delay")
	writeTextFile(t, modePath, "local")
	writeTextFile(t, delayPath, "0s")

	host := startHost(t, pluginhost.HostConfig{
		Plugins: []pluginhost.PluginSpec{{
			Name: "judge",
			Path: os.Args[0],
			Args: []string{helperFlag, "judge", modePath, prepareLog, evalLog, pidPath, delayPath},
		}},
		StartupTimeout: 5 * time.Second,
	})
	provider := registeredProvider(t, host, "judge")
	judgeProvider, ok := provider.(plugin.JudgeProvider)
	if !ok {
		t.Fatal("registered provider does not implement plugin.JudgeProvider")
	}
	staticResolver, err := plugin.NewStaticSecretResolver(map[string]string{"judge-secret": "secret-value"})
	if err != nil {
		t.Fatal(err)
	}
	counted := &countingSecretResolver{inner: staticResolver}
	deps := plugin.ProviderDeps{Secrets: counted}
	evaluator, trust, endpointHost, err := judgeProvider.NewJudgeEvaluator([]byte(`{"token_ref":"judge-secret"}`), deps)
	if err != nil {
		t.Fatalf("NewJudgeEvaluator: %v", err)
	}
	if trust != plugin.EndpointLocal || endpointHost != "http://127.0.0.1:11434" {
		t.Fatalf("judge binding = (%q, %q), want local binding", trust, endpointHost)
	}
	if got := lineCount(prepareLog); got != 1 {
		t.Fatalf("PrepareJudge calls after initial prepare = %d, want 1", got)
	}
	req := sampleJudgeRequest()
	for i := 0; i < 2; i++ {
		envelope, err := evaluator.Evaluate(context.Background(), req)
		if err != nil {
			t.Fatalf("Evaluate(%d): %v", i, err)
		}
		if envelope.OperationID != req.OperationID {
			t.Fatalf("Evaluate(%d) operation ID = %q, want %q", i, envelope.OperationID, req.OperationID)
		}
	}
	if got := lineCount(prepareLog); got != 1 {
		t.Fatalf("PrepareJudge calls after repeated same-generation evaluations = %d, want 1", got)
	}
	if got := lineCount(evalLog); got != 2 {
		t.Fatalf("Evaluate calls = %d, want 2", got)
	}

	beforePrepare := lineCount(prepareLog)
	beforeEval := lineCount(evalLog)
	beforeResolve := counted.count.Load()
	canceledCtx, cancelCanceled := context.WithCancel(context.Background())
	cancelCanceled()
	if _, err := evaluator.Evaluate(canceledCtx, req); !errors.Is(err, context.Canceled) {
		t.Fatalf("Evaluate(pre-canceled) = %v, want context.Canceled", err)
	}
	if lineCount(prepareLog) != beforePrepare || lineCount(evalLog) != beforeEval || counted.count.Load() != beforeResolve {
		t.Fatal("pre-canceled Evaluate performed credential or RPC work")
	}

	writeTextFile(t, delayPath, "2s")
	oldPID, ok := host.PluginPID("judge")
	if !ok || oldPID <= 0 {
		t.Fatalf("PluginPID = (%d, %v), want live PID", oldPID, ok)
	}
	killProcess(t, oldPID)
	waitForCondition(t, 5*time.Second, "judge process exit", func() bool { return !processAlive(oldPID) })
	waitForHealthAndNewPID(t, host, "judge", oldPID, 5*time.Second)

	evalCtx, evalCancel := context.WithCancel(context.Background())
	defer evalCancel()
	type evaluateResult struct{ err error }
	resultCh := make(chan evaluateResult, 1)
	go func() {
		_, err := evaluator.Evaluate(evalCtx, req)
		resultCh <- evaluateResult{err: err}
	}()
	waitForCondition(t, 5*time.Second, "recovery-time judge preparation", func() bool {
		return lineCount(prepareLog) >= beforePrepare+1
	})
	evalCancel()
	select {
	case result := <-resultCh:
		if !errors.Is(result.err, context.Canceled) {
			t.Fatalf("Evaluate during recovery prep = %v, want context.Canceled", result.err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("Evaluate did not honor cancellation during recovery preparation")
	}
	if got := lineCount(evalLog); got != beforeEval {
		t.Fatalf("canceled recovery Evaluate sent %d Evaluate RPCs, want 0", got-beforeEval)
	}
	afterResolve := counted.count.Load()
	afterPrepare := lineCount(prepareLog)
	afterEval := lineCount(evalLog)
	if _, err := evaluator.Evaluate(canceledCtx, req); !errors.Is(err, context.Canceled) {
		t.Fatalf("post-cancel Evaluate = %v, want context.Canceled", err)
	}
	if counted.count.Load() != afterResolve || lineCount(prepareLog) != afterPrepare || lineCount(evalLog) != afterEval {
		t.Fatal("already-canceled Evaluate performed additional credential or RPC work")
	}
}

func TestPluginHost_QC010_JudgeRebindOnMetadataChange(t *testing.T) {
	dir := t.TempDir()
	modePath := filepath.Join(dir, "mode")
	prepareLog := filepath.Join(dir, "prepare.log")
	evalLog := filepath.Join(dir, "eval.log")
	pidPath := filepath.Join(dir, "judge.pid")
	delayPath := filepath.Join(dir, "delay")
	writeTextFile(t, modePath, "local")
	writeTextFile(t, delayPath, "0s")

	host := startHost(t, pluginhost.HostConfig{
		Plugins: []pluginhost.PluginSpec{{
			Name: "judge",
			Path: os.Args[0],
			Args: []string{helperFlag, "judge", modePath, prepareLog, evalLog, pidPath, delayPath},
		}},
		StartupTimeout: 5 * time.Second,
	})
	provider := registeredProvider(t, host, "judge")
	judgeProvider, ok := provider.(plugin.JudgeProvider)
	if !ok {
		t.Fatal("registered provider does not implement plugin.JudgeProvider")
	}
	deps := secretDeps(t, map[string]string{"judge-secret": "secret-value"})
	evaluator, trust, endpointHost, err := judgeProvider.NewJudgeEvaluator([]byte(`{"token_ref":"judge-secret"}`), deps)
	if err != nil {
		t.Fatalf("NewJudgeEvaluator: %v", err)
	}
	if trust != plugin.EndpointLocal || endpointHost != "http://127.0.0.1:11434" {
		t.Fatalf("judge binding = (%q, %q), want local binding", trust, endpointHost)
	}
	req := sampleJudgeRequest()
	if _, err := evaluator.Evaluate(context.Background(), req); err != nil {
		t.Fatalf("initial Evaluate: %v", err)
	}
	if got := lineCount(evalLog); got != 1 {
		t.Fatalf("initial Evaluate calls = %d, want 1", got)
	}

	writeTextFile(t, modePath, "cloud")
	oldPID, ok := host.PluginPID("judge")
	if !ok || oldPID <= 0 {
		t.Fatalf("PluginPID = (%d, %v), want live PID", oldPID, ok)
	}
	killProcess(t, oldPID)
	cloudPID := waitForHealthAndNewPID(t, host, "judge", oldPID, 5*time.Second)
	beforeEval := lineCount(evalLog)
	if _, err := evaluator.Evaluate(context.Background(), req); !errors.Is(err, pluginhost.ErrJudgeRebindRequired) {
		t.Fatalf("Evaluate after cloud replacement = %v, want ErrJudgeRebindRequired", err)
	}
	if got := lineCount(evalLog); got != beforeEval {
		t.Fatalf("cloud replacement observed %d Evaluate RPCs, want 0", got-beforeEval)
	}

	writeTextFile(t, modePath, "local")
	killProcess(t, cloudPID)
	localPID := waitForHealthAndNewPID(t, host, "judge", cloudPID, 5*time.Second)
	if !processAlive(localPID) {
		t.Fatalf("equivalent local replacement PID %d is not alive", localPID)
	}
	if _, err := evaluator.Evaluate(context.Background(), req); err != nil {
		t.Fatalf("Evaluate after equivalent local replacement: %v", err)
	}
	if got := lineCount(evalLog); got != beforeEval+1 {
		t.Fatalf("Evaluate calls after local recovery = %d, want %d", got, beforeEval+1)
	}
}

func TestPluginHost_QC011_RegisterAllAtomic(t *testing.T) {
	t.Run("existing_builtin_collision", func(t *testing.T) {
		dir := t.TempDir()
		alphaPIDPath := filepath.Join(dir, "alpha.pid")
		alphaReady := filepath.Join(dir, "alpha.ready")
		writeTextFile(t, alphaReady, "ready")
		host := startHost(t, pluginhost.HostConfig{
			Plugins: []pluginhost.PluginSpec{
				{Name: "alpha", Path: os.Args[0], Args: []string{helperFlag, "flaky", "alpha", alphaPIDPath, alphaReady}},
				{Name: "github", Path: githubPluginBinary(t)},
			},
		})
		builtin := github.NewProvider()
		registry := plugin.NewRegistry()
		if err := registry.Register(builtin); err != nil {
			t.Fatalf("register builtin github: %v", err)
		}
		err := host.RegisterAll(registry)
		if !errors.Is(err, plugin.ErrProviderAlreadyRegistered) {
			t.Fatalf("RegisterAll = %v, want ErrProviderAlreadyRegistered", err)
		}
		if _, ok := registry.Get("alpha"); ok {
			t.Fatal("alpha was partially registered before github collision")
		}
		got, ok := registry.Get("github")
		if !ok || got != plugin.Provider(builtin) {
			t.Fatalf("builtin github provider was replaced: got (%v, %v)", got, ok)
		}
	})

	t.Run("duplicate_external_identity", func(t *testing.T) {
		dir := t.TempDir()
		ready1 := filepath.Join(dir, "one.ready")
		ready2 := filepath.Join(dir, "two.ready")
		writeTextFile(t, ready1, "ready")
		writeTextFile(t, ready2, "ready")
		host := startHost(t, pluginhost.HostConfig{
			Plugins: []pluginhost.PluginSpec{
				{Name: "first", Path: os.Args[0], Args: []string{helperFlag, "flaky", "same", filepath.Join(dir, "one.pid"), ready1}},
				{Name: "second", Path: os.Args[0], Args: []string{helperFlag, "flaky", "same", filepath.Join(dir, "two.pid"), ready2}},
			},
		})
		registry := plugin.NewRegistry()
		err := host.RegisterAll(registry)
		if !errors.Is(err, plugin.ErrProviderAlreadyRegistered) {
			t.Fatalf("RegisterAll = %v, want ErrProviderAlreadyRegistered", err)
		}
		if _, ok := registry.Get("same"); ok {
			t.Fatal("duplicate external provider was partially registered")
		}
	})
}

func TestPluginHost_QC014_RestartIdentityBinding(t *testing.T) {
	dir := t.TempDir()
	modePath := filepath.Join(dir, "mode")
	pollLog := filepath.Join(dir, "polls.log")
	pidPath := filepath.Join(dir, "identity.pid")
	writeTextFile(t, modePath, "alpha")
	host := startHost(t, pluginhost.HostConfig{
		Plugins: []pluginhost.PluginSpec{{
			Name: "alpha",
			Path: os.Args[0],
			Args: []string{helperFlag, "identity", modePath, pollLog, pidPath},
		}},
		StartupTimeout: 5 * time.Second,
	})
	registry := plugin.NewRegistry()
	if err := host.RegisterAll(registry); err != nil {
		t.Fatalf("RegisterAll: %v", err)
	}
	provider, ok := registry.Get("alpha")
	if !ok || provider.Name() != "alpha" {
		t.Fatalf("registry provider = (%v, %v), want alpha", provider, ok)
	}
	alphaPID, ok := host.PluginPID("alpha")
	if !ok || alphaPID <= 0 {
		t.Fatalf("PluginPID = (%d, %v), want live PID", alphaPID, ok)
	}
	writeTextFile(t, modePath, "beta")
	killProcess(t, alphaPID)
	waitForCondition(t, 5*time.Second, "alpha process exit", func() bool { return !processAlive(alphaPID) })

	var mismatchErr error
	waitForCondition(t, 5*time.Second, "identity mismatch surfaced", func() bool {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		mismatchErr = host.Health(ctx)["alpha"]
		return errors.Is(mismatchErr, pluginhost.ErrPluginIdentityMismatch)
	})
	if !errors.Is(mismatchErr, pluginhost.ErrPluginIdentityMismatch) {
		t.Fatalf("Health = %v, want ErrPluginIdentityMismatch", mismatchErr)
	}
	betaPID := waitForPIDFileDifferent(t, pidPath, alphaPID, 5*time.Second)
	waitForCondition(t, 5*time.Second, "beta process reaped", func() bool { return !processAlive(betaPID) })
	if provider.Name() != "alpha" {
		t.Fatalf("registered provider name changed to %q", provider.Name())
	}
	if got, ok := registry.Get("alpha"); !ok || got.Name() != "alpha" {
		if !ok {
			t.Fatal("Registry.Get(alpha) disappeared")
		}
		t.Fatalf("Registry.Get(alpha).Name() = %q, want alpha", got.Name())
	}
	if got := lineCount(pollLog); got != 0 {
		t.Fatalf("beta replacement observed %d business RPCs, want 0", got)
	}
}

func sampleJudgeRequest() plugin.JudgeRequest {
	return plugin.JudgeRequest{
		OperationID: "op-judge-061",
		Provider:    "judge",
		JudgeType:   "judge_noul",
		Kind:        plugin.JudgeKindNoul,
		Model:       "local-model",
		Execution:   plugin.ExecutionPureNetworkIO,
		Text:        "hello judge",
		Causal: protocol.CausalEnvelope{
			ResourceKey:  "judge#1",
			EventID:      "evt-judge-061",
			OperationID:  "op-judge-061",
			PlanRevision: "rev-judge",
			AuthzEpoch:   1,
		},
	}
}

type unavailableSecretResolver struct{}

func (unavailableSecretResolver) Resolve(context.Context, string) (plugin.SecretValue, error) {
	return plugin.SecretValue{}, status.Error(codes.Unavailable, "secret service unavailable")
}

type countingSecretResolver struct {
	inner plugin.SecretResolver
	count atomic.Int64
}

func (r *countingSecretResolver) Resolve(ctx context.Context, ref string) (plugin.SecretValue, error) {
	r.count.Add(1)
	if r.inner == nil {
		return plugin.SecretValue{}, plugin.ErrSecretNotFound
	}
	return r.inner.Resolve(ctx, ref)
}

type crashHelperProvider struct{}

func (crashHelperProvider) Name() string { return crashHelperProviderName }

func (crashHelperProvider) Schemas() []plugin.BlockSchema {
	return []plugin.BlockSchema{{
		Kind:        plugin.KindReflex,
		Provider:    crashHelperProviderName,
		TypeName:    crashHelperActionType,
		Execution:   plugin.ExecutionPureNetworkIO,
		Idempotency: plugin.IdempotencyReconcilable,
		Attributes:  map[string]plugin.AttrSchema{},
	}}
}

func (crashHelperProvider) NewPoller(spec plugin.CollectorSpec, _ plugin.ProviderDeps) (plugin.PollFunc, error) {
	return nil, fmt.Errorf("crash helper: unsupported signal type %q", spec.SignalType)
}

func (crashHelperProvider) NewActionHandler(actionType string, cfgJSON []byte, _ plugin.ProviderDeps) (plugin.ActionHandler, error) {
	if actionType != crashHelperActionType {
		return nil, fmt.Errorf("crash helper: unsupported action type %q", actionType)
	}
	var cfg struct {
		BackendURL string `json:"backend_url"`
	}
	if err := json.Unmarshal(cfgJSON, &cfg); err != nil {
		return nil, fmt.Errorf("crash helper: decode config: %w", err)
	}
	if strings.TrimSpace(cfg.BackendURL) == "" {
		return nil, errors.New("crash helper: backend_url is required")
	}
	return &crashHelperHandler{backendURL: cfg.BackendURL}, nil
}

type crashHelperHandler struct {
	backendURL string
}

func (h *crashHelperHandler) Execute(ctx context.Context, req plugin.ActionRequest) (plugin.ActionReceipt, error) {
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, h.backendURL, nil)
	if err != nil {
		return plugin.ActionReceipt{}, err
	}
	client := &http.Client{Timeout: 5 * time.Second}
	resp, err := client.Do(httpReq)
	if err != nil {
		return plugin.ActionReceipt{}, err
	}
	_ = resp.Body.Close()
	os.Exit(23)
	return plugin.ActionReceipt{
		OperationID: req.Causal.OperationID,
		Status:      plugin.ActionStatusUnknown,
		ObservedAt:  time.Now().UTC(),
	}, nil
}

func (h *crashHelperHandler) Reconcile(_ context.Context, operationID, _ string) (plugin.ActionReceipt, error) {
	return plugin.ActionReceipt{
		OperationID: operationID,
		Status:      plugin.ActionStatusUnknown,
		ObservedAt:  time.Now().UTC(),
	}, nil
}

type slowMetaProvider struct {
	crashHelperProvider
	markerPath string
	delay      time.Duration
	once       sync.Once
}

func (p *slowMetaProvider) Schemas() []plugin.BlockSchema {
	p.once.Do(func() {
		if p.markerPath != "" {
			_ = os.WriteFile(p.markerPath, []byte("metadata"), 0o600)
		}
		if p.delay > 0 {
			time.Sleep(p.delay)
		}
	})
	return p.crashHelperProvider.Schemas()
}

type namedHelperProvider struct {
	name string
}

func (p namedHelperProvider) Name() string { return p.name }

func (p namedHelperProvider) Schemas() []plugin.BlockSchema {
	return []plugin.BlockSchema{{
		Kind:        plugin.KindReflex,
		Provider:    p.name,
		TypeName:    p.name + "_action",
		Execution:   plugin.ExecutionPureNetworkIO,
		Idempotency: plugin.IdempotencyReconcilable,
		Attributes:  map[string]plugin.AttrSchema{},
	}}
}

func (namedHelperProvider) NewPoller(spec plugin.CollectorSpec, _ plugin.ProviderDeps) (plugin.PollFunc, error) {
	return nil, fmt.Errorf("named helper: unsupported signal type %q", spec.SignalType)
}

func (p namedHelperProvider) NewActionHandler(actionType string, _ []byte, _ plugin.ProviderDeps) (plugin.ActionHandler, error) {
	return nil, fmt.Errorf("named helper %q: unsupported action type %q", p.name, actionType)
}

type judgeHelperProvider struct {
	modePath   string
	prepareLog string
	evalLog    string
	delayPath  string
}

func (*judgeHelperProvider) Name() string { return "judge" }

func (*judgeHelperProvider) Schemas() []plugin.BlockSchema {
	return []plugin.BlockSchema{{
		Kind:      plugin.KindJudge,
		Provider:  "judge",
		TypeName:  "judge_noul",
		Execution: plugin.ExecutionPureNetworkIO,
		Attributes: map[string]plugin.AttrSchema{
			"token_ref": {Name: "token_ref", Type: cty.String, Required: true, SecretRef: true},
		},
	}}
}

func (*judgeHelperProvider) NewPoller(spec plugin.CollectorSpec, _ plugin.ProviderDeps) (plugin.PollFunc, error) {
	return nil, fmt.Errorf("judge helper: unsupported signal type %q", spec.SignalType)
}

func (*judgeHelperProvider) NewActionHandler(actionType string, _ []byte, _ plugin.ProviderDeps) (plugin.ActionHandler, error) {
	return nil, fmt.Errorf("judge helper: unsupported action type %q", actionType)
}

func (p *judgeHelperProvider) NewJudgeEvaluator(_ []byte, deps plugin.ProviderDeps) (plugin.JudgeEvaluator, plugin.EndpointTrust, string, error) {
	if deps.Secrets != nil {
		if _, err := deps.Secrets.Resolve(context.Background(), "judge-secret"); err == nil {
			appendLine(p.prepareLog, "prepare")
			if delay := readDurationFile(p.delayPath); delay > 0 {
				time.Sleep(delay)
			}
		}
	}
	mode := strings.TrimSpace(readFileText(p.modePath))
	if mode == "cloud" {
		return &helperJudgeEvaluator{evalLog: p.evalLog}, plugin.EndpointExternalCloud, "https://api.example.com", nil
	}
	return &helperJudgeEvaluator{evalLog: p.evalLog}, plugin.EndpointLocal, "http://127.0.0.1:11434", nil
}

func readFileText(path string) string {
	if path == "" {
		return ""
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return ""
	}
	return string(data)
}

func readDurationFile(path string) time.Duration {
	raw := strings.TrimSpace(readFileText(path))
	if raw == "" {
		return 0
	}
	delay, err := time.ParseDuration(raw)
	if err != nil {
		return 0
	}
	return delay
}

type helperJudgeEvaluator struct {
	evalLog string
}

func (*helperJudgeEvaluator) Kind() string { return "noul" }

func (e *helperJudgeEvaluator) Evaluate(_ context.Context, req plugin.JudgeRequest) (plugin.JudgeResultEnvelope, error) {
	appendLine(e.evalLog, req.OperationID)
	return plugin.JudgeResultEnvelope{
		OperationID: req.OperationID,
		Model:       req.Model,
		Outcome:     plugin.JudgeOutcomeAnswered,
		ObservedAt:  time.Now().UTC(),
	}, nil
}

type identityHelperProvider struct {
	name    string
	pollLog string
}

func (p *identityHelperProvider) Name() string { return p.name }

func (p *identityHelperProvider) Schemas() []plugin.BlockSchema {
	return []plugin.BlockSchema{{
		Kind:       plugin.KindSignal,
		Provider:   p.name,
		TypeName:   p.name + "_signal",
		Execution:  plugin.ExecutionPureNetworkIO,
		Attributes: map[string]plugin.AttrSchema{},
	}}
}

func (p *identityHelperProvider) NewPoller(spec plugin.CollectorSpec, _ plugin.ProviderDeps) (plugin.PollFunc, error) {
	if spec.SignalType != p.name+"_signal" {
		return nil, fmt.Errorf("identity helper: unsupported signal type %q", spec.SignalType)
	}
	return func(context.Context, string) (plugin.PollResult, error) {
		appendLine(p.pollLog, "poll")
		return plugin.PollResult{}, nil
	}, nil
}

func (p *identityHelperProvider) NewActionHandler(actionType string, _ []byte, _ plugin.ProviderDeps) (plugin.ActionHandler, error) {
	return nil, fmt.Errorf("identity helper %q: unsupported action type %q", p.name, actionType)
}

type fakeGitHub struct {
	server   *httptest.Server
	requests atomic.Int64

	mu        sync.Mutex
	comments  []fakeGitHubComment
	merged    bool
	mergedAt  string
	endpoints []string
}

type fakeGitHubComment struct {
	ID                int64  `json:"id"`
	IssueURL          string `json:"issue_url"`
	Body              string `json:"body"`
	HTMLURL           string `json:"html_url"`
	CreatedAt         string `json:"created_at"`
	UpdatedAt         string `json:"updated_at"`
	AuthorAssociation string `json:"author_association"`
	User              struct {
		Login string `json:"login"`
		ID    int64  `json:"id"`
	} `json:"user"`
}

func newFakeGitHub(t *testing.T) *fakeGitHub {
	t.Helper()
	now := time.Now().UTC().Add(time.Second).Format(time.RFC3339Nano)
	f := &fakeGitHub{
		comments: []fakeGitHubComment{{
			ID:                101,
			IssueURL:          "https://api.github.com/repos/acme/nerv/issues/7",
			Body:              "please take a look",
			HTMLURL:           "https://github.com/acme/nerv/issues/7#issuecomment-101",
			CreatedAt:         now,
			UpdatedAt:         now,
			AuthorAssociation: "CONTRIBUTOR",
		}},
	}
	f.comments[0].User.Login = "commenter"
	f.comments[0].User.ID = 42
	f.server = httptest.NewServer(http.HandlerFunc(f.serveHTTP))
	t.Cleanup(f.server.Close)
	return f
}

func (f *fakeGitHub) serveHTTP(w http.ResponseWriter, r *http.Request) {
	f.requests.Add(1)
	f.mu.Lock()
	f.endpoints = append(f.endpoints, r.Method+" "+r.URL.Path)
	f.mu.Unlock()
	w.Header().Set("Content-Type", "application/json")
	switch {
	case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/comments"):
		f.createComment(w, r)
	case r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/issues/comments"):
		f.listComments(w)
	case r.Method == http.MethodGet && strings.Contains(r.URL.Path, "/issues/") && strings.HasSuffix(r.URL.Path, "/comments"):
		f.listComments(w)
	case r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/check-runs"):
		f.listCheckRuns(w)
	case r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/reviews"):
		f.listReviews(w)
	case r.Method == http.MethodPut && strings.HasSuffix(r.URL.Path, "/merge"):
		f.mergePR(w)
	case r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/pulls"):
		f.listPullRequests(w)
	case r.Method == http.MethodGet && strings.Contains(r.URL.Path, "/pulls/"):
		f.getPullRequest(w)
	default:
		writeJSON(w, []any{})
	}
}

func (f *fakeGitHub) listPullRequests(w http.ResponseWriter) {
	f.mu.Lock()
	pr := f.pullRequestLocked()
	f.mu.Unlock()
	writeJSON(w, []any{pr})
}

func (f *fakeGitHub) getPullRequest(w http.ResponseWriter) {
	f.mu.Lock()
	pr := f.pullRequestLocked()
	f.mu.Unlock()
	writeJSON(w, pr)
}

func (f *fakeGitHub) pullRequestLocked() map[string]any {
	state := "open"
	var mergedAt any
	if f.merged {
		state = "closed"
		if f.mergedAt == "" {
			f.mergedAt = time.Now().UTC().Format(time.RFC3339Nano)
		}
		mergedAt = f.mergedAt
	}
	return map[string]any{
		"number":     7,
		"state":      state,
		"draft":      false,
		"merged_at":  mergedAt,
		"labels":     []map[string]any{{"name": "ready"}},
		"updated_at": "2025-01-02T03:04:05Z",
		"head":       map[string]any{"sha": mergeHeadSHA, "ref": "feature"},
		"base":       map[string]any{"ref": "main"},
		"user":       map[string]any{"login": "author"},
	}
}

func (f *fakeGitHub) listCheckRuns(w http.ResponseWriter) {
	writeJSON(w, map[string]any{
		"total_count": 1,
		"check_runs": []map[string]any{{
			"id":           9001,
			"name":         "ci",
			"status":       "completed",
			"conclusion":   "success",
			"head_sha":     mergeHeadSHA,
			"completed_at": "2025-01-02T03:04:06Z",
		}},
	})
}

func (f *fakeGitHub) listReviews(w http.ResponseWriter) {
	writeJSON(w, []map[string]any{{
		"id":           7001,
		"user":         map[string]any{"login": "reviewer"},
		"state":        "APPROVED",
		"commit_id":    mergeHeadSHA,
		"submitted_at": "2025-01-02T03:04:07Z",
	}})
}

func (f *fakeGitHub) mergePR(w http.ResponseWriter) {
	f.mu.Lock()
	f.merged = true
	f.mergedAt = time.Now().UTC().Format(time.RFC3339Nano)
	f.mu.Unlock()
	writeJSON(w, map[string]any{"merged": true, "sha": mergeHeadSHA, "message": "merged"})
}

func (f *fakeGitHub) hasEndpoint(method, path string) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	target := method + " " + path
	for _, endpoint := range f.endpoints {
		if endpoint == target {
			return true
		}
	}
	return false
}

func (f *fakeGitHub) createComment(w http.ResponseWriter, r *http.Request) {
	var payload struct {
		Body string `json:"body"`
	}
	_ = json.NewDecoder(r.Body).Decode(&payload)
	now := time.Now().UTC().Format(time.RFC3339Nano)
	comment := fakeGitHubComment{
		ID:                501,
		IssueURL:          "https://api.github.com/repos/acme/nerv/issues/7",
		Body:              payload.Body,
		HTMLURL:           "https://github.com/acme/nerv/issues/7#issuecomment-501",
		CreatedAt:         now,
		UpdatedAt:         now,
		AuthorAssociation: "OWNER",
	}
	comment.User.Login = "nerv-bot"
	comment.User.ID = 9001
	f.mu.Lock()
	f.comments = []fakeGitHubComment{comment}
	f.mu.Unlock()
	w.WriteHeader(http.StatusCreated)
	writeJSON(w, comment)
}

func (f *fakeGitHub) listComments(w http.ResponseWriter) {
	f.mu.Lock()
	comments := append([]fakeGitHubComment(nil), f.comments...)
	f.mu.Unlock()
	writeJSON(w, comments)
}

func writeJSON(w http.ResponseWriter, value any) {
	_ = json.NewEncoder(w).Encode(value)
}

type prStateProbePayload struct {
	PRNumber int64    `json:"pr_number"`
	State    string   `json:"state"`
	HeadSHA  string   `json:"head_sha"`
	HeadRef  string   `json:"head_ref"`
	BaseRef  string   `json:"base_ref"`
	Author   string   `json:"author"`
	Labels   []string `json:"labels"`
}

type checksProbePayload struct {
	PRNumber      int64  `json:"pr_number"`
	HeadSHA       string `json:"head_sha"`
	Conclusion    string `json:"conclusion"`
	TotalChecks   int    `json:"total_checks"`
	PassedChecks  int    `json:"passed_checks"`
	FailedChecks  int    `json:"failed_checks"`
	PendingChecks int    `json:"pending_checks"`
}

type reviewProbePayload struct {
	PRNumber         int64    `json:"pr_number"`
	HeadSHA          string   `json:"head_sha"`
	Verdict          string   `json:"verdict"`
	Approvals        int      `json:"approvals"`
	ChangesRequested int      `json:"changes_requested"`
	Reviewers        []string `json:"reviewers"`
}

type commentProbePayload struct {
	CommentID         int64  `json:"comment_id"`
	IssueNumber       int64  `json:"issue_number"`
	Author            string `json:"author"`
	AuthorAssociation string `json:"author_association"`
	Body              string `json:"body"`
}

func assertGitHubSignalPayload(t *testing.T, signalType string, raw []byte) {
	t.Helper()
	switch signalType {
	case "github_pr_state":
		var payload prStateProbePayload
		if err := json.Unmarshal(raw, &payload); err != nil {
			t.Fatalf("decode pr_state payload: %v", err)
		}
		if payload.PRNumber != 7 || payload.State != "open" || payload.HeadSHA != mergeHeadSHA ||
			payload.HeadRef != "feature" || payload.BaseRef != "main" || payload.Author != "author" {
			t.Fatalf("unexpected pr_state payload: %+v", payload)
		}
		if len(payload.Labels) != 1 || payload.Labels[0] != "ready" {
			t.Fatalf("unexpected pr_state labels: %v", payload.Labels)
		}
	case "github_checks_rollup":
		var payload checksProbePayload
		if err := json.Unmarshal(raw, &payload); err != nil {
			t.Fatalf("decode checks payload: %v", err)
		}
		if payload.PRNumber != 7 || payload.HeadSHA != mergeHeadSHA || payload.Conclusion != "success" ||
			payload.TotalChecks != 1 || payload.PassedChecks != 1 || payload.FailedChecks != 0 || payload.PendingChecks != 0 {
			t.Fatalf("unexpected checks payload: %+v", payload)
		}
	case "github_pr_review":
		var payload reviewProbePayload
		if err := json.Unmarshal(raw, &payload); err != nil {
			t.Fatalf("decode review payload: %v", err)
		}
		if payload.PRNumber != 7 || payload.HeadSHA != mergeHeadSHA || payload.Verdict == "" ||
			payload.Approvals != 1 || payload.ChangesRequested != 0 {
			t.Fatalf("unexpected review payload: %+v", payload)
		}
		if len(payload.Reviewers) != 1 || payload.Reviewers[0] != "reviewer" {
			t.Fatalf("unexpected reviewers: %v", payload.Reviewers)
		}
	case "github_issue_comment":
		var payload commentProbePayload
		if err := json.Unmarshal(raw, &payload); err != nil {
			t.Fatalf("decode comment payload: %v", err)
		}
		if payload.CommentID != 101 || payload.IssueNumber != 7 || payload.Author != "commenter" ||
			payload.AuthorAssociation != "CONTRIBUTOR" || payload.Body != "please take a look" {
			t.Fatalf("unexpected comment payload: %+v", payload)
		}
	default:
		t.Fatalf("unexpected signal type %q", signalType)
	}
}

func githubProviderFixture(t *testing.T, provider plugin.Provider, baseURL, canary string) conformance.ProviderFixture {
	t.Helper()
	deps := secretDeps(t, map[string]string{"github": canary})
	pollerCfg := fmt.Appendf(nil, `{"repo":"acme/nerv","token_ref":"github","base_url":%q}`, baseURL)
	errorPollerCfg := fmt.Appendf(nil, `{"repo":"acme/nerv","token_ref":"missing","base_url":%q}`, baseURL)
	actionCfg := fmt.Appendf(nil, `{"repo":"acme/nerv","token_ref":"github","base_url":%q,"origin_id":"nerv"}`, baseURL)
	errorActionCfg := fmt.Appendf(nil, `{"repo":"acme/nerv","token_ref":"missing","base_url":%q,"origin_id":"nerv"}`, baseURL)

	signals := []string{"github_issue_comment", "github_pr_state", "github_checks_rollup", "github_pr_review"}
	pollers := make([]conformance.PollerFixture, 0, len(signals))
	for _, signalType := range signals {
		errorSpec := spi.CollectorSpec{
			ID:         "conformance-error-" + signalType,
			Provider:   "github",
			SignalType: signalType,
			Execution:  spi.ExecutionPureNetworkIO,
			Guarantee:  spi.DeliveryEvent,
			ConfigJSON: errorPollerCfg,
		}
		pollers = append(pollers, conformance.PollerFixture{
			Spec: spi.CollectorSpec{
				ID:         "conformance-" + signalType,
				Provider:   "github",
				SignalType: signalType,
				Execution:  spi.ExecutionPureNetworkIO,
				Guarantee:  spi.DeliveryEvent,
				ConfigJSON: pollerCfg,
			},
			Deps:      deps,
			ErrorSpec: &errorSpec,
		})
	}

	commentReq := spi.ActionRequest{
		Causal: protocol.CausalEnvelope{
			ResourceKey:  "acme/nerv#7",
			EventID:      "evt-conformance-comment",
			OperationID:  "op-conformance-comment",
			PlanRevision: "rev-conformance",
			AuthzEpoch:   1,
		},
		Provider:    "github",
		ActionType:  "github_comment_issue",
		Idempotency: spi.IdempotencyReconcilable,
		Execution:   spi.ExecutionPureNetworkIO,
		PayloadJSON: []byte(`{"issue_number":7,"body":"conformance comment"}`),
	}
	mergeReq := spi.ActionRequest{
		Causal: protocol.CausalEnvelope{
			ResourceKey:  "acme/nerv#7",
			EventID:      "evt-conformance-merge",
			OperationID:  "op-conformance-merge",
			PlanRevision: "rev-conformance",
			AuthzEpoch:   1,
		},
		Provider:    "github",
		ActionType:  "github_merge_pr",
		Idempotency: spi.IdempotencyReconcilable,
		Execution:   spi.ExecutionPureNetworkIO,
		PayloadJSON: fmt.Appendf(nil, `{"pr_number":7,"expected_head_sha":%q,"merge_method":"squash"}`, mergeHeadSHA),
	}
	actions := []conformance.ActionFixture{
		{
			ActionType:      "github_comment_issue",
			ConfigJSON:      actionCfg,
			ErrorCfgJSON:    errorActionCfg,
			Deps:            deps,
			SampleRequest:   commentReq,
			SampleRemoteRef: "github.github_comment_issue:acme/nerv#7:501",
		},
		{
			ActionType:      "github_merge_pr",
			ConfigJSON:      actionCfg,
			ErrorCfgJSON:    errorActionCfg,
			Deps:            deps,
			SampleRequest:   mergeReq,
			SampleRemoteRef: "github.github_merge_pr:acme/nerv#7:" + mergeHeadSHA,
		},
	}
	return conformance.ProviderFixture{
		Provider:     provider,
		CanarySecret: canary,
		Pollers:      pollers,
		Actions:      actions,
	}
}

func sampleActionRequest(actionType string) spi.ActionRequest {
	if actionType == "github_merge_pr" {
		return spi.ActionRequest{
			Causal: protocol.CausalEnvelope{
				ResourceKey:  "acme/nerv#7",
				EventID:      "evt-offload-merge",
				OperationID:  "op-offload-merge",
				PlanRevision: "rev-offload",
				AuthzEpoch:   1,
			},
			Provider:    "github",
			ActionType:  actionType,
			Idempotency: spi.IdempotencyReconcilable,
			Execution:   spi.ExecutionPureNetworkIO,
			PayloadJSON: fmt.Appendf(nil, `{"pr_number":7,"expected_head_sha":%q,"merge_method":"squash"}`, mergeHeadSHA),
		}
	}
	return spi.ActionRequest{
		Causal: protocol.CausalEnvelope{
			ResourceKey:  "acme/nerv#7",
			EventID:      "evt-offload-comment",
			OperationID:  "op-offload-comment",
			PlanRevision: "rev-offload",
			AuthzEpoch:   1,
		},
		Provider:    "github",
		ActionType:  actionType,
		Idempotency: spi.IdempotencyReconcilable,
		Execution:   spi.ExecutionPureNetworkIO,
		PayloadJSON: []byte(`{"issue_number":7,"body":"offload probe"}`),
	}
}

func issueCommentSpec(baseURL string) spi.CollectorSpec {
	return spi.CollectorSpec{
		ID:         "issue-intake",
		Provider:   "github",
		SignalType: "github_issue_comment",
		Execution:  spi.ExecutionPureNetworkIO,
		Guarantee:  spi.DeliveryEvent,
		ConfigJSON: fmt.Appendf(nil, `{"repo":"acme/nerv","token_ref":"github","base_url":%q}`, baseURL),
	}
}

func secretDeps(t *testing.T, values map[string]string) plugin.ProviderDeps {
	t.Helper()
	resolver, err := plugin.NewStaticSecretResolver(values)
	if err != nil {
		t.Fatalf("NewStaticSecretResolver: %v", err)
	}
	return plugin.ProviderDeps{Secrets: resolver}
}

func registeredProvider(t *testing.T, host *pluginhost.Host, name string) plugin.Provider {
	t.Helper()
	registry := plugin.NewRegistry()
	if err := host.RegisterAll(registry); err != nil {
		t.Fatalf("RegisterAll: %v", err)
	}
	provider, ok := registry.Get(name)
	if !ok {
		t.Fatalf("provider %q not registered", name)
	}
	return provider
}

func startHost(t *testing.T, cfg pluginhost.HostConfig) *pluginhost.Host {
	t.Helper()
	if cfg.InitialBackoff == 0 {
		cfg.InitialBackoff = 10 * time.Millisecond
	}
	if cfg.MaxBackoff == 0 {
		cfg.MaxBackoff = 50 * time.Millisecond
	}
	if cfg.StartupTimeout == 0 {
		cfg.StartupTimeout = 10 * time.Second
	}
	if cfg.HealthCheckTimeout == 0 {
		cfg.HealthCheckTimeout = 2 * time.Second
	}
	host, err := pluginhost.NewHost(cfg)
	if err != nil {
		t.Fatalf("NewHost: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := host.Start(ctx); err != nil {
		_ = host.Close(context.Background())
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(func() {
		closeCtx, closeCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer closeCancel()
		_ = host.Close(closeCtx)
	})
	return host
}

func githubPluginBinary(t *testing.T) string {
	t.Helper()
	ensureGithubPluginBuilt()
	if buildErr != nil {
		t.Fatalf("%v", buildErr)
	}
	return buildPath
}

func ensureGithubPluginBuilt() {
	buildOnce.Do(func() {
		root, err := findModuleRoot()
		if err != nil {
			buildErr = err
			return
		}
		dir, err := os.MkdirTemp("", "nerv-provider-github-061-*")
		if err != nil {
			buildErr = err
			return
		}
		buildDir = dir
		out := filepath.Join(dir, "nerv-provider-github"+exeSuffix())
		cmd := exec.Command("go", "build", "-buildvcs=false", "-o", out, "./plugins/nerv-provider-github")
		cmd.Dir = root
		cmd.Env = append(os.Environ(), "CGO_ENABLED=0")
		var stderr strings.Builder
		cmd.Stderr = &stderr
		if err := cmd.Run(); err != nil {
			buildErr = fmt.Errorf("build nerv-provider-github: %w: %s", err, stderr.String())
			_ = os.RemoveAll(dir)
			buildDir = ""
			return
		}
		buildPath = out
	})
}

func moduleRoot(t *testing.T) string {
	t.Helper()
	root, err := findModuleRoot()
	if err != nil {
		t.Fatal(err)
	}
	return root
}

func findModuleRoot() (string, error) {
	dir, err := os.Getwd()
	if err != nil {
		return "", fmt.Errorf("Getwd: %w", err)
	}
	for {
		if _, err := os.Stat(filepath.Join(dir, "go.mod")); err == nil {
			return dir, nil
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			return "", errors.New("could not locate module root (go.mod)")
		}
		dir = parent
	}
}

func exeSuffix() string {
	if runtime.GOOS == "windows" {
		return ".exe"
	}
	return ""
}

func copyExecutable(t *testing.T, dst string) {
	t.Helper()
	src, err := os.Executable()
	if err != nil {
		t.Fatalf("os.Executable: %v", err)
	}
	data, err := os.ReadFile(src)
	if err != nil {
		t.Fatalf("read test executable: %v", err)
	}
	if err := os.WriteFile(dst, data, 0o755); err != nil {
		t.Fatalf("write helper executable %s: %v", dst, err)
	}
}

func sameFilePath(a, b string) bool {
	resolve := func(path string) string {
		abs, err := filepath.Abs(path)
		if err != nil {
			abs = path
		}
		if real, err := filepath.EvalSymlinks(abs); err == nil {
			abs = real
		}
		return filepath.Clean(abs)
	}
	return resolve(a) == resolve(b)
}

func writeTextFile(t *testing.T, path, content string) {
	t.Helper()
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatalf("write %s: %v", path, err)
	}
}

func lineCount(path string) int {
	data, err := os.ReadFile(path)
	if err != nil {
		return 0
	}
	count := 0
	for _, line := range strings.Split(string(data), "\n") {
		if strings.TrimSpace(line) != "" {
			count++
		}
	}
	return count
}

func waitForPIDFile(t *testing.T, path string, timeout time.Duration) int {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		data, err := os.ReadFile(path)
		if err == nil {
			if pid, parseErr := strconv.Atoi(strings.TrimSpace(string(data))); parseErr == nil && pid > 0 {
				return pid
			}
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("PID file %s did not contain a valid PID within %s", path, timeout)
	return 0
}

func waitForPIDFileDifferent(t *testing.T, path string, oldPID int, timeout time.Duration) int {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		data, err := os.ReadFile(path)
		if err == nil {
			if pid, parseErr := strconv.Atoi(strings.TrimSpace(string(data))); parseErr == nil && pid > 0 && pid != oldPID {
				return pid
			}
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("PID file %s did not report a PID different from %d within %s", path, oldPID, timeout)
	return 0
}

func waitForCondition(t *testing.T, timeout time.Duration, description string, condition func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if condition() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("condition %q was not satisfied within %s", description, timeout)
}

func writeRegularFile(t *testing.T, path string) {
	t.Helper()
	if err := os.WriteFile(path, []byte("#!/bin/sh\nexit 0\n"), 0o700); err != nil {
		t.Fatalf("write %s: %v", path, err)
	}
}

func entryNames(entries []os.DirEntry) []string {
	names := make([]string, 0, len(entries))
	for _, entry := range entries {
		names = append(names, entry.Name())
	}
	return names
}

func killProcess(t *testing.T, pid int) {
	t.Helper()
	proc, err := os.FindProcess(pid)
	if err != nil {
		t.Fatalf("find process %d: %v", pid, err)
	}
	if err := proc.Kill(); err != nil {
		t.Fatalf("kill process %d: %v", pid, err)
	}
}

func waitForHealthAndNewPID(t *testing.T, host *pluginhost.Host, name string, oldPID int, timeout time.Duration) int {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		health := host.Health(ctx)
		cancel()
		pid, ok := host.PluginPID(name)
		if ok && pid != oldPID && health[name] == nil {
			return pid
		}
		time.Sleep(10 * time.Millisecond)
	}
	pid, ok := host.PluginPID(name)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	health := host.Health(ctx)
	cancel()
	restarts, _ := host.Restarts(name)
	t.Fatalf("plugin %q did not recover with a new PID within %s (oldPID=%d pid=%d ok=%v restarts=%d health=%v)", name, timeout, oldPID, pid, ok, restarts, health[name])
	return 0
}

func waitForRestartExhausted(t *testing.T, host *pluginhost.Host, poller plugin.PollFunc, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		_, pollErr := poller(ctx, "")
		health := host.Health(ctx)
		cancel()
		for _, err := range []error{pollErr, health["github"]} {
			if errors.Is(err, pluginhost.ErrPluginRestartExhausted) {
				return
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("plugin did not surface ErrPluginRestartExhausted within %s", timeout)
}

func processAlive(pid int) bool {
	if pid <= 0 {
		return false
	}
	proc, err := os.FindProcess(pid)
	if err != nil {
		return false
	}
	if runtime.GOOS != "windows" {
		return proc.Signal(syscall.Signal(0)) == nil
	}
	out, err := exec.Command("tasklist", "/FI", "PID eq "+strconv.Itoa(pid), "/NH").Output()
	if err != nil {
		return false
	}
	return strings.Contains(string(out), strconv.Itoa(pid))
}
