package cli_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	nibadapter "github.com/lonegunmanb/nerv/adapters/nib"
	reflexgen "github.com/lonegunmanb/nerv/internal/actor/gen/reflex"
	reflexdomain "github.com/lonegunmanb/nerv/internal/actor/reflex/domain"
	"github.com/lonegunmanb/nerv/internal/cli"
	"github.com/lonegunmanb/nerv/internal/policy"
	"github.com/lonegunmanb/nerv/internal/protocol"
	"github.com/lonegunmanb/nerv/internal/spi"
	"github.com/lonegunmanb/nerv/internal/store"
	"github.com/lonegunmanb/nerv/pkg/plugin"
	githubprovider "github.com/lonegunmanb/nerv/providers/github"
	"github.com/zclconf/go-cty/cty"
)

func TestQCRegression001ProductionIngressSecretProvisioning(t *testing.T) {
	fake := newStep7FakeNib(t)
	secretDir := t.TempDir()
	t.Setenv(cli.EnvIngressSecretDir, secretDir)
	secrets, err := plugin.NewStaticSecretResolver(map[string]string{"nib": "qc001-nib-token"})
	if err != nil {
		t.Fatalf("new static secret resolver: %v", err)
	}
	providers := cli.DefaultProviderRegistry()
	if err := providers.Register(&step7RemoteSignalProvider{}); err != nil {
		t.Fatalf("register remote signal provider: %v", err)
	}
	opts := cli.Options{
		Providers:  providers,
		Secrets:    secrets,
		HTTPClient: step7HTTPClient(t),
	}
	state := t.TempDir()
	d := step5StartDaemonWithArgs(t, opts, state,
		"--nib-url="+fake.server.URL,
		"--nib-token-ref=secret.nib.ref",
		"--nib-ingress-url=http://127.0.0.1:9/api/v1/nib/ingress",
	)
	step5CreateDirs(t, d)
	source := `
signal "step7remote_feed" "a" {
  topic = "qc001-a"
}
signal "step7remote_feed" "b" {
  topic = "qc001-b"
}
reflex "nib_run_task" "noop" {
  on = signal.step7remote_feed.a
  when = self.event.status == "never"
  executor = "nerv"
  payload = "{}"
}
`
	step7AddUnit(t, opts, state, "qc001-unit", "/ops/ci", source)
	step5WaitUnitLoaded(t, d, "qc001-unit")

	var collectorIDs []string
	step5Until(t, d.ctx, "two remote collector submissions", func() bool {
		collectorIDs = collectorIDs[:0]
		for _, submission := range fake.submissionsSnapshot() {
			if submission.Spec.Owner.Kind == "nerv.collector" {
				collectorIDs = append(collectorIDs, submission.Spec.Owner.ID)
			}
		}
		return len(collectorIDs) == 2
	})
	workerSecrets, err := plugin.NewFileSecretResolver(secretDir)
	if err != nil {
		t.Fatalf("new worker file secret resolver: %v", err)
	}
	tokenA := step7ResolveCollectorToken(t, workerSecrets, fake, collectorIDs[0])
	tokenB := step7ResolveCollectorToken(t, workerSecrets, fake, collectorIDs[1])
	if tokenA == tokenB {
		t.Fatalf("collectors received the same ingress token")
	}
	entries, err := os.ReadDir(secretDir)
	if err != nil {
		t.Fatalf("read ingress secret directory: %v", err)
	}
	if len(entries) != 2 {
		t.Fatalf("ingress secret files = %d, want 2", len(entries))
	}
	for _, submission := range fake.submissionsSnapshot() {
		if bytes.Contains(submission.Raw, []byte(tokenA)) || bytes.Contains(submission.Raw, []byte(tokenB)) {
			t.Fatalf("nib submission leaked plaintext ingress token: %s", submission.Raw)
		}
	}

	eventA := step7EventEnvelope(t, "qc001-event-a", "step7remote_feed", "qc001-resource-a", map[string]any{"status": "ok"})
	eventB := step7EventEnvelope(t, "qc001-event-b", "step7remote_feed", "qc001-resource-b", map[string]any{"status": "ok"})
	pathA := "/api/v1/nib/ingress/" + url.PathEscape(collectorIDs[0])
	pathB := "/api/v1/nib/ingress/" + url.PathEscape(collectorIDs[1])
	status, body := step7PostJSON(t, d.client, d.ctx, d.base+pathA, tokenA, map[string]any{"events": []protocol.EventEnvelope{eventA}})
	if status != http.StatusOK {
		t.Fatalf("collector A ingress status = %d body=%s, want 200", status, body)
	}
	status, body = step7PostJSON(t, d.client, d.ctx, d.base+pathB, tokenA, map[string]any{"events": []protocol.EventEnvelope{eventB}})
	if status != http.StatusUnauthorized {
		t.Fatalf("cross-collector token A status = %d body=%s, want 401", status, body)
	}
	status, body = step7PostJSON(t, d.client, d.ctx, d.base+pathB, tokenB, map[string]any{"events": []protocol.EventEnvelope{eventB}})
	if status != http.StatusOK {
		t.Fatalf("collector B ingress status = %d body=%s, want 200", status, body)
	}
	status, body = step7PostJSON(t, d.client, d.ctx, d.base+pathA, tokenB, map[string]any{"events": []protocol.EventEnvelope{eventA}})
	if status != http.StatusUnauthorized {
		t.Fatalf("cross-collector token B status = %d body=%s, want 401", status, body)
	}

	status, body = d.request(t, http.MethodPost, "/api/v1/units/qc001-unit/lifecycle", map[string]any{
		"action":          "resolve",
		"confirm_unit_id": "qc001-unit",
		"reason":          "qc001 stop collectors while server remains up",
	}, false)
	if status != http.StatusOK {
		t.Fatalf("resolve qc001 unit status = %d body=%s, want 200", status, body)
	}
	step5Until(t, d.ctx, "ingress secrets revoked after unit resolution", func() bool {
		entries, err := os.ReadDir(secretDir)
		return err == nil && len(entries) == 0
	})
	status, body = step7PostJSON(t, d.client, d.ctx, d.base+pathA, tokenA, map[string]any{"events": []protocol.EventEnvelope{eventA}})
	if status != http.StatusUnauthorized {
		t.Fatalf("revoked token A status = %d body=%s, want 401", status, body)
	}
	status, body = step7PostJSON(t, d.client, d.ctx, d.base+pathB, tokenB, map[string]any{"events": []protocol.EventEnvelope{eventB}})
	if status != http.StatusUnauthorized {
		t.Fatalf("revoked token B status = %d body=%s, want 401", status, body)
	}
	d.stop(t)
}

type qcFixtureJudgeProvider struct {
	mu       sync.Mutex
	configs  [][]byte
	requests []plugin.JudgeRequest
}

func (*qcFixtureJudgeProvider) Name() string { return "fixture" }

func (*qcFixtureJudgeProvider) Schemas() []plugin.BlockSchema {
	return []plugin.BlockSchema{{
		Kind:      plugin.KindJudge,
		Provider:  "fixture",
		TypeName:  "fixture_classifier",
		Execution: plugin.ExecutionPureNetworkIO,
		Attributes: map[string]plugin.AttrSchema{
			"text":     {Name: "text", Type: cty.String, Required: true},
			"criteria": {Name: "criteria", Type: cty.String},
			"options":  {Name: "options", Type: cty.List(cty.String)},
			"model":    {Name: "model", Type: cty.String},
		},
		Outputs:       map[string]cty.Type{"answer": cty.String},
		OutputAnswers: map[string]plugin.AnswerKind{"answer": plugin.AnswerClass},
	}}
}

func (*qcFixtureJudgeProvider) NewPoller(plugin.CollectorSpec, plugin.ProviderDeps) (plugin.PollFunc, error) {
	return nil, fmt.Errorf("fixture: collectors are not supported")
}

func (*qcFixtureJudgeProvider) NewActionHandler(string, []byte, plugin.ProviderDeps) (plugin.ActionHandler, error) {
	return nil, fmt.Errorf("fixture: actions are not supported")
}

func (p *qcFixtureJudgeProvider) NewJudgeEvaluator(cfgJSON []byte, _ plugin.ProviderDeps) (plugin.JudgeEvaluator, plugin.EndpointTrust, string, error) {
	p.mu.Lock()
	p.configs = append(p.configs, append([]byte(nil), cfgJSON...))
	p.mu.Unlock()
	return &qcFixtureJudgeEvaluator{provider: p}, policy.EndpointExternalCloud, "api.example.com", nil
}

func (p *qcFixtureJudgeProvider) snapshot() ([][]byte, []plugin.JudgeRequest) {
	p.mu.Lock()
	defer p.mu.Unlock()
	configs := make([][]byte, len(p.configs))
	for index := range p.configs {
		configs[index] = append([]byte(nil), p.configs[index]...)
	}
	return configs, append([]plugin.JudgeRequest(nil), p.requests...)
}

type qcFixtureJudgeEvaluator struct {
	provider *qcFixtureJudgeProvider
}

func (*qcFixtureJudgeEvaluator) Kind() string { return "fixture_classifier" }

func (e *qcFixtureJudgeEvaluator) Evaluate(_ context.Context, req plugin.JudgeRequest) (plugin.JudgeResultEnvelope, error) {
	e.provider.mu.Lock()
	e.provider.requests = append(e.provider.requests, req)
	e.provider.mu.Unlock()
	return plugin.JudgeResultEnvelope{
		OperationID: req.OperationID,
		Model:       req.Model,
		Outcome:     plugin.JudgeOutcomeAnswered,
		Answer: &plugin.JudgeAnswer{Class: &plugin.ClassAnswer{
			Distribution: map[string]float64{"approve": 0.9, "reject": 0.1},
			TopLabel:     "approve",
		}},
		ObservedAt: time.Now().UTC(),
	}, nil
}

func TestQCRegression004ExternalJudgeBinding(t *testing.T) {
	github := newStep5GitHub(t)
	secrets, err := plugin.NewStaticSecretResolver(map[string]string{
		"gh":       "qc004-gh-token",
		"typesafe": "qc004-typesafe-token",
	})
	if err != nil {
		t.Fatalf("new static secret resolver: %v", err)
	}
	fixture := &qcFixtureJudgeProvider{}
	providers := step5DefaultProviders(t, &step5GitHubProvider{Provider: githubprovider.NewProvider()})
	if err := providers.Register(fixture); err != nil {
		t.Fatalf("register fixture judge provider: %v", err)
	}
	opts := cli.Options{Providers: providers, Secrets: secrets, HTTPClient: step7HTTPClient(t)}
	state := t.TempDir()
	d := step5StartDaemon(t, opts, state)
	step5CreateDirs(t, d)

	typesafeBlock := fmt.Sprintf(`
provider "typesafe" {
  base_url = "http://127.0.0.1:9/v1/judge"
  token_ref = secret.typesafe.ref
  endpoint_trust = "external_cloud"
  model = "typesafe-model"
}
signal "github_issue_comment" "incoming" {
  repo = "acme/nerv"
  base_url = %q
  token_ref = secret.gh.ref
  poll_interval = "20ms"
}
`, github.server.URL)
	aliasSource := typesafeBlock + fmt.Sprintf(`
provider "fixture" {
  alias = "alt"
  api_base = "https://alt.example"
  model = "alias-v1"
}
judge "fixture_classifier" "alias_judge" {
  provider = provider.fixture.alt
  on = signal.github_issue_comment.incoming
  when = self.event.issue_number == 1
  text = self.event.body
  options = ["approve", "reject"]
}
reflex "github_comment_issue" "alias_reply" {
  on = judge.fixture_classifier.alias_judge.completed
  when = match_answer(judge.fixture_classifier.alias_judge.answer, {}, { approve = "approve", reject = "reject", uncertain = "uncertain" }) == "approve"
  issue_number = 9
  body = "qc004-alias-ok"
  repo = "acme/nerv"
  base_url = %q
  token_ref = secret.gh.ref
}
`, github.server.URL)
	defaultSource := typesafeBlock + fmt.Sprintf(`
judge "fixture_classifier" "default_judge" {
  on = signal.github_issue_comment.incoming
  when = self.event.issue_number == 2
  text = self.event.body
  options = ["approve", "reject"]
  model = "judge-default-v1"
}
reflex "github_comment_issue" "default_reply" {
  on = judge.fixture_classifier.default_judge.completed
  when = match_answer(judge.fixture_classifier.default_judge.answer, {}, { approve = "approve", reject = "reject", uncertain = "uncertain" }) == "approve"
  issue_number = 9
  body = "qc004-default-ok"
  repo = "acme/nerv"
  base_url = %q
  token_ref = secret.gh.ref
}
`, github.server.URL)
	step7AddUnit(t, opts, state, "qc004-alias", "/ops/ci", aliasSource)
	step7AddUnit(t, opts, state, "qc004-default", "/ops/ci", defaultSource)
	step5WaitUnitLoaded(t, d, "qc004-alias")
	step5WaitUnitLoaded(t, d, "qc004-default")

	github.seed(1, "alias judge request")
	github.seed(2, "omitted provider judge request")
	step5Until(t, d.ctx, "alias external classifier answered", func() bool {
		return github.countPosts(9, "qc004-alias-ok") == 1
	})
	step5Until(t, d.ctx, "default external classifier answered", func() bool {
		return github.countPosts(9, "qc004-default-ok") == 1
	})

	configs, requests := fixture.snapshot()
	if len(configs) != 2 {
		t.Fatalf("fixture evaluator configs = %d, want 2: %q", len(configs), configs)
	}
	byModel := make(map[string]string, len(configs))
	for _, raw := range configs {
		var cfg map[string]any
		if err := json.Unmarshal(raw, &cfg); err != nil {
			t.Fatalf("decode fixture judge config %s: %v", raw, err)
		}
		model, _ := cfg["model"].(string)
		if model == "" {
			t.Fatalf("fixture judge config missing model: %s", raw)
		}
		for _, forbidden := range []string{"base_url", "endpoint_trust", "token_ref", "typesafe-model"} {
			if strings.Contains(string(raw), forbidden) {
				t.Fatalf("fixture judge config %s leaked unrelated typesafe field %q", raw, forbidden)
			}
		}
		byModel[model] = string(raw)
	}
	aliasCfg, ok := byModel["alias-v1"]
	if !ok || !strings.Contains(aliasCfg, `"api_base":"https://alt.example"`) {
		t.Fatalf("alias judge config = %q, want only alias provider config", aliasCfg)
	}
	if defaultCfg, ok := byModel["judge-default-v1"]; !ok || strings.Contains(defaultCfg, "api_base") {
		t.Fatalf("omitted-provider judge config = %q, want only intended judge model config", defaultCfg)
	}
	if len(requests) == 0 {
		t.Fatal("fixture judge evaluator was never called")
	}
	for _, req := range requests {
		if req.Kind != spi.JudgeKindChoice {
			t.Fatalf("fixture judge request kind = %q, want %q", req.Kind, spi.JudgeKindChoice)
		}
	}
	d.stop(t)
}

func TestQCRegression005NibRunTaskSpecMapping(t *testing.T) {
	fake := newStep7FakeNib(t)
	fake.setRequiredExecutor("report-fixture")
	secretDir := t.TempDir()
	t.Setenv(cli.EnvIngressSecretDir, secretDir)
	secrets, err := plugin.NewStaticSecretResolver(map[string]string{"nib": "qc005-nib-token"})
	if err != nil {
		t.Fatalf("new static secret resolver: %v", err)
	}
	providers := cli.DefaultProviderRegistry()
	if err := providers.Register(&step7RemoteSignalProvider{}); err != nil {
		t.Fatalf("register remote signal provider: %v", err)
	}
	opts := cli.Options{Providers: providers, Secrets: secrets, HTTPClient: step7HTTPClient(t)}
	state := t.TempDir()
	d := step5StartDaemonWithArgs(t, opts, state,
		"--nib-url="+fake.server.URL,
		"--nib-token-ref=secret.nib.ref",
		"--nib-ingress-url=http://127.0.0.1:9/api/v1/nib/ingress",
	)
	step5CreateDirs(t, d)
	source := `
signal "step7remote_feed" "feed" {
  topic = "qc005"
}
reflex "nib_run_task" "manual" {
  on = signal.step7remote_feed.feed
  when = self.event.status == "manual"
  executor = "report-fixture"
  priority = 27
  resources = { milli_cpu = "1500", memory_bytes = "1048576", tolerations = "dedicated:nerv" }
  inputs = { source = "ns/nerv/blobs/qc005-input" }
  secret_refs = ["nib"]
  payload = "{\"job\":\"manual\"}"
}
reflex "nib_run_task" "automatic" {
  on = signal.step7remote_feed.feed
  when = self.event.status == "automatic"
  executor = "report-fixture"
  priority = 27
  resources = { milli_cpu = "1500", memory_bytes = "1048576", tolerations = "dedicated:nerv" }
  inputs = { source = "ns/nerv/blobs/qc005-input" }
  secret_refs = ["nib"]
  payload = "{\"job\":\"automatic\"}"
  recovery_policy = "automatic"
}
`
	step7AddUnit(t, opts, state, "qc005-unit", "/ops/ci", source)
	step5WaitUnitLoaded(t, d, "qc005-unit")

	var collectorID string
	step5Until(t, d.ctx, "qc005 collector submission", func() bool {
		for _, submission := range fake.submissionsSnapshot() {
			if submission.Spec.Owner.Kind == "nerv.collector" {
				collectorID = submission.Spec.Owner.ID
				return true
			}
		}
		return false
	})
	workerSecrets, err := plugin.NewFileSecretResolver(secretDir)
	if err != nil {
		t.Fatalf("new worker file secret resolver: %v", err)
	}
	token := step7ResolveCollectorToken(t, workerSecrets, fake, collectorID)
	ingressPath := "/api/v1/nib/ingress/" + url.PathEscape(collectorID)
	postStatus := func(eventID, status string) {
		t.Helper()
		event := step7EventEnvelope(t, eventID, "step7remote_feed", eventID, map[string]any{"status": status})
		code, body := step7PostJSON(t, d.client, d.ctx, d.base+ingressPath, token, map[string]any{"events": []protocol.EventEnvelope{event}})
		if code != http.StatusOK {
			t.Fatalf("ingress status %q = %d body=%s, want 200", status, code, body)
		}
	}
	postStatus("qc005-manual-event", "manual")
	step5Until(t, d.ctx, "manual nib_run_task submission", func() bool {
		return len(step7NibActionSubmissions(fake)) == 1
	})
	manual := step7NibActionSubmissions(fake)[0]
	assertRunTaskSpec := func(submission step7NibSubmission, job string, automatic bool) {
		t.Helper()
		if submission.Spec.Executor != "report-fixture" {
			t.Fatalf("executor = %q, want report-fixture", submission.Spec.Executor)
		}
		if submission.Spec.Priority != 27 {
			t.Fatalf("priority = %d, want 27", submission.Spec.Priority)
		}
		if submission.Spec.RequeueOnWorkerLoss == nil || *submission.Spec.RequeueOnWorkerLoss != automatic {
			t.Fatalf("requeue_on_worker_loss = %v, want %v", submission.Spec.RequeueOnWorkerLoss, automatic)
		}
		wantRaw := fmt.Sprintf(`"requeue_on_worker_loss":%t`, automatic)
		if !bytes.Contains(submission.Raw, []byte(wantRaw)) {
			t.Fatalf("raw submission missing %s: %s", wantRaw, submission.Raw)
		}
		var resources struct {
			MilliCPU    int64    `json:"milli_cpu"`
			MemoryBytes int64    `json:"memory_bytes"`
			Tolerations []string `json:"tolerations"`
		}
		if err := json.Unmarshal(submission.Spec.Resources, &resources); err != nil {
			t.Fatalf("decode resources %s: %v", submission.Spec.Resources, err)
		}
		if resources.MilliCPU != 1500 || resources.MemoryBytes != 1048576 || !step5Contains(resources.Tolerations, "dedicated:nerv") {
			t.Fatalf("resources = %+v, want configured values with dedicated:nerv tolerance", resources)
		}
		var inputs []struct {
			Name    string `json:"name"`
			BlobKey string `json:"blob_key"`
		}
		rawInputs, _ := json.Marshal(submission.Spec.Inputs)
		if err := json.Unmarshal(rawInputs, &inputs); err != nil {
			t.Fatalf("decode inputs: %v", err)
		}
		if len(inputs) != 1 || inputs[0].Name != "source" || inputs[0].BlobKey != "ns/nerv/blobs/qc005-input" {
			t.Fatalf("inputs = %+v, want source artifact", inputs)
		}
		var refs []struct {
			Name   string `json:"name"`
			Source string `json:"source"`
			Scope  string `json:"scope"`
		}
		rawRefs, _ := json.Marshal(submission.Spec.SecretRefs)
		if err := json.Unmarshal(rawRefs, &refs); err != nil {
			t.Fatalf("decode secret_refs: %v", err)
		}
		if len(refs) != 1 || refs[0].Name != "nib" || refs[0].Source == "" || refs[0].Scope == "" {
			t.Fatalf("secret_refs = %+v, want scoped nib secret ref", refs)
		}
		var payload map[string]any
		if err := json.Unmarshal(submission.Spec.Payload, &payload); err != nil {
			t.Fatalf("decode payload %s: %v", submission.Spec.Payload, err)
		}
		if payload["job"] != job {
			t.Fatalf("payload = %s, want job %q", submission.Spec.Payload, job)
		}
	}
	assertRunTaskSpec(manual, "manual", false)

	postStatus("qc005-automatic-event", "automatic")
	step5Until(t, d.ctx, "automatic nib_run_task submission", func() bool {
		return len(step7NibActionSubmissions(fake)) == 2
	})
	assertRunTaskSpec(step7NibActionSubmissions(fake)[1], "automatic", true)

	depthSource := `
signal "step7remote_feed" "feed" {
  topic = "qc005-depth"
}
reflex "nib_run_task" "depth" {
  on = signal.step7remote_feed.feed
  when = self.event.status == "depth"
  executor = "report-fixture"
  parent_diag_depth = 1
  max_diag_depth = 1
  payload = "{\"job\":\"depth\"}"
}
`
	depthPath := filepath.Join(configDir(t, depthSource), "unit.nerv.hcl")
	depthRes := runCLI(t.Context(), opts,
		"watch", "add", depthPath,
		"--id=qc005-depth-unit",
		"--dir=/ops/ci",
		"--state-dir="+state,
		"--nib=true",
		"--json",
	)
	if depthRes.code == cli.ExitOK {
		select {
		case <-d.ctx.Done():
		case <-time.After(250 * time.Millisecond):
		}
	}
	if got := len(step7NibActionSubmissions(fake)); got != 2 {
		t.Fatalf("diagnostic-depth action submitted to nib: submissions=%d, want 2", got)
	}
	for _, submission := range fake.submissionsSnapshot() {
		if submission.Spec.Owner.Kind == "nerv.collector" && strings.Contains(submission.Spec.Owner.ID, "qc005-depth-unit") {
			t.Fatalf("depth-limited unit passed load and submitted collector: %+v", submission.Spec.Owner)
		}
	}
	d.stop(t)
}

func TestQCRegression003NibLocalColdReconcileAndOffloadedFallback(t *testing.T) {
	t.Run("local_sofa_dropped_response", func(t *testing.T) {
		f := newStep3Fixture(t)
		plan := filepath.Join(t.TempDir(), "qc003.sofaplan")
		writeFile(t, plan, []byte(step3PlanBytes))
		source := fmt.Sprintf(`
signal "github_issue_comment" "command" {
  repo = "acme/nerv"
  base_url = %[1]q
  token_ref = secret.gh.ref
  poll_interval = "50ms"
}
reflex "sofa_new_run" "dispatch" {
  on = signal.github_issue_comment.command
  when = self.event.author_association == "MEMBER" && can(regex("@themachine fix", self.event.body))
  base_url = %[2]q
  token_ref = secret.sf.ref
  plan_file = %[3]q
  envs = { ISSUE_NUMBER = "${self.event.issue_number}${""}", REPO = "acme/nerv" }
}
`, f.github.server.URL, f.sofa.server.URL, filepath.ToSlash(plan))
		f.add(t, filepath.Join(configDir(t, source), "unit.nerv.hcl"))
		f.github.addComment(1, "maintainer", step3Command)
		accepted, release := f.sofa.holdNextCreateAbort()
		defer release()
		st := f.openSQLite(t)

		firstOpts := f.opts
		firstOpts.Now = func() time.Time { return step3Epoch }
		first := f.start(t, firstOpts, "sqlite")
		step3Until(t, first, "SOFA to accept the dropped-response run", func() bool {
			select {
			case <-accepted:
				return true
			default:
				return false
			}
		})
		var lost reflexgen.PersistedReflexDomain
		step3Until(t, first, "lost SOFA operation persisted before restart", func() bool {
			domain, ok := qcReflexDomainByAction(t, st, "sofa_new_run")
			if !ok || domain.State.OperationID == "" || domain.State.Phase != reflexdomain.PhaseDispatched {
				return false
			}
			lost = domain
			return true
		})
		first.cancel()
		release()
		first.stop(t)
		if calls, runs := f.sofa.snapshot(); calls != 1 || len(runs) != 1 {
			t.Fatalf("SOFA attempts=%d accepted runs=%d, want one accepted run", calls, len(runs))
		}
		if lost.State.RemoteRef != "" {
			t.Fatalf("lost SOFA operation unexpectedly persisted remote ref %q", lost.State.RemoteRef)
		}

		nib := newStep7FakeNib(t)
		baseClient := f.opts.HTTPClient
		coldOpts := f.opts
		coldOpts.HTTPClient = &http.Client{
			Transport: step2Transport(func(r *http.Request) (*http.Response, error) {
				if r.URL.Scheme+"://"+r.URL.Host == nib.server.URL {
					clone := r.Clone(r.Context())
					clone.Header.Set("X-Nerv-Test-Transport", "injected")
					return nib.server.Client().Transport.RoundTrip(clone)
				}
				return baseClient.Transport.RoundTrip(r)
			}),
			Timeout: baseClient.Timeout,
		}
		cold := f.start(t, coldOpts, "sqlite",
			"--nib-url="+nib.server.URL,
			"--nib-token-ref=secret.sf.ref",
		)
		var reconciled reflexgen.PersistedReflexDomain
		step3Until(t, cold, "SOFA cold reconcile confirms the accepted run", func() bool {
			domain, ok := qcReflexDomainByOperation(t, st, lost.State.OperationID)
			if !ok || domain.State.Phase != reflexdomain.PhaseSucceeded {
				return false
			}
			reconciled = domain
			return true
		})
		cold.stop(t)

		if calls, runs := f.sofa.snapshot(); calls != 1 || len(runs) != 1 {
			t.Fatalf("cold recovery re-POSTed SOFA: attempts=%d runs=%d, want 1/1", calls, len(runs))
		}
		if got := f.sofa.getRunCalls(); got == 0 {
			t.Fatal("cold recovery did not GET the accepted SOFA run")
		}
		if reconciled.State.OperationID != lost.State.OperationID {
			t.Fatalf("cold recovery changed operation %q to %q", lost.State.OperationID, reconciled.State.OperationID)
		}
		if len(nib.submissionsSnapshot()) != 0 || len(nib.taskGetsSnapshot()) != 0 {
			t.Fatalf("local SOFA recovery touched nib: submissions=%d task_gets=%v", len(nib.submissionsSnapshot()), nib.taskGetsSnapshot())
		}
	})

	t.Run("offloaded_empty_remote_ref_queries_nib", func(t *testing.T) {
		fake := newStep7FakeNib(t)
		fake.setRequiredExecutor("reject-qc003-submit")
		provider := newQCOffloadProvider()
		registry := plugin.NewRegistry()
		if err := registry.Register(provider); err != nil {
			t.Fatalf("register qc offload provider: %v", err)
		}
		secrets, err := plugin.NewStaticSecretResolver(map[string]string{"nib": "qc003-nib-token"})
		if err != nil {
			t.Fatalf("new static secret resolver: %v", err)
		}
		opts := cli.Options{Providers: registry, Secrets: secrets, HTTPClient: step7HTTPClient(t)}
		firstOpts := opts
		firstOpts.Now = func() time.Time { return step3Epoch }
		state := t.TempDir()
		first := step5StartDaemonWithArgs(t, firstOpts, state,
			"--nib-url="+fake.server.URL,
			"--nib-token-ref=secret.nib.ref",
		)
		step5CreateDirs(t, first)
		source := `
signal "qcoffload_feed" "feed" {
  topic = "qc003"
}
reflex "qcoffload_action" "work" {
  on = signal.qcoffload_feed.feed
  when = self.event.status == "go"
  payload = "offloaded"
}
`
		step7AddUnit(t, opts, state, "qc003-offload", "/ops/ci", source)
		step5WaitUnitLoaded(t, first, "qc003-offload")
		st := step5OpenStore(t, state)
		defer func() { _ = st.Close() }()
		provider.emit(step7EventEnvelope(t, "qc003-event-1", "qcoffload_feed", "qc003-resource-1", map[string]any{"status": "go"}))

		step5Until(t, first.ctx, "offloaded operation entering reconciliation with empty ref", func() bool {
			persisted, found := qcReflexDomainByAction(t, st, "qcoffload_action")
			return found && persisted.State.Phase == reflexdomain.PhaseReconciling && persisted.State.RemoteRef == ""
		})
		first.stop(t)

		persisted, ok := qcReflexDomainByAction(t, st, "qcoffload_action")
		if !ok || persisted.State.OperationID == "" || persisted.State.Phase != reflexdomain.PhaseReconciling {
			t.Fatalf("pending offloaded operation = %+v found=%v, want reconciling", persisted.State, ok)
		}
		if persisted.State.RemoteRef != "" {
			t.Fatalf("pending offloaded operation persisted remote ref %q, want empty", persisted.State.RemoteRef)
		}
		if got := len(fake.submissionsSnapshot()); got != 0 {
			t.Fatalf("rejected offload submissions = %d, want 0", got)
		}
		taskID := nibadapter.NativeTaskID("nerv.reflex", persisted.State.OperationID)
		fake.setRequiredExecutor("")
		fake.seedActionTask(taskID, persisted.State.OperationID, "SUCCEEDED")
		beforeGets := len(fake.taskGetsSnapshot())

		coldOpts := opts
		cold := step5StartDaemonWithArgs(t, coldOpts, state,
			"--nib-url="+fake.server.URL,
			"--nib-token-ref=secret.nib.ref",
		)
		step5WaitUnitLoaded(t, cold, "qc003-offload")
		step5Until(t, cold.ctx, "offloaded empty-ref cold reconcile", func() bool {
			domain, found := qcReflexDomainByOperation(t, st, persisted.State.OperationID)
			return found && domain.State.Phase == reflexdomain.PhaseSucceeded
		})
		recovered, _ := qcReflexDomainByOperation(t, st, persisted.State.OperationID)
		cold.stop(t)

		if recovered.State.OperationID != persisted.State.OperationID {
			t.Fatalf("offloaded recovery changed operation %q to %q", persisted.State.OperationID, recovered.State.OperationID)
		}
		if got := len(fake.submissionsSnapshot()); got != 0 {
			t.Fatalf("offloaded recovery re-submitted to nib %d times, want 0", got)
		}
		gets := fake.taskGetsSnapshot()[beforeGets:]
		foundGet := false
		for _, got := range gets {
			if got == taskID {
				foundGet = true
				break
			}
		}
		if !foundGet {
			t.Fatalf("offloaded cold recovery did not query nib task %q; gets=%v", taskID, gets)
		}
		if provider.localCallCount() != 0 {
			t.Fatalf("offloaded recovery fell back to local handler %d times", provider.localCallCount())
		}
	})
}

func qcReflexDomainByAction(t *testing.T, st store.Store, actionType string) (reflexgen.PersistedReflexDomain, bool) {
	t.Helper()
	return qcFindReflexDomain(t, st, func(p reflexgen.PersistedReflexDomain) bool {
		return p.ActionSpec.ActionType == actionType
	})
}

func qcReflexDomainByOperation(t *testing.T, st store.Store, operationID string) (reflexgen.PersistedReflexDomain, bool) {
	t.Helper()
	return qcFindReflexDomain(t, st, func(p reflexgen.PersistedReflexDomain) bool {
		return p.State.OperationID == operationID
	})
}

func qcFindReflexDomain(t *testing.T, st store.Store, match func(reflexgen.PersistedReflexDomain) bool) (reflexgen.PersistedReflexDomain, bool) {
	t.Helper()
	ids, err := st.ListActors(t.Context(), "reflex")
	if err != nil {
		t.Fatalf("list reflex actors: %v", err)
	}
	for _, id := range ids {
		sm, err := st.StateManager("reflex", id)
		if err != nil {
			t.Fatalf("reflex state manager %q: %v", id, err)
		}
		var persisted reflexgen.PersistedReflexDomain
		if err := sm.Get(t.Context(), reflexgen.KeyReflexDomainState, &persisted); err != nil {
			continue
		}
		if match(persisted) {
			return persisted, true
		}
	}
	return reflexgen.PersistedReflexDomain{}, false
}

type qcOffloadProvider struct {
	events chan protocol.EventEnvelope
	mu     sync.Mutex
	local  int
}

func newQCOffloadProvider() *qcOffloadProvider {
	return &qcOffloadProvider{events: make(chan protocol.EventEnvelope, 8)}
}

func (*qcOffloadProvider) Name() string { return "qcoffload" }

func (*qcOffloadProvider) Schemas() []plugin.BlockSchema {
	return []plugin.BlockSchema{
		{
			Kind:      plugin.KindSignal,
			Provider:  "qcoffload",
			TypeName:  "qcoffload_feed",
			Execution: plugin.ExecutionPureNetworkIO,
			Attributes: map[string]plugin.AttrSchema{
				"topic": {Name: "topic", Type: cty.String, Required: true},
			},
			Outputs: map[string]cty.Type{"status": cty.String},
		},
		{
			Kind:        plugin.KindReflex,
			Provider:    "qcoffload",
			TypeName:    "qcoffload_action",
			Execution:   plugin.ExecutionComplexOffload,
			Idempotency: plugin.IdempotencyReconcilable,
			Attributes: map[string]plugin.AttrSchema{
				"payload": {Name: "payload", Type: cty.String},
			},
		},
	}
}

func (p *qcOffloadProvider) NewPoller(plugin.CollectorSpec, plugin.ProviderDeps) (plugin.PollFunc, error) {
	return func(ctx context.Context, cursor string) (plugin.PollResult, error) {
		var events []protocol.EventEnvelope
		for {
			select {
			case <-ctx.Done():
				return plugin.PollResult{}, ctx.Err()
			case ev := <-p.events:
				events = append(events, ev)
			default:
				return plugin.PollResult{Events: events, NextCursor: cursor}, nil
			}
		}
	}, nil
}

func (p *qcOffloadProvider) NewActionHandler(string, []byte, plugin.ProviderDeps) (plugin.ActionHandler, error) {
	return &qcOffloadHandler{provider: p}, nil
}

func (p *qcOffloadProvider) emit(ev protocol.EventEnvelope) {
	p.events <- ev
}

func (p *qcOffloadProvider) localCallCount() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.local
}

type qcOffloadHandler struct{ provider *qcOffloadProvider }

func (h *qcOffloadHandler) Execute(context.Context, plugin.ActionRequest) (plugin.ActionReceipt, error) {
	h.provider.mu.Lock()
	h.provider.local++
	h.provider.mu.Unlock()
	return plugin.ActionReceipt{Status: plugin.ActionStatusUnknown}, fmt.Errorf("qcoffload: local handler must not execute")
}

func (h *qcOffloadHandler) Reconcile(context.Context, string, string) (plugin.ActionReceipt, error) {
	h.provider.mu.Lock()
	h.provider.local++
	h.provider.mu.Unlock()
	return plugin.ActionReceipt{Status: plugin.ActionStatusUnknown}, fmt.Errorf("qcoffload: local handler must not reconcile")
}
