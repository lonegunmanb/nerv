package typesafe_test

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
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lonegunmanb/nerv/internal/lang"
	"github.com/lonegunmanb/nerv/internal/policy"
	"github.com/lonegunmanb/nerv/internal/protocol"
	"github.com/lonegunmanb/nerv/internal/spi"
	"github.com/lonegunmanb/nerv/pkg/plugin"
	"github.com/lonegunmanb/nerv/providers/typesafe"
	"github.com/zclconf/go-cty/cty"
)

const (
	testToken = "synthetic-typesafe-token-value"
	testModel = "jev-2026-11-03"
	judgePath = "/v1/judge"
)

type wireRequestBody struct {
	OperationID string            `json:"operation_id"`
	Model       string            `json:"model"`
	Kind        string            `json:"kind"`
	Text        string            `json:"text"`
	Criteria    string            `json:"criteria"`
	Options     []string          `json:"options"`
	Questions   map[string]string `json:"questions"`
}

type capturedRequest struct {
	Method         string
	Path           string
	RequestURI     string
	IdempotencyKey string
	Authorization  string
	ContentType    string
	Body           wireRequestBody
}

type loopbackOnlyTransport struct {
	base http.RoundTripper
}

func (t loopbackOnlyTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	host := req.URL.Hostname()
	if host != "127.0.0.1" && host != "::1" && host != "localhost" {
		return nil, fmt.Errorf("test client blocked non-loopback request to %q", host)
	}
	return t.base.RoundTrip(req)
}

type deadlineSpyTransport struct {
	base      http.RoundTripper
	deadlines chan time.Time
}

func (t deadlineSpyTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	deadline, _ := req.Context().Deadline()
	select {
	case t.deadlines <- deadline:
	default:
	}
	return t.base.RoundTrip(req)
}

type deadlineSyncTransport struct {
	base http.RoundTripper
}

func (t deadlineSyncTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	resp, err := t.base.RoundTrip(req)
	if err != nil {
		return nil, err
	}
	resp.Body = &deadlineSyncBody{rc: resp.Body, ctx: req.Context()}
	return resp, nil
}

type deadlineSyncBody struct {
	rc   io.ReadCloser
	ctx  context.Context
	done bool
}

func (b *deadlineSyncBody) Read(p []byte) (int, error) {
	if b.done {
		return 0, io.EOF
	}
	n, err := b.rc.Read(p)
	if !errors.Is(err, io.EOF) {
		return n, err
	}
	select {
	case <-b.ctx.Done():
	case <-time.After(2 * time.Second):
	}
	b.done = true
	if n > 0 {
		return n, nil
	}
	return 0, io.EOF
}

func (b *deadlineSyncBody) Close() error {
	return b.rc.Close()
}

func newTestServer(t *testing.T, handler http.HandlerFunc) (*httptest.Server, *http.Client) {
	t.Helper()
	srv := httptest.NewServer(handler)
	t.Cleanup(srv.Close)
	client := srv.Client()
	client.Timeout = 5 * time.Second
	client.Transport = loopbackOnlyTransport{base: client.Transport}
	return srv, client
}

func testSecrets(t *testing.T) plugin.SecretResolver {
	t.Helper()
	resolver, err := plugin.NewStaticSecretResolver(map[string]string{"typesafe": testToken})
	if err != nil {
		t.Fatal(err)
	}
	return resolver
}

func providerDeps(t *testing.T, client *http.Client) plugin.ProviderDeps {
	t.Helper()
	return plugin.ProviderDeps{Secrets: testSecrets(t), HTTPClient: client}
}

func defaultConfig(baseURL string) typesafe.Config {
	return typesafe.Config{
		BaseURL:      baseURL,
		TokenRef:     "secret.typesafe.ref",
		DefaultModel: testModel,
	}
}

func mustJSON(t *testing.T, value any) []byte {
	t.Helper()
	raw, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

func evaluatorFor(t *testing.T, cfg typesafe.Config, deps plugin.ProviderDeps) (*typesafe.Evaluator, policy.EndpointTrust, string) {
	t.Helper()
	evaluator, trust, host, err := typesafe.NewEvaluator(mustJSON(t, cfg), deps)
	if err != nil {
		t.Fatalf("NewEvaluator: %v", err)
	}
	return evaluator, trust, host
}

func baseRequest(kind spi.JudgeKind) spi.JudgeRequest {
	return spi.JudgeRequest{
		OperationID: "op-049-test",
		Provider:    "typesafe",
		JudgeType:   string(kind),
		Kind:        kind,
		Model:       testModel,
		Execution:   spi.ExecutionPureNetworkIO,
		Timeout:     2 * time.Second,
		Text:        "The shipment is delayed by three days.",
		Criteria:    "Classify the message intent.",
		Causal: protocol.CausalEnvelope{
			ResourceKey:  "issue:42",
			EventID:      "evt-1",
			OperationID:  "op-049-test",
			PlanRevision: "rev-1",
			AuthzEpoch:   1,
		},
	}
}

func parallelNoulRequest() spi.JudgeRequest {
	req := baseRequest(spi.JudgeKindNoul)
	req.Questions = map[string]string{
		"mentions_delay":   "Does the message report a delay?",
		"mentions_reissue": "Does the message report a reshipment?",
	}
	return req
}

func choiceRequest() spi.JudgeRequest {
	req := baseRequest(spi.JudgeKindChoice)
	req.Options = []string{"bug_report", "question"}
	return req
}

func scoreRequest() spi.JudgeRequest {
	return baseRequest(spi.JudgeKindScore)
}

func writeJSON(w http.ResponseWriter, status int, payload string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_, _ = io.WriteString(w, payload)
}

func capturingServer(t *testing.T, status int, response string) (*httptest.Server, *http.Client, <-chan capturedRequest) {
	t.Helper()
	captured := make(chan capturedRequest, 4)
	srv, client := newTestServer(t, func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		var body wireRequestBody
		_ = json.Unmarshal(raw, &body)
		captured <- capturedRequest{
			Method:         r.Method,
			Path:           r.URL.Path,
			RequestURI:     r.RequestURI,
			IdempotencyKey: r.Header.Get("Idempotency-Key"),
			Authorization:  r.Header.Get("Authorization"),
			ContentType:    r.Header.Get("Content-Type"),
			Body:           body,
		}
		writeJSON(w, status, response)
	})
	return srv, client, captured
}

func runAgainstBody(t *testing.T, req spi.JudgeRequest, status int, body string) (protocol.JudgeResultEnvelope, error) {
	t.Helper()
	srv, client := newTestServer(t, func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		writeJSON(w, status, body)
	})
	evaluator, _, _ := evaluatorFor(t, defaultConfig(srv.URL), providerDeps(t, client))
	return evaluator.Evaluate(context.Background(), req)
}

func assertErrorEnvelope(t *testing.T, env protocol.JudgeResultEnvelope, err error) {
	t.Helper()
	if err != nil {
		t.Fatalf("Evaluate returned error: %v", err)
	}
	if env.Outcome != protocol.JudgeOutcomeError {
		t.Fatalf("outcome = %q, want %q (message: %q)", env.Outcome, protocol.JudgeOutcomeError, env.ErrorMessage)
	}
	if env.Answer != nil {
		t.Fatal("error envelope must not carry an answer")
	}
	if err := env.Validate(); err != nil {
		t.Fatalf("error envelope invalid: %v", err)
	}
	if strings.Contains(env.ErrorMessage, testToken) {
		t.Fatalf("error message leaked the token: %q", env.ErrorMessage)
	}
}

func assertAnsweredEnvelope(t *testing.T, env protocol.JudgeResultEnvelope, err error) {
	t.Helper()
	if err != nil {
		t.Fatalf("Evaluate returned error: %v", err)
	}
	if env.Outcome != protocol.JudgeOutcomeAnswered {
		t.Fatalf("outcome = %q, want %q (message: %q)", env.Outcome, protocol.JudgeOutcomeAnswered, env.ErrorMessage)
	}
	if env.Answer == nil {
		t.Fatal("answered envelope must carry an answer")
	}
	if err := env.Validate(); err != nil {
		t.Fatalf("answered envelope invalid: %v", err)
	}
	if env.LatencyMS < 0 {
		t.Fatalf("latency_ms = %d, want >= 0", env.LatencyMS)
	}
	if env.ObservedAt.IsZero() {
		t.Fatal("observed_at must not be zero")
	}
	if env.ErrorMessage != "" {
		t.Fatalf("answered envelope carried error message %q", env.ErrorMessage)
	}
}

// TestTypesafeProvider_Adversarial maps the five adversarial probes:
// Probe 1: three answer families, parallel Noul, deterministic Choice argmax, Score ordinal/scalar.
// Probe 2: abstain, 429/5xx, timeout and oversized response fail closed.
// Probe 3: hallucinated options, missing keys, out-of-range probabilities and incomplete scores fail closed.
// Probe 4: transport security, trailing slash normalization, token redaction and endpoint trust derivation.
// Probe 5: conflict-free registry install, [NERV003] metadata and zero nib/SQLite/os/exec imports.
func TestTypesafeProvider_Adversarial(t *testing.T) {
	t.Run("probe1_noul_single", testNoulSingle)
	t.Run("probe1_noul_parallel", testNoulParallel)
	t.Run("probe1_choice_distribution", testChoiceDistribution)
	t.Run("probe1_choice_tie_break", testChoiceTieBreak)
	t.Run("probe1_choice_global_tie", testChoiceGlobalTie)
	t.Run("probe1_choice_match_answer_brake", testChoiceMatchAnswerBrake)
	t.Run("probe1_score_ordinal", testScoreOrdinal)
	t.Run("probe1_score_scalar", testScoreScalar)
	t.Run("probe2_abstain", testAbstain)
	t.Run("probe2_http_429", testHTTP429)
	t.Run("probe2_http_502", testHTTP502)
	t.Run("probe2_http_400", testHTTP400)
	t.Run("probe2_timeout", testTimeout)
	t.Run("probe2_deadline_after_successful_read", testDeadlineAfterSuccessfulRead)
	t.Run("probe2_oversized_body", testOversizedBody)
	t.Run("probe2_oversized_valid_prefix", testOversizedValidPrefix)
	t.Run("probe2_malformed_json", testMalformedJSON)
	t.Run("probe2_duplicate_json_members", testDuplicateJSONMembers)
	t.Run("probe2_request_validation", testRequestValidation)
	t.Run("probe2_floating_model_request", testFloatingModelRequest)
	t.Run("probe3_choice_hallucinated_option", testChoiceHallucinatedOption)
	t.Run("probe3_parallel_missing_key", testParallelMissingKey)
	t.Run("probe3_parallel_extra_key", testParallelExtraKey)
	t.Run("probe3_noul_prob_out_of_range", testNoulProbOutOfRange)
	t.Run("probe3_noul_prob_missing", testNoulProbMissing)
	t.Run("probe3_parallel_prob_invalid", testParallelProbInvalid)
	t.Run("probe3_choice_sum_invalid", testChoiceSumInvalid)
	t.Run("probe3_score_missing_fields", testScoreMissingFields)
	t.Run("probe3_score_zero_values", testScoreZeroValues)
	t.Run("probe3_score_ordinal_sum_invalid", testScoreOrdinalSumInvalid)
	t.Run("probe3_score_scalar_with_distribution", testScoreScalarWithDistribution)
	t.Run("probe3_score_unknown_kind", testScoreUnknownKind)
	t.Run("probe3_score_missing_score_kind", testScoreMissingScoreKind)
	t.Run("probe3_usage_negative", testUsageNegative)
	t.Run("probe4_config_rejections", testConfigRejections)
	t.Run("probe4_empty_url_components", testEmptyURLComponents)
	t.Run("probe4_trailing_slash_and_trust", testTrailingSlashAndTrust)
	t.Run("probe4_escaped_base_path", testEscapedBasePath)
	t.Run("probe4_token_not_leaked", testTokenNotLeaked)
	t.Run("probe4_secret_diagnostics", testSecretDiagnostics)
	t.Run("probe4_empty_resolved_credential", testEmptyResolvedCredential)
	t.Run("probe4_resolved_credential_line_breaks", testResolvedCredentialLineBreaks)
	t.Run("probe4_redirect_blocked", testRedirectBlocked)
	t.Run("probe5_registry_and_metadata", testRegistryAndMetadata)
	t.Run("probe5_forbidden_imports", testForbiddenImports)
}

func testNoulSingle(t *testing.T) {
	srv, client, captured := capturingServer(t, http.StatusOK,
		`{"prob":0.87,"usage":{"prompt_tokens":120,"completion_tokens":14,"cost_usd":0.0004}}`)
	evaluator, trust, host := evaluatorFor(t, defaultConfig(srv.URL), providerDeps(t, client))
	if trust != policy.EndpointLocal || host != "127.0.0.1" {
		t.Fatalf("trust/host = %q/%q, want local/127.0.0.1", trust, host)
	}
	if evaluator.Kind() != "typesafe" {
		t.Fatalf("Kind() = %q, want typesafe", evaluator.Kind())
	}
	req := baseRequest(spi.JudgeKindNoul)
	env, err := evaluator.Evaluate(context.Background(), req)
	assertAnsweredEnvelope(t, env, err)
	if env.OperationID != req.OperationID || env.Model != testModel {
		t.Fatalf("envelope identity = %q/%q", env.OperationID, env.Model)
	}
	if env.Answer.Prob == nil || env.Answer.Prob.Prob == nil || *env.Answer.Prob.Prob != 0.87 {
		t.Fatalf("prob answer = %+v, want 0.87", env.Answer.Prob)
	}
	if len(env.Answer.Prob.Probs) != 0 {
		t.Fatalf("single noul carried probs map: %+v", env.Answer.Prob.Probs)
	}
	if env.PromptTokens != 120 || env.CompletionTokens != 14 || env.CostUSD != 0.0004 {
		t.Fatalf("usage = %d/%d/%v", env.PromptTokens, env.CompletionTokens, env.CostUSD)
	}
	if value, ok := env.Answer.EvalValue().(float64); !ok || value != 0.87 {
		t.Fatalf("EvalValue() = %#v, want 0.87", env.Answer.EvalValue())
	}
	got := <-captured
	if got.Method != http.MethodPost || got.Path != judgePath || got.RequestURI != judgePath {
		t.Fatalf("request target = %s %s (%s)", got.Method, got.Path, got.RequestURI)
	}
	if got.IdempotencyKey != req.OperationID {
		t.Fatalf("Idempotency-Key = %q, want %q", got.IdempotencyKey, req.OperationID)
	}
	if got.Authorization != "Bearer "+testToken {
		t.Fatalf("Authorization = %q, want bearer credential", got.Authorization)
	}
	if got.ContentType != "application/json" {
		t.Fatalf("Content-Type = %q", got.ContentType)
	}
	if got.Body.OperationID != req.OperationID || got.Body.Model != testModel || got.Body.Kind != "noul" {
		t.Fatalf("wire request = %+v", got.Body)
	}
	if got.Body.Text != req.Text || got.Body.Criteria != req.Criteria {
		t.Fatalf("wire text/criteria = %+v", got.Body)
	}
}

func testNoulParallel(t *testing.T) {
	srv, client, captured := capturingServer(t, http.StatusOK,
		`{"probs":{"mentions_delay":0.91,"mentions_reissue":0.12}}`)
	evaluator, _, _ := evaluatorFor(t, defaultConfig(srv.URL), providerDeps(t, client))
	req := parallelNoulRequest()
	req.Model = ""
	env, err := evaluator.Evaluate(context.Background(), req)
	assertAnsweredEnvelope(t, env, err)
	if env.Model != testModel {
		t.Fatalf("default model was not filled: %q", env.Model)
	}
	if env.Answer.Prob == nil || env.Answer.Prob.Prob != nil {
		t.Fatalf("parallel noul answer = %+v", env.Answer.Prob)
	}
	if len(env.Answer.Prob.Probs) != 2 || env.Answer.Prob.Probs["mentions_delay"] != 0.91 || env.Answer.Prob.Probs["mentions_reissue"] != 0.12 {
		t.Fatalf("probs = %+v", env.Answer.Prob.Probs)
	}
	projected, ok := env.Answer.EvalValue().(map[string]float64)
	if !ok || projected["mentions_delay"] != 0.91 || projected["mentions_reissue"] != 0.12 {
		t.Fatalf("EvalValue() = %#v", env.Answer.EvalValue())
	}
	got := <-captured
	if got.Body.Model != testModel {
		t.Fatalf("wire model = %q, want %q", got.Body.Model, testModel)
	}
	if len(got.Body.Questions) != 2 || got.Body.Questions["mentions_delay"] == "" || got.Body.Questions["mentions_reissue"] == "" {
		t.Fatalf("wire questions = %+v", got.Body.Questions)
	}
}

func testChoiceDistribution(t *testing.T) {
	srv, client, captured := capturingServer(t, http.StatusOK,
		`{"distribution":{"bug_report":0.82,"question":0.18}}`)
	evaluator, _, _ := evaluatorFor(t, defaultConfig(srv.URL), providerDeps(t, client))
	env, err := evaluator.Evaluate(context.Background(), choiceRequest())
	assertAnsweredEnvelope(t, env, err)
	if env.Answer.Class == nil || env.Answer.Class.TopLabel != "bug_report" {
		t.Fatalf("class answer = %+v", env.Answer.Class)
	}
	if env.Answer.Class.TopProb() != 0.82 {
		t.Fatalf("TopProb() = %v, want 0.82", env.Answer.Class.TopProb())
	}
	if len(env.Answer.Class.Distribution) != 2 || env.Answer.Class.Distribution["question"] != 0.18 {
		t.Fatalf("distribution = %+v", env.Answer.Class.Distribution)
	}
	projected, ok := env.Answer.EvalValue().(map[string]any)
	if !ok {
		t.Fatalf("EvalValue() type = %T", env.Answer.EvalValue())
	}
	for _, key := range []string{"class", "label", "top_label"} {
		if projected[key] != "bug_report" {
			t.Fatalf("projected[%q] = %#v, want bug_report", key, projected[key])
		}
	}
	if prob, ok := projected["prob"].(float64); !ok || prob != 0.82 {
		t.Fatalf("projected[prob] = %#v", projected["prob"])
	}
	if dist, ok := projected["distribution"].(map[string]float64); !ok || dist["bug_report"] != 0.82 || dist["question"] != 0.18 {
		t.Fatalf("projected[distribution] = %#v", projected["distribution"])
	}
	if route := routeWithMatchAnswer(t, projected, 0.70); route != "bug_report" {
		t.Fatalf("match_answer route = %q, want bug_report", route)
	}
	got := <-captured
	if got.Body.Kind != "choice" || len(got.Body.Options) != 2 || got.Body.Options[0] != "bug_report" {
		t.Fatalf("wire choice request = %+v", got.Body)
	}
}

func routeWithMatchAnswer(t *testing.T, projection any, minProb float64) string {
	t.Helper()
	obj, ok := projection.(map[string]any)
	if !ok {
		t.Fatalf("projection type = %T, want map[string]any", projection)
	}
	class, ok := obj["class"].(string)
	if !ok {
		t.Fatalf("projection class = %#v", obj["class"])
	}
	prob, ok := obj["prob"].(float64)
	if !ok {
		t.Fatalf("projection prob = %#v", obj["prob"])
	}
	answer := cty.ObjectVal(map[string]cty.Value{
		"class": cty.StringVal(class),
		"prob":  cty.NumberFloatVal(prob),
	})
	opts := cty.ObjectVal(map[string]cty.Value{"min_prob": cty.NumberFloatVal(minProb)})
	cases := cty.ObjectVal(map[string]cty.Value{
		"bug_report": cty.StringVal("bug_report"),
		"question":   cty.StringVal("question"),
		"uncertain":  cty.StringVal("needs_human"),
	})
	result, err := lang.OverrideFunctions()["match_answer"].Call([]cty.Value{answer, opts, cases})
	if err != nil {
		t.Fatalf("match_answer: %v", err)
	}
	if !result.Type().Equals(cty.String) {
		t.Fatalf("match_answer result type = %v", result.Type())
	}
	return result.AsString()
}

func testChoiceMatchAnswerBrake(t *testing.T) {
	highEnv, err := runAgainstBody(t, choiceRequest(), http.StatusOK,
		`{"distribution":{"bug_report":0.82,"question":0.18}}`)
	assertAnsweredEnvelope(t, highEnv, err)
	if route := routeWithMatchAnswer(t, highEnv.Answer.EvalValue(), 0.70); route != "bug_report" {
		t.Fatalf("high-confidence route = %q, want bug_report", route)
	}
	lowEnv, err := runAgainstBody(t, choiceRequest(), http.StatusOK,
		`{"distribution":{"bug_report":0.48,"question":0.52}}`)
	assertAnsweredEnvelope(t, lowEnv, err)
	if route := routeWithMatchAnswer(t, lowEnv.Answer.EvalValue(), 0.70); route != "needs_human" {
		t.Fatalf("low-confidence route = %q, want needs_human", route)
	}
}

func testChoiceTieBreak(t *testing.T) {
	cases := []struct {
		name       string
		body       string
		wantTop    string
		wantStatus int
	}{
		{"exact_tie", `{"distribution":{"zebra":0.5,"alpha":0.5}}`, "alpha", http.StatusOK},
		{"near_tie_lexicographic_smaller", `{"distribution":{"alpha":0.5,"zebra":0.5000000000001}}`, "alpha", http.StatusOK},
		{"clear_winner", `{"distribution":{"alpha":0.4,"zebra":0.6}}`, "zebra", http.StatusOK},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			req := baseRequest(spi.JudgeKindChoice)
			req.Options = []string{"alpha", "zebra"}
			env, err := runAgainstBody(t, req, tc.wantStatus, tc.body)
			assertAnsweredEnvelope(t, env, err)
			if env.Answer.Class == nil || env.Answer.Class.TopLabel != tc.wantTop {
				t.Fatalf("top label = %+v, want %q", env.Answer.Class, tc.wantTop)
			}
		})
	}
}

func testChoiceGlobalTie(t *testing.T) {
	req := baseRequest(spi.JudgeKindChoice)
	req.Options = []string{"a", "b", "c"}
	body := `{"distribution":{"a":0.333333333333,"b":0.3333333333334,"c":0.3333333333342}}`
	env, err := runAgainstBody(t, req, http.StatusOK, body)
	assertAnsweredEnvelope(t, env, err)
	if env.Answer.Class == nil {
		t.Fatal("choice answer missing class payload")
	}
	if env.Answer.Class.TopLabel != "b" {
		t.Fatalf("TopLabel = %q, want b (distribution: %+v)", env.Answer.Class.TopLabel, env.Answer.Class.Distribution)
	}
	projected, ok := env.Answer.EvalValue().(map[string]any)
	if !ok {
		t.Fatalf("EvalValue() type = %T, want map[string]any", env.Answer.EvalValue())
	}
	if projected["class"] != "b" || projected["top_label"] != "b" {
		t.Fatalf("projected class/top_label = %#v/%#v, want b/b", projected["class"], projected["top_label"])
	}
}

func testScoreOrdinal(t *testing.T) {
	body := `{"score_kind":"ordinal","value":4.0,"confidence":0.88,` +
		`"distribution":{"1":0.05,"2":0.07,"3":0.2,"4":0.5,"5":0.18}}`
	env, err := runAgainstBody(t, scoreRequest(), http.StatusOK, body)
	assertAnsweredEnvelope(t, env, err)
	if env.Answer.Score == nil || env.Answer.Score.Kind != protocol.ScoreKindOrdinal {
		t.Fatalf("score answer = %+v", env.Answer.Score)
	}
	if env.Answer.Score.Value != 4.0 || env.Answer.Score.Confidence != 0.88 {
		t.Fatalf("score value/confidence = %v/%v", env.Answer.Score.Value, env.Answer.Score.Confidence)
	}
	if len(env.Answer.Score.Distribution) != 5 || env.Answer.Score.Distribution["4"] != 0.5 {
		t.Fatalf("score distribution = %+v", env.Answer.Score.Distribution)
	}
	if value, ok := env.Answer.EvalValue().(float64); !ok || value != 4.0 {
		t.Fatalf("EvalValue() = %#v, want 4.0", env.Answer.EvalValue())
	}
}

func testScoreScalar(t *testing.T) {
	env, err := runAgainstBody(t, scoreRequest(), http.StatusOK,
		`{"score_kind":"scalar","value":7.5,"confidence":0.9}`)
	assertAnsweredEnvelope(t, env, err)
	if env.Answer.Score == nil || env.Answer.Score.Kind != protocol.ScoreKindScalar {
		t.Fatalf("score answer = %+v", env.Answer.Score)
	}
	if env.Answer.Score.Value != 7.5 || env.Answer.Score.Confidence != 0.9 {
		t.Fatalf("score value/confidence = %v/%v", env.Answer.Score.Value, env.Answer.Score.Confidence)
	}
	if len(env.Answer.Score.Distribution) != 0 {
		t.Fatalf("scalar score carried distribution: %+v", env.Answer.Score.Distribution)
	}
	if value, ok := env.Answer.EvalValue().(float64); !ok || value != 7.5 {
		t.Fatalf("EvalValue() = %#v, want 7.5", env.Answer.EvalValue())
	}
}

func testAbstain(t *testing.T) {
	env, err := runAgainstBody(t, baseRequest(spi.JudgeKindNoul), http.StatusOK, `{"abstain":true}`)
	if err != nil {
		t.Fatalf("Evaluate returned error: %v", err)
	}
	if env.Outcome != protocol.JudgeOutcomeAbstain {
		t.Fatalf("outcome = %q, want abstain", env.Outcome)
	}
	if env.Answer != nil {
		t.Fatalf("abstain envelope carried an answer: %+v", env.Answer)
	}
	if err := env.Validate(); err != nil {
		t.Fatalf("abstain envelope invalid: %v", err)
	}
}

func testHTTP429(t *testing.T) {
	env, err := runAgainstBody(t, baseRequest(spi.JudgeKindNoul), http.StatusTooManyRequests, `{"error":"rate limited"}`)
	assertErrorEnvelope(t, env, err)
	if !strings.Contains(env.ErrorMessage, "429") {
		t.Fatalf("error message = %q, want HTTP 429", env.ErrorMessage)
	}
}

func testHTTP502(t *testing.T) {
	env, err := runAgainstBody(t, choiceRequest(), http.StatusBadGateway, `bad gateway`)
	assertErrorEnvelope(t, env, err)
	if !strings.Contains(env.ErrorMessage, "502") {
		t.Fatalf("error message = %q, want HTTP 502", env.ErrorMessage)
	}
}

func testHTTP400(t *testing.T) {
	env, err := runAgainstBody(t, scoreRequest(), http.StatusBadRequest, `{"error":"bad request"}`)
	assertErrorEnvelope(t, env, err)
}

func testTimeout(t *testing.T) {
	unblock := make(chan struct{})
	srv, client := newTestServer(t, func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-r.Context().Done():
		case <-unblock:
		}
	})
	t.Cleanup(func() { close(unblock) })
	deadlines := make(chan time.Time, 1)
	client.Transport = deadlineSpyTransport{base: client.Transport, deadlines: deadlines}
	evaluator, _, _ := evaluatorFor(t, defaultConfig(srv.URL), providerDeps(t, client))
	req := baseRequest(spi.JudgeKindNoul)
	req.Timeout = 25 * time.Millisecond
	env, err := evaluator.Evaluate(context.Background(), req)
	if err != nil {
		t.Fatalf("Evaluate returned error: %v", err)
	}
	if env.Outcome != protocol.JudgeOutcomeTimeout {
		t.Fatalf("outcome = %q, want timeout (message: %q)", env.Outcome, env.ErrorMessage)
	}
	if env.Answer != nil {
		t.Fatalf("timeout envelope carried an answer: %+v", env.Answer)
	}
	if err := env.Validate(); err != nil {
		t.Fatalf("timeout envelope invalid: %v", err)
	}
	select {
	case deadline := <-deadlines:
		if deadline.IsZero() {
			t.Fatal("outbound request context had no deadline; req.Timeout was ignored")
		}
		if remaining := time.Until(deadline); remaining > time.Second {
			t.Fatalf("outbound deadline remaining = %s, want ~req.Timeout (25ms) rather than Client.Timeout (5s)", remaining)
		}
	default:
		t.Fatal("outbound request context deadline was not observed")
	}
}

func testDeadlineAfterSuccessfulRead(t *testing.T) {
	srv, client := newTestServer(t, func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, `{"prob":0.9}`)
	})
	client.Transport = deadlineSyncTransport{base: client.Transport}
	evaluator, _, _ := evaluatorFor(t, defaultConfig(srv.URL), providerDeps(t, client))
	req := baseRequest(spi.JudgeKindNoul)
	req.Timeout = 40 * time.Millisecond
	env, err := evaluator.Evaluate(context.Background(), req)
	if err != nil {
		t.Fatalf("Evaluate returned error: %v", err)
	}
	if env.Outcome != protocol.JudgeOutcomeTimeout {
		t.Fatalf("outcome = %q, want timeout after deadline expired during read finalization (message: %q)", env.Outcome, env.ErrorMessage)
	}
	if env.Answer != nil {
		t.Fatalf("timeout envelope carried an answer: %+v", env.Answer)
	}
	if err := env.Validate(); err != nil {
		t.Fatalf("timeout envelope invalid: %v", err)
	}
}

func testOversizedBody(t *testing.T) {
	body := strings.Repeat("x", (1<<20)+128)
	env, err := runAgainstBody(t, baseRequest(spi.JudgeKindNoul), http.StatusOK, body)
	assertErrorEnvelope(t, env, err)
}

func testOversizedValidPrefix(t *testing.T) {
	body := `{"prob":0.9}` + strings.Repeat(" ", 1<<20)
	env, err := runAgainstBody(t, baseRequest(spi.JudgeKindNoul), http.StatusOK, body)
	assertErrorEnvelope(t, env, err)
}

func testMalformedJSON(t *testing.T) {
	env, err := runAgainstBody(t, baseRequest(spi.JudgeKindNoul), http.StatusOK, `{"prob":`)
	assertErrorEnvelope(t, env, err)
}

func testDuplicateJSONMembers(t *testing.T) {
	cases := []struct {
		name string
		req  spi.JudgeRequest
		body string
	}{
		{
			"duplicate_scalar_overwrite",
			baseRequest(spi.JudgeKindNoul),
			`{"prob":1.5,"prob":0.9}`,
		},
		{
			"duplicate_probs_object_merge",
			parallelNoulRequest(),
			`{"probs":{"mentions_delay":0.9},"probs":{"mentions_reissue":0.1}}`,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			env, err := runAgainstBody(t, tc.req, http.StatusOK, tc.body)
			assertErrorEnvelope(t, env, err)
		})
	}
}

func testRequestValidation(t *testing.T) {
	srv, client, captured := capturingServer(t, http.StatusOK, `{"prob":0.9}`)
	evaluator, _, _ := evaluatorFor(t, defaultConfig(srv.URL), providerDeps(t, client))
	req := baseRequest(spi.JudgeKindNoul)
	req.Text = " "
	env, err := evaluator.Evaluate(context.Background(), req)
	if err == nil {
		t.Fatalf("Evaluate accepted invalid request; env = %+v", env)
	}
	if env.Outcome != "" || env.Answer != nil {
		t.Fatalf("invalid request returned non-zero envelope: %+v", env)
	}
	select {
	case got := <-captured:
		t.Fatalf("invalid request reached the network: %+v", got)
	default:
	}
}

func testFloatingModelRequest(t *testing.T) {
	srv, client, captured := capturingServer(t, http.StatusOK, `{"prob":0.9}`)
	evaluator, _, _ := evaluatorFor(t, defaultConfig(srv.URL), providerDeps(t, client))
	req := baseRequest(spi.JudgeKindNoul)
	req.Model = "jev-latest"
	env, err := evaluator.Evaluate(context.Background(), req)
	assertErrorEnvelope(t, env, err)
	if !strings.Contains(env.ErrorMessage, "[NERV001]") {
		t.Fatalf("error message = %q, want [NERV001]", env.ErrorMessage)
	}
	select {
	case got := <-captured:
		t.Fatalf("floating model request reached the network: %+v", got)
	default:
	}
}

func testChoiceHallucinatedOption(t *testing.T) {
	env, err := runAgainstBody(t, choiceRequest(), http.StatusOK,
		`{"distribution":{"bug_report":0.5,"invented_label":0.5}}`)
	assertErrorEnvelope(t, env, err)
}

func testParallelMissingKey(t *testing.T) {
	env, err := runAgainstBody(t, parallelNoulRequest(), http.StatusOK,
		`{"probs":{"mentions_delay":0.9}}`)
	assertErrorEnvelope(t, env, err)
}

func testParallelExtraKey(t *testing.T) {
	env, err := runAgainstBody(t, parallelNoulRequest(), http.StatusOK,
		`{"probs":{"mentions_delay":0.5,"mentions_reissue":0.4,"invented_question":0.1}}`)
	assertErrorEnvelope(t, env, err)
}

func testNoulProbOutOfRange(t *testing.T) {
	for _, body := range []string{`{"prob":1.5}`, `{"prob":-0.01}`, `{"prob":1e999}`} {
		t.Run(body, func(t *testing.T) {
			env, err := runAgainstBody(t, baseRequest(spi.JudgeKindNoul), http.StatusOK, body)
			assertErrorEnvelope(t, env, err)
		})
	}
}

func testNoulProbMissing(t *testing.T) {
	env, err := runAgainstBody(t, baseRequest(spi.JudgeKindNoul), http.StatusOK, `{}`)
	assertErrorEnvelope(t, env, err)
}

func testParallelProbInvalid(t *testing.T) {
	cases := []struct {
		name string
		body string
	}{
		{"out_of_range", `{"probs":{"mentions_delay":1.5,"mentions_reissue":0.1}}`},
		{"negative", `{"probs":{"mentions_delay":-0.1,"mentions_reissue":0.1}}`},
		{"null_value", `{"probs":{"mentions_delay":null,"mentions_reissue":0.1}}`},
		{"missing_probs", `{}`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			env, err := runAgainstBody(t, parallelNoulRequest(), http.StatusOK, tc.body)
			assertErrorEnvelope(t, env, err)
		})
	}
}

func testChoiceSumInvalid(t *testing.T) {
	cases := []struct {
		name string
		body string
	}{
		{"sum_too_low", `{"distribution":{"bug_report":0.6,"question":0.3}}`},
		{"sum_too_high", `{"distribution":{"bug_report":0.7,"question":0.5}}`},
		{"negative", `{"distribution":{"bug_report":1.2,"question":-0.2}}`},
		{"null_value", `{"distribution":{"bug_report":null,"question":1.0}}`},
		{"empty", `{"distribution":{}}`},
		{"missing", `{}`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			env, err := runAgainstBody(t, choiceRequest(), http.StatusOK, tc.body)
			assertErrorEnvelope(t, env, err)
		})
	}
}

func testScoreMissingFields(t *testing.T) {
	cases := []struct {
		name string
		body string
	}{
		{"missing_value", `{"score_kind":"scalar","confidence":0.9}`},
		{"missing_confidence", `{"score_kind":"scalar","value":3.0}`},
		{"missing_both", `{"score_kind":"scalar"}`},
		{"missing_value_ordinal", `{"score_kind":"ordinal","confidence":0.9,"distribution":{"1":1.0}}`},
		{"null_value", `{"score_kind":"scalar","value":null,"confidence":0.9}`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			env, err := runAgainstBody(t, scoreRequest(), http.StatusOK, tc.body)
			assertErrorEnvelope(t, env, err)
		})
	}
}

func testScoreZeroValues(t *testing.T) {
	env, err := runAgainstBody(t, scoreRequest(), http.StatusOK,
		`{"score_kind":"scalar","value":0,"confidence":0}`)
	assertAnsweredEnvelope(t, env, err)
	if env.Answer.Score == nil || env.Answer.Score.Value != 0 || env.Answer.Score.Confidence != 0 {
		t.Fatalf("score answer = %+v", env.Answer.Score)
	}
}

func testScoreOrdinalSumInvalid(t *testing.T) {
	env, err := runAgainstBody(t, scoreRequest(), http.StatusOK,
		`{"score_kind":"ordinal","value":3,"confidence":0.8,"distribution":{"1":0.2,"2":0.2}}`)
	assertErrorEnvelope(t, env, err)
}

func testScoreScalarWithDistribution(t *testing.T) {
	env, err := runAgainstBody(t, scoreRequest(), http.StatusOK,
		`{"score_kind":"scalar","value":3,"confidence":0.8,"distribution":{"1":1.0}}`)
	assertErrorEnvelope(t, env, err)
}

func testScoreUnknownKind(t *testing.T) {
	env, err := runAgainstBody(t, scoreRequest(), http.StatusOK,
		`{"score_kind":"mystery","value":3,"confidence":0.8}`)
	assertErrorEnvelope(t, env, err)
}

func testScoreMissingScoreKind(t *testing.T) {
	cases := []struct {
		name string
		body string
	}{
		{"missing_kind", `{"value":4.0,"confidence":0.88}`},
		{"null_kind_with_distribution", `{"score_kind":null,"value":4.0,"confidence":0.88,"distribution":{"1":1.0}}`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			env, err := runAgainstBody(t, scoreRequest(), http.StatusOK, tc.body)
			assertErrorEnvelope(t, env, err)
		})
	}
}

func testUsageNegative(t *testing.T) {
	cases := []string{
		`{"prob":0.9,"usage":{"prompt_tokens":-1}}`,
		`{"prob":0.9,"usage":{"completion_tokens":-1}}`,
		`{"prob":0.9,"usage":{"cost_usd":-0.1}}`,
	}
	for _, body := range cases {
		t.Run(body, func(t *testing.T) {
			env, err := runAgainstBody(t, baseRequest(spi.JudgeKindNoul), http.StatusOK, body)
			assertErrorEnvelope(t, env, err)
		})
	}
}

func testConfigRejections(t *testing.T) {
	validSecrets := testSecrets(t)
	var typedNil plugin.SecretResolver = (*plugin.StaticSecretResolver)(nil)
	cases := []struct {
		name string
		raw  []byte
		deps plugin.ProviderDeps
	}{
		{"missing_base_url", mustJSON(t, typesafe.Config{TokenRef: "secret.typesafe.ref"}), plugin.ProviderDeps{Secrets: validSecrets}},
		{"plaintext_non_loopback", mustJSON(t, typesafe.Config{BaseURL: "http://api.example.com"}), plugin.ProviderDeps{}},
		{"embedded_credentials", mustJSON(t, typesafe.Config{BaseURL: "https://u:p@api.example.com"}), plugin.ProviderDeps{}},
		{"query", mustJSON(t, typesafe.Config{BaseURL: "https://api.example.com/?x=1"}), plugin.ProviderDeps{}},
		{"fragment", mustJSON(t, typesafe.Config{BaseURL: "https://api.example.com/#frag"}), plugin.ProviderDeps{}},
		{"unsupported_scheme", mustJSON(t, typesafe.Config{BaseURL: "ftp://api.example.com"}), plugin.ProviderDeps{}},
		{"missing_host", mustJSON(t, typesafe.Config{BaseURL: "https:///path"}), plugin.ProviderDeps{}},
		{"invalid_endpoint_trust", mustJSON(t, typesafe.Config{BaseURL: "https://api.example.com", EndpointTrust: policy.EndpointTrust("bogus")}), plugin.ProviderDeps{}},
		{"token_ref_without_secrets", mustJSON(t, typesafe.Config{BaseURL: "http://127.0.0.1:8080", TokenRef: "secret.typesafe.ref"}), plugin.ProviderDeps{}},
		{"token_ref_typed_nil_secrets", mustJSON(t, typesafe.Config{BaseURL: "http://127.0.0.1:8080", TokenRef: "secret.typesafe.ref"}), plugin.ProviderDeps{Secrets: typedNil}},
		{"invalid_token_ref", mustJSON(t, typesafe.Config{BaseURL: "http://127.0.0.1:8080", TokenRef: "../etc/passwd"}), plugin.ProviderDeps{Secrets: validSecrets}},
		{"floating_model", mustJSON(t, typesafe.Config{BaseURL: "http://127.0.0.1:8080", DefaultModel: "jev-latest"}), plugin.ProviderDeps{}},
		{"wildcard_model", mustJSON(t, typesafe.Config{BaseURL: "http://127.0.0.1:8080", DefaultModel: "jev-*"}), plugin.ProviderDeps{}},
		{"malformed_json", []byte("{"), plugin.ProviderDeps{}},
		{"empty_config", nil, plugin.ProviderDeps{}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			evaluator, trust, host, err := typesafe.NewEvaluator(tc.raw, tc.deps)
			if err == nil {
				t.Fatalf("NewEvaluator accepted invalid config: evaluator=%v trust=%q host=%q", evaluator, trust, host)
			}
			if evaluator != nil || trust != "" || host != "" {
				t.Fatalf("rejected config returned partial result: %v/%q/%q", evaluator, trust, host)
			}
		})
	}
}

func testTrailingSlashAndTrust(t *testing.T) {
	srv, client, captured := capturingServer(t, http.StatusOK, `{"prob":0.75}`)
	cfg := defaultConfig(srv.URL + "/")
	evaluator, trust, host := evaluatorFor(t, cfg, providerDeps(t, client))
	if trust != policy.EndpointLocal || host != "127.0.0.1" {
		t.Fatalf("trailing slash trust/host = %q/%q, want local/127.0.0.1", trust, host)
	}
	env, err := evaluator.Evaluate(context.Background(), baseRequest(spi.JudgeKindNoul))
	assertAnsweredEnvelope(t, env, err)
	got := <-captured
	if got.Path != judgePath || got.RequestURI != judgePath {
		t.Fatalf("normalized path = %q (%q), want %q with no double slash", got.Path, got.RequestURI, judgePath)
	}

	trustCases := []struct {
		name      string
		cfg       typesafe.Config
		wantTrust policy.EndpointTrust
		wantHost  string
	}{
		{"localhost_http", typesafe.Config{BaseURL: "http://localhost:8080/"}, policy.EndpointLocal, "localhost"},
		{"ipv6_loopback_http", typesafe.Config{BaseURL: "http://[::1]:8080/"}, policy.EndpointLocal, "::1"},
		{"remote_https", typesafe.Config{BaseURL: "https://api.example.com/"}, policy.EndpointExternalCloud, "api.example.com"},
		{"explicit_trusted_private", typesafe.Config{BaseURL: "https://api.example.com/", EndpointTrust: policy.EndpointTrustedPrivate}, policy.EndpointTrustedPrivate, "api.example.com"},
		{"explicit_local_override", typesafe.Config{BaseURL: "https://api.example.com/", EndpointTrust: policy.EndpointLocal}, policy.EndpointLocal, "api.example.com"},
	}
	for _, tc := range trustCases {
		t.Run(tc.name, func(t *testing.T) {
			_, trust, host := evaluatorFor(t, tc.cfg, plugin.ProviderDeps{})
			if trust != tc.wantTrust || host != tc.wantHost {
				t.Fatalf("trust/host = %q/%q, want %q/%q", trust, host, tc.wantTrust, tc.wantHost)
			}
		})
	}
}

func testEscapedBasePath(t *testing.T) {
	cases := []struct {
		name    string
		base    string
		wantURI string
	}{
		{
			name:    "escaped_tenant_segment",
			base:    "/tenants/team%2Fblue/",
			wantURI: "/tenants/team%2Fblue/v1/judge",
		},
		{
			name:    "encoded_trailing_slash",
			base:    "/tenants/team%2F",
			wantURI: "/tenants/team%2F/v1/judge",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			srv, client, captured := capturingServer(t, http.StatusOK, `{"prob":0.9}`)
			cfg := defaultConfig(srv.URL + tc.base)
			evaluator, _, _ := evaluatorFor(t, cfg, providerDeps(t, client))
			env, err := evaluator.Evaluate(context.Background(), baseRequest(spi.JudgeKindNoul))
			assertAnsweredEnvelope(t, env, err)
			got := <-captured
			if got.RequestURI != tc.wantURI {
				t.Fatalf("RequestURI = %q, want %q", got.RequestURI, tc.wantURI)
			}
		})
	}
}

func testTokenNotLeaked(t *testing.T) {
	srv, client := newTestServer(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Echo-Token", testToken)
		writeJSON(w, http.StatusInternalServerError, `{"error":"failed with `+testToken+`"}`)
	})
	evaluator, _, _ := evaluatorFor(t, defaultConfig(srv.URL), providerDeps(t, client))
	env, err := evaluator.Evaluate(context.Background(), baseRequest(spi.JudgeKindNoul))
	assertErrorEnvelope(t, env, err)
	if env.ErrorMessage == "" {
		t.Fatal("500 response produced an empty error message")
	}
	if strings.Contains(env.ErrorMessage, testToken) {
		t.Fatalf("error message leaked the token: %q", env.ErrorMessage)
	}
	if strings.Contains(strings.ToLower(env.ErrorMessage), "bearer "+strings.ToLower(testToken)) {
		t.Fatalf("error message leaked the bearer credential: %q", env.ErrorMessage)
	}
}

func testEmptyURLComponents(t *testing.T) {
	cases := []struct {
		name string
		base string
	}{
		{"bare_query_https", "https://api.example.com/?"},
		{"bare_fragment_https", "https://api.example.com/#"},
		{"bare_query_loopback", "http://127.0.0.1:8080/?"},
		{"bare_fragment_loopback", "http://127.0.0.1:8080/#"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			evaluator, trust, host, err := typesafe.NewEvaluator(mustJSON(t, typesafe.Config{BaseURL: tc.base}), plugin.ProviderDeps{})
			if err == nil {
				t.Fatalf("NewEvaluator accepted base URL with empty query/fragment delimiter %q", tc.base)
			}
			if evaluator != nil || trust != "" || host != "" {
				t.Fatalf("rejected URL returned partial result: %v/%q/%q", evaluator, trust, host)
			}
		})
	}
}

type failingSecretResolver struct {
	err error
}

func (r failingSecretResolver) Resolve(context.Context, string) (plugin.SecretValue, error) {
	return plugin.SecretValue{}, r.err
}

func testSecretDiagnostics(t *testing.T) {
	urlPassword := "synthetic-url-password-049"
	cfg := typesafe.Config{BaseURL: "https://user:" + urlPassword + "@api.example.com:badport"}
	evaluator, trust, host, err := typesafe.NewEvaluator(mustJSON(t, cfg), plugin.ProviderDeps{})
	if err == nil {
		t.Fatal("NewEvaluator accepted a malformed URL")
	}
	if evaluator != nil || trust != "" || host != "" {
		t.Fatalf("rejected config returned partial result: %v/%q/%q", evaluator, trust, host)
	}
	if strings.Contains(err.Error(), urlPassword) {
		t.Fatalf("config parse error leaked embedded password: %v", err)
	}

	bareSecret := "synthetic-bare-resolver-secret-049"
	srv, client, captured := capturingServer(t, http.StatusOK, `{"prob":0.9}`)
	deps := plugin.ProviderDeps{
		Secrets:    failingSecretResolver{err: errors.New("secret manager failure for " + bareSecret)},
		HTTPClient: client,
	}
	evaluator, _, _ = evaluatorFor(t, defaultConfig(srv.URL), deps)
	env, evalErr := evaluator.Evaluate(context.Background(), baseRequest(spi.JudgeKindNoul))
	assertErrorEnvelope(t, env, evalErr)
	if env.ErrorMessage == "" {
		t.Fatal("resolver failure produced an empty error message")
	}
	if strings.Contains(env.ErrorMessage, bareSecret) {
		t.Fatalf("resolver error leaked bare secret: %q", env.ErrorMessage)
	}
	select {
	case got := <-captured:
		t.Fatalf("resolver failure reached the judge: %+v", got)
	default:
	}
}

func testEmptyResolvedCredential(t *testing.T) {
	for _, value := range []string{"", "   ", "\t\n"} {
		t.Run(fmt.Sprintf("empty_%q", value), func(t *testing.T) {
			srv, client, captured := capturingServer(t, http.StatusOK, `{"prob":0.9}`)
			resolver, err := plugin.NewStaticSecretResolver(map[string]string{"typesafe": value})
			if err != nil {
				t.Fatal(err)
			}
			deps := plugin.ProviderDeps{Secrets: resolver, HTTPClient: client}
			evaluator, _, _ := evaluatorFor(t, defaultConfig(srv.URL), deps)
			env, evalErr := evaluator.Evaluate(context.Background(), baseRequest(spi.JudgeKindNoul))
			assertErrorEnvelope(t, env, evalErr)
			select {
			case got := <-captured:
				t.Fatalf("empty resolved credential reached the judge: %+v", got)
			default:
			}
		})
	}

	srv, client, captured := capturingServer(t, http.StatusOK, `{"prob":0.9}`)
	cfg := typesafe.Config{BaseURL: srv.URL, DefaultModel: testModel}
	evaluator, _, _ := evaluatorFor(t, cfg, plugin.ProviderDeps{HTTPClient: client})
	env, err := evaluator.Evaluate(context.Background(), baseRequest(spi.JudgeKindNoul))
	assertAnsweredEnvelope(t, env, err)
	got := <-captured
	if got.Authorization != "" {
		t.Fatalf("token-free configuration sent Authorization %q, want anonymous POST", got.Authorization)
	}
	if got.Method != http.MethodPost || got.Path != judgePath {
		t.Fatalf("anonymous request target = %s %s, want POST %s", got.Method, got.Path, judgePath)
	}
}

func testResolvedCredentialLineBreaks(t *testing.T) {
	cases := []struct {
		name  string
		value string
	}{
		{name: "trailing_crlf", value: "synthetic-fixture\r\n"},
		{name: "leading_lf", value: "\nsynthetic-fixture"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var hits atomic.Int64
			srv, client := newTestServer(t, func(w http.ResponseWriter, r *http.Request) {
				hits.Add(1)
				writeJSON(w, http.StatusOK, `{"prob":0.9}`)
			})
			resolver, err := plugin.NewStaticSecretResolver(map[string]string{"typesafe": tc.value})
			if err != nil {
				t.Fatal(err)
			}
			deps := plugin.ProviderDeps{Secrets: resolver, HTTPClient: client}
			evaluator, _, _ := evaluatorFor(t, defaultConfig(srv.URL), deps)
			env, evalErr := evaluator.Evaluate(context.Background(), baseRequest(spi.JudgeKindNoul))
			assertErrorEnvelope(t, env, evalErr)
			if hits.Load() != 0 {
				t.Fatalf("malformed resolved credential reached the judge %d times, want 0", hits.Load())
			}
		})
	}
}

func testRedirectBlocked(t *testing.T) {
	var secondHits atomic.Int64
	second := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		secondHits.Add(1)
		writeJSON(w, http.StatusOK, `{"prob":0.99}`)
	}))
	t.Cleanup(second.Close)

	var judgeHits atomic.Int64
	judge := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		judgeHits.Add(1)
		http.Redirect(w, r, second.URL+judgePath, http.StatusTemporaryRedirect)
	}))
	t.Cleanup(judge.Close)

	client := judge.Client()
	client.Timeout = 5 * time.Second
	client.Transport = loopbackOnlyTransport{base: client.Transport}
	var callerRedirectCalls atomic.Int64
	client.CheckRedirect = func(*http.Request, []*http.Request) error {
		callerRedirectCalls.Add(1)
		return nil
	}

	evaluator, trust, _ := evaluatorFor(t, defaultConfig(judge.URL), providerDeps(t, client))
	if trust != policy.EndpointLocal {
		t.Fatalf("TLS loopback trust = %q, want %q", trust, policy.EndpointLocal)
	}
	env, err := evaluator.Evaluate(context.Background(), baseRequest(spi.JudgeKindNoul))
	assertErrorEnvelope(t, env, err)
	if judgeHits.Load() != 1 {
		t.Fatalf("judge hits = %d, want 1", judgeHits.Load())
	}
	if secondHits.Load() != 0 {
		t.Fatalf("redirect target received %d requests, want 0", secondHits.Load())
	}
	if callerRedirectCalls.Load() != 0 {
		t.Fatalf("evaluator used caller redirect policy %d times, want 0", callerRedirectCalls.Load())
	}
	if client.CheckRedirect == nil {
		t.Fatal("supplied client redirect policy was cleared")
	}
	if err := client.CheckRedirect(&http.Request{}, nil); err != nil {
		t.Fatalf("supplied client redirect policy was replaced: err = %v, want nil", err)
	}
	if callerRedirectCalls.Load() != 1 {
		t.Fatalf("supplied client redirect policy calls after manual check = %d, want 1", callerRedirectCalls.Load())
	}
}

func testRegistryAndMetadata(t *testing.T) {
	provider := typesafe.NewProvider()
	if provider.Name() != "typesafe" {
		t.Fatalf("Name() = %q", provider.Name())
	}
	schemas := provider.Schemas()
	if len(schemas) != 3 {
		t.Fatalf("Schemas() returned %d schemas, want 3", len(schemas))
	}
	reg := plugin.NewRegistry()
	if err := reg.Register(provider); err != nil {
		t.Fatalf("Register: %v", err)
	}
	if names := reg.Names(); len(names) != 1 || names[0] != "typesafe" {
		t.Fatalf("Names() = %v", names)
	}
	schemaReg := lang.NewSchemaRegistry()
	if err := reg.RegisterSchemas(schemaReg); err != nil {
		t.Fatalf("RegisterSchemas: %v", err)
	}
	for _, typeName := range []string{"typesafe_noul", "typesafe_choice", "typesafe_score"} {
		schema, ok := schemaReg.Lookup(plugin.KindJudge, typeName)
		if !ok {
			t.Fatalf("schema %q was not registered", typeName)
		}
		if schema.Provider != "typesafe" || schema.Kind != plugin.KindJudge || schema.Execution != plugin.ExecutionPureNetworkIO {
			t.Fatalf("schema %q metadata = %+v", typeName, schema)
		}
		if !schema.Attributes["text"].Required {
			t.Fatalf("schema %q text must be required", typeName)
		}
		if schema.Attributes["model"].Required {
			t.Fatalf("schema %q must not require model", typeName)
		}
		if schema.Attributes["criteria"].Required {
			t.Fatalf("schema %q must not require criteria", typeName)
		}
	}
	noul, _ := schemaReg.Lookup(plugin.KindJudge, "typesafe_noul")
	if noul.OutputAnswers["answer"] != plugin.AnswerProb || noul.DynamicAnswerAttr != "questions" || noul.DynamicAnswerKind != plugin.AnswerProb {
		t.Fatalf("noul answer metadata = %+v", noul)
	}
	if !noul.Attributes["questions"].Type.Equals(cty.Map(cty.String)) {
		t.Fatalf("questions type = %v, want map(string)", noul.Attributes["questions"].Type)
	}
	choice, _ := schemaReg.Lookup(plugin.KindJudge, "typesafe_choice")
	if choice.OutputAnswers["answer"] != plugin.AnswerClass || choice.DynamicAnswerAttr != "" || !choice.Attributes["options"].Required {
		t.Fatalf("choice metadata = %+v", choice)
	}
	score, _ := schemaReg.Lookup(plugin.KindJudge, "typesafe_score")
	if score.OutputAnswers["answer"] != plugin.AnswerScore || score.Attributes["scale"].Required {
		t.Fatalf("score metadata = %+v", score)
	}
	if _, err := provider.NewPoller(plugin.CollectorSpec{SignalType: "typesafe_signal"}, plugin.ProviderDeps{}); err == nil || !strings.Contains(err.Error(), "not supported") {
		t.Fatalf("NewPoller error = %v, want explicit unsupported error", err)
	}
	if _, err := provider.NewActionHandler("typesafe_choice", nil, plugin.ProviderDeps{}); err == nil || !strings.Contains(err.Error(), "not supported") {
		t.Fatalf("NewActionHandler error = %v, want explicit unsupported error", err)
	}
}

func testForbiddenImports(t *testing.T) {
	entries, err := os.ReadDir(".")
	if err != nil {
		t.Fatal(err)
	}
	forbidden := []string{
		"github.com/lonegunmanb/nib",
		"github.com/lonegunmanb/sofa/nib",
		"modernc.org/sqlite",
		"database/sql",
		"os/exec",
		"internal/runtime/engine",
	}
	fset := token.NewFileSet()
	checked := 0
	for _, entry := range entries {
		name := entry.Name()
		if entry.IsDir() || !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
			continue
		}
		checked++
		file, err := parser.ParseFile(fset, name, nil, parser.ImportsOnly)
		if err != nil {
			t.Fatalf("parse %s: %v", name, err)
		}
		for _, imp := range file.Imports {
			path, err := strconv.Unquote(imp.Path.Value)
			if err != nil {
				t.Fatalf("unquote import %s in %s: %v", imp.Path.Value, name, err)
			}
			for _, fragment := range forbidden {
				if strings.Contains(path, fragment) {
					t.Errorf("%s imports forbidden package %q", name, path)
				}
			}
		}
	}
	if checked < 2 {
		t.Fatalf("checked %d non-test Go files, want at least provider.go and evaluator.go", checked)
	}
}
