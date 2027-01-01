package typesafe

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"regexp"
	"sort"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/lonegunmanb/nerv/internal/protocol"
	"github.com/lonegunmanb/nerv/internal/spi"
	"github.com/lonegunmanb/nerv/pkg/plugin"
)

const (
	judgePath            = "/v1/judge"
	maxResponseBodyBytes = 1 << 20
	tieTolerance         = 1e-12
	maxErrorMessageBytes = 512
	timeoutErrorMessage  = "typesafe: judge request timed out"
	resolveErrorMessage  = "typesafe: failed to resolve credential"
)

var bearerPattern = regexp.MustCompile(`(?i)bearer\s+\S+`)

// Evaluator implements the Speed 1 HTTP probability judge SPI.
type Evaluator struct {
	baseURL      string
	tokenRef     string
	secrets      plugin.SecretResolver
	httpClient   *http.Client
	defaultModel string
	now          func() time.Time
}

var _ spi.JudgeEvaluator = (*Evaluator)(nil)

// Kind returns the provider kind of this evaluator.
func (*Evaluator) Kind() string { return providerName }

type wireRequest struct {
	OperationID string            `json:"operation_id"`
	Model       string            `json:"model"`
	Kind        string            `json:"kind"`
	Text        string            `json:"text"`
	Criteria    string            `json:"criteria,omitempty"`
	Options     []string          `json:"options,omitempty"`
	Questions   map[string]string `json:"questions,omitempty"`
}

type wireUsage struct {
	PromptTokens     int     `json:"prompt_tokens"`
	CompletionTokens int     `json:"completion_tokens"`
	CostUSD          float64 `json:"cost_usd"`
}

func (u wireUsage) validate() error {
	if u.PromptTokens < 0 || u.CompletionTokens < 0 {
		return errors.New("typesafe: usage token counts must not be negative")
	}
	if math.IsNaN(u.CostUSD) || math.IsInf(u.CostUSD, 0) || u.CostUSD < 0 {
		return fmt.Errorf("typesafe: usage cost_usd %v must be finite and non-negative", u.CostUSD)
	}
	return nil
}

type wireResponse struct {
	Abstain      bool                `json:"abstain"`
	Prob         *float64            `json:"prob"`
	Probs        map[string]*float64 `json:"probs"`
	Distribution map[string]*float64 `json:"distribution"`
	ScoreKind    protocol.ScoreKind  `json:"score_kind"`
	Value        *float64            `json:"value"`
	Confidence   *float64            `json:"confidence"`
	Usage        wireUsage           `json:"usage"`
}

type judgeHTTPResult struct {
	response wireResponse
	usage    wireUsage
	timedOut bool
	errMsg   string
}

// Evaluate runs one judge request and always returns a valid envelope for runtime outcomes.
func (e *Evaluator) Evaluate(ctx context.Context, req spi.JudgeRequest) (protocol.JudgeResultEnvelope, error) {
	start := e.now()
	if req.Model == "" && e.defaultModel != "" {
		req.Model = e.defaultModel
	}
	if err := req.Validate(); err != nil {
		return protocol.JudgeResultEnvelope{}, err
	}
	if isFloatingModelAlias(req.Model) {
		message := fmt.Sprintf("typesafe: model %q must pin an exact snapshot version ([NERV001])", req.Model)
		return e.resultEnvelope(req, protocol.JudgeOutcomeError, nil, message, wireUsage{}, start, ""), nil
	}
	evalCtx := ctx
	if req.Timeout > 0 {
		var cancel context.CancelFunc
		evalCtx, cancel = context.WithTimeout(ctx, req.Timeout)
		defer cancel()
	}
	token, err := e.resolveToken(evalCtx)
	if err != nil {
		return e.finalize(req, evalCtx, e.failureEnvelope(req, evalCtx, err, start), start, ""), nil
	}
	result := e.postJudge(evalCtx, req, token)
	if result.timedOut {
		return e.finalize(req, evalCtx, e.resultEnvelope(req, protocol.JudgeOutcomeTimeout, nil, timeoutErrorMessage, wireUsage{}, start, token), start, token), nil
	}
	if result.errMsg != "" {
		return e.finalize(req, evalCtx, e.resultEnvelope(req, protocol.JudgeOutcomeError, nil, result.errMsg, result.usage, start, token), start, token), nil
	}
	if result.response.Abstain {
		return e.finalize(req, evalCtx, e.resultEnvelope(req, protocol.JudgeOutcomeAbstain, nil, "", result.usage, start, token), start, token), nil
	}
	answer, err := buildAnswer(req, result.response)
	if err != nil {
		return e.finalize(req, evalCtx, e.resultEnvelope(req, protocol.JudgeOutcomeError, nil, err.Error(), result.usage, start, token), start, token), nil
	}
	env := e.resultEnvelope(req, protocol.JudgeOutcomeAnswered, answer, "", result.usage, start, token)
	return e.finalize(req, evalCtx, env, start, token), nil
}

func (e *Evaluator) failureEnvelope(req spi.JudgeRequest, evalCtx context.Context, err error, start time.Time) protocol.JudgeResultEnvelope {
	if isTimeout(evalCtx, err) {
		return e.resultEnvelope(req, protocol.JudgeOutcomeTimeout, nil, timeoutErrorMessage, wireUsage{}, start, "")
	}
	return e.resultEnvelope(req, protocol.JudgeOutcomeError, nil, resolveErrorMessage, wireUsage{}, start, "")
}

// finalize enforces the deadline outcome and validates every runtime envelope before returning it.
func (e *Evaluator) finalize(req spi.JudgeRequest, evalCtx context.Context, env protocol.JudgeResultEnvelope, start time.Time, token string) protocol.JudgeResultEnvelope {
	if errors.Is(evalCtx.Err(), context.DeadlineExceeded) {
		usage := wireUsage{
			PromptTokens:     env.PromptTokens,
			CompletionTokens: env.CompletionTokens,
			CostUSD:          env.CostUSD,
		}
		env = e.resultEnvelope(req, protocol.JudgeOutcomeTimeout, nil, timeoutErrorMessage, usage, start, token)
	}
	if err := env.Validate(); err != nil {
		env = e.resultEnvelope(req, protocol.JudgeOutcomeError, nil, "typesafe: invalid result envelope: "+err.Error(), wireUsage{}, start, token)
	}
	return env
}

func (e *Evaluator) resultEnvelope(req spi.JudgeRequest, outcome protocol.JudgeOutcome, answer *protocol.JudgeAnswer, message string, usage wireUsage, start time.Time, token string) protocol.JudgeResultEnvelope {
	observed := e.now()
	if observed.IsZero() {
		observed = time.Now()
	}
	latency := observed.Sub(start).Milliseconds()
	if latency < 0 {
		latency = 0
	}
	return protocol.JudgeResultEnvelope{
		OperationID:      req.OperationID,
		Model:            req.Model,
		Outcome:          outcome,
		Answer:           answer,
		ErrorMessage:     sanitizeMessage(message, token),
		LatencyMS:        latency,
		PromptTokens:     usage.PromptTokens,
		CompletionTokens: usage.CompletionTokens,
		CostUSD:          usage.CostUSD,
		ObservedAt:       observed,
	}
}

func (e *Evaluator) resolveToken(ctx context.Context) (string, error) {
	if e.tokenRef == "" {
		return "", nil
	}
	secret, err := e.secrets.Resolve(ctx, e.tokenRef)
	if err != nil {
		return "", err
	}
	token := secret.Value()
	if strings.TrimSpace(token) == "" {
		return "", errors.New("resolved credential is empty")
	}
	if strings.ContainsAny(token, "\r\n") {
		return "", errors.New("resolved credential contains invalid header characters")
	}
	return token, nil
}

func (e *Evaluator) postJudge(ctx context.Context, req spi.JudgeRequest, token string) judgeHTTPResult {
	body, err := json.Marshal(wireRequest{
		OperationID: req.OperationID,
		Model:       req.Model,
		Kind:        string(req.Kind),
		Text:        req.Text,
		Criteria:    req.Criteria,
		Options:     req.Options,
		Questions:   req.Questions,
	})
	if err != nil {
		return judgeHTTPResult{errMsg: "typesafe: encode request: " + err.Error()}
	}
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, e.baseURL+judgePath, bytes.NewReader(body))
	if err != nil {
		return judgeHTTPResult{errMsg: "typesafe: build request: " + err.Error()}
	}
	httpReq.Header.Set("Content-Type", "application/json")
	httpReq.Header.Set("Idempotency-Key", req.OperationID)
	if token != "" {
		httpReq.Header.Set("Authorization", "Bearer "+token)
	}
	resp, err := e.httpClient.Do(httpReq)
	if err != nil {
		return judgeHTTPResult{timedOut: isTimeout(ctx, err), errMsg: "typesafe: request failed: " + err.Error()}
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode < http.StatusOK || resp.StatusCode >= http.StatusMultipleChoices {
		return judgeHTTPResult{errMsg: fmt.Sprintf("typesafe: judge endpoint returned HTTP %d", resp.StatusCode)}
	}
	payload, err := io.ReadAll(io.LimitReader(resp.Body, maxResponseBodyBytes+1))
	if err != nil {
		return judgeHTTPResult{timedOut: isTimeout(ctx, err), errMsg: "typesafe: read response: " + err.Error()}
	}
	if len(payload) > maxResponseBodyBytes {
		return judgeHTTPResult{errMsg: "typesafe: response body exceeds 1 MiB limit"}
	}
	if err := rejectDuplicateJSONMembers(payload); err != nil {
		return judgeHTTPResult{errMsg: "typesafe: decode response: " + err.Error()}
	}
	var decoded wireResponse
	if err := json.Unmarshal(payload, &decoded); err != nil {
		return judgeHTTPResult{errMsg: "typesafe: decode response: " + err.Error()}
	}
	if err := decoded.Usage.validate(); err != nil {
		return judgeHTTPResult{errMsg: err.Error()}
	}
	return judgeHTTPResult{response: decoded, usage: decoded.Usage}
}

func rejectDuplicateJSONMembers(payload []byte) error {
	decoder := json.NewDecoder(bytes.NewReader(payload))
	decoder.UseNumber()
	if err := checkJSONValue(decoder); err != nil {
		return err
	}
	if _, err := decoder.Token(); !errors.Is(err, io.EOF) {
		if err == nil {
			return errors.New("unexpected trailing JSON value")
		}
		return err
	}
	return nil
}

func checkJSONValue(decoder *json.Decoder) error {
	token, err := decoder.Token()
	if err != nil {
		return err
	}
	delimiter, ok := token.(json.Delim)
	if !ok {
		return nil
	}
	switch delimiter {
	case '{':
		seen := make(map[string]struct{})
		for decoder.More() {
			keyToken, err := decoder.Token()
			if err != nil {
				return err
			}
			key, ok := keyToken.(string)
			if !ok {
				return errors.New("object key is not a string")
			}
			if _, duplicate := seen[key]; duplicate {
				return fmt.Errorf("duplicate JSON member %q", key)
			}
			seen[key] = struct{}{}
			if err := checkJSONValue(decoder); err != nil {
				return err
			}
		}
		_, err := decoder.Token()
		return err
	case '[':
		for decoder.More() {
			if err := checkJSONValue(decoder); err != nil {
				return err
			}
		}
		_, err := decoder.Token()
		return err
	default:
		return nil
	}
}

func isTimeout(ctx context.Context, err error) bool {
	return errors.Is(err, context.DeadlineExceeded) || errors.Is(ctx.Err(), context.DeadlineExceeded)
}

func buildAnswer(req spi.JudgeRequest, resp wireResponse) (*protocol.JudgeAnswer, error) {
	switch req.Kind {
	case spi.JudgeKindNoul:
		return buildNoulAnswer(req, resp)
	case spi.JudgeKindChoice:
		return buildChoiceAnswer(req, resp)
	case spi.JudgeKindScore:
		return buildScoreAnswer(resp)
	default:
		return nil, fmt.Errorf("typesafe: unsupported judge kind %q", req.Kind)
	}
}

func buildNoulAnswer(req spi.JudgeRequest, resp wireResponse) (*protocol.JudgeAnswer, error) {
	if resp.Prob != nil {
		if err := validateUnitProbability("prob", *resp.Prob); err != nil {
			return nil, err
		}
	}
	if len(req.Questions) > 0 {
		return buildParallelNoulAnswer(req.Questions, resp.Probs)
	}
	if resp.Prob == nil {
		return nil, errors.New("typesafe: noul response missing prob")
	}
	value := *resp.Prob
	return &protocol.JudgeAnswer{Prob: &protocol.ProbAnswer{Prob: &value}}, nil
}

func buildParallelNoulAnswer(questions map[string]string, probs map[string]*float64) (*protocol.JudgeAnswer, error) {
	if probs == nil {
		return nil, errors.New("typesafe: noul response missing probs")
	}
	if len(probs) != len(questions) {
		return nil, fmt.Errorf("typesafe: noul response probs has %d keys, want %d", len(probs), len(questions))
	}
	out := make(map[string]float64, len(questions))
	for _, key := range sortedKeys(questions) {
		raw, ok := probs[key]
		if !ok || raw == nil {
			return nil, fmt.Errorf("typesafe: noul response missing probability for question %q", key)
		}
		if err := validateUnitProbability(fmt.Sprintf("probs[%q]", key), *raw); err != nil {
			return nil, err
		}
		out[key] = *raw
	}
	return &protocol.JudgeAnswer{Prob: &protocol.ProbAnswer{Probs: out}}, nil
}

func buildChoiceAnswer(req spi.JudgeRequest, resp wireResponse) (*protocol.JudgeAnswer, error) {
	if len(resp.Distribution) == 0 {
		return nil, errors.New("typesafe: choice response missing distribution")
	}
	allowed := make(map[string]struct{}, len(req.Options))
	for _, option := range req.Options {
		allowed[option] = struct{}{}
	}
	distribution := make(map[string]float64, len(resp.Distribution))
	for _, label := range sortedKeys(resp.Distribution) {
		if _, ok := allowed[label]; !ok {
			return nil, fmt.Errorf("typesafe: choice response contains undeclared option %q", label)
		}
		raw := resp.Distribution[label]
		if raw == nil {
			return nil, fmt.Errorf("typesafe: choice response has null probability for option %q", label)
		}
		if err := validateUnitProbability(fmt.Sprintf("distribution[%q]", label), *raw); err != nil {
			return nil, err
		}
		distribution[label] = *raw
	}
	topLabel := deterministicArgmax(distribution)
	return &protocol.JudgeAnswer{Class: &protocol.ClassAnswer{Distribution: distribution, TopLabel: topLabel}}, nil
}

func buildScoreAnswer(resp wireResponse) (*protocol.JudgeAnswer, error) {
	if resp.Value == nil || resp.Confidence == nil {
		return nil, errors.New("typesafe: score response requires value and confidence")
	}
	if math.IsNaN(*resp.Value) || math.IsInf(*resp.Value, 0) {
		return nil, fmt.Errorf("typesafe: score value %v must be finite", *resp.Value)
	}
	if err := validateUnitProbability("score confidence", *resp.Confidence); err != nil {
		return nil, err
	}
	kind := resp.ScoreKind
	if kind != protocol.ScoreKindOrdinal && kind != protocol.ScoreKindScalar {
		return nil, fmt.Errorf("typesafe: unknown score_kind %q", resp.ScoreKind)
	}
	distribution, err := decodeDistribution(resp.Distribution)
	if err != nil {
		return nil, err
	}
	return &protocol.JudgeAnswer{Score: &protocol.ScoreAnswer{
		Kind:         kind,
		Value:        *resp.Value,
		Confidence:   *resp.Confidence,
		Distribution: distribution,
	}}, nil
}

func decodeDistribution(raw map[string]*float64) (map[string]float64, error) {
	if len(raw) == 0 {
		return nil, nil
	}
	out := make(map[string]float64, len(raw))
	for _, label := range sortedKeys(raw) {
		value := raw[label]
		if value == nil {
			return nil, fmt.Errorf("typesafe: distribution has null probability for %q", label)
		}
		if err := validateUnitProbability(fmt.Sprintf("distribution[%q]", label), *value); err != nil {
			return nil, err
		}
		out[label] = *value
	}
	return out, nil
}

func deterministicArgmax(distribution map[string]float64) string {
	labels := sortedKeys(distribution)
	if len(labels) == 0 {
		return ""
	}
	maximum := distribution[labels[0]]
	for _, label := range labels[1:] {
		if value := distribution[label]; value > maximum {
			maximum = value
		}
	}
	for _, label := range labels {
		if maximum-distribution[label] <= tieTolerance {
			return label
		}
	}
	return labels[0]
}

func validateUnitProbability(name string, value float64) error {
	if math.IsNaN(value) || math.IsInf(value, 0) || value < 0 || value > 1 {
		return fmt.Errorf("typesafe: %s probability %v must be finite and within [0, 1]", name, value)
	}
	return nil
}

func sortedKeys[V any](m map[string]V) []string {
	keys := make([]string, 0, len(m))
	for key := range m {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	return keys
}

func sanitizeMessage(message, token string) string {
	if message == "" {
		return ""
	}
	if token != "" {
		message = strings.ReplaceAll(message, token, "[REDACTED]")
	}
	message = bearerPattern.ReplaceAllString(message, "Bearer [REDACTED]")
	if len(message) > maxErrorMessageBytes {
		cut := maxErrorMessageBytes
		for cut > 0 && !utf8.RuneStart(message[cut]) {
			cut--
		}
		message = message[:cut]
	}
	return message
}
