package github

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/lonegunmanb/nerv/internal/spi"
	"github.com/lonegunmanb/nerv/pkg/plugin"
)

const mergePRAction = "github_merge_pr"
const mergePRRemoteRefPrefix = "github.github_merge_pr:"

// mergeLabels decodes verify_labels from either the native JSON array used by
// runtime action payloads or the compiled plan loader's expression-source
// string form of an HCL literal list (for example `["非关键路径"]`). Unreadable
// expressions fail closed instead of silently dropping label requirements.
type mergeLabels []string

func (l *mergeLabels) UnmarshalJSON(data []byte) error {
	trimmed := strings.TrimSpace(string(data))
	if trimmed == "" || trimmed == "null" {
		*l = nil
		return nil
	}
	if trimmed[0] == '[' {
		var labels []string
		if err := json.Unmarshal([]byte(trimmed), &labels); err != nil {
			return fmt.Errorf("github: decode verify_labels: %w", err)
		}
		*l = labels
		return nil
	}
	var expr string
	if err := json.Unmarshal([]byte(trimmed), &expr); err != nil {
		return fmt.Errorf("github: decode verify_labels: %w", err)
	}
	labels, err := parseLabelListLiteral(expr)
	if err != nil {
		return err
	}
	*l = labels
	return nil
}

func parseLabelListLiteral(raw string) ([]string, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" || trimmed == "[]" || trimmed == "null" {
		return nil, nil
	}
	if len(trimmed) < 2 || trimmed[0] != '[' || trimmed[len(trimmed)-1] != ']' {
		return nil, fmt.Errorf("github: verify_labels must be a literal list of strings, got %q", raw)
	}
	rest := trimmed[1 : len(trimmed)-1]
	labels := make([]string, 0)
	for {
		rest = strings.TrimSpace(rest)
		if rest == "" {
			return labels, nil
		}
		value, remaining, err := readLabelLiteral(rest, raw)
		if err != nil {
			return nil, err
		}
		labels = append(labels, value)
		rest = strings.TrimSpace(remaining)
		if rest == "" {
			return labels, nil
		}
		if rest[0] != ',' {
			return nil, fmt.Errorf("github: verify_labels must be a literal list of strings, got %q", raw)
		}
		rest = rest[1:]
	}
}

func readLabelLiteral(rest, raw string) (string, string, error) {
	if rest[0] != '"' {
		return "", "", fmt.Errorf("github: verify_labels must be a literal list of strings, got %q", raw)
	}
	end := quotedStringEnd(rest)
	if end < 0 {
		return "", "", fmt.Errorf("github: verify_labels contains an unterminated string, got %q", raw)
	}
	value, err := strconv.Unquote(rest[:end+1])
	if err != nil {
		return "", "", fmt.Errorf("github: verify_labels contains an invalid string literal: %w", err)
	}
	if strings.Contains(value, "${") || strings.Contains(value, "%{") {
		return "", "", fmt.Errorf("github: verify_labels must be literal strings, got %q", raw)
	}
	return value, rest[end+1:], nil
}

func quotedStringEnd(s string) int {
	escaped := false
	for i := 1; i < len(s); i++ {
		if escaped {
			escaped = false
			continue
		}
		switch s[i] {
		case '\\':
			escaped = true
		case '"':
			return i
		}
	}
	return -1
}

// mergePRConfig is deliberately private; callers configure the handler through
// the same JSON block used by the provider.
type mergePRConfig struct {
	Repo          string      `json:"repo"`
	TokenRef      string      `json:"token_ref"`
	BaseURL       string      `json:"base_url"`
	MergeMethod   string      `json:"merge_method"`
	VerifyLabels  mergeLabels `json:"verify_labels"`
	CommitTitle   string      `json:"commit_title"`
	CommitMessage string      `json:"commit_message"`
}

type mergePRPayload struct {
	Repo            string      `json:"repo"`
	PRNumber        int64       `json:"pr_number"`
	ExpectedHeadSHA string      `json:"expected_head_sha"`
	MergeMethod     string      `json:"merge_method"`
	VerifyLabels    mergeLabels `json:"verify_labels"`
	CommitTitle     string      `json:"commit_title"`
	CommitMessage   string      `json:"commit_message"`
}

type mergeTarget struct {
	repo         string
	prNumber     int64
	expectedHead string
}

type mergeTargetFIFO struct {
	mu       sync.Mutex
	capacity int
	items    map[string]mergeTarget
	order    []string
}

func newMergeTargetFIFO(capacity int) *mergeTargetFIFO {
	if capacity <= 0 {
		capacity = defaultOpTargetCapacity
	}
	return &mergeTargetFIFO{capacity: capacity, items: make(map[string]mergeTarget)}
}

func (f *mergeTargetFIFO) put(id string, target mergeTarget) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if _, exists := f.items[id]; exists {
		f.items[id] = target
		return
	}
	f.items[id] = target
	f.order = append(f.order, id)
	if len(f.order) > f.capacity {
		oldest := f.order[0]
		f.order[0] = ""
		f.order = f.order[1:]
		delete(f.items, oldest)
	}
}

func (f *mergeTargetFIFO) get(id string) (mergeTarget, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	t, ok := f.items[id]
	return t, ok
}

type mergePRHandler struct {
	client  *Client
	cfg     mergePRConfig
	now     func() time.Time
	targets *mergeTargetFIFO
}

// NewMergePRHandler constructs the github_merge_pr action handler from the
// provider config JSON block. It accepts repo, token_ref, base_url,
// merge_method, verify_labels, commit_title, and commit_message, and validates
// them before any remote call is possible.
func NewMergePRHandler(cfgJSON []byte, deps plugin.ProviderDeps) (plugin.ActionHandler, error) {
	var cfg mergePRConfig
	if err := json.Unmarshal(cfgJSON, &cfg); err != nil {
		return nil, fmt.Errorf("github: decode merge action config: %w", err)
	}
	if cfg.Repo != "" {
		if _, _, err := ValidateRepo(cfg.Repo); err != nil {
			return nil, err
		}
	}
	if strings.TrimSpace(cfg.TokenRef) == "" {
		return nil, errors.New("github: token reference required")
	}
	if cfg.MergeMethod == "" {
		cfg.MergeMethod = "squash"
	}
	if !validMergeMethod(cfg.MergeMethod) {
		return nil, errors.New("github: invalid merge method")
	}
	client, err := NewClient(ClientConfig{BaseURL: cfg.BaseURL, TokenRef: cfg.TokenRef, Secrets: deps.Secrets, HTTPClient: deps.HTTPClient})
	if err != nil {
		return nil, err
	}
	return &mergePRHandler{client: client, cfg: cfg, now: resolveNow(deps.Now), targets: newMergeTargetFIFO(defaultOpTargetCapacity)}, nil
}

func validMergeMethod(method string) bool {
	return method == "merge" || method == "squash" || method == "rebase"
}

func (h *mergePRHandler) receipt(operationID string, status spi.ActionStatus, remoteRef, message string) spi.ActionReceipt {
	return spi.ActionReceipt{OperationID: operationID, Status: status, RemoteRef: remoteRef, ErrorMessage: message, ObservedAt: h.now().UTC()}
}

func (h *mergePRHandler) resolvePayload(raw []byte) (mergeTarget, MergePRRequest, []string, error) {
	var payload mergePRPayload
	if err := json.Unmarshal(raw, &payload); err != nil {
		return mergeTarget{}, MergePRRequest{}, nil, err
	}
	repo := payload.Repo
	if repo == "" {
		repo = h.cfg.Repo
	}
	if _, _, err := ValidateRepo(repo); err != nil {
		return mergeTarget{}, MergePRRequest{}, nil, err
	}
	if payload.PRNumber <= 0 {
		return mergeTarget{}, MergePRRequest{}, nil, errors.New("github: pr_number must be positive")
	}
	if strings.TrimSpace(payload.ExpectedHeadSHA) == "" {
		return mergeTarget{}, MergePRRequest{}, nil, errors.New("github: expected_head_sha is required")
	}
	if err := ValidateRef(payload.ExpectedHeadSHA); err != nil {
		return mergeTarget{}, MergePRRequest{}, nil, err
	}
	method := payload.MergeMethod
	if method == "" {
		method = h.cfg.MergeMethod
	}
	if !validMergeMethod(method) {
		return mergeTarget{}, MergePRRequest{}, nil, errors.New("github: invalid merge method")
	}
	labels := []string(payload.VerifyLabels)
	if len(labels) == 0 {
		labels = []string(h.cfg.VerifyLabels)
	}
	target := mergeTarget{repo: repo, prNumber: payload.PRNumber, expectedHead: payload.ExpectedHeadSHA}
	mergeReq := MergePRRequest{
		ExpectedHeadSHA: payload.ExpectedHeadSHA,
		MergeMethod:     method,
		CommitTitle:     payload.CommitTitle,
		CommitMessage:   payload.CommitMessage,
	}
	return target, mergeReq, labels, nil
}

func transientMergeError(status int, err error) bool {
	var rl *RateLimitError
	return errors.As(err, &rl) || status == http.StatusTooManyRequests || status >= 500 || status == 0
}

func mergeConflict(pr PullRequest, expectedHead string, labels []string) bool {
	return pr.Merged || pr.State != "open" || pr.Draft || pr.HeadSHA != expectedHead || !labelsPresent(pr.Labels, labels)
}

func (h *mergePRHandler) readFailure(operationID string, status int, err error) (plugin.ActionReceipt, error) {
	if transientMergeError(status, err) {
		return h.receipt(operationID, spi.ActionStatusUnknown, "", ""), err
	}
	if status >= 400 && status < 500 {
		return h.receipt(operationID, spi.ActionStatusFailed, "", err.Error()), nil
	}
	return h.receipt(operationID, spi.ActionStatusUnknown, "", ""), err
}

func (h *mergePRHandler) mergeFailure(operationID string, status int, err error) (plugin.ActionReceipt, error) {
	if transientMergeError(status, err) {
		return h.receipt(operationID, spi.ActionStatusUnknown, "", ""), err
	}
	if status == http.StatusConflict || status == http.StatusPreconditionFailed || status == http.StatusMethodNotAllowed {
		return h.receipt(operationID, spi.ActionStatusConflict, "", ""), nil
	}
	if status >= 400 && status < 500 {
		return h.receipt(operationID, spi.ActionStatusFailed, "", err.Error()), nil
	}
	return h.receipt(operationID, spi.ActionStatusUnknown, "", ""), err
}

func (h *mergePRHandler) executeCAS(ctx context.Context, operationID, owner, name string, target mergeTarget, mergeReq MergePRRequest, labels []string) (plugin.ActionReceipt, error) {
	pr, status, err := h.client.GetPullRequest(ctx, owner, name, target.prNumber)
	if err != nil {
		return h.readFailure(operationID, status, err)
	}
	if pr.Merged && pr.HeadSHA == target.expectedHead {
		return h.receipt(operationID, spi.ActionStatusSucceeded, mergeRemoteRef(target), ""), nil
	}
	if mergeConflict(pr, target.expectedHead, labels) {
		return h.receipt(operationID, spi.ActionStatusConflict, "", ""), nil
	}
	result, status, err := h.client.MergePullRequest(ctx, owner, name, target.prNumber, mergeReq)
	if err != nil {
		return h.mergeFailure(operationID, status, err)
	}
	if !result.Merged {
		return h.receipt(operationID, spi.ActionStatusFailed, "", result.Message), nil
	}
	return h.receipt(operationID, spi.ActionStatusSucceeded, mergeRemoteRef(target), ""), nil
}

func (h *mergePRHandler) Execute(ctx context.Context, req plugin.ActionRequest) (plugin.ActionReceipt, error) {
	opID := req.Causal.OperationID
	if err := spi.RequireLocalSafe(req.Execution); err != nil {
		return h.receipt(opID, spi.ActionStatusUnknown, "", ""), err
	}
	target, mergeReq, labels, err := h.resolvePayload(req.PayloadJSON)
	if err != nil {
		return h.receipt(opID, spi.ActionStatusFailed, "", err.Error()), nil
	}
	owner, name, _ := strings.Cut(target.repo, "/")
	h.targets.put(opID, target)
	return h.executeCAS(ctx, opID, owner, name, target, mergeReq, labels)
}

func labelsPresent(actual, required []string) bool {
	set := make(map[string]struct{}, len(actual))
	for _, label := range actual {
		set[label] = struct{}{}
	}
	for _, label := range required {
		if _, ok := set[label]; !ok {
			return false
		}
	}
	return true
}

func mergeRemoteRef(t mergeTarget) string {
	return fmt.Sprintf("%s%s#%d:%s", mergePRRemoteRefPrefix, t.repo, t.prNumber, t.expectedHead)
}

func parseMergeRemoteRef(ref string) (mergeTarget, bool) {
	if !strings.HasPrefix(ref, mergePRRemoteRefPrefix) {
		return mergeTarget{}, false
	}
	rest := strings.TrimPrefix(ref, mergePRRemoteRefPrefix)
	repoAndNumber, sha, ok := strings.Cut(rest, ":")
	if !ok || sha == "" || strings.Contains(sha, ":") {
		return mergeTarget{}, false
	}
	repo, numberRaw, ok := strings.Cut(repoAndNumber, "#")
	if !ok || strings.Contains(numberRaw, "#") {
		return mergeTarget{}, false
	}
	if _, _, err := ValidateRepo(repo); err != nil {
		return mergeTarget{}, false
	}
	n, err := strconv.ParseInt(numberRaw, 10, 64)
	if err != nil || n <= 0 || strconv.FormatInt(n, 10) != numberRaw || ValidateRef(sha) != nil {
		return mergeTarget{}, false
	}
	return mergeTarget{repo: repo, prNumber: n, expectedHead: sha}, true
}

func (h *mergePRHandler) Reconcile(ctx context.Context, operationID, remoteRef string) (plugin.ActionReceipt, error) {
	var target mergeTarget
	var ok bool
	if remoteRef != "" {
		target, ok = parseMergeRemoteRef(remoteRef)
		if !ok {
			return h.receipt(operationID, spi.ActionStatusUnknown, "", ""), nil
		}
	} else {
		target, ok = h.targets.get(operationID)
		if !ok {
			return h.receipt(operationID, spi.ActionStatusUnknown, "", ""), nil
		}
	}
	owner, name, _ := strings.Cut(target.repo, "/")
	pr, status, err := h.client.GetPullRequest(ctx, owner, name, target.prNumber)
	if err != nil {
		if transientMergeError(status, err) {
			return h.receipt(operationID, spi.ActionStatusUnknown, "", ""), err
		}
		if status >= 400 && status < 500 {
			return h.receipt(operationID, spi.ActionStatusUnknown, "", ""), nil
		}
		return h.receipt(operationID, spi.ActionStatusUnknown, "", ""), err
	}
	if pr.Merged && pr.HeadSHA == target.expectedHead {
		return h.receipt(operationID, spi.ActionStatusSucceeded, mergeRemoteRef(target), ""), nil
	}
	if !pr.Merged && pr.State == "open" && !pr.Draft && pr.HeadSHA == target.expectedHead {
		return h.receipt(operationID, spi.ActionStatusFailed, "", ""), nil
	}
	return h.receipt(operationID, spi.ActionStatusConflict, "", ""), nil
}

var _ plugin.ActionHandler = (*mergePRHandler)(nil)
