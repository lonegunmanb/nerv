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

// mergePRConfig is deliberately private; callers configure the handler through
// the same JSON block used by the provider.
type mergePRConfig struct {
	Repo          string   `json:"repo"`
	TokenRef      string   `json:"token_ref"`
	BaseURL       string   `json:"base_url"`
	MergeMethod   string   `json:"merge_method"`
	VerifyLabels  []string `json:"verify_labels"`
	CommitTitle   string   `json:"commit_title"`
	CommitMessage string   `json:"commit_message"`
}

type mergePRPayload struct {
	Repo            string   `json:"repo"`
	PRNumber        int64    `json:"pr_number"`
	ExpectedHeadSHA string   `json:"expected_head_sha"`
	MergeMethod     string   `json:"merge_method"`
	VerifyLabels    []string `json:"verify_labels"`
	CommitTitle     string   `json:"commit_title"`
	CommitMessage   string   `json:"commit_message"`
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

// NewMergePRHandler constructs the Slice 035 action handler. It is exported so
// the test-author slice can exercise the handler seam before provider routing is
// installed by the following implementation worker.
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

// NewActionHandler is the package-level route used by the slice tests while
// Provider.NewActionHandler remains owned by the provider registration worker.
func NewActionHandler(actionType string, cfgJSON []byte, deps plugin.ProviderDeps) (plugin.ActionHandler, error) {
	if actionType != mergePRAction {
		return nil, fmt.Errorf("github: unsupported action type %q", actionType)
	}
	return NewMergePRHandler(cfgJSON, deps)
}

func validMergeMethod(method string) bool {
	return method == "merge" || method == "squash" || method == "rebase"
}

func (h *mergePRHandler) receipt(operationID string, status spi.ActionStatus, remoteRef, message string) spi.ActionReceipt {
	return spi.ActionReceipt{OperationID: operationID, Status: status, RemoteRef: remoteRef, ErrorMessage: message, ObservedAt: h.now().UTC()}
}

func (h *mergePRHandler) Execute(ctx context.Context, req plugin.ActionRequest) (plugin.ActionReceipt, error) {
	opID := req.Causal.OperationID
	if err := spi.RequireLocalSafe(req.Execution); err != nil {
		return h.receipt(opID, spi.ActionStatusUnknown, "", ""), err
	}
	var payload mergePRPayload
	if err := json.Unmarshal(req.PayloadJSON, &payload); err != nil {
		return h.receipt(opID, spi.ActionStatusFailed, "", err.Error()), err
	}
	repo := payload.Repo
	if repo == "" {
		repo = h.cfg.Repo
	}
	owner, name, err := ValidateRepo(repo)
	if err != nil {
		return h.receipt(opID, spi.ActionStatusFailed, "", err.Error()), err
	}
	if payload.PRNumber <= 0 {
		err = errors.New("github: pr_number must be positive")
		return h.receipt(opID, spi.ActionStatusFailed, "", err.Error()), err
	}
	if err = ValidateRef(payload.ExpectedHeadSHA); err != nil {
		return h.receipt(opID, spi.ActionStatusFailed, "", err.Error()), err
	}
	method := payload.MergeMethod
	if method == "" {
		method = h.cfg.MergeMethod
	}
	if !validMergeMethod(method) {
		err = errors.New("github: invalid merge method")
		return h.receipt(opID, spi.ActionStatusFailed, "", err.Error()), err
	}
	labels := payload.VerifyLabels
	if labels == nil {
		labels = h.cfg.VerifyLabels
	}
	target := mergeTarget{repo: repo, prNumber: payload.PRNumber, expectedHead: payload.ExpectedHeadSHA}
	h.targets.put(opID, target)
	pr, status, err := h.client.GetPullRequest(ctx, owner, name, payload.PRNumber)
	if err != nil {
		if status >= 400 && status < 500 {
			var rl *RateLimitError
			if !errors.As(err, &rl) {
				return h.receipt(opID, spi.ActionStatusFailed, "", err.Error()), nil
			}
		}
		return h.receipt(opID, spi.ActionStatusUnknown, "", ""), err
	}
	if pr.Merged && pr.HeadSHA == payload.ExpectedHeadSHA {
		return h.receipt(opID, spi.ActionStatusSucceeded, mergeRemoteRef(target), ""), nil
	}
	if pr.Merged || pr.State != "open" || pr.Draft || pr.HeadSHA != payload.ExpectedHeadSHA || !labelsPresent(pr.Labels, labels) {
		return h.receipt(opID, spi.ActionStatusConflict, "", ""), nil
	}
	result, status, err := h.client.MergePullRequest(ctx, owner, name, payload.PRNumber, MergePRRequest{ExpectedHeadSHA: payload.ExpectedHeadSHA, MergeMethod: method, CommitTitle: payload.CommitTitle, CommitMessage: payload.CommitMessage})
	if err != nil {
		var rl *RateLimitError
		if errors.As(err, &rl) {
			return h.receipt(opID, spi.ActionStatusUnknown, "", ""), err
		}
		if status == http.StatusConflict || status == http.StatusPreconditionFailed || status == http.StatusMethodNotAllowed {
			return h.receipt(opID, spi.ActionStatusConflict, "", ""), nil
		}
		if status >= 400 && status < 500 {
			return h.receipt(opID, spi.ActionStatusFailed, "", err.Error()), nil
		}
		return h.receipt(opID, spi.ActionStatusUnknown, "", ""), err
	}
	if !result.Merged {
		return h.receipt(opID, spi.ActionStatusFailed, "", result.Message), nil
	}
	return h.receipt(opID, spi.ActionStatusSucceeded, mergeRemoteRef(target), ""), nil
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
	if err != nil || n <= 0 || ValidateRef(sha) != nil {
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
		var rl *RateLimitError
		if errors.As(err, &rl) || status >= 500 || status == 0 {
			return h.receipt(operationID, spi.ActionStatusUnknown, "", ""), err
		}
		return h.receipt(operationID, spi.ActionStatusUnknown, "", ""), nil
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
