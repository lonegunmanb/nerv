package sofa

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"mime/multipart"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/lonegunmanb/nerv/pkg/plugin"
)

const (
	DefaultBaseURL       = "http://127.0.0.1:8080"
	maxResponseBodyBytes = 4 << 20
	defaultHTTPTimeout   = 10 * time.Second
	minRetryAfter        = time.Second
	derivedRunIDHexLen   = 16
	runsPath             = "/api/v1/runs"
)

// MaxPlanUploadBytes matches the pinned sofa server's default 256 MiB upload limit.
const MaxPlanUploadBytes int64 = 256 << 20

var runIDPattern = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9._-]{0,127}$`)

type ClientConfig struct {
	BaseURL    string
	TokenRef   string
	Secrets    plugin.SecretResolver
	HTTPClient *http.Client
}

type RateLimitError struct {
	StatusCode int
	RetryAfter time.Duration
}

func (e *RateLimitError) Error() string {
	return fmt.Sprintf("sofa: rate limited (status %d), retry after %s", e.StatusCode, e.RetryAfter)
}

type statusError struct {
	method     string
	path       string
	statusCode int
}

func (e *statusError) Error() string {
	return fmt.Sprintf("sofa: %s %s returned HTTP %d", e.method, e.path, e.statusCode)
}

// RunInfo is a sofa run projection. PlanFile and PRNumber are optional event
// metadata: native sofa responses expose plan_blob_key instead of plan_file and
// do not include pr_number, so those fields remain empty and zero respectively.
type RunInfo struct {
	RunID     string    `json:"run_id"`
	Status    string    `json:"status"`
	PlanFile  string    `json:"plan_file"`
	PRNumber  int       `json:"pr_number"`
	UpdatedAt time.Time `json:"updated_at"`
}

type CreateRunRequest struct {
	RunID    string
	PlanFile string
	Envs     map[string]string
}

type Client struct {
	baseURL    string
	tokenRef   string
	secrets    plugin.SecretResolver
	httpClient *http.Client
}

func NewClient(cfg ClientConfig) (*Client, error) {
	base := strings.TrimSpace(cfg.BaseURL)
	if base == "" {
		base = DefaultBaseURL
	}
	base = strings.TrimRight(base, "/")
	parsed, err := url.Parse(base)
	if err != nil {
		return nil, fmt.Errorf("sofa: invalid base URL: %w", err)
	}
	if parsed.Scheme != "http" && parsed.Scheme != "https" {
		return nil, fmt.Errorf("sofa: unsupported base URL scheme %q", parsed.Scheme)
	}
	if parsed.Host == "" {
		return nil, errors.New("sofa: base URL must include a host")
	}
	if parsed.RawQuery != "" || parsed.Fragment != "" {
		return nil, errors.New("sofa: base URL must not include a query or fragment")
	}

	tokenRef := strings.TrimSpace(cfg.TokenRef)
	var secrets plugin.SecretResolver
	if tokenRef != "" {
		if _, err := plugin.ParseSecretRef(tokenRef); err != nil {
			return nil, fmt.Errorf("sofa: invalid token_ref: %w", err)
		}
		if isNilSecretResolver(cfg.Secrets) {
			return nil, errors.New("sofa: token_ref requires a secret resolver")
		}
		secrets = cfg.Secrets
	}
	httpClient := cfg.HTTPClient
	if httpClient == nil {
		httpClient = &http.Client{Timeout: defaultHTTPTimeout}
	}
	return &Client{
		baseURL:    base,
		tokenRef:   tokenRef,
		secrets:    secrets,
		httpClient: httpClient,
	}, nil
}

func isNilSecretResolver(resolver plugin.SecretResolver) bool {
	if resolver == nil {
		return true
	}
	value := reflect.ValueOf(resolver)
	switch value.Kind() {
	case reflect.Chan, reflect.Func, reflect.Interface, reflect.Map, reflect.Pointer, reflect.Slice:
		return value.IsNil()
	default:
		return false
	}
}

func ValidateRunID(id string) error {
	if !runIDPattern.MatchString(id) || strings.Contains(id, "..") {
		return fmt.Errorf("sofa: invalid run ID %q", id)
	}
	return nil
}

func DeriveRunID(operationID string) string {
	sum := sha256.Sum256([]byte(operationID))
	return "nerv-" + hex.EncodeToString(sum[:])[:derivedRunIDHexLen]
}

func (c *Client) CreateRun(ctx context.Context, req CreateRunRequest) (RunInfo, error) {
	if err := ValidateRunID(req.RunID); err != nil {
		return RunInfo{}, err
	}
	if strings.TrimSpace(req.PlanFile) == "" {
		return RunInfo{}, errors.New("sofa: plan_file must not be blank")
	}
	if err := ctx.Err(); err != nil {
		return RunInfo{}, safeIOError(http.MethodPost, runsPath, "canceled", err)
	}
	upload, err := preparePlanUpload(req)
	if err != nil {
		return RunInfo{}, err
	}
	defer func() { _ = upload.file.Close() }()
	data, err := c.do(ctx, http.MethodPost, runsPath, upload.body, upload.contentType, upload.contentLength)
	if err != nil {
		return RunInfo{}, err
	}
	return decodeRunInfo(data)
}

type planUpload struct {
	body          io.Reader
	contentType   string
	contentLength int64
	file          *os.File
}

func preparePlanUpload(req CreateRunRequest) (planUpload, error) {
	info, err := os.Stat(req.PlanFile)
	if err != nil {
		return planUpload{}, fmt.Errorf("sofa: stat plan_file: %w", err)
	}
	if !info.Mode().IsRegular() {
		return planUpload{}, errors.New("sofa: plan_file must be a regular file")
	}
	if info.Size() > MaxPlanUploadBytes {
		return planUpload{}, fmt.Errorf("sofa: plan_file exceeds %d bytes", MaxPlanUploadBytes)
	}
	envs := req.Envs
	if envs == nil {
		envs = map[string]string{}
	}
	envsJSON, err := json.Marshal(envs)
	if err != nil {
		return planUpload{}, fmt.Errorf("sofa: encode envs: %w", err)
	}
	var prefix bytes.Buffer
	writer := multipart.NewWriter(&prefix)
	if err := writer.WriteField("run_id", req.RunID); err != nil {
		return planUpload{}, fmt.Errorf("sofa: write run_id field: %w", err)
	}
	if err := writer.WriteField("envs", string(envsJSON)); err != nil {
		return planUpload{}, fmt.Errorf("sofa: write envs field: %w", err)
	}
	if _, err := writer.CreateFormFile("plan", filepath.Base(req.PlanFile)); err != nil {
		return planUpload{}, fmt.Errorf("sofa: create plan upload: %w", err)
	}
	file, err := os.Open(req.PlanFile)
	if err != nil {
		return planUpload{}, fmt.Errorf("sofa: open plan_file: %w", err)
	}
	suffix := "\r\n--" + writer.Boundary() + "--\r\n"
	return planUpload{
		body:          io.MultiReader(bytes.NewReader(prefix.Bytes()), file, strings.NewReader(suffix)),
		contentType:   writer.FormDataContentType(),
		contentLength: int64(prefix.Len()) + info.Size() + int64(len(suffix)),
		file:          file,
	}, nil
}

func (c *Client) GetRun(ctx context.Context, runID string) (RunInfo, error) {
	if err := ValidateRunID(runID); err != nil {
		return RunInfo{}, err
	}
	data, err := c.do(ctx, http.MethodGet, runsPath+"/"+url.PathEscape(runID), nil, "", 0)
	if err != nil {
		return RunInfo{}, err
	}
	return decodeRunInfo(data)
}

func (c *Client) ListRuns(ctx context.Context) ([]RunInfo, error) {
	data, err := c.do(ctx, http.MethodGet, runsPath, nil, "", 0)
	if err != nil {
		return nil, err
	}
	var payload struct {
		Runs []RunInfo `json:"runs"`
	}
	if err := json.Unmarshal(data, &payload); err != nil {
		return nil, fmt.Errorf("sofa: decode run list: %w", err)
	}
	runs := payload.Runs
	if runs == nil {
		runs = make([]RunInfo, 0)
	}
	slices.SortFunc(runs, func(a, b RunInfo) int {
		return strings.Compare(a.RunID, b.RunID)
	})
	return runs, nil
}

func (c *Client) do(
	ctx context.Context,
	method, path string,
	body io.Reader,
	contentType string,
	contentLength int64,
) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, safeIOError(method, path, "canceled", err)
	}
	req, err := http.NewRequestWithContext(ctx, method, c.baseURL+path, body)
	if err != nil {
		return nil, fmt.Errorf("sofa: build %s request: %w", method, err)
	}
	if contentLength > 0 {
		req.ContentLength = contentLength
	}
	if contentType != "" {
		req.Header.Set("Content-Type", contentType)
	}
	if c.tokenRef != "" {
		secret, err := c.secrets.Resolve(ctx, c.tokenRef)
		if err != nil {
			return nil, safeSecretResolveError(method, path, err)
		}
		req.Header.Set("Authorization", "Bearer "+secret.Value())
	}
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, safeIOError(method, path, "request failed", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode == http.StatusTooManyRequests {
		return nil, &RateLimitError{
			StatusCode: http.StatusTooManyRequests,
			RetryAfter: parseRetryAfter(resp.Header.Get("Retry-After"), time.Now()),
		}
	}
	data, err := io.ReadAll(io.LimitReader(resp.Body, maxResponseBodyBytes+1))
	if err != nil {
		return nil, safeIOError(method, path, "response read failed", err)
	}
	if len(data) > maxResponseBodyBytes {
		return nil, fmt.Errorf("sofa: %s %s response exceeds %d bytes", method, path, maxResponseBodyBytes)
	}
	if resp.StatusCode < http.StatusOK || resp.StatusCode >= http.StatusMultipleChoices {
		return nil, &statusError{method: method, path: path, statusCode: resp.StatusCode}
	}
	return data, nil
}

func safeIOError(method, path, operation string, err error) error {
	switch {
	case errors.Is(err, context.Canceled):
		return fmt.Errorf("sofa: %s %s: %w", method, path, context.Canceled)
	case errors.Is(err, context.DeadlineExceeded):
		return fmt.Errorf("sofa: %s %s: %w", method, path, context.DeadlineExceeded)
	default:
		return fmt.Errorf("sofa: %s %s %s", method, path, operation)
	}
}

func safeSecretResolveError(method, path string, err error) error {
	switch {
	case errors.Is(err, context.Canceled):
		return fmt.Errorf("sofa: %s %s: %w", method, path, context.Canceled)
	case errors.Is(err, context.DeadlineExceeded):
		return fmt.Errorf("sofa: %s %s: %w", method, path, context.DeadlineExceeded)
	case errors.Is(err, plugin.ErrSecretNotFound):
		return fmt.Errorf("sofa: resolve token_ref: %w", plugin.ErrSecretNotFound)
	case errors.Is(err, plugin.ErrInvalidSecretRef):
		return fmt.Errorf("sofa: resolve token_ref: %w", plugin.ErrInvalidSecretRef)
	default:
		return errors.New("sofa: resolve token_ref failed")
	}
}

func decodeRunInfo(data []byte) (RunInfo, error) {
	var info RunInfo
	if err := json.Unmarshal(data, &info); err != nil {
		return RunInfo{}, fmt.Errorf("sofa: decode run response: %w", err)
	}
	if err := ValidateRunID(info.RunID); err != nil {
		return RunInfo{}, fmt.Errorf("sofa: decode run response: %w", err)
	}
	return info, nil
}

func parseRetryAfter(header string, now time.Time) time.Duration {
	header = strings.TrimSpace(header)
	if header == "" {
		return minRetryAfter
	}
	if seconds, err := strconv.ParseInt(header, 10, 64); err == nil {
		if seconds <= 0 {
			return minRetryAfter
		}
		if seconds > math.MaxInt64/int64(time.Second) {
			return time.Duration(math.MaxInt64)
		}
		wait := time.Duration(seconds) * time.Second
		if wait < minRetryAfter {
			return minRetryAfter
		}
		return wait
	}
	if at, err := http.ParseTime(header); err == nil {
		wait := at.Sub(now)
		if wait < minRetryAfter {
			return minRetryAfter
		}
		return wait
	}
	return minRetryAfter
}

func statusCodeOf(err error) (int, bool) {
	var rateLimit *RateLimitError
	if errors.As(err, &rateLimit) {
		return rateLimit.StatusCode, true
	}
	var status *statusError
	if errors.As(err, &status) {
		return status.statusCode, true
	}
	return 0, false
}
