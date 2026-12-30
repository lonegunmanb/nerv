package sofa

import (
	"context"
	"errors"
	"net/http"
	"time"

	"github.com/lonegunmanb/nerv/pkg/plugin"
)

const DefaultBaseURL = "http://127.0.0.1:8080"

var errPendingImplementation = errors.New("sofa: pending implementation")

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

func (*RateLimitError) Error() string { return errPendingImplementation.Error() }

type RunInfo struct {
	RunID     string
	Status    string
	PlanFile  string
	PRNumber  int
	UpdatedAt time.Time
}

type CreateRunRequest struct {
	RunID    string
	PlanFile string
	Envs     map[string]string
}

type Client struct{}

func NewClient(ClientConfig) (*Client, error) { return &Client{}, nil }

func ValidateRunID(string) error { return errPendingImplementation }

func DeriveRunID(string) string { return "" }

func (*Client) CreateRun(context.Context, CreateRunRequest) (RunInfo, error) {
	return RunInfo{}, errPendingImplementation
}

func (*Client) GetRun(context.Context, string) (RunInfo, error) {
	return RunInfo{}, errPendingImplementation
}

func (*Client) ListRuns(context.Context) ([]RunInfo, error) {
	return nil, errPendingImplementation
}
