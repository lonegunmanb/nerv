package tlcrunner

import (
	"context"
	"time"
)

// CommandExec is the subprocess boundary; implementations return combined stdout and stderr.
type CommandExec interface {
	CombinedOutput(ctx context.Context, name string, args ...string) ([]byte, error)
}

type RunOptions struct {
	ModelName     string
	TLAPath       string
	CFGPath       string
	JarPath       string
	LockPath      string
	MaxHeap       string
	Workers       int
	CheckDeadlock bool
	Force         bool
	UpdateLock    bool
	Timeout       time.Duration
	Exec          CommandExec
	LookPath      func(string) (string, error)
}

type VerifyResult struct {
	ModelName      string
	Fingerprint    string
	Skipped        bool
	DistinctStates int64
	Duration       time.Duration
	RawOutput      string
}

func Run(_ context.Context, _ RunOptions) (VerifyResult, error) {
	return VerifyResult{}, errNotImplemented
}

func VerifyCached(_ context.Context, _ RunOptions) (VerifyResult, error) {
	return VerifyResult{}, errNotImplemented
}
