package local

import (
	"context"

	"github.com/lonegunmanb/nerv/internal/spi"
)

// LocalTaskRunner is the fail-closed local placeholder. All task execution is
// offloaded to nib; without a mounted nib adapter every call is denied.
type LocalTaskRunner struct{}

var _ spi.TaskRunner = (*LocalTaskRunner)(nil)

// NewLocalTaskRunner constructs the fail-closed local task runner.
func NewLocalTaskRunner() *LocalTaskRunner {
	return &LocalTaskRunner{}
}

// RunTask always returns spi.ErrNibRequired.
func (*LocalTaskRunner) RunTask(ctx context.Context, req spi.TaskRequest) (spi.TaskResult, error) {
	return spi.FailClosedTaskRunner{}.RunTask(ctx, req)
}

// Kind identifies the fail-closed local runner.
func (*LocalTaskRunner) Kind() string {
	return spi.FailClosedTaskRunner{}.Kind()
}
