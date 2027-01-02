package local_test

import (
	"context"
	"errors"
	"testing"

	"github.com/lonegunmanb/nerv/internal/runtime/local"
	"github.com/lonegunmanb/nerv/internal/spi"
)

func TestLocalTaskRunnerFailClosed(t *testing.T) {
	t.Parallel()
	runner := local.NewLocalTaskRunner()
	if runner.Kind() != "local-fail-closed" {
		t.Fatalf("Kind() = %q, want local-fail-closed", runner.Kind())
	}
	res, err := runner.RunTask(context.Background(), spi.TaskRequest{
		OperationID: "task-op-1",
		Provider:    "provider.nib",
		TaskType:    "nib_go_eval",
		Execution:   spi.ExecutionComplexOffload,
	})
	if !errors.Is(err, spi.ErrNibRequired) {
		t.Fatalf("RunTask() error = %v, want ErrNibRequired", err)
	}
	if res.Status != spi.TaskStatusDenied {
		t.Fatalf("RunTask() status = %q, want denied", res.Status)
	}
}
