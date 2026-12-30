package cli

import (
	"context"
	"errors"
	"fmt"
	"io"

	"github.com/lonegunmanb/nerv/internal/lang"
	"github.com/lonegunmanb/nerv/internal/spi"
	"github.com/spf13/cobra"
)

const (
	ExitOK                     = 0
	ExitRuntimeError           = 1
	ExitUsageOrValidationError = 2
)

type ExitError struct {
	Code   int
	Err    error
	Silent bool
}

func (e *ExitError) Error() string { return e.Err.Error() }
func (e *ExitError) Unwrap() error { return e.Err }

type Options struct {
	Version  string
	Registry *lang.SchemaRegistry
	Runner   spi.ActionRunner
	Blobs    spi.BlobStore
}

func NewRootCmd(opts Options) *cobra.Command {
	if opts.Registry == nil {
		opts.Registry = DefaultStep1Registry()
	}
	version := opts.Version
	if version == "" {
		version = "dev"
	}
	cmd := &cobra.Command{
		Use:           "nerv",
		Short:         "The Machine's autonomous nervous system control plane",
		SilenceUsage:  true,
		SilenceErrors: true,
		Version:       version,
	}
	cmd.AddCommand(newValidateCmd(opts), newPlanCmd(opts), newReplayCmd(opts))
	return cmd
}

func Execute(ctx context.Context, args []string, stdout, stderr io.Writer, opts Options) int {
	cmd := NewRootCmd(opts)
	if args == nil {
		args = []string{}
	}
	cmd.SetArgs(args)
	cmd.SetOut(stdout)
	cmd.SetErr(stderr)
	err := cmd.ExecuteContext(ctx)
	if err == nil {
		return ExitOK
	}
	var exitErr *ExitError
	if errors.As(err, &exitErr) {
		if !exitErr.Silent {
			_, _ = fmt.Fprintln(cmd.ErrOrStderr(), err)
		}
		return exitErr.Code
	}
	_, _ = fmt.Fprintln(cmd.ErrOrStderr(), err)
	return ExitUsageOrValidationError
}

func Main(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	return Execute(ctx, args, stdout, stderr, Options{})
}

// DefaultStep1Registry is the placeholder for the Step 1 schema registrations.
func DefaultStep1Registry() *lang.SchemaRegistry { return lang.NewSchemaRegistry() }

var errPending = errors.New("nerv: pending implementation")

func pendingCommand(*cobra.Command, []string) error {
	return &ExitError{Code: ExitRuntimeError, Err: errPending}
}
