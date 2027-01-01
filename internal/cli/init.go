package cli

import (
	"fmt"
	"path/filepath"

	"github.com/lonegunmanb/nerv/internal/lang/modfetch"
	"github.com/spf13/cobra"
)

func newInitCmd(opts Options) *cobra.Command {
	cmd := &cobra.Command{
		Use:   "init [dir]",
		Short: "Install and lock remote nerv modules",
		Args:  cobra.MaximumNArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			return runInit(cmd, args, opts)
		},
	}
	cmd.Flags().String("state-dir", "", "Directory for the module lockfile and cache (default <dir>/.nerv)")
	cmd.Flags().Bool("upgrade", false, "Refetch and replace locked remote modules")
	cmd.Flags().Bool("json", false, "Write JSON output")
	return cmd
}

func runInit(cmd *cobra.Command, args []string, opts Options) error {
	dir := "."
	if len(args) > 0 {
		dir = args[0]
	}
	stateDir, err := cmd.Flags().GetString("state-dir")
	if err != nil {
		return &ExitError{Code: ExitRuntimeError, Err: err}
	}
	if stateDir == "" {
		stateDir = filepath.Join(dir, ".nerv")
	}
	upgrade, err := cmd.Flags().GetBool("upgrade")
	if err != nil {
		return &ExitError{Code: ExitRuntimeError, Err: err}
	}
	asJSON, err := cmd.Flags().GetBool("json")
	if err != nil {
		return &ExitError{Code: ExitRuntimeError, Err: err}
	}
	fetcher := opts.ModuleFetcher
	if fetcher == nil {
		fetcher = modfetch.NewGoGetterFetcher()
	}
	lock, err := (modfetch.Installer{Fetcher: fetcher}).Install(cmd.Context(), dir, stateDir, upgrade)
	if err != nil {
		code := ExitRuntimeError
		if modfetch.IsConfigError(err) {
			code = ExitUsageOrValidationError
		}
		return &ExitError{Code: code, Err: err}
	}
	if asJSON {
		if err := writeJSON(cmd.OutOrStdout(), lock); err != nil {
			return &ExitError{Code: ExitRuntimeError, Err: err}
		}
		return nil
	}
	if len(lock.Entries) == 0 {
		if _, err := fmt.Fprintln(cmd.OutOrStdout(), "locked 0 modules"); err != nil {
			return &ExitError{Code: ExitRuntimeError, Err: err}
		}
		return nil
	}
	for _, entry := range lock.Entries {
		if _, err := fmt.Fprintf(cmd.OutOrStdout(), "locked %s (%s)\n", entry.RawSource, entry.CommitSHA); err != nil {
			return &ExitError{Code: ExitRuntimeError, Err: err}
		}
	}
	return nil
}
