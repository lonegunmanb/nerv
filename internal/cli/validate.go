package cli

import (
	"errors"
	"fmt"
	"path/filepath"
	"slices"

	"github.com/hashicorp/hcl/v2"
	"github.com/lonegunmanb/nerv/internal/lang"
	"github.com/spf13/cobra"
)

// DiagnosticItem is the JSON representation of a compiler diagnostic.
type DiagnosticItem struct {
	Severity string `json:"severity"`
	Summary  string `json:"summary"`
	Detail   string `json:"detail"`
}

type ValidateOutput struct {
	Valid       bool             `json:"valid"`
	Diagnostics []DiagnosticItem `json:"diagnostics"`
}

func newValidateCmd(opts Options) *cobra.Command {
	cmd := &cobra.Command{
		Use:   "validate [dir]",
		Short: "Validate a nerv configuration directory",
		Args:  cobra.MaximumNArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			return runValidate(cmd, args, opts)
		},
	}
	cmd.Flags().Bool("nib", false, "Allow rules requiring the nib adapter")
	cmd.Flags().Bool("json", false, "Write JSON output")
	cmd.Flags().String("state-dir", "", "Directory containing module lockfile and cache (default <dir>/.nerv)")
	return cmd
}

func runValidate(cmd *cobra.Command, args []string, opts Options) error {
	dir := "."
	if len(args) > 0 {
		dir = args[0]
	}
	nib, err := cmd.Flags().GetBool("nib")
	if err != nil {
		return &ExitError{Code: ExitRuntimeError, Err: err}
	}
	asJSON, err := cmd.Flags().GetBool("json")
	if err != nil {
		return &ExitError{Code: ExitRuntimeError, Err: err}
	}
	stateDir, err := cmd.Flags().GetString("state-dir")
	if err != nil {
		return &ExitError{Code: ExitRuntimeError, Err: err}
	}
	if stateDir == "" {
		stateDir = filepath.Join(dir, ".nerv")
	}
	loaded, loadDiags, err := lang.LoadDirectory(cmd.Context(), dir)
	if err != nil {
		if errors.Is(err, lang.ErrNoConfigFiles) {
			return &ExitError{Code: ExitUsageOrValidationError, Err: err}
		}
		return &ExitError{Code: ExitRuntimeError, Err: err}
	}
	diags := loadDiags
	if !loadDiags.HasErrors() {
		reg := opts.Registry
		if reg == nil {
			reg = DefaultStep1Registry()
		}
		_, valDiags := lang.ValidateModule(loaded, reg, buildValidateOptions(dir, stateDir, nib))
		diags = slices.Concat(loadDiags, valDiags)
	}
	out := ValidateOutput{
		Valid:       !diags.HasErrors(),
		Diagnostics: diagnosticItems(diags),
	}
	if !out.Valid {
		return reportValidateFailure(cmd, diags, out, asJSON)
	}
	if asJSON {
		if err := writeJSON(cmd.OutOrStdout(), out); err != nil {
			return &ExitError{Code: ExitRuntimeError, Err: err}
		}
		return nil
	}
	if _, err := fmt.Fprintf(cmd.OutOrStdout(), "valid (%d file(s))\n", len(loaded.Files)); err != nil {
		return &ExitError{Code: ExitRuntimeError, Err: err}
	}
	return nil
}

func reportValidateFailure(cmd *cobra.Command, diags hcl.Diagnostics, out ValidateOutput, asJSON bool) error {
	if asJSON {
		if err := writeJSON(cmd.OutOrStdout(), out); err != nil {
			return &ExitError{Code: ExitRuntimeError, Err: err}
		}
		return &ExitError{Code: ExitUsageOrValidationError, Err: errors.New("nerv: validation failed"), Silent: true}
	}
	text := lang.FormatDiagnostics(diags)
	if text == "" {
		text = "nerv: validation failed"
	}
	if _, err := fmt.Fprintln(cmd.ErrOrStderr(), text); err != nil {
		return &ExitError{Code: ExitRuntimeError, Err: err}
	}
	return &ExitError{Code: ExitUsageOrValidationError, Err: errors.New("nerv: validation failed"), Silent: true}
}
