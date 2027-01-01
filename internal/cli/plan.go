package cli

import (
	"errors"
	"fmt"
	"path/filepath"

	"github.com/hashicorp/hcl/v2"
	"github.com/lonegunmanb/nerv/internal/lang"
	"github.com/spf13/cobra"
)

type PlanOutput struct {
	PlanRevision string           `json:"plan_revision"`
	OutPath      string           `json:"out_path"`
	NibRequired  bool             `json:"nib_required"`
	GateCount    int              `json:"gate_count"`
	TimeoutCount int              `json:"timeout_count"`
	ReflexCount  int              `json:"reflex_count"`
	EdgeCount    int              `json:"edge_count"`
	Diagnostics  []DiagnosticItem `json:"diagnostics"`
}

func newPlanCmd(opts Options) *cobra.Command {
	cmd := &cobra.Command{
		Use:   "plan [dir]",
		Short: "Compile a nerv configuration directory into a plan archive",
		Args:  cobra.MaximumNArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			return runPlan(cmd, args, opts)
		},
	}
	cmd.Flags().String("out", "", "Path to the output plan archive")
	cmd.Flags().Bool("nib", false, "Allow rules requiring the nib adapter")
	cmd.Flags().Bool("json", false, "Write JSON output")
	cmd.Flags().String("state-dir", "", "Directory containing module lockfile and cache (default <dir>/.nerv)")
	_ = cmd.MarkFlagRequired("out")
	return cmd
}

func runPlan(cmd *cobra.Command, args []string, opts Options) error {
	dir := "."
	if len(args) > 0 {
		dir = args[0]
	}
	outPath, err := cmd.Flags().GetString("out")
	if err != nil {
		return &ExitError{Code: ExitRuntimeError, Err: err}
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
	reg := opts.Registry
	if reg == nil {
		reg = DefaultStep1Registry()
	}
	plan, diags, err := lang.CompileDir(cmd.Context(), dir, reg, buildValidateOptions(dir, stateDir, nib))
	if err != nil {
		if errors.Is(err, lang.ErrNoConfigFiles) {
			return &ExitError{Code: ExitUsageOrValidationError, Err: err}
		}
		return &ExitError{Code: ExitRuntimeError, Err: err}
	}
	if diags.HasErrors() || plan == nil {
		return reportPlanFailure(cmd, diags, asJSON)
	}
	if err := lang.WritePlan(outPath, plan); err != nil {
		return &ExitError{Code: ExitRuntimeError, Err: err}
	}
	return reportPlanSuccess(cmd, plan, outPath, diagnosticItems(diags), asJSON)
}

func reportPlanFailure(cmd *cobra.Command, diags hcl.Diagnostics, asJSON bool) error {
	if asJSON {
		out := PlanOutput{Diagnostics: diagnosticItems(diags)}
		if err := writeJSON(cmd.OutOrStdout(), out); err != nil {
			return &ExitError{Code: ExitRuntimeError, Err: err}
		}
		return &ExitError{Code: ExitUsageOrValidationError, Err: errors.New("nerv: plan compilation failed"), Silent: true}
	}
	text := lang.FormatDiagnostics(diags)
	if text == "" {
		text = "nerv: plan compilation failed"
	}
	if _, err := fmt.Fprintln(cmd.ErrOrStderr(), text); err != nil {
		return &ExitError{Code: ExitRuntimeError, Err: err}
	}
	return &ExitError{Code: ExitUsageOrValidationError, Err: errors.New("nerv: plan compilation failed"), Silent: true}
}

func reportPlanSuccess(cmd *cobra.Command, plan *lang.CompiledPlan, outPath string, diagnostics []DiagnosticItem, asJSON bool) error {
	out := PlanOutput{
		PlanRevision: plan.PlanRevision,
		OutPath:      outPath,
		NibRequired:  plan.NibRequired,
		GateCount:    len(plan.Gates),
		TimeoutCount: len(plan.Timeouts),
		ReflexCount:  len(plan.Reflexes),
		EdgeCount:    len(plan.Edges),
		Diagnostics:  diagnostics,
	}
	if asJSON {
		if err := writeJSON(cmd.OutOrStdout(), out); err != nil {
			return &ExitError{Code: ExitRuntimeError, Err: err}
		}
		return nil
	}
	if _, err := fmt.Fprintf(cmd.OutOrStdout(),
		"plan %s written to %s (gates=%d timeouts=%d reflexes=%d edges=%d nib_required=%t)\n",
		out.PlanRevision, out.OutPath, out.GateCount, out.TimeoutCount, out.ReflexCount, out.EdgeCount, out.NibRequired,
	); err != nil {
		return &ExitError{Code: ExitRuntimeError, Err: err}
	}
	return nil
}
