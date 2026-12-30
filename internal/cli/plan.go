package cli

import "github.com/spf13/cobra"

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

func newPlanCmd(_ Options) *cobra.Command {
	cmd := &cobra.Command{Use: "plan [dir]", Args: cobra.MaximumNArgs(1), RunE: pendingCommand}
	cmd.Flags().String("out", "", "Path to the output plan archive")
	cmd.Flags().Bool("nib", false, "Allow rules requiring the nib adapter")
	cmd.Flags().Bool("json", false, "Write JSON output")
	_ = cmd.MarkFlagRequired("out") // The flag is registered immediately above.
	return cmd
}
