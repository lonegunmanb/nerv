package cli

import "github.com/spf13/cobra"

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

func newValidateCmd(_ Options) *cobra.Command {
	cmd := &cobra.Command{Use: "validate [dir]", Args: cobra.MaximumNArgs(1), RunE: pendingCommand}
	cmd.Flags().Bool("nib", false, "Allow rules requiring the nib adapter")
	cmd.Flags().Bool("json", false, "Write JSON output")
	return cmd
}
