package cli

import "github.com/spf13/cobra"

func newWatchCmd(_ Options) *cobra.Command {
	cmd := &cobra.Command{Use: "watch"}
	cmd.AddCommand(
		&cobra.Command{Use: "add <file.nerv.hcl>", DisableFlagParsing: true, RunE: runStep2Pending},
		&cobra.Command{Use: "list", DisableFlagParsing: true, RunE: runStep2Pending},
	)
	return cmd
}
