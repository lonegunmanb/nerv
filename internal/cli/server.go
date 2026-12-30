package cli

import "github.com/spf13/cobra"

func newServerCmd(_ Options) *cobra.Command {
	return &cobra.Command{Use: "server", DisableFlagParsing: true, RunE: runStep2Pending}
}
