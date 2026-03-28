package cmd

import (
	"fmt"
	"runtime"

	"github.com/spf13/cobra"
)

// These variables are set at build time via -ldflags.
var (
	version   = "dev"
	gitCommit = "unknown"
	buildDate = "unknown"
)

var versionCmd = &cobra.Command{
	Use:   "version",
	Short: "Print version information",
	Run: func(cmd *cobra.Command, args []string) {
		fmt.Printf("kubemount %s\n", version)
		fmt.Printf("  git commit:  %s\n", gitCommit)
		fmt.Printf("  build date:  %s\n", buildDate)
		fmt.Printf("  go version:  %s\n", runtime.Version())
		fmt.Printf("  os/arch:     %s/%s\n", runtime.GOOS, runtime.GOARCH)
	},
}

func init() {
	rootCmd.AddCommand(versionCmd)
}
