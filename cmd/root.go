package cmd

import (
	"fmt"
	"os"

	"github.com/spf13/cobra"
)

var rootCmd = &cobra.Command{
	Use:   "kubemount",
	Short: "Mount a Kubernetes cluster as a local filesystem",
	Long: `kubemount exposes a Kubernetes cluster as a FUSE filesystem.

Browse, read, edit, and delete Kubernetes resources as YAML files using
standard Unix tools such as ls, cat, vim, grep, and rm.

Example:
  kubemount /mnt/k8s
  ls /mnt/k8s/default/pods/`,
}

// Execute runs the root command. Called from main().
func Execute() {
	if err := rootCmd.Execute(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
