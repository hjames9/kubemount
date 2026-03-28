package cmd

import (
	"fmt"
	"os/exec"

	"github.com/spf13/cobra"
)

var unmountCmd = &cobra.Command{
	Use:     "unmount <mountpoint>",
	Aliases: []string{"umount"},
	Short:   "Unmount a kubemount filesystem",
	Long: `Unmount a kubemount FUSE filesystem at <mountpoint>.

This is equivalent to running: fusermount -u <mountpoint>

The mount process does not need to be running; this command works even if the
kubemount process has already exited (e.g. after a crash).`,
	Args: cobra.ExactArgs(1),
	RunE: func(cmd *cobra.Command, args []string) error {
		mountpoint := args[0]
		out, err := exec.Command("fusermount", "-u", mountpoint).CombinedOutput()
		if err != nil {
			return fmt.Errorf("unmount %q: %w\n%s", mountpoint, err, out)
		}
		fmt.Printf("unmounted %s\n", mountpoint)
		return nil
	},
}

func init() {
	rootCmd.AddCommand(unmountCmd)
}
