package cmd

import (
	"fmt"
	"os"

	"github.com/spf13/cobra"

	"github.com/hjames9/kubemount/rbac"
)

var rbacCmd = &cobra.Command{
	Use:   "rbac",
	Short: "RBAC manifest utilities",
}

var rbacPrintCmd = &cobra.Command{
	Use:   "print",
	Short: "Print the ClusterRole and ClusterRoleBinding manifests to stdout",
	Long: `Print the kubemount RBAC manifests to standard output.

The output is valid multi-document YAML, ready to be piped directly to
kubectl apply:

  kubemount rbac print | kubectl apply -f -

The ClusterRole grants get/list/watch on all resources (required for the
watch cache) and create/update/patch/delete (required for writes).  Remove
the write rule from the ClusterRole if you want to enforce a read-only
mount at the RBAC level.

The ClusterRoleBinding binds the ClusterRole to a ServiceAccount named
"kubemount" in the "default" namespace.  Edit the namespace and
serviceAccountName fields before applying if your deployment differs.`,
	RunE: runRBACPrint,
}

func init() {
	rootCmd.AddCommand(rbacCmd)
	rbacCmd.AddCommand(rbacPrintCmd)
}

func runRBACPrint(_ *cobra.Command, _ []string) error {
	if _, err := os.Stdout.Write(rbac.ClusterRole); err != nil {
		return fmt.Errorf("write ClusterRole: %w", err)
	}
	if _, err := fmt.Fprintln(os.Stdout, "---"); err != nil {
		return fmt.Errorf("write separator: %w", err)
	}
	if _, err := os.Stdout.Write(rbac.ClusterRoleBinding); err != nil {
		return fmt.Errorf("write ClusterRoleBinding: %w", err)
	}
	return nil
}
