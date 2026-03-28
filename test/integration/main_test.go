//go:build integration

package integration

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
)

// Package-level state shared across all integration tests.
var (
	// kubeconfig is the path to the kubeconfig for the test cluster.
	kubeconfig string
	// binaryPath is the path to the compiled kubemount binary.
	binaryPath string
	// clusterName is the kind cluster name (empty if using an external cluster).
	clusterName string
)

// TestMain sets up the integration test environment:
//  1. If KUBEMOUNT_TEST_KUBECONFIG is set, use that cluster directly (no kind).
//  2. Otherwise create a transient kind cluster, build kubemount, run all tests,
//     then delete the cluster.
func TestMain(m *testing.M) {
	os.Exit(runMain(m))
}

func runMain(m *testing.M) int {
	// Allow using a pre-existing cluster via env var.
	if kc := os.Getenv("KUBEMOUNT_TEST_KUBECONFIG"); kc != "" {
		kubeconfig = kc
		fmt.Fprintf(os.Stderr, "integration: using external kubeconfig %s\n", kubeconfig)
	} else {
		// Create a transient kind cluster.
		clusterName = "kubemount-test"
		fmt.Fprintf(os.Stderr, "integration: creating kind cluster %q\n", clusterName)
		if err := runCmd("kind", "create", "cluster",
			"--name", clusterName,
			"--wait", "120s",
		); err != nil {
			fmt.Fprintf(os.Stderr, "integration: kind create cluster: %v\n", err)
			return 1
		}
		defer func() {
			fmt.Fprintf(os.Stderr, "integration: deleting kind cluster %q\n", clusterName)
			_ = runCmd("kind", "delete", "cluster", "--name", clusterName)
		}()

		// Retrieve the kubeconfig written by kind.
		out, err := exec.Command("kind", "get", "kubeconfig", "--name", clusterName).Output()
		if err != nil {
			fmt.Fprintf(os.Stderr, "integration: kind get kubeconfig: %v\n", err)
			return 1
		}
		kf, err := os.CreateTemp("", "kubemount-integration-*.yaml")
		if err != nil {
			fmt.Fprintf(os.Stderr, "integration: create kubeconfig temp file: %v\n", err)
			return 1
		}
		if _, err := kf.Write(out); err != nil {
			fmt.Fprintf(os.Stderr, "integration: write kubeconfig: %v\n", err)
			return 1
		}
		kf.Close()
		kubeconfig = kf.Name()
		defer os.Remove(kubeconfig)
	}

	// Build the kubemount binary into a temp file.
	bin, err := os.CreateTemp("", "kubemount-test-*")
	if err != nil {
		fmt.Fprintf(os.Stderr, "integration: create binary temp file: %v\n", err)
		return 1
	}
	bin.Close()
	binaryPath = bin.Name()
	defer os.Remove(binaryPath)

	repoRoot, err := repoRoot()
	if err != nil {
		fmt.Fprintf(os.Stderr, "integration: find repo root: %v\n", err)
		return 1
	}

	fmt.Fprintf(os.Stderr, "integration: building kubemount → %s\n", binaryPath)
	if err := runCmd("go", "build", "-o", binaryPath, repoRoot); err != nil {
		fmt.Fprintf(os.Stderr, "integration: go build: %v\n", err)
		return 1
	}
	if err := os.Chmod(binaryPath, 0755); err != nil {
		fmt.Fprintf(os.Stderr, "integration: chmod binary: %v\n", err)
		return 1
	}

	return m.Run()
}

// repoRoot returns the absolute path to the repository root by walking up from
// the current file's directory until it finds a go.mod.
func repoRoot() (string, error) {
	dir, err := os.Getwd()
	if err != nil {
		return "", err
	}
	for {
		if _, err := os.Stat(filepath.Join(dir, "go.mod")); err == nil {
			return dir, nil
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			return "", fmt.Errorf("go.mod not found")
		}
		dir = parent
	}
}

// runCmd runs a command and streams its output to stderr.
func runCmd(name string, args ...string) error {
	cmd := exec.Command(name, args...)
	cmd.Stdout = os.Stderr
	cmd.Stderr = os.Stderr
	return cmd.Run()
}
