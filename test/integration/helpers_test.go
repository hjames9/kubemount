//go:build integration

package integration

import (
	"fmt"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"
)

// startMount launches kubemount at mountpoint, waits for the mount to become
// ready, and registers a cleanup that sends SIGTERM and waits for the process
// to exit. Returns the running *exec.Cmd so callers can inspect it if needed.
func startMount(t *testing.T, mountpoint string) *exec.Cmd {
	t.Helper()

	cmd := exec.Command(binaryPath, "mount",
		"--kubeconfig", kubeconfig,
		"--log-level", "warn",
		mountpoint,
	)
	cmd.Stdout = os.Stderr
	cmd.Stderr = os.Stderr

	if err := cmd.Start(); err != nil {
		t.Fatalf("startMount: exec kubemount: %v", err)
	}

	t.Cleanup(func() {
		if cmd.Process != nil {
			_ = cmd.Process.Signal(os.Interrupt)
			_ = cmd.Wait()
		}
		// Ensure the mountpoint is unmounted even if the process crashed.
		_ = exec.Command("fusermount", "-u", mountpoint).Run()
	})

	waitForMount(t, mountpoint)
	return cmd
}

// waitForMount polls until mountpoint/_cluster is accessible, indicating that
// kubemount has successfully mounted and synced its initial watch cache.
func waitForMount(t *testing.T, mountpoint string) {
	t.Helper()
	deadline := time.Now().Add(60 * time.Second)
	for time.Now().Before(deadline) {
		if _, err := os.Stat(mountpoint + "/_cluster"); err == nil {
			return
		}
		time.Sleep(200 * time.Millisecond)
	}
	t.Fatalf("waitForMount: timed out waiting for %s/_cluster to appear", mountpoint)
}

// kubectl runs kubectl with the test kubeconfig and the given arguments,
// returning stdout as a string. The test is fatal on non-zero exit.
func kubectl(t *testing.T, args ...string) string {
	t.Helper()
	base := []string{"--kubeconfig", kubeconfig}
	cmd := exec.Command("kubectl", append(base, args...)...)
	out, err := cmd.Output()
	if err != nil {
		var stderr string
		if ee, ok := err.(*exec.ExitError); ok {
			stderr = string(ee.Stderr)
		}
		t.Fatalf("kubectl %v: %v\n%s", args, err, stderr)
	}
	return strings.TrimSpace(string(out))
}

// kubectlMayFail is like kubectl but returns (output, error) without fataling.
func kubectlMayFail(t *testing.T, args ...string) (string, error) {
	t.Helper()
	base := []string{"--kubeconfig", kubeconfig}
	cmd := exec.Command("kubectl", append(base, args...)...)
	out, err := cmd.Output()
	return strings.TrimSpace(string(out)), err
}

// tmpMountpoint creates a temporary directory for a mount and registers its
// removal with t.Cleanup.
func tmpMountpoint(t *testing.T) string {
	t.Helper()
	dir, err := os.MkdirTemp("", "kubemount-mnt-*")
	if err != nil {
		t.Fatalf("tmpMountpoint: %v", err)
	}
	t.Cleanup(func() { os.Remove(dir) })
	return dir
}

// waitForPath polls until the given filesystem path exists and is accessible,
// or until the deadline. Useful for waiting for watch-cache propagation.
func waitForPath(t *testing.T, path string, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if _, err := os.Stat(path); err == nil {
			return
		}
		time.Sleep(200 * time.Millisecond)
	}
	t.Fatalf("waitForPath: timed out waiting for %s to appear", path)
}

// waitForFileContent polls until the file at path contains the expected
// substring, or until timeout. The file is read fresh on each poll.
func waitForFileContent(t *testing.T, path, want string, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	var last string
	for time.Now().Before(deadline) {
		data, err := os.ReadFile(path)
		if err == nil {
			last = string(data)
			if strings.Contains(last, want) {
				return
			}
		}
		time.Sleep(200 * time.Millisecond)
	}
	t.Fatalf("waitForFileContent: timed out waiting for %q in %s\nlast content: %s", want, path, last)
}

// waitForPodPhase polls until the pod's status.phase equals phase, or until timeout.
func waitForPodPhase(t *testing.T, name, namespace, phase string, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		out, err := kubectlMayFail(t, "get", "pod", name, "-n", namespace,
			"-o", "jsonpath={.status.phase}")
		if err == nil && out == phase {
			return
		}
		time.Sleep(500 * time.Millisecond)
	}
	t.Fatalf("waitForPodPhase: timed out waiting for pod %s/%s to reach phase %q", namespace, name, phase)
}

// uniqueName returns a deterministic, test-unique resource name derived from
// the test name, keeping it lower-case and Kubernetes-safe.
func uniqueName(t *testing.T, prefix string) string {
	t.Helper()
	safe := strings.Map(func(r rune) rune {
		if (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') || r == '-' {
			return r
		}
		return '-'
	}, strings.ToLower(t.Name()))
	// Trim to stay under 63 chars.
	if len(safe) > 40 {
		safe = safe[:40]
	}
	name := fmt.Sprintf("%s-%s", prefix, safe)
	if len(name) > 63 {
		name = name[:63]
	}
	// Trim trailing hyphens.
	name = strings.TrimRight(name, "-")
	return name
}
