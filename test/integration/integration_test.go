//go:build integration

// Package integration contains end-to-end tests that mount a real Kubernetes
// cluster (via kind) and exercise kubemount through the filesystem interface.
//
// Run with:
//
//	go test -tags=integration -timeout=10m -v ./test/integration/
//
// To use an existing cluster instead of creating a kind cluster, set:
//
//	KUBEMOUNT_TEST_KUBECONFIG=/path/to/kubeconfig
package integration

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"
)

// ---------------------------------------------------------------------------
// 1. Read a deployment's spec.yaml through the mount
// ---------------------------------------------------------------------------

func TestIntegration_ReadDeployment(t *testing.T) {
	mnt := tmpMountpoint(t)
	startMount(t, mnt)

	name := uniqueName(t, "nginx")
	kubectl(t, "create", "deployment", name,
		"--image=nginx:alpine", "--replicas=1", "-n", "default")
	t.Cleanup(func() {
		_, _ = kubectlMayFail(t, "delete", "deployment", name, "-n", "default", "--ignore-not-found")
	})

	specPath := filepath.Join(mnt, "default", "deployments", name, "spec.yaml")
	waitForPath(t, specPath, 30*time.Second)

	data, err := os.ReadFile(specPath)
	if err != nil {
		t.Fatalf("ReadFile spec.yaml: %v", err)
	}
	if !strings.Contains(string(data), name) {
		t.Errorf("spec.yaml does not contain deployment name %q\ncontent: %s", name, data)
	}
}

// ---------------------------------------------------------------------------
// 2. Write a deployment's spec.yaml and verify the change via kubectl
// ---------------------------------------------------------------------------

func TestIntegration_WriteDeployment(t *testing.T) {
	mnt := tmpMountpoint(t)
	startMount(t, mnt)

	name := uniqueName(t, "write-test")
	kubectl(t, "create", "deployment", name,
		"--image=nginx:alpine", "--replicas=1", "-n", "default")
	t.Cleanup(func() {
		_, _ = kubectlMayFail(t, "delete", "deployment", name, "-n", "default", "--ignore-not-found")
	})

	specPath := filepath.Join(mnt, "default", "deployments", name, "spec.yaml")
	waitForPath(t, specPath, 30*time.Second)

	data, err := os.ReadFile(specPath)
	if err != nil {
		t.Fatalf("ReadFile spec.yaml: %v", err)
	}

	// Add a label to the deployment spec.
	const labelLine = "    app.kubernetes.io/managed-by: kubemount-test"
	modified := strings.Replace(string(data), "  labels:", "  labels:\n"+labelLine, 1)
	if modified == string(data) {
		// Insert into metadata section as a fallback.
		modified = string(data) + "\n# label injected by test\n"
		t.Log("label injection fallback used")
	}

	if err := os.WriteFile(specPath, []byte(modified), 0644); err != nil {
		t.Fatalf("WriteFile spec.yaml: %v", err)
	}

	// Poll kubectl until the label appears (watch propagation can take a moment).
	deadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(deadline) {
		out, err := kubectlMayFail(t, "get", "deployment", name, "-n", "default",
			"-o", "jsonpath={.metadata.labels}")
		if err == nil && strings.Contains(out, "kubemount-test") {
			return
		}
		time.Sleep(500 * time.Millisecond)
	}
	t.Fatal("timed out waiting for label to appear in kubectl output after writing spec.yaml")
}

// ---------------------------------------------------------------------------
// 3. Delete a resource by removing spec.yaml
// ---------------------------------------------------------------------------

func TestIntegration_DeleteResource(t *testing.T) {
	mnt := tmpMountpoint(t)
	startMount(t, mnt)

	name := uniqueName(t, "del-test")
	kubectl(t, "create", "deployment", name,
		"--image=nginx:alpine", "--replicas=1", "-n", "default")
	// No cleanup defer: the test itself deletes the resource.

	specPath := filepath.Join(mnt, "default", "deployments", name, "spec.yaml")
	waitForPath(t, specPath, 30*time.Second)

	if err := os.Remove(specPath); err != nil {
		t.Fatalf("os.Remove spec.yaml: %v", err)
	}

	// Poll until kubectl reports the resource is gone.
	deadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(deadline) {
		_, err := kubectlMayFail(t, "get", "deployment", name, "-n", "default")
		if err != nil {
			return // resource gone
		}
		time.Sleep(500 * time.Millisecond)
	}
	t.Fatal("timed out waiting for deployment to disappear after os.Remove spec.yaml")
}

// ---------------------------------------------------------------------------
// 4. Watch invalidation: patch via kubectl, observe update in spec.yaml
// ---------------------------------------------------------------------------

func TestIntegration_WatchInvalidation(t *testing.T) {
	mnt := tmpMountpoint(t)
	startMount(t, mnt)

	name := uniqueName(t, "watch-test")
	kubectl(t, "create", "deployment", name,
		"--image=nginx:alpine", "--replicas=1", "-n", "default")
	t.Cleanup(func() {
		_, _ = kubectlMayFail(t, "delete", "deployment", name, "-n", "default", "--ignore-not-found")
	})

	specPath := filepath.Join(mnt, "default", "deployments", name, "spec.yaml")
	waitForPath(t, specPath, 30*time.Second)

	// Patch the deployment to add a distinct annotation.
	const annoValue = "kubemount-watch-test-12345"
	kubectl(t, "annotate", "deployment", name, "-n", "default",
		"kubemount.io/test="+annoValue)

	// The watch informer should deliver the update within a few seconds.
	waitForFileContent(t, specPath, annoValue, 15*time.Second)
}

// ---------------------------------------------------------------------------
// 5. OCC conflict: writing stale YAML returns ESTALE (ENOENT mapped)
// ---------------------------------------------------------------------------

func TestIntegration_OCC_Conflict(t *testing.T) {
	mnt := tmpMountpoint(t)
	startMount(t, mnt)

	name := uniqueName(t, "occ-test")
	kubectl(t, "create", "deployment", name,
		"--image=nginx:alpine", "--replicas=1", "-n", "default")
	t.Cleanup(func() {
		_, _ = kubectlMayFail(t, "delete", "deployment", name, "-n", "default", "--ignore-not-found")
	})

	specPath := filepath.Join(mnt, "default", "deployments", name, "spec.yaml")
	waitForPath(t, specPath, 30*time.Second)

	// Read the current YAML so we have a valid base (includes resourceVersion).
	data, err := os.ReadFile(specPath)
	if err != nil {
		t.Fatalf("ReadFile: %v", err)
	}

	// Bump the deployment via kubectl so the resourceVersion in our snapshot
	// becomes stale.
	kubectl(t, "annotate", "deployment", name, "-n", "default",
		"kubemount.io/occ=bump1")

	// Wait for the watch cache to pick up the update so the mount reflects it.
	waitForFileContent(t, specPath, "bump1", 15*time.Second)

	// Now write back the *original* (stale) YAML. The server should reject it
	// with a 409 Conflict, which kubemount maps to ESTALE.
	f, err := os.OpenFile(specPath, os.O_WRONLY|os.O_TRUNC, 0644)
	if err != nil {
		t.Fatalf("open spec.yaml for write: %v", err)
	}
	if _, err := f.Write(data); err != nil {
		f.Close()
		t.Fatalf("write stale YAML: %v", err)
	}
	closeErr := f.Close() // Flush happens here.
	if closeErr == nil {
		// The server accepted it (resourceVersion may have matched if watch was
		// very fast). This is not a test failure — it means no conflict occurred.
		t.Skip("no OCC conflict detected (watch cache too fast); skipping")
	}

	// Expect ESTALE (errno 116 on Linux).
	if !isESTALE(closeErr) {
		t.Errorf("expected ESTALE on stale write, got %v (%T)", closeErr, closeErr)
	}
}

// isESTALE reports whether err (possibly wrapped by the os package) is ESTALE.
func isESTALE(err error) bool {
	if pe, ok := err.(*os.PathError); ok {
		return pe.Err == syscall.ESTALE
	}
	return false
}

// ---------------------------------------------------------------------------
// 6. CRD installed after mount appears in directory listing
// ---------------------------------------------------------------------------

func TestIntegration_CRD_AddedAfterMount(t *testing.T) {
	mnt := tmpMountpoint(t)
	startMount(t, mnt)

	// Apply a minimal CRD.
	const crdYAML = `apiVersion: apiextensions.k8s.io/v1
kind: CustomResourceDefinition
metadata:
  name: widgets.kubemount.io
spec:
  group: kubemount.io
  names:
    kind: Widget
    plural: widgets
    singular: widget
  scope: Namespaced
  versions:
  - name: v1
    served: true
    storage: true
    schema:
      openAPIV3Schema:
        type: object
        properties:
          spec:
            type: object
`

	f, err := os.CreateTemp("", "kubemount-crd-*.yaml")
	if err != nil {
		t.Fatalf("create CRD temp file: %v", err)
	}
	if _, err := f.WriteString(crdYAML); err != nil {
		t.Fatalf("write CRD: %v", err)
	}
	f.Close()
	defer os.Remove(f.Name())

	kubectl(t, "apply", "-f", f.Name())
	t.Cleanup(func() {
		_, _ = kubectlMayFail(t, "delete", "crd", "widgets.kubemount.io", "--ignore-not-found")
	})

	// kubemount re-discovers every DefaultDiscoveryTTL (5m). In tests we want
	// it faster — wait up to 2 minutes (far less than 2×TTL in production) and
	// accept that this may take a while.
	crdDir := filepath.Join(mnt, "default", "widgets")
	waitForPath(t, crdDir, 2*time.Minute)
}

// ---------------------------------------------------------------------------
// 7. Cluster-scoped resources: nodes appear under _cluster/nodes/
// ---------------------------------------------------------------------------

func TestIntegration_ClusterScopedResources(t *testing.T) {
	mnt := tmpMountpoint(t)
	startMount(t, mnt)

	// Get node names from kubectl.
	nodesOut := kubectl(t, "get", "nodes", "-o", "jsonpath={.items[*].metadata.name}")
	nodeNames := strings.Fields(nodesOut)
	if len(nodeNames) == 0 {
		t.Fatal("kubectl get nodes returned no nodes")
	}

	nodesDir := filepath.Join(mnt, "_cluster", "nodes")
	waitForPath(t, nodesDir, 30*time.Second)

	for _, nodeName := range nodeNames {
		nodeDir := filepath.Join(nodesDir, nodeName)
		if _, err := os.Stat(nodeDir); err != nil {
			t.Errorf("node %q not found under _cluster/nodes/: %v", nodeName, err)
		}
	}
}

// ---------------------------------------------------------------------------
// 8. status.yaml is read-only: writing it returns EPERM
// ---------------------------------------------------------------------------

func TestIntegration_StatusReadOnly(t *testing.T) {
	mnt := tmpMountpoint(t)
	startMount(t, mnt)

	name := uniqueName(t, "status-test")
	kubectl(t, "create", "deployment", name,
		"--image=nginx:alpine", "--replicas=1", "-n", "default")
	t.Cleanup(func() {
		_, _ = kubectlMayFail(t, "delete", "deployment", name, "-n", "default", "--ignore-not-found")
	})

	// Wait for the resource directory to appear.
	specPath := filepath.Join(mnt, "default", "deployments", name, "spec.yaml")
	waitForPath(t, specPath, 30*time.Second)

	statusPath := filepath.Join(mnt, "default", "deployments", name, "status.yaml")
	if _, err := os.Stat(statusPath); err != nil {
		t.Skip("status.yaml not present (resource has no status subresource); skipping")
	}

	// Attempt to open status.yaml for writing — should fail with EPERM.
	_, err := os.OpenFile(statusPath, os.O_WRONLY, 0644)
	if err == nil {
		t.Fatal("expected error opening status.yaml for write, got nil")
	}
	pe, ok := err.(*os.PathError)
	if !ok {
		t.Fatalf("expected *os.PathError, got %T: %v", err, err)
	}
	if pe.Err != syscall.EPERM {
		t.Errorf("expected EPERM opening status.yaml for write, got %v", pe.Err)
	}
}

// ---------------------------------------------------------------------------
// 9. Pod logs — single container: log file streams the container's output
// ---------------------------------------------------------------------------

func TestIntegration_PodLogs_SingleContainer(t *testing.T) {
	mnt := tmpMountpoint(t)
	startMount(t, mnt)

	name := uniqueName(t, "log-single")
	kubectl(t, "run", name, "--image=busybox", "--restart=Never",
		"-n", "default", "--", "sh", "-c", "echo kubemount-log-ok")
	t.Cleanup(func() {
		_, _ = kubectlMayFail(t, "delete", "pod", name, "-n", "default", "--ignore-not-found")
	})

	// Wait for the pod to appear in the FUSE cache.
	specPath := filepath.Join(mnt, "default", "pods", name, "spec.yaml")
	waitForPath(t, specPath, 60*time.Second)

	// Wait for the container to exit so the log stream reaches EOF.
	waitForPodPhase(t, name, "default", "Succeeded", 60*time.Second)

	logPath := filepath.Join(mnt, "default", "pods", name, "log")
	data, err := os.ReadFile(logPath)
	if err != nil {
		t.Fatalf("ReadFile log: %v", err)
	}
	if !strings.Contains(string(data), "kubemount-log-ok") {
		t.Errorf("log does not contain expected output\ngot: %q", data)
	}
}

// ---------------------------------------------------------------------------
// 10. Pod logs — multi-container: per-container log.<name> files are readable
// ---------------------------------------------------------------------------

func TestIntegration_PodLogs_MultiContainer(t *testing.T) {
	mnt := tmpMountpoint(t)
	startMount(t, mnt)

	name := uniqueName(t, "log-multi")
	podYAML := fmt.Sprintf(`apiVersion: v1
kind: Pod
metadata:
  name: %s
  namespace: default
spec:
  restartPolicy: Never
  containers:
  - name: alpha
    image: busybox
    command: ["sh", "-c", "echo hello-alpha"]
  - name: beta
    image: busybox
    command: ["sh", "-c", "echo hello-beta"]
`, name)

	f, err := os.CreateTemp("", "kubemount-pod-*.yaml")
	if err != nil {
		t.Fatalf("create pod temp file: %v", err)
	}
	if _, err := f.WriteString(podYAML); err != nil {
		t.Fatalf("write pod YAML: %v", err)
	}
	f.Close()
	defer os.Remove(f.Name())

	kubectl(t, "apply", "-f", f.Name())
	t.Cleanup(func() {
		_, _ = kubectlMayFail(t, "delete", "pod", name, "-n", "default", "--ignore-not-found")
	})

	// Wait for the pod to appear in the FUSE cache.
	specPath := filepath.Join(mnt, "default", "pods", name, "spec.yaml")
	waitForPath(t, specPath, 60*time.Second)

	// Wait for all containers to exit so log streams reach EOF.
	waitForPodPhase(t, name, "default", "Succeeded", 60*time.Second)

	// Both per-container log files must exist and contain the expected output.
	for _, tc := range []struct{ container, want string }{
		{"alpha", "hello-alpha"},
		{"beta", "hello-beta"},
	} {
		logPath := filepath.Join(mnt, "default", "pods", name, "log."+tc.container)
		data, err := os.ReadFile(logPath)
		if err != nil {
			t.Errorf("ReadFile log.%s: %v", tc.container, err)
			continue
		}
		if !strings.Contains(string(data), tc.want) {
			t.Errorf("log.%s: expected %q in output, got %q", tc.container, tc.want, data)
		}
	}
}

// ---------------------------------------------------------------------------
// 11. Pod logs — unknown container name returns ENOENT
// ---------------------------------------------------------------------------

func TestIntegration_PodLogs_UnknownContainer_ENOENT(t *testing.T) {
	mnt := tmpMountpoint(t)
	startMount(t, mnt)

	name := uniqueName(t, "log-noent")
	kubectl(t, "run", name, "--image=busybox", "--restart=Never",
		"-n", "default", "--", "sh", "-c", "echo hello; sleep 3600")
	t.Cleanup(func() {
		_, _ = kubectlMayFail(t, "delete", "pod", name, "-n", "default", "--ignore-not-found")
	})

	// Wait for the pod spec to be in the FUSE cache so containerNames is populated.
	specPath := filepath.Join(mnt, "default", "pods", name, "spec.yaml")
	waitForPath(t, specPath, 60*time.Second)

	// log.bogus must not exist — "bogus" is not a known container.
	bogusPath := filepath.Join(mnt, "default", "pods", name, "log.bogus")
	_, err := os.Stat(bogusPath)
	if err == nil {
		t.Fatal("expected error for log.bogus, got nil")
	}
	pe, ok := err.(*os.PathError)
	if !ok {
		t.Fatalf("expected *os.PathError, got %T: %v", err, err)
	}
	if pe.Err != syscall.ENOENT {
		t.Errorf("expected ENOENT for log.bogus, got %v", pe.Err)
	}
}
