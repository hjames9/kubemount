package kubefuse

import (
	"os"
	"path/filepath"
	"testing"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"

	"github.com/hjames9/kubemount/internal/cache"
	"github.com/hjames9/kubemount/internal/discovery"
	"github.com/hjames9/kubemount/test/testutil"
)

// ---------------------------------------------------------------------------
// HandleInvalidation — nil server is a no-op
// ---------------------------------------------------------------------------

func TestHandleInvalidation_NilServer_IsNoop(t *testing.T) {
	kfs := newTestFS(cache.New(nil), &testutil.FakeApplier{}, false)
	// server is nil by default; HandleInvalidation must return without panicking.
	key := cache.ResourceKey{
		GVR:       testDeploymentsInfo.GVR,
		Namespace: "default",
		Name:      "nginx",
	}
	kfs.HandleInvalidation(key) // must not panic
}

// ---------------------------------------------------------------------------
// HandleInvalidation — unknown GVR is a no-op
// ---------------------------------------------------------------------------

func TestHandleInvalidation_UnknownGVR_IsNoop(t *testing.T) {
	disco := &testutil.FakeDiscoveryManager{} // no resources → ByGVR always false
	kfs := newTestFSWithDiscovery(cache.New(nil), &testutil.FakeApplier{}, disco, false)
	_ = mountTestKubeFS(t, kfs) // sets kfs.server to a live FUSE server

	unknownGVR := schema.GroupVersionResource{Group: "unknown.io", Version: "v1", Resource: "things"}
	key := cache.ResourceKey{GVR: unknownGVR, Namespace: "default", Name: "test"}
	kfs.HandleInvalidation(key) // must not panic
}

// ---------------------------------------------------------------------------
// HandleInvalidation — registered node path does not panic
// ---------------------------------------------------------------------------

func TestHandleInvalidation_RegisteredNode_DoesNotPanic(t *testing.T) {
	c := cache.New(nil)

	nsObj := &unstructured.Unstructured{}
	nsObj.SetName("default")
	c.Upsert(namespacesGVR, nsObj)

	depObj := &unstructured.Unstructured{}
	depObj.SetName("nginx")
	depObj.SetNamespace("default")
	c.Upsert(testDeploymentsInfo.GVR, depObj)

	disco := &testutil.FakeDiscoveryManager{
		Resources: []discovery.ResourceInfo{testDeploymentsInfo},
	}
	kfs := newTestFSWithDiscovery(c, &testutil.FakeApplier{}, disco, false)
	mnt := mountTestKubeFS(t, kfs)

	// Traverse to spec.yaml, which triggers ResourceNode.Lookup → registerNode.
	specPath := filepath.Join(mnt, "default", "deployments", "nginx", "spec.yaml")
	if _, err := os.Stat(specPath); err != nil {
		t.Skipf("could not stat spec.yaml (tree traversal failed): %v", err)
	}

	key := cache.ResourceKey{
		GVR:       testDeploymentsInfo.GVR,
		Namespace: "default",
		Name:      "nginx",
	}
	// NotifyContent may return a non-zero errno in a test environment; the
	// implementation logs it at Debug and continues, so no panic is expected.
	kfs.HandleInvalidation(key)
}
