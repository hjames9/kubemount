package cache

import (
	"errors"
	"testing"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

var entryTestGVR = schema.GroupVersionResource{Group: "apps", Version: "v1", Resource: "deployments"}

// ---------------------------------------------------------------------------
// ResourceKey.String
// ---------------------------------------------------------------------------

func TestResourceKey_String_Namespaced(t *testing.T) {
	k := ResourceKey{GVR: entryTestGVR, Namespace: "default", Name: "nginx"}
	got := k.String()
	// schema.GroupVersionResource.String() = "apps/v1, Resource=deployments"
	want := "apps/v1, Resource=deployments/default/nginx"
	if got != want {
		t.Errorf("String() = %q, want %q", got, want)
	}
}

func TestResourceKey_String_ClusterScoped(t *testing.T) {
	gvr := schema.GroupVersionResource{Group: "", Version: "v1", Resource: "nodes"}
	k := ResourceKey{GVR: gvr, Name: "worker-1"}
	got := k.String()
	// Cluster-scoped: no namespace segment in the output.
	want := "/v1, Resource=nodes/worker-1"
	if got != want {
		t.Errorf("String() = %q, want %q", got, want)
	}
}

// ---------------------------------------------------------------------------
// entryKey
// ---------------------------------------------------------------------------

func TestEntryKey_WithNamespace(t *testing.T) {
	if got, want := entryKey("default", "nginx"), "default/nginx"; got != want {
		t.Errorf("entryKey(ns, name) = %q, want %q", got, want)
	}
}

func TestEntryKey_ClusterScoped(t *testing.T) {
	if got, want := entryKey("", "worker-1"), "worker-1"; got != want {
		t.Errorf("entryKey(\"\", name) = %q, want %q", got, want)
	}
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

// countingRenderer records how many times each method is called.
type countingRenderer struct {
	specCalls   int
	statusCalls int
}

func (r *countingRenderer) RenderSpec(obj *unstructured.Unstructured) ([]byte, error) {
	r.specCalls++
	return []byte("spec: {}"), nil
}

func (r *countingRenderer) RenderStatus(obj *unstructured.Unstructured) ([]byte, error) {
	r.statusCalls++
	return []byte("status: {}"), nil
}

func newEntry() *CachedResource {
	u := &unstructured.Unstructured{}
	u.SetName("nginx")
	u.SetResourceVersion("1")
	return newCachedResource(u)
}

// ---------------------------------------------------------------------------
// getOrRenderSpec — lazy caching
// ---------------------------------------------------------------------------

func TestGetOrRenderSpec_RendersOnce(t *testing.T) {
	r := &countingRenderer{}
	e := newEntry()

	if _, err := e.getOrRenderSpec(r); err != nil {
		t.Fatalf("first getOrRenderSpec: %v", err)
	}
	if _, err := e.getOrRenderSpec(r); err != nil {
		t.Fatalf("second getOrRenderSpec: %v", err)
	}

	if r.specCalls != 1 {
		t.Errorf("RenderSpec called %d times, want 1 (second call should hit cache)", r.specCalls)
	}
}

func TestGetOrRenderSpec_RendersAgainAfterInvalidation(t *testing.T) {
	r := &countingRenderer{}
	e := newEntry()

	if _, err := e.getOrRenderSpec(r); err != nil {
		t.Fatalf("first getOrRenderSpec: %v", err)
	}
	e.invalidateYAML()
	if _, err := e.getOrRenderSpec(r); err != nil {
		t.Fatalf("second getOrRenderSpec after invalidation: %v", err)
	}

	if r.specCalls != 2 {
		t.Errorf("RenderSpec called %d times, want 2 (invalidation should force re-render)", r.specCalls)
	}
}

func TestGetOrRenderSpec_PropagatesRendererError(t *testing.T) {
	boom := errors.New("render failed")
	bad := &errRenderer{err: boom}
	e := newEntry()

	_, err := e.getOrRenderSpec(bad)
	if !errors.Is(err, boom) {
		t.Errorf("expected render error to propagate, got %v", err)
	}
}

// ---------------------------------------------------------------------------
// getOrRenderStatus — lazy caching
// ---------------------------------------------------------------------------

func TestGetOrRenderStatus_RendersOnce(t *testing.T) {
	r := &countingRenderer{}
	e := newEntry()

	if _, err := e.getOrRenderStatus(r); err != nil {
		t.Fatalf("first getOrRenderStatus: %v", err)
	}
	if _, err := e.getOrRenderStatus(r); err != nil {
		t.Fatalf("second getOrRenderStatus: %v", err)
	}

	if r.statusCalls != 1 {
		t.Errorf("RenderStatus called %d times, want 1 (second call should hit cache)", r.statusCalls)
	}
}

func TestGetOrRenderStatus_RendersAgainAfterInvalidation(t *testing.T) {
	r := &countingRenderer{}
	e := newEntry()

	if _, err := e.getOrRenderStatus(r); err != nil {
		t.Fatalf("first getOrRenderStatus: %v", err)
	}
	e.invalidateYAML()
	if _, err := e.getOrRenderStatus(r); err != nil {
		t.Fatalf("second getOrRenderStatus after invalidation: %v", err)
	}

	if r.statusCalls != 2 {
		t.Errorf("RenderStatus called %d times, want 2 (invalidation should force re-render)", r.statusCalls)
	}
}

// ---------------------------------------------------------------------------
// invalidateYAML — clears both fields
// ---------------------------------------------------------------------------

func TestInvalidateYAML_ClearsBothFields(t *testing.T) {
	r := &countingRenderer{}
	e := newEntry()

	// Populate both caches.
	if _, err := e.getOrRenderSpec(r); err != nil {
		t.Fatalf("getOrRenderSpec: %v", err)
	}
	if _, err := e.getOrRenderStatus(r); err != nil {
		t.Fatalf("getOrRenderStatus: %v", err)
	}

	e.invalidateYAML()

	e.mu.Lock()
	specNil := e.specYAML == nil
	statusNil := e.statusYAML == nil
	e.mu.Unlock()

	if !specNil {
		t.Error("expected specYAML to be nil after invalidation")
	}
	if !statusNil {
		t.Error("expected statusYAML to be nil after invalidation")
	}
}

// ---------------------------------------------------------------------------
// errRenderer — always returns an error, used in error-propagation tests.
// ---------------------------------------------------------------------------

type errRenderer struct{ err error }

func (r *errRenderer) RenderSpec(*unstructured.Unstructured) ([]byte, error)   { return nil, r.err }
func (r *errRenderer) RenderStatus(*unstructured.Unstructured) ([]byte, error) { return nil, r.err }
