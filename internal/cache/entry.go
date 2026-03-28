package cache

import (
	"fmt"
	"sync"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

// ResourceKey uniquely identifies a cached Kubernetes resource.
// For cluster-scoped resources, Namespace is the empty string.
type ResourceKey struct {
	GVR       schema.GroupVersionResource
	Namespace string
	Name      string
}

// String returns a human-readable representation for logging.
func (k ResourceKey) String() string {
	if k.Namespace != "" {
		return fmt.Sprintf("%s/%s/%s", k.GVR, k.Namespace, k.Name)
	}
	return fmt.Sprintf("%s/%s", k.GVR, k.Name)
}

// entryKey returns the map key for (namespace, name) within a single GVR shard.
func entryKey(namespace, name string) string {
	if namespace != "" {
		return namespace + "/" + name
	}
	return name
}

// CachedResource holds a Kubernetes object together with pre-rendered YAML.
// The YAML fields are lazily populated and invalidated when the object changes.
type CachedResource struct {
	Object          *unstructured.Unstructured
	ResourceVersion string

	mu         sync.Mutex
	specYAML   []byte // nil = not yet rendered or invalidated
	statusYAML []byte // nil = not yet rendered or invalidated
}

// newCachedResource wraps an unstructured object in a CachedResource.
func newCachedResource(obj *unstructured.Unstructured) *CachedResource {
	return &CachedResource{
		Object:          obj,
		ResourceVersion: obj.GetResourceVersion(),
	}
}

// invalidateYAML clears the cached YAML bytes so they are re-rendered on the
// next SpecYAML / StatusYAML call. Must be called whenever the underlying
// object changes.
func (r *CachedResource) invalidateYAML() {
	r.mu.Lock()
	r.specYAML = nil
	r.statusYAML = nil
	r.mu.Unlock()
}

// getOrRenderSpec returns the cached spec YAML, rendering it first if needed.
func (r *CachedResource) getOrRenderSpec(renderer YAMLRenderer) ([]byte, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.specYAML != nil {
		return r.specYAML, nil
	}
	data, err := renderer.RenderSpec(r.Object)
	if err != nil {
		return nil, err
	}
	r.specYAML = data
	return data, nil
}

// getOrRenderStatus returns the cached status YAML, rendering it first if needed.
func (r *CachedResource) getOrRenderStatus(renderer YAMLRenderer) ([]byte, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.statusYAML != nil {
		return r.statusYAML, nil
	}
	data, err := renderer.RenderStatus(r.Object)
	if err != nil {
		return nil, err
	}
	r.statusYAML = data
	return data, nil
}
