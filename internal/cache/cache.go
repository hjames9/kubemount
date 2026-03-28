package cache

import (
	"sync"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

// InvalidationCallback is called by the cache whenever an entry is mutated
// (upserted or deleted). It is invoked from the goroutine performing the
// mutation and must not block.
type InvalidationCallback func(key ResourceKey)

// Cache is an in-process store for Kubernetes objects, keyed by
// (GVR, namespace, name). It pre-renders and caches YAML bytes for fast reads.
type Cache interface {
	// Upsert adds or replaces a resource. Returns true if the resource was new
	// or its resourceVersion changed (i.e. the data changed).
	Upsert(gvr schema.GroupVersionResource, obj *unstructured.Unstructured) bool

	// Delete removes a resource and fires invalidation callbacks.
	Delete(key ResourceKey)

	// Get retrieves a cached resource. Returns false if not found.
	Get(key ResourceKey) (*CachedResource, bool)

	// List returns all cached resources for the given GVR and namespace.
	// For cluster-scoped resources pass namespace = "".
	List(gvr schema.GroupVersionResource, namespace string) []*CachedResource

	// ListNamespaces returns the distinct set of namespaces that contain at
	// least one cached resource of the given GVR.
	ListNamespaces(gvr schema.GroupVersionResource) []string

	// RegisterInvalidationCallback registers a function that is called after
	// every Upsert and Delete. Multiple callbacks may be registered.
	RegisterInvalidationCallback(cb InvalidationCallback)

	// SpecYAML returns the rendered spec YAML for the resource. The YAML is
	// computed lazily and cached until the resourceVersion changes.
	SpecYAML(key ResourceKey) ([]byte, error)

	// StatusYAML returns the rendered status YAML for the resource.
	StatusYAML(key ResourceKey) ([]byte, error)
}

// resourceCache is the production implementation of Cache.
//
// Thread-safety model:
//   - c.mu guards the entries map and callback slice.
//   - Each CachedResource has its own mutex guarding YAML rendering.
type resourceCache struct {
	mu sync.RWMutex
	// entries[gvr][namespace+"/"+name] = *CachedResource
	entries  map[schema.GroupVersionResource]map[string]*CachedResource
	renderer YAMLRenderer

	cbMu sync.RWMutex
	cbs  []InvalidationCallback
}

// New creates a new Cache. If renderer is nil, the default YAML renderer is used.
func New(renderer YAMLRenderer) Cache {
	if renderer == nil {
		renderer = NewYAMLRenderer()
	}
	return &resourceCache{
		entries:  make(map[schema.GroupVersionResource]map[string]*CachedResource),
		renderer: renderer,
	}
}

func (c *resourceCache) Upsert(gvr schema.GroupVersionResource, obj *unstructured.Unstructured) bool {
	key := ResourceKey{
		GVR:       gvr,
		Namespace: obj.GetNamespace(),
		Name:      obj.GetName(),
	}
	ek := entryKey(key.Namespace, key.Name)
	newVersion := obj.GetResourceVersion()

	c.mu.Lock()
	shard, ok := c.entries[gvr]
	if !ok {
		shard = make(map[string]*CachedResource)
		c.entries[gvr] = shard
	}

	existing, exists := shard[ek]
	changed := !exists || existing.ResourceVersion != newVersion

	if changed {
		entry := newCachedResource(obj)
		shard[ek] = entry
	}
	c.mu.Unlock()

	if changed {
		c.fireCallbacks(key)
	}
	return changed
}

func (c *resourceCache) Delete(key ResourceKey) {
	ek := entryKey(key.Namespace, key.Name)

	c.mu.Lock()
	shard, ok := c.entries[key.GVR]
	if ok {
		delete(shard, ek)
		if len(shard) == 0 {
			delete(c.entries, key.GVR)
		}
	}
	c.mu.Unlock()

	c.fireCallbacks(key)
}

func (c *resourceCache) Get(key ResourceKey) (*CachedResource, bool) {
	ek := entryKey(key.Namespace, key.Name)

	c.mu.RLock()
	defer c.mu.RUnlock()

	shard, ok := c.entries[key.GVR]
	if !ok {
		return nil, false
	}
	entry, ok := shard[ek]
	return entry, ok
}

func (c *resourceCache) List(gvr schema.GroupVersionResource, namespace string) []*CachedResource {
	c.mu.RLock()
	defer c.mu.RUnlock()

	shard, ok := c.entries[gvr]
	if !ok {
		return nil
	}

	out := make([]*CachedResource, 0, len(shard))
	for ek, entry := range shard {
		// Filter by namespace if requested.
		if namespace != "" {
			// The entry key is "namespace/name" for namespaced resources.
			prefix := namespace + "/"
			if len(ek) <= len(prefix) || ek[:len(prefix)] != prefix {
				continue
			}
		} else {
			// namespace=="" means cluster-scoped: exclude any entry that contains "/"
			hasNS := false
			for _, ch := range ek {
				if ch == '/' {
					hasNS = true
					break
				}
			}
			if hasNS {
				continue
			}
		}
		out = append(out, entry)
	}
	return out
}

func (c *resourceCache) ListNamespaces(gvr schema.GroupVersionResource) []string {
	c.mu.RLock()
	defer c.mu.RUnlock()

	shard, ok := c.entries[gvr]
	if !ok {
		return nil
	}

	seen := make(map[string]struct{})
	for ek := range shard {
		for i, ch := range ek {
			if ch == '/' {
				seen[ek[:i]] = struct{}{}
				break
			}
		}
	}

	out := make([]string, 0, len(seen))
	for ns := range seen {
		out = append(out, ns)
	}
	return out
}

func (c *resourceCache) RegisterInvalidationCallback(cb InvalidationCallback) {
	c.cbMu.Lock()
	c.cbs = append(c.cbs, cb)
	c.cbMu.Unlock()
}

func (c *resourceCache) SpecYAML(key ResourceKey) ([]byte, error) {
	entry, ok := c.Get(key)
	if !ok {
		return nil, nil // resource not in cache; caller treats size=0
	}
	return entry.getOrRenderSpec(c.renderer)
}

func (c *resourceCache) StatusYAML(key ResourceKey) ([]byte, error) {
	entry, ok := c.Get(key)
	if !ok {
		return nil, nil
	}
	return entry.getOrRenderStatus(c.renderer)
}

func (c *resourceCache) fireCallbacks(key ResourceKey) {
	c.cbMu.RLock()
	cbs := c.cbs
	c.cbMu.RUnlock()
	for _, cb := range cbs {
		cb(key)
	}
}
