package testutil

import (
	"sync"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"

	"github.com/hjames9/kubemount/internal/cache"
)

// FakeCache is a test double for cache.Cache. Inject Specs and Statuses with
// pre-rendered YAML; populate Entries to control List results; set Namespaces
// to control ListNamespaces results.
type FakeCache struct {
	// Specs and Statuses hold pre-rendered YAML keyed by ResourceKey.
	Specs    map[cache.ResourceKey][]byte
	Statuses map[cache.ResourceKey][]byte

	// Entries holds the objects returned by List, keyed by "gvr:namespace".
	Entries map[string][]*cache.CachedResource

	// NamespacesByGVR holds the namespaces returned by ListNamespaces.
	NamespacesByGVR map[schema.GroupVersionResource][]string

	// UpsertCalls records every call to Upsert.
	UpsertCalls []UpsertCall

	// DeleteCalls records every call to Delete.
	DeleteCalls []cache.ResourceKey

	// UpsertChanged is returned by every Upsert call.
	UpsertChanged bool

	mu  sync.Mutex
	cbs []cache.InvalidationCallback
}

// UpsertCall records one call to FakeCache.Upsert.
type UpsertCall struct {
	GVR schema.GroupVersionResource
	Obj *unstructured.Unstructured
}

var _ cache.Cache = (*FakeCache)(nil)

// NewFakeCache returns a zero-value FakeCache with maps initialised.
func NewFakeCache() *FakeCache {
	return &FakeCache{
		Specs:           make(map[cache.ResourceKey][]byte),
		Statuses:        make(map[cache.ResourceKey][]byte),
		Entries:         make(map[string][]*cache.CachedResource),
		NamespacesByGVR: make(map[schema.GroupVersionResource][]string),
	}
}

func (f *FakeCache) Upsert(gvr schema.GroupVersionResource, obj *unstructured.Unstructured) bool {
	f.mu.Lock()
	f.UpsertCalls = append(f.UpsertCalls, UpsertCall{GVR: gvr, Obj: obj})
	changed := f.UpsertChanged
	cbs := append([]cache.InvalidationCallback(nil), f.cbs...)
	f.mu.Unlock()

	if changed {
		key := cache.ResourceKey{GVR: gvr, Namespace: obj.GetNamespace(), Name: obj.GetName()}
		for _, cb := range cbs {
			cb(key)
		}
	}
	return changed
}

func (f *FakeCache) Delete(key cache.ResourceKey) {
	f.mu.Lock()
	f.DeleteCalls = append(f.DeleteCalls, key)
	cbs := append([]cache.InvalidationCallback(nil), f.cbs...)
	f.mu.Unlock()

	for _, cb := range cbs {
		cb(key)
	}
}

func (f *FakeCache) Get(key cache.ResourceKey) (*cache.CachedResource, bool) {
	// Not needed for current tests; return not-found.
	return nil, false
}

func (f *FakeCache) List(gvr schema.GroupVersionResource, namespace string) []*cache.CachedResource {
	f.mu.Lock()
	defer f.mu.Unlock()
	k := gvr.String() + ":" + namespace
	return f.Entries[k]
}

func (f *FakeCache) ListNamespaces(gvr schema.GroupVersionResource) []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.NamespacesByGVR[gvr]
}

func (f *FakeCache) RegisterInvalidationCallback(cb cache.InvalidationCallback) {
	f.mu.Lock()
	f.cbs = append(f.cbs, cb)
	f.mu.Unlock()
}

func (f *FakeCache) SpecYAML(key cache.ResourceKey) ([]byte, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.Specs[key], nil
}

func (f *FakeCache) StatusYAML(key cache.ResourceKey) ([]byte, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.Statuses[key], nil
}

// TriggerInvalidation calls all registered callbacks with the given key.
// Useful for simulating a cache invalidation event in tests.
func (f *FakeCache) TriggerInvalidation(key cache.ResourceKey) {
	f.mu.Lock()
	cbs := append([]cache.InvalidationCallback(nil), f.cbs...)
	f.mu.Unlock()
	for _, cb := range cbs {
		cb(key)
	}
}

// SetEntries is a convenience helper that sets the result of List(gvr, ns).
func (f *FakeCache) SetEntries(gvr schema.GroupVersionResource, ns string, entries []*cache.CachedResource) {
	f.mu.Lock()
	defer f.mu.Unlock()
	k := gvr.String() + ":" + ns
	f.Entries[k] = entries
}
