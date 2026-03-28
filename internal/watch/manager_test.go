package watch

import (
	"context"
	"io"
	"log/slog"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	toolscache "k8s.io/client-go/tools/cache"

	"github.com/hjames9/kubemount/internal/cache"
	"github.com/hjames9/kubemount/internal/discovery"
)

// silentLogger discards all log output so tests stay quiet.
func silentLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

// makeObj builds a minimal unstructured object for test injection.
func makeObj(ns, name, rv string) *unstructured.Unstructured {
	u := &unstructured.Unstructured{}
	u.SetNamespace(ns)
	u.SetName(name)
	u.SetResourceVersion(rv)
	return u
}

// makeInfo builds a discovery.ResourceInfo for a given GVR.
func makeInfo(group, version, resource string, namespaced bool) discovery.ResourceInfo {
	return discovery.ResourceInfo{
		GVR:        schema.GroupVersionResource{Group: group, Version: version, Resource: resource},
		Namespaced: namespaced,
		DirName:    resource,
	}
}

// newFakeDynamicClient returns a fake dynamic client pre-registered for the
// given GVR so that the informer factory can issue List/Watch calls.
func newFakeDynamicClient(gvr schema.GroupVersionResource) *dynamicfake.FakeDynamicClient {
	scheme := runtime.NewScheme()
	listKind := map[schema.GroupVersionResource]string{
		gvr: gvr.Resource + "List",
	}
	return dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKind)
}

// newStartedManager creates a watchManager wired to the given dynamic client
// and starts it with a background context.
func newStartedManager(t *testing.T, dynClient *dynamicfake.FakeDynamicClient, c cache.Cache) *watchManager {
	t.Helper()
	m := New(dynClient, c, "", silentLogger()).(*watchManager)
	ctx, cancel := context.WithCancel(context.Background())
	m.Start(ctx)
	t.Cleanup(cancel)
	return m
}

// ---------------------------------------------------------------------------
// Event handler tests — exercise makeEventHandler directly without real informers
// ---------------------------------------------------------------------------

func TestWatchManager_AddedEvent_UpsertsCacheEntry(t *testing.T) {
	c := cache.New(nil)
	gvr := schema.GroupVersionResource{Group: "apps", Version: "v1", Resource: "deployments"}
	m := New(nil, c, "", silentLogger()).(*watchManager)

	handler := m.makeEventHandler(gvr)
	obj := makeObj("default", "nginx", "1")
	handler.OnAdd(obj, false)

	key := cache.ResourceKey{GVR: gvr, Namespace: "default", Name: "nginx"}
	if _, ok := c.Get(key); !ok {
		t.Error("expected object to be in cache after AddFunc, but Get returned not-found")
	}
}

func TestWatchManager_ModifiedEvent_UpdatesExistingEntry(t *testing.T) {
	c := cache.New(nil)
	gvr := schema.GroupVersionResource{Group: "apps", Version: "v1", Resource: "deployments"}
	m := New(nil, c, "", silentLogger()).(*watchManager)

	handler := m.makeEventHandler(gvr)
	old := makeObj("default", "nginx", "1")
	handler.OnAdd(old, false)

	newObj := makeObj("default", "nginx", "2")
	handler.OnUpdate(old, newObj)

	key := cache.ResourceKey{GVR: gvr, Namespace: "default", Name: "nginx"}
	cr, ok := c.Get(key)
	if !ok {
		t.Fatal("object not found in cache after UpdateFunc")
	}
	if cr.ResourceVersion != "2" {
		t.Errorf("ResourceVersion = %q, want %q", cr.ResourceVersion, "2")
	}
}

func TestWatchManager_DeletedEvent_RemovesCacheEntry(t *testing.T) {
	c := cache.New(nil)
	gvr := schema.GroupVersionResource{Group: "apps", Version: "v1", Resource: "deployments"}
	m := New(nil, c, "", silentLogger()).(*watchManager)

	handler := m.makeEventHandler(gvr)
	obj := makeObj("default", "nginx", "1")
	handler.OnAdd(obj, false)
	handler.OnDelete(obj)

	key := cache.ResourceKey{GVR: gvr, Namespace: "default", Name: "nginx"}
	if _, ok := c.Get(key); ok {
		t.Error("expected object to be removed from cache after DeleteFunc")
	}
}

func TestWatchManager_DeletedFinalStateUnknown_RemovesCacheEntry(t *testing.T) {
	c := cache.New(nil)
	gvr := schema.GroupVersionResource{Group: "", Version: "v1", Resource: "pods"}
	m := New(nil, c, "", silentLogger()).(*watchManager)

	handler := m.makeEventHandler(gvr)
	obj := makeObj("kube-system", "coredns", "3")
	handler.OnAdd(obj, false)

	// Wrap in DeletedFinalStateUnknown as the informer sometimes does.
	tombstone := toolscache.DeletedFinalStateUnknown{Key: "kube-system/coredns", Obj: obj}
	handler.OnDelete(tombstone)

	key := cache.ResourceKey{GVR: gvr, Namespace: "kube-system", Name: "coredns"}
	if _, ok := c.Get(key); ok {
		t.Error("expected object to be removed from cache after tombstone delete")
	}
}

// ---------------------------------------------------------------------------
// Structural tests — AddGVR / RemoveGVR / Synced
// ---------------------------------------------------------------------------

func TestWatchManager_AddGVR_StartsNewInformer(t *testing.T) {
	gvr := schema.GroupVersionResource{Group: "apps", Version: "v1", Resource: "deployments"}
	dynClient := newFakeDynamicClient(gvr)
	m := newStartedManager(t, dynClient, cache.New(nil))

	m.AddGVR(makeInfo("apps", "v1", "deployments", true))

	m.mu.Lock()
	_, ok := m.informers[gvr]
	m.mu.Unlock()

	if !ok {
		t.Error("expected informers map to contain the GVR after AddGVR")
	}
}

func TestWatchManager_RemoveGVR_StopsInformer(t *testing.T) {
	gvr := schema.GroupVersionResource{Group: "apps", Version: "v1", Resource: "deployments"}
	dynClient := newFakeDynamicClient(gvr)
	m := newStartedManager(t, dynClient, cache.New(nil))

	m.AddGVR(makeInfo("apps", "v1", "deployments", true))
	m.RemoveGVR(gvr)

	m.mu.Lock()
	_, ok := m.informers[gvr]
	m.mu.Unlock()

	if ok {
		t.Error("expected informers map to not contain the GVR after RemoveGVR")
	}
}

func TestWatchManager_Synced_FalseBeforeInitialList_TrueAfter(t *testing.T) {
	gvr := schema.GroupVersionResource{Group: "apps", Version: "v1", Resource: "deployments"}
	dynClient := newFakeDynamicClient(gvr)
	m := newStartedManager(t, dynClient, cache.New(nil))

	// No informers → Synced() is vacuously true.
	if !m.Synced() {
		t.Error("Synced() = false with no informers, want true")
	}

	m.AddGVR(makeInfo("apps", "v1", "deployments", true))

	// Poll until the informer has completed its initial list with the fake client.
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if m.Synced() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Error("timed out waiting for Synced() to become true after AddGVR")
}

// ---------------------------------------------------------------------------
// WatchDiscovery — goroutine reacts to discovery change events
// ---------------------------------------------------------------------------

func TestWatchDiscovery_AddedEvent_StartsInformer(t *testing.T) {
	gvr := schema.GroupVersionResource{Group: "apps", Version: "v1", Resource: "deployments"}
	dynClient := newFakeDynamicClient(gvr)
	m := newStartedManager(t, dynClient, cache.New(nil))

	ch := make(chan discovery.ChangeEvent, 1)
	m.WatchDiscovery(ch)

	ch <- discovery.ChangeEvent{
		Added: []discovery.ResourceInfo{makeInfo("apps", "v1", "deployments", true)},
	}

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		m.mu.Lock()
		_, ok := m.informers[gvr]
		m.mu.Unlock()
		if ok {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Error("expected informer to be registered after WatchDiscovery add event")
}

func TestWatchDiscovery_RemovedEvent_StopsInformer(t *testing.T) {
	gvr := schema.GroupVersionResource{Group: "apps", Version: "v1", Resource: "deployments"}
	dynClient := newFakeDynamicClient(gvr)
	m := newStartedManager(t, dynClient, cache.New(nil))

	// Register the informer directly first.
	m.AddGVR(makeInfo("apps", "v1", "deployments", true))

	ch := make(chan discovery.ChangeEvent, 1)
	m.WatchDiscovery(ch)

	ch <- discovery.ChangeEvent{
		Removed: []discovery.ResourceInfo{makeInfo("apps", "v1", "deployments", true)},
	}

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		m.mu.Lock()
		_, ok := m.informers[gvr]
		m.mu.Unlock()
		if !ok {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Error("expected informer to be removed after WatchDiscovery remove event")
}

func TestWatchManager_AddGVR_BeforeStart_IsIgnored(t *testing.T) {
	gvr := schema.GroupVersionResource{Group: "apps", Version: "v1", Resource: "deployments"}
	// Do NOT call Start.
	m := New(nil, cache.New(nil), "", silentLogger()).(*watchManager)
	m.AddGVR(makeInfo("apps", "v1", "deployments", true))

	m.mu.Lock()
	_, ok := m.informers[gvr]
	m.mu.Unlock()

	if ok {
		t.Error("AddGVR before Start should be a no-op, but informer was registered")
	}
}
