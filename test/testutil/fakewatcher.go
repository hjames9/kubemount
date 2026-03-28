package testutil

import (
	"context"
	"sync"

	"k8s.io/apimachinery/pkg/runtime/schema"

	"github.com/hjames9/kubemount/internal/discovery"
	"github.com/hjames9/kubemount/internal/watch"
)

// FakeWatcher is a test double for watch.Manager. It records all calls for
// later assertion.
type FakeWatcher struct {
	mu          sync.Mutex
	started     bool
	AddedGVRs   []discovery.ResourceInfo
	RemovedGVRs []schema.GroupVersionResource
	SyncedVal   bool
}

var _ watch.Manager = (*FakeWatcher)(nil)

func (fw *FakeWatcher) Start(_ context.Context) {
	fw.mu.Lock()
	fw.started = true
	fw.mu.Unlock()
}

func (fw *FakeWatcher) AddGVR(info discovery.ResourceInfo) {
	fw.mu.Lock()
	fw.AddedGVRs = append(fw.AddedGVRs, info)
	fw.mu.Unlock()
}

func (fw *FakeWatcher) RemoveGVR(gvr schema.GroupVersionResource) {
	fw.mu.Lock()
	fw.RemovedGVRs = append(fw.RemovedGVRs, gvr)
	fw.mu.Unlock()
}

func (fw *FakeWatcher) Synced() bool {
	fw.mu.Lock()
	defer fw.mu.Unlock()
	return fw.SyncedVal
}

func (fw *FakeWatcher) WatchDiscovery(_ <-chan discovery.ChangeEvent) {}

// Started reports whether Start was called.
func (fw *FakeWatcher) WasStarted() bool {
	fw.mu.Lock()
	defer fw.mu.Unlock()
	return fw.started
}
