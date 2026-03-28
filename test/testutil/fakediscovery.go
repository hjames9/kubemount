package testutil

import (
	"context"
	"sync"

	"k8s.io/apimachinery/pkg/runtime/schema"

	"github.com/hjames9/kubemount/internal/discovery"
)

// FakeDiscoveryManager is a test double for discovery.Manager.
// Inject Resources directly and call SendEvent to simulate CRD installs or
// removals without a real API server.
type FakeDiscoveryManager struct {
	// Resources is the set of resources returned by AllResources, ByGVR, and
	// ByDirName. Mutate it between test steps to simulate re-discovery.
	Resources []discovery.ResourceInfo

	// StartErr, if non-nil, is returned by Start.
	StartErr error

	mu   sync.Mutex
	subs []chan discovery.ChangeEvent
}

var _ discovery.Manager = (*FakeDiscoveryManager)(nil)

func (f *FakeDiscoveryManager) Start(_ context.Context) error {
	return f.StartErr
}

func (f *FakeDiscoveryManager) AllResources() []discovery.ResourceInfo {
	out := make([]discovery.ResourceInfo, len(f.Resources))
	copy(out, f.Resources)
	return out
}

func (f *FakeDiscoveryManager) ByGVR(gvr schema.GroupVersionResource) (discovery.ResourceInfo, bool) {
	for _, ri := range f.Resources {
		if ri.GVR == gvr {
			return ri, true
		}
	}
	return discovery.ResourceInfo{}, false
}

func (f *FakeDiscoveryManager) ByDirName(dirName string, namespaced bool) (discovery.ResourceInfo, bool) {
	for _, ri := range f.Resources {
		if ri.DirName == dirName && ri.Namespaced == namespaced {
			return ri, true
		}
	}
	return discovery.ResourceInfo{}, false
}

// Subscribe returns a new buffered channel that will receive ChangeEvents sent
// via SendEvent.
func (f *FakeDiscoveryManager) Subscribe() <-chan discovery.ChangeEvent {
	ch := make(chan discovery.ChangeEvent, 16)
	f.mu.Lock()
	f.subs = append(f.subs, ch)
	f.mu.Unlock()
	return ch
}

// SendEvent broadcasts a ChangeEvent to all current subscribers. This is the
// primary test helper for simulating CRD installs/removals.
func (f *FakeDiscoveryManager) SendEvent(ev discovery.ChangeEvent) {
	f.mu.Lock()
	subs := make([]chan discovery.ChangeEvent, len(f.subs))
	copy(subs, f.subs)
	f.mu.Unlock()

	for _, ch := range subs {
		select {
		case ch <- ev:
		default:
		}
	}
}
