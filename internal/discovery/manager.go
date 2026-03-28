package discovery

import (
	"context"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/discovery"

	"github.com/hjames9/kubemount/internal/config"
)

// ResourceInfo describes a single Kubernetes resource type as discovered from
// the API server.
type ResourceInfo struct {
	GVR        schema.GroupVersionResource
	Kind       string
	Namespaced bool
	Verbs      []string
	HasStatus  bool // true if this resource exposes a /status subresource
	ShortNames []string
	// DirName is the filesystem directory name for this resource type. It is
	// the plural name by default, and "<plural>.<group>" if a collision exists.
	DirName string
}

// ChangeEvent is emitted by the Manager when the set of known resource types
// changes (e.g. a CRD is installed or removed).
type ChangeEvent struct {
	Added   []ResourceInfo
	Removed []ResourceInfo
}

// Manager is the source of truth for what resource types exist on the cluster.
type Manager interface {
	// Start runs the initial discovery synchronously, returning only once the
	// first resource list is available. Starts a background re-discovery
	// goroutine if cfg.DiscoveryTTL > 0.
	Start(ctx context.Context) error

	// AllResources returns a snapshot of all currently known resource types.
	AllResources() []ResourceInfo

	// ByGVR looks up a resource by its GroupVersionResource.
	ByGVR(gvr schema.GroupVersionResource) (ResourceInfo, bool)

	// ByDirName looks up a resource by its filesystem directory name within
	// the given scope (namespaced vs cluster-scoped).
	ByDirName(dirName string, namespaced bool) (ResourceInfo, bool)

	// Subscribe returns a channel that receives ChangeEvents when the resource
	// set changes. Each call returns a new independent buffered channel.
	// Events are dropped (with a warning) if the channel is full.
	Subscribe() <-chan ChangeEvent
}

// discoveryManager is the production Manager implementation.
type discoveryManager struct {
	disco  discovery.DiscoveryInterface
	cfg    *config.Config
	logger *slog.Logger

	mu       sync.RWMutex
	byGVR    map[schema.GroupVersionResource]ResourceInfo
	byDir    map[dirKey]ResourceInfo // key=(dirName, namespaced)
	snapshot []ResourceInfo

	subsMu sync.Mutex
	subs   []chan ChangeEvent
}

type dirKey struct {
	name       string
	namespaced bool
}

// NewManager constructs a Manager backed by the given discovery client.
func NewManager(disco discovery.DiscoveryInterface, cfg *config.Config, logger *slog.Logger) Manager {
	if logger == nil {
		logger = slog.Default()
	}
	return &discoveryManager{
		disco:  disco,
		cfg:    cfg,
		logger: logger,
		byGVR:  make(map[schema.GroupVersionResource]ResourceInfo),
		byDir:  make(map[dirKey]ResourceInfo),
	}
}

func (m *discoveryManager) Start(ctx context.Context) error {
	m.logger.Info("starting resource discovery")
	if err := m.runDiscovery(ctx); err != nil {
		return fmt.Errorf("initial discovery failed: %w", err)
	}
	m.logger.Info("resource discovery complete", "resources", len(m.snapshot))

	if m.cfg != nil && m.cfg.DiscoveryTTL > 0 {
		go m.rediscoveryLoop(ctx)
	}
	return nil
}

func (m *discoveryManager) AllResources() []ResourceInfo {
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make([]ResourceInfo, len(m.snapshot))
	copy(out, m.snapshot)
	return out
}

func (m *discoveryManager) ByGVR(gvr schema.GroupVersionResource) (ResourceInfo, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	ri, ok := m.byGVR[gvr]
	return ri, ok
}

func (m *discoveryManager) ByDirName(dirName string, namespaced bool) (ResourceInfo, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	ri, ok := m.byDir[dirKey{name: dirName, namespaced: namespaced}]
	return ri, ok
}

// Subscribe returns a new buffered channel that will receive ChangeEvents when
// the discovered resource set changes. Each caller gets its own channel.
func (m *discoveryManager) Subscribe() <-chan ChangeEvent {
	ch := make(chan ChangeEvent, 16)
	m.subsMu.Lock()
	m.subs = append(m.subs, ch)
	m.subsMu.Unlock()
	return ch
}

// rediscoveryLoop runs in the background, re-discovering resources on every
// DiscoveryTTL tick, computing a diff, and broadcasting any ChangeEvents.
func (m *discoveryManager) rediscoveryLoop(ctx context.Context) {
	ticker := time.NewTicker(m.cfg.DiscoveryTTL)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			m.logger.Debug("re-running resource discovery", "ttl", m.cfg.DiscoveryTTL)
			if err := m.runDiscoveryAndDiff(ctx); err != nil {
				m.logger.Warn("re-discovery failed", "error", err)
			}
		}
	}
}

// runDiscoveryAndDiff runs discovery, computes the diff vs the previous
// snapshot, and broadcasts a ChangeEvent if anything changed.
func (m *discoveryManager) runDiscoveryAndDiff(ctx context.Context) error {
	// Snapshot the old GVR map before re-discovery overwrites it.
	// runDiscovery always creates a fresh map, so the old one is immutable
	// once we read it here and release the lock.
	m.mu.RLock()
	oldByGVR := m.byGVR
	m.mu.RUnlock()

	// Invalidate the mem-cache client (if present) so we fetch fresh data.
	if cached, ok := m.disco.(discovery.CachedDiscoveryInterface); ok {
		cached.Invalidate()
	}

	if err := m.runDiscovery(ctx); err != nil {
		return err
	}

	m.mu.RLock()
	newByGVR := m.byGVR
	m.mu.RUnlock()

	var added, removed []ResourceInfo
	for gvr, ri := range newByGVR {
		if _, existed := oldByGVR[gvr]; !existed {
			added = append(added, ri)
		}
	}
	for gvr, ri := range oldByGVR {
		if _, exists := newByGVR[gvr]; !exists {
			removed = append(removed, ri)
		}
	}

	if len(added) > 0 || len(removed) > 0 {
		m.logger.Info("resource set changed",
			"added", len(added), "removed", len(removed))
		m.broadcast(ChangeEvent{Added: added, Removed: removed})
	}
	return nil
}

// broadcast sends a ChangeEvent to all subscribers. If a subscriber's channel
// is full the event is dropped and a warning is logged.
func (m *discoveryManager) broadcast(ev ChangeEvent) {
	m.subsMu.Lock()
	subs := make([]chan ChangeEvent, len(m.subs))
	copy(subs, m.subs)
	m.subsMu.Unlock()

	for _, ch := range subs {
		select {
		case ch <- ev:
		default:
			m.logger.Warn("discovery subscriber channel full; dropping change event")
		}
	}
}

// runDiscovery fetches the full list of resource types from the API server and
// rebuilds the internal maps.
func (m *discoveryManager) runDiscovery(_ context.Context) error {
	// ServerGroupsAndResources returns one APIResourceList per API group,
	// choosing the preferred (most stable) version for each resource.
	_, resourceLists, err := m.disco.ServerGroupsAndResources()
	if err != nil {
		// Partial failures are common when optional API groups are unavailable.
		// Log and continue with whatever we got.
		if discovery.IsGroupDiscoveryFailedError(err) {
			m.logger.Warn("some API groups failed discovery; proceeding with available groups",
				"error", err)
		} else {
			return err
		}
	}

	resources := make([]ResourceInfo, 0, 256)
	for _, rl := range resourceLists {
		if rl == nil {
			continue
		}
		gv, err := schema.ParseGroupVersion(rl.GroupVersion)
		if err != nil {
			m.logger.Warn("skip unparseable group/version", "groupVersion", rl.GroupVersion)
			continue
		}

		for i := range rl.APIResources {
			ar := &rl.APIResources[i]

			// Skip sub-resources (they contain a "/" in the name, e.g. "pods/log").
			if strings.Contains(ar.Name, "/") {
				continue
			}

			// Skip resources that do not support list+watch. Informers require
			// both verbs; resources like bindings, selfsubjectaccessreviews, and
			// metrics resources only support create or get and would stall the
			// sync indefinitely.
			if !hasVerb(ar.Verbs, "list") || !hasVerb(ar.Verbs, "watch") {
				continue
			}

			gvr := schema.GroupVersionResource{
				Group:    gv.Group,
				Version:  gv.Version,
				Resource: ar.Name,
			}

			ri := ResourceInfo{
				GVR:        gvr,
				Kind:       ar.Kind,
				Namespaced: ar.Namespaced,
				Verbs:      verbsToSlice(ar.Verbs),
				HasStatus:  hasStatusSubresource(rl, ar.Name),
				ShortNames: ar.ShortNames,
			}
			resources = append(resources, ri)
		}
	}

	// Resolve directory name collisions: the highest-priority resource keeps
	// the plain plural name; lower-priority ones get a "<plural>.<group>" suffix.
	resources = resolveDirNames(resources)

	byGVR := make(map[schema.GroupVersionResource]ResourceInfo, len(resources))
	byDir := make(map[dirKey]ResourceInfo, len(resources))
	for _, ri := range resources {
		byGVR[ri.GVR] = ri
		byDir[dirKey{name: ri.DirName, namespaced: ri.Namespaced}] = ri
	}

	m.mu.Lock()
	m.byGVR = byGVR
	m.byDir = byDir
	m.snapshot = resources
	m.mu.Unlock()

	return nil
}

// hasStatusSubresource returns true if the APIResourceList contains a
// "<name>/status" sub-resource entry.
func hasStatusSubresource(rl *metav1.APIResourceList, name string) bool {
	statusName := name + "/status"
	for _, ar := range rl.APIResources {
		if ar.Name == statusName {
			return true
		}
	}
	return false
}

// verbsToSlice converts the metav1.Verbs type to a plain string slice.
func verbsToSlice(verbs metav1.Verbs) []string {
	out := make([]string, len(verbs))
	copy(out, verbs)
	return out
}

// hasVerb reports whether the verb list contains the given verb.
func hasVerb(verbs metav1.Verbs, verb string) bool {
	for _, v := range verbs {
		if v == verb {
			return true
		}
	}
	return false
}
