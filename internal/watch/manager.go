package watch

import (
	"context"
	"log/slog"
	"sync"
	"time"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/dynamic/dynamicinformer"
	toolscache "k8s.io/client-go/tools/cache"

	"github.com/hjames9/kubemount/internal/cache"
	"github.com/hjames9/kubemount/internal/discovery"
)

// defaultResync is the period after which informers re-list all resources even
// without watch events, as a safety net against missed events.
const defaultResync = 30 * time.Minute

// Manager manages per-GVR Kubernetes watch informers and keeps the cache
// up to date from the resulting event stream.
type Manager interface {
	// Start initialises the manager with the given context. Must be called
	// before AddGVR.
	Start(ctx context.Context)

	// AddGVR starts watching a resource type. Safe to call concurrently and
	// after Start. No-op if the GVR is already being watched.
	AddGVR(info discovery.ResourceInfo)

	// RemoveGVR stops watching a resource type and removes it from the manager.
	RemoveGVR(gvr schema.GroupVersionResource)

	// Synced returns true once all registered informers have completed their
	// initial List and are receiving live events.
	Synced() bool

	// WatchDiscovery consumes a ChangeEvent channel and automatically calls
	// AddGVR / RemoveGVR as resource types are added or removed. Must be
	// called after Start.
	WatchDiscovery(ch <-chan discovery.ChangeEvent)
}

type managedInformer struct {
	factory  dynamicinformer.DynamicSharedInformerFactory
	informer toolscache.SharedIndexInformer
	cancel   context.CancelFunc
}

type watchManager struct {
	dynamic   dynamic.Interface
	cache     cache.Cache
	namespace string // empty = all namespaces
	logger    *slog.Logger

	mu        sync.Mutex
	informers map[schema.GroupVersionResource]*managedInformer
	rootCtx   context.Context
}

// New creates a new Manager. namespace restricts watches to a single namespace;
// pass "" to watch all namespaces.
func New(
	dynClient dynamic.Interface,
	c cache.Cache,
	namespace string,
	logger *slog.Logger,
) Manager {
	if logger == nil {
		logger = slog.Default()
	}
	return &watchManager{
		dynamic:   dynClient,
		cache:     c,
		namespace: namespace,
		logger:    logger,
		informers: make(map[schema.GroupVersionResource]*managedInformer),
	}
}

func (m *watchManager) Start(ctx context.Context) {
	m.mu.Lock()
	m.rootCtx = ctx
	m.mu.Unlock()
}

func (m *watchManager) AddGVR(info discovery.ResourceInfo) {
	m.mu.Lock()
	defer m.mu.Unlock()

	if m.rootCtx == nil {
		m.logger.Warn("AddGVR called before Start; ignoring", "gvr", info.GVR)
		return
	}
	if _, exists := m.informers[info.GVR]; exists {
		return
	}

	ctx, cancel := context.WithCancel(m.rootCtx)

	// Create a per-GVR factory. Using individual factories allows each GVR to
	// be started and stopped independently, which is required for Phase 4
	// (dynamic CRD support).
	var factory dynamicinformer.DynamicSharedInformerFactory
	if m.namespace != "" && info.Namespaced {
		factory = dynamicinformer.NewFilteredDynamicSharedInformerFactory(
			m.dynamic, defaultResync, m.namespace, nil,
		)
	} else {
		factory = dynamicinformer.NewDynamicSharedInformerFactory(m.dynamic, defaultResync)
	}

	informer := factory.ForResource(info.GVR).Informer()

	handler := m.makeEventHandler(info.GVR)
	if _, err := informer.AddEventHandler(handler); err != nil {
		m.logger.Warn("failed to add event handler", "gvr", info.GVR, "error", err)
		cancel()
		return
	}

	// Run the informer with reconnect logic in the background.
	// reconnectLoop is the sole caller of informer.Run(); do NOT also call
	// factory.Start() — SharedIndexInformer.Run() may only be called once and
	// a second concurrent call exits immediately, triggering a false restart loop.
	go reconnectLoop(ctx, info.GVR, informer, m.logger)

	m.informers[info.GVR] = &managedInformer{
		factory:  factory,
		informer: informer,
		cancel:   cancel,
	}

	m.logger.Debug("started watch", "gvr", info.GVR)
}

func (m *watchManager) RemoveGVR(gvr schema.GroupVersionResource) {
	m.mu.Lock()
	mi, ok := m.informers[gvr]
	if ok {
		delete(m.informers, gvr)
	}
	m.mu.Unlock()

	if ok {
		mi.cancel()
		m.logger.Debug("stopped watch", "gvr", gvr)
	}
}

func (m *watchManager) Synced() bool {
	m.mu.Lock()
	defer m.mu.Unlock()

	for _, mi := range m.informers {
		if !mi.informer.HasSynced() {
			return false
		}
	}
	return true
}

// WatchDiscovery consumes a ChangeEvent channel from the discovery manager
// and starts or stops informers as resource types are added or removed.
// It runs a goroutine that lives until the root context is cancelled.
func (m *watchManager) WatchDiscovery(ch <-chan discovery.ChangeEvent) {
	// rootCtx is set once by Start and never mutated afterwards.
	m.mu.Lock()
	ctx := m.rootCtx
	m.mu.Unlock()

	go func() {
		for {
			select {
			case ev, ok := <-ch:
				if !ok {
					return
				}
				for _, ri := range ev.Added {
					m.logger.Info("discovery: new resource type; starting watch", "gvr", ri.GVR)
					m.AddGVR(ri)
				}
				for _, ri := range ev.Removed {
					m.logger.Info("discovery: resource type removed; stopping watch", "gvr", ri.GVR)
					m.RemoveGVR(ri.GVR)
				}
			case <-ctx.Done():
				return
			}
		}
	}()
}

// makeEventHandler returns a ResourceEventHandlerFuncs that updates the cache
// from watch events. All handler functions are wrapped with panic recovery so
// that a bug in our event processing cannot crash the informer goroutine.
func (m *watchManager) makeEventHandler(gvr schema.GroupVersionResource) toolscache.ResourceEventHandlerFuncs {
	toUnstructured := func(obj interface{}) (*unstructured.Unstructured, bool) {
		switch v := obj.(type) {
		case *unstructured.Unstructured:
			return v, true
		case toolscache.DeletedFinalStateUnknown:
			u, ok := v.Obj.(*unstructured.Unstructured)
			return u, ok
		default:
			// Fall back: convert any typed runtime.Object to unstructured.
			m, err := runtime.DefaultUnstructuredConverter.ToUnstructured(obj)
			if err != nil {
				return nil, false
			}
			return &unstructured.Unstructured{Object: m}, true
		}
	}

	safeUpsert := func(obj interface{}) {
		defer func() {
			if r := recover(); r != nil {
				m.logger.Error("panic in watch add/update handler",
					"gvr", gvr, "panic", r)
			}
		}()
		u, ok := toUnstructured(obj)
		if !ok {
			return
		}
		m.cache.Upsert(gvr, u)
	}

	safeDelete := func(obj interface{}) {
		defer func() {
			if r := recover(); r != nil {
				m.logger.Error("panic in watch delete handler",
					"gvr", gvr, "panic", r)
			}
		}()
		u, ok := toUnstructured(obj)
		if !ok {
			return
		}
		m.cache.Delete(cache.ResourceKey{
			GVR:       gvr,
			Namespace: u.GetNamespace(),
			Name:      u.GetName(),
		})
	}

	return toolscache.ResourceEventHandlerFuncs{
		AddFunc:    safeUpsert,
		UpdateFunc: func(_, newObj interface{}) { safeUpsert(newObj) },
		DeleteFunc: safeDelete,
	}
}
