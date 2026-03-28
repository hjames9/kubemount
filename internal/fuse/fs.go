package kubefuse

import (
	"context"
	"log/slog"
	"math"
	"path"
	"sync"

	"github.com/hanwen/go-fuse/v2/fs"
	"github.com/hanwen/go-fuse/v2/fuse"

	"github.com/hjames9/kubemount/internal/cache"
	"github.com/hjames9/kubemount/internal/config"
	"github.com/hjames9/kubemount/internal/discovery"
	"github.com/hjames9/kubemount/internal/k8s"
	"github.com/hjames9/kubemount/internal/watch"
)

// KubemountFS holds references to all shared state needed by the node tree.
// It is passed to each node via the fs field.
type KubemountFS struct {
	cfg         *config.Config
	clients     *k8s.Clients
	discovery   discovery.Manager
	cache       cache.Cache
	watcher     watch.Manager
	applier     k8s.Applier
	logStreamer k8s.LogStreamer
	inodes      *InodeTable
	logger      *slog.Logger

	// server is the FUSE server handle, used for kernel cache invalidation.
	// Set via SetServer after the mount is established.
	server *fuse.Server

	// nodes is the registry of live FUSE file inodes, keyed by filesystem path.
	// It enables targeted kernel cache invalidation when watch events arrive.
	nodesMu sync.RWMutex
	nodes   map[string]*fs.Inode
}

// New constructs a KubemountFS. All parameters are required.
func New(
	cfg *config.Config,
	clients *k8s.Clients,
	disco discovery.Manager,
	c cache.Cache,
	watcher watch.Manager,
	applier k8s.Applier,
	logStreamer k8s.LogStreamer,
	logger *slog.Logger,
) *KubemountFS {
	if logger == nil {
		logger = slog.Default()
	}
	return &KubemountFS{
		cfg:         cfg,
		clients:     clients,
		discovery:   disco,
		cache:       c,
		watcher:     watcher,
		applier:     applier,
		logStreamer: logStreamer,
		inodes:      NewInodeTable(),
		logger:      logger,
		nodes:       make(map[string]*fs.Inode),
	}
}

// RootNode returns the root InodeEmbedder for use with fs.Mount.
func (kfs *KubemountFS) RootNode() *RootNode {
	return &RootNode{fs: kfs}
}

// SetServer provides the FUSE server handle used for kernel cache invalidation.
// Must be called before the filesystem starts serving requests.
func (kfs *KubemountFS) SetServer(s *fuse.Server) {
	kfs.server = s
}

// HandleInvalidation is registered as a cache invalidation callback. It is
// called whenever a watched resource changes and triggers kernel cache
// invalidation for any currently-live FUSE file inodes for that resource.
func (kfs *KubemountFS) HandleInvalidation(key cache.ResourceKey) {
	if kfs.server == nil {
		return
	}

	info, ok := kfs.discovery.ByGVR(key.GVR)
	if !ok {
		return
	}

	ns := key.Namespace
	if ns == "" {
		ns = clusterScope
	}

	for _, fileName := range []string{"spec.yaml", "status.yaml"} {
		p := path.Join("/", ns, info.DirName, key.Name, fileName)
		kfs.nodesMu.RLock()
		inode, ok := kfs.nodes[p]
		kfs.nodesMu.RUnlock()
		if ok {
			if errno := inode.NotifyContent(0, math.MaxInt64); errno != 0 {
				kfs.logger.Debug("NotifyContent failed", "path", p, "error", errno)
			}
		}
	}
}

// registerNode adds an inode to the live-node registry so it can be
// invalidated when the underlying Kubernetes resource changes.
func (kfs *KubemountFS) registerNode(nodePath string, inode *fs.Inode) {
	kfs.nodesMu.Lock()
	kfs.nodes[nodePath] = inode
	kfs.nodesMu.Unlock()
}

// unregisterNode removes an inode from the live-node registry. Called by
// FileNode.OnForget when the kernel drops the inode from its cache.
func (kfs *KubemountFS) unregisterNode(nodePath string) {
	kfs.nodesMu.Lock()
	delete(kfs.nodes, nodePath)
	kfs.nodesMu.Unlock()
}

// StartDiscoveryWatcher consumes a ChangeEvent channel from the discovery
// manager. When resource types are added or removed the discovery manager's
// internal maps are already updated atomically, so subsequent Readdir and
// Lookup calls in the FUSE layer automatically reflect the new state.
// Directory TTLs of 1 s ensure the kernel re-reads listings promptly.
func (kfs *KubemountFS) StartDiscoveryWatcher(ctx context.Context, ch <-chan discovery.ChangeEvent) {
	go func() {
		for {
			select {
			case ev, ok := <-ch:
				if !ok {
					return
				}
				kfs.logger.Info("discovery change event",
					"added", len(ev.Added), "removed", len(ev.Removed))
			case <-ctx.Done():
				return
			}
		}
	}()
}
