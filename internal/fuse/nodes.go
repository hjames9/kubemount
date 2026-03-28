package kubefuse

import (
	"context"
	"path"
	"strings"
	"syscall"
	"time"

	"github.com/hanwen/go-fuse/v2/fs"
	"github.com/hanwen/go-fuse/v2/fuse"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"

	"github.com/hjames9/kubemount/internal/cache"
	"github.com/hjames9/kubemount/internal/discovery"
	"github.com/hjames9/kubemount/internal/k8s"
)

// clusterScope is the virtual namespace name used for cluster-scoped resources.
// The leading underscore keeps it sorted first in directory listings.
const clusterScope = "_cluster"

// namespacesGVR is the well-known GVR for Kubernetes Namespace objects.
var namespacesGVR = schema.GroupVersionResource{Group: "", Version: "v1", Resource: "namespaces"}

// mountTime records when the filesystem was mounted, used as a fallback
// directory mtime when no better timestamp is available.
var mountTime = time.Now()

// k8sNS converts the display namespace (which may be "_cluster") to the
// Kubernetes namespace used in cache keys. Cluster-scoped resources use "".
func k8sNS(ns string) string {
	if ns == clusterScope {
		return ""
	}
	return ns
}

// dirAttr fills out with standard directory attributes.
func dirAttr(out *fuse.AttrOut, ino, uid, gid uint64) {
	out.SetTimeout(5 * time.Second)
	out.Ino = ino
	out.Mode = syscall.S_IFDIR | 0555
	out.Nlink = 2
	out.Uid = uint32(uid)
	out.Gid = uint32(gid)
	t := uint64(mountTime.Unix())
	out.Atime, out.Mtime, out.Ctime = t, t, t
}

// setDirEntry fills EntryOut with directory attributes for a newly created
// child inode.
func setDirEntry(out *fuse.EntryOut, ino, uid, gid uint64) {
	out.SetEntryTimeout(5 * time.Second)
	out.SetAttrTimeout(5 * time.Second)
	out.Ino = ino
	out.Mode = syscall.S_IFDIR | 0555
	out.Nlink = 2
	out.Uid = uint32(uid)
	out.Gid = uint32(gid)
	t := uint64(mountTime.Unix())
	out.Atime, out.Mtime, out.Ctime = t, t, t
}

// ----------------------------------------------------------------------------
// RootNode — the filesystem root (the mountpoint directory itself)
// ----------------------------------------------------------------------------

// RootNode is the top-level directory. Its children are:
//   - "_cluster/" — cluster-scoped resources
//   - "<namespace>/" — one directory per Kubernetes namespace
type RootNode struct {
	fs.Inode
	fs *KubemountFS
}

var _ fs.NodeLookuper = (*RootNode)(nil)
var _ fs.NodeReaddirer = (*RootNode)(nil)
var _ fs.NodeGetattrer = (*RootNode)(nil)
var _ fs.NodeStatfser = (*RootNode)(nil)
var _ fs.NodeMkdirer = (*RootNode)(nil)
var _ fs.NodeRmdirer = (*RootNode)(nil)

func (n *RootNode) Getattr(_ context.Context, _ fs.FileHandle, out *fuse.AttrOut) syscall.Errno {
	dirAttr(out, 1, uint64(n.fs.cfg.UID), uint64(n.fs.cfg.GID))
	return fs.OK
}

func (n *RootNode) Readdir(_ context.Context) (fs.DirStream, syscall.Errno) {
	n.fs.logger.Debug("RootNode.Readdir")

	entries := []fuse.DirEntry{
		{Ino: n.fs.inodes.Get("/" + clusterScope), Mode: syscall.S_IFDIR, Name: clusterScope},
	}

	for _, entry := range n.fs.cache.List(namespacesGVR, "") {
		ns := entry.Object.GetName()
		entries = append(entries, fuse.DirEntry{
			Ino:  n.fs.inodes.Get("/" + ns),
			Mode: syscall.S_IFDIR,
			Name: ns,
		})
	}

	return fs.NewListDirStream(entries), fs.OK
}

func (n *RootNode) Lookup(ctx context.Context, name string, out *fuse.EntryOut) (*fs.Inode, syscall.Errno) {
	n.fs.logger.Debug("RootNode.Lookup", "name", name)

	if name != clusterScope {
		key := cache.ResourceKey{GVR: namespacesGVR, Name: name}
		if _, ok := n.fs.cache.Get(key); !ok {
			return nil, syscall.ENOENT
		}
	}

	ino := n.fs.inodes.Get("/" + name)
	setDirEntry(out, ino, uint64(n.fs.cfg.UID), uint64(n.fs.cfg.GID))
	child := n.NewPersistentInode(ctx, &NamespaceNode{fs: n.fs, namespace: name},
		fs.StableAttr{Mode: syscall.S_IFDIR, Ino: ino})
	return child, fs.OK
}

// Statfs returns filesystem statistics so the mount appears in `df` output.
func (n *RootNode) Statfs(_ context.Context, out *fuse.StatfsOut) syscall.Errno {
	var total uint64
	for _, info := range n.fs.discovery.AllResources() {
		if info.Namespaced {
			for _, ns := range n.fs.cache.ListNamespaces(info.GVR) {
				total += uint64(len(n.fs.cache.List(info.GVR, ns)))
			}
		} else {
			total += uint64(len(n.fs.cache.List(info.GVR, "")))
		}
	}
	out.Bsize = 4096
	out.Frsize = 4096
	out.NameLen = 255
	out.Blocks = total
	return fs.OK
}

// Mkdir creates a new Kubernetes Namespace by server-side applying a minimal
// Namespace object. The new namespace is inserted into the cache immediately
// so it is visible in directory listings before the watch event arrives.
func (n *RootNode) Mkdir(ctx context.Context, name string, _ uint32, out *fuse.EntryOut) (*fs.Inode, syscall.Errno) {
	n.fs.logger.Info("RootNode.Mkdir", "name", name)

	if n.fs.cfg.ReadOnly {
		return nil, syscall.EROFS
	}
	// _cluster is a virtual directory that always exists; it cannot be created.
	if name == clusterScope {
		return nil, syscall.EEXIST
	}

	ns := &unstructured.Unstructured{}
	ns.SetGroupVersionKind(schema.GroupVersionKind{Group: "", Version: "v1", Kind: "Namespace"})
	ns.SetName(name)

	tctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()

	result, err := n.fs.applier.Apply(tctx, namespacesGVR, "", ns, k8s.ApplyOptions{
		FieldManager: n.fs.cfg.FieldManager,
		Force:        true,
	})
	if err != nil {
		return nil, mapK8sError(err)
	}

	// Surface the namespace in the cache immediately so that subsequent
	// Readdir/Lookup calls see it before the watch event arrives.
	n.fs.cache.Upsert(namespacesGVR, result)

	ino := n.fs.inodes.Get("/" + name)
	setDirEntry(out, ino, uint64(n.fs.cfg.UID), uint64(n.fs.cfg.GID))
	child := n.NewPersistentInode(ctx, &NamespaceNode{fs: n.fs, namespace: name},
		fs.StableAttr{Mode: syscall.S_IFDIR, Ino: ino})
	return child, fs.OK
}

// Rmdir deletes a Kubernetes Namespace. The namespace is removed from the
// cache immediately so directory listings are consistent before the watch
// event arrives. Deletion cascades in Kubernetes — all resources inside the
// namespace are also deleted.
func (n *RootNode) Rmdir(ctx context.Context, name string) syscall.Errno {
	n.fs.logger.Info("RootNode.Rmdir", "name", name)

	if n.fs.cfg.ReadOnly {
		return syscall.EROFS
	}
	// _cluster is a virtual directory; it cannot be removed.
	if name == clusterScope {
		return syscall.EPERM
	}

	tctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()

	if err := n.fs.applier.Delete(tctx, namespacesGVR, "", name); err != nil {
		return mapK8sError(err)
	}

	// Remove from cache immediately so Readdir no longer lists this namespace
	// before the watch delete event arrives.
	n.fs.cache.Delete(cache.ResourceKey{GVR: namespacesGVR, Name: name})
	return fs.OK
}

// ----------------------------------------------------------------------------
// NamespaceNode — a namespace directory (or _cluster/ for cluster-scoped)
// ----------------------------------------------------------------------------

// NamespaceNode represents either a Kubernetes namespace (e.g. "default/") or
// the special "_cluster/" directory for cluster-scoped resources.
type NamespaceNode struct {
	fs.Inode
	fs        *KubemountFS
	namespace string // "_cluster" for cluster-scoped resources
}

var _ fs.NodeLookuper = (*NamespaceNode)(nil)
var _ fs.NodeReaddirer = (*NamespaceNode)(nil)
var _ fs.NodeGetattrer = (*NamespaceNode)(nil)
var _ fs.NodeRmdirer = (*NamespaceNode)(nil)

func (n *NamespaceNode) Getattr(_ context.Context, _ fs.FileHandle, out *fuse.AttrOut) syscall.Errno {
	dirAttr(out, n.fs.inodes.Get("/"+n.namespace), uint64(n.fs.cfg.UID), uint64(n.fs.cfg.GID))
	return fs.OK
}

func (n *NamespaceNode) Readdir(_ context.Context) (fs.DirStream, syscall.Errno) {
	n.fs.logger.Debug("NamespaceNode.Readdir", "namespace", n.namespace)

	namespaced := n.namespace != clusterScope
	resources := n.fs.discovery.AllResources()

	entries := make([]fuse.DirEntry, 0, len(resources))
	for _, ri := range resources {
		if ri.Namespaced != namespaced {
			continue
		}
		p := path.Join("/", n.namespace, ri.DirName)
		entries = append(entries, fuse.DirEntry{
			Ino:  n.fs.inodes.Get(p),
			Mode: syscall.S_IFDIR,
			Name: ri.DirName,
		})
	}

	return fs.NewListDirStream(entries), fs.OK
}

// Rmdir on a NamespaceNode rejects attempts to remove resource-type
// directories (e.g. "rmdir default/deployments"). Resource types are
// discovered from the API server and cannot be removed via the filesystem.
func (n *NamespaceNode) Rmdir(_ context.Context, _ string) syscall.Errno {
	return syscall.EPERM
}

func (n *NamespaceNode) Lookup(ctx context.Context, name string, out *fuse.EntryOut) (*fs.Inode, syscall.Errno) {
	n.fs.logger.Debug("NamespaceNode.Lookup", "namespace", n.namespace, "name", name)

	namespaced := n.namespace != clusterScope
	ri, ok := n.fs.discovery.ByDirName(name, namespaced)
	if !ok {
		return nil, syscall.ENOENT
	}

	ino := n.fs.inodes.Get(path.Join("/", n.namespace, name))
	setDirEntry(out, ino, uint64(n.fs.cfg.UID), uint64(n.fs.cfg.GID))
	child := n.NewPersistentInode(ctx, &ResourceTypeNode{
		fs:        n.fs,
		namespace: n.namespace,
		info:      ri,
	}, fs.StableAttr{Mode: syscall.S_IFDIR, Ino: ino})
	return child, fs.OK
}

// ----------------------------------------------------------------------------
// ResourceTypeNode — a resource-type directory (e.g. "pods/", "deployments/")
// ----------------------------------------------------------------------------

// ResourceTypeNode represents a directory of a specific resource type within a
// namespace (or in _cluster/).
type ResourceTypeNode struct {
	fs.Inode
	fs *KubemountFS
	// namespace holds the Kubernetes namespace, or "_cluster" for cluster-scoped.
	namespace string
	info      discovery.ResourceInfo
}

var _ fs.NodeLookuper = (*ResourceTypeNode)(nil)
var _ fs.NodeReaddirer = (*ResourceTypeNode)(nil)
var _ fs.NodeGetattrer = (*ResourceTypeNode)(nil)
var _ fs.NodeRmdirer = (*ResourceTypeNode)(nil)

func (n *ResourceTypeNode) Getattr(_ context.Context, _ fs.FileHandle, out *fuse.AttrOut) syscall.Errno {
	dirAttr(out, n.fs.inodes.Get(path.Join("/", n.namespace, n.info.DirName)), uint64(n.fs.cfg.UID), uint64(n.fs.cfg.GID))
	return fs.OK
}

func (n *ResourceTypeNode) Readdir(_ context.Context) (fs.DirStream, syscall.Errno) {
	n.fs.logger.Debug("ResourceTypeNode.Readdir",
		"namespace", n.namespace, "resource", n.info.DirName)

	cached := n.fs.cache.List(n.info.GVR, k8sNS(n.namespace))

	entries := make([]fuse.DirEntry, 0, len(cached))
	for _, entry := range cached {
		resourceName := entry.Object.GetName()
		p := path.Join("/", n.namespace, n.info.DirName, resourceName)
		entries = append(entries, fuse.DirEntry{
			Ino:  n.fs.inodes.Get(p),
			Mode: syscall.S_IFDIR,
			Name: resourceName,
		})
	}

	return fs.NewListDirStream(entries), fs.OK
}

// Rmdir on a ResourceTypeNode rejects attempts to remove resource-instance
// directories (e.g. "rmdir default/deployments/nginx"). To delete a resource,
// unlink its spec.yaml instead.
func (n *ResourceTypeNode) Rmdir(_ context.Context, _ string) syscall.Errno {
	return syscall.EPERM
}

func (n *ResourceTypeNode) Lookup(ctx context.Context, name string, out *fuse.EntryOut) (*fs.Inode, syscall.Errno) {
	n.fs.logger.Debug("ResourceTypeNode.Lookup",
		"namespace", n.namespace, "resource", n.info.DirName, "name", name)

	key := cache.ResourceKey{
		GVR:       n.info.GVR,
		Namespace: k8sNS(n.namespace),
		Name:      name,
	}
	if _, ok := n.fs.cache.Get(key); !ok {
		return nil, syscall.ENOENT
	}

	ino := n.fs.inodes.Get(path.Join("/", n.namespace, n.info.DirName, name))
	setDirEntry(out, ino, uint64(n.fs.cfg.UID), uint64(n.fs.cfg.GID))
	child := n.NewPersistentInode(ctx, &ResourceNode{
		fs:        n.fs,
		namespace: n.namespace,
		name:      name,
		info:      n.info,
	}, fs.StableAttr{Mode: syscall.S_IFDIR, Ino: ino})
	return child, fs.OK
}

// ----------------------------------------------------------------------------
// ResourceNode — a resource-instance directory (e.g. "nginx-abc123/")
// ----------------------------------------------------------------------------

// ResourceNode represents a single Kubernetes resource. Its children are
// "spec.yaml" and optionally "status.yaml".
type ResourceNode struct {
	fs.Inode
	fs        *KubemountFS
	namespace string
	name      string
	info      discovery.ResourceInfo
}

var _ fs.NodeLookuper = (*ResourceNode)(nil)
var _ fs.NodeReaddirer = (*ResourceNode)(nil)
var _ fs.NodeGetattrer = (*ResourceNode)(nil)
var _ fs.NodeUnlinker = (*ResourceNode)(nil)

func (n *ResourceNode) Getattr(_ context.Context, _ fs.FileHandle, out *fuse.AttrOut) syscall.Errno {
	dirAttr(out, n.fs.inodes.Get(path.Join("/", n.namespace, n.info.DirName, n.name)), uint64(n.fs.cfg.UID), uint64(n.fs.cfg.GID))
	return fs.OK
}

func (n *ResourceNode) Readdir(_ context.Context) (fs.DirStream, syscall.Errno) {
	n.fs.logger.Debug("ResourceNode.Readdir",
		"namespace", n.namespace, "resource", n.info.DirName, "name", n.name)

	specPath := path.Join("/", n.namespace, n.info.DirName, n.name, "spec.yaml")
	entries := []fuse.DirEntry{
		{Ino: n.fs.inodes.Get(specPath), Mode: syscall.S_IFREG, Name: "spec.yaml"},
	}

	if n.info.HasStatus {
		statusPath := path.Join("/", n.namespace, n.info.DirName, n.name, "status.yaml")
		entries = append(entries, fuse.DirEntry{
			Ino:  n.fs.inodes.Get(statusPath),
			Mode: syscall.S_IFREG,
			Name: "status.yaml",
		})
	}

	if isPodGVR(n.info.GVR) {
		basePath := path.Join("/", n.namespace, n.info.DirName, n.name)
		entries = append(entries, fuse.DirEntry{
			Ino:  n.fs.inodes.Get(path.Join(basePath, "log")),
			Mode: syscall.S_IFREG,
			Name: "log",
		})
		containers := n.fs.containerNames(k8sNS(n.namespace), n.name)
		if len(containers) > 1 {
			for _, cname := range containers {
				entries = append(entries, fuse.DirEntry{
					Ino:  n.fs.inodes.Get(path.Join(basePath, "log."+cname)),
					Mode: syscall.S_IFREG,
					Name: "log." + cname,
				})
			}
		}
	}

	return fs.NewListDirStream(entries), fs.OK
}

func (n *ResourceNode) Lookup(ctx context.Context, name string, out *fuse.EntryOut) (*fs.Inode, syscall.Errno) {
	n.fs.logger.Debug("ResourceNode.Lookup",
		"namespace", n.namespace, "resource", n.info.DirName,
		"resourceName", n.name, "file", name)

	// Handle streaming log files for pod resources.
	if isPodGVR(n.info.GVR) && (name == "log" || strings.HasPrefix(name, "log.")) {
		container := ""
		if name != "log" {
			container = strings.TrimPrefix(name, "log.")
			known := n.fs.containerNames(k8sNS(n.namespace), n.name)
			found := false
			for _, cn := range known {
				if cn == container {
					found = true
					break
				}
			}
			if !found {
				return nil, syscall.ENOENT
			}
		}
		logNode := &LogNode{
			kfs:       n.fs,
			namespace: k8sNS(n.namespace),
			podName:   n.name,
			container: container,
		}
		ino := n.fs.inodes.Get(path.Join("/", n.namespace, n.info.DirName, n.name, name))
		out.SetEntryTimeout(1 * time.Second)
		// 1 ns bypasses go-fuse's "override zero with global AttrTimeout"
		// logic while the kernel still treats it as immediately stale
		// (1 ns rounds to 0 jiffies). This ensures the first fstat(fd)
		// after open() triggers GETATTR and sees the real buffer size.
		out.SetAttrTimeout(time.Nanosecond)
		out.Ino = ino
		out.Mode = syscall.S_IFREG | 0444
		out.Uid = n.fs.cfg.UID
		out.Gid = n.fs.cfg.GID
		child := n.NewPersistentInode(ctx, logNode, fs.StableAttr{Mode: syscall.S_IFREG, Ino: ino})
		return child, fs.OK
	}

	var isStatus bool
	switch name {
	case "spec.yaml":
		isStatus = false
	case "status.yaml":
		if !n.info.HasStatus {
			return nil, syscall.ENOENT
		}
		isStatus = true
	default:
		return nil, syscall.ENOENT
	}

	fn := &FileNode{
		fs:        n.fs,
		namespace: n.namespace,
		name:      n.name,
		info:      n.info,
		isStatus:  isStatus,
	}
	ino := n.fs.inodes.Get(fn.inodePath())

	// Populate the entry attributes including the current file size.
	out.SetEntryTimeout(1 * time.Second)
	out.SetAttrTimeout(1 * time.Second)
	out.Ino = ino
	out.Mode = syscall.S_IFREG | fn.fileMode()
	out.Uid = n.fs.cfg.UID
	out.Gid = n.fs.cfg.GID
	t := uint64(mountTime.Unix())
	out.Atime, out.Mtime, out.Ctime = t, t, t
	var data []byte
	if isStatus {
		data, _ = n.fs.cache.StatusYAML(fn.cacheKey())
	} else {
		data, _ = n.fs.cache.SpecYAML(fn.cacheKey())
	}
	out.Size = uint64(len(data))

	child := n.NewPersistentInode(ctx, fn, fs.StableAttr{Mode: syscall.S_IFREG, Ino: ino})
	n.fs.registerNode(fn.inodePath(), child)
	return child, fs.OK
}

// Unlink handles deletion of a child file from a resource directory.
// Unlinking "spec.yaml" deletes the underlying Kubernetes resource.
func (n *ResourceNode) Unlink(ctx context.Context, name string) syscall.Errno {
	n.fs.logger.Info("ResourceNode.Unlink",
		"namespace", n.namespace, "resource", n.info.DirName,
		"name", n.name, "child", name)

	if n.fs.cfg.ReadOnly {
		return syscall.EROFS
	}

	if name != "spec.yaml" {
		return syscall.EPERM
	}

	tctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	return mapK8sError(n.fs.applier.Delete(tctx, n.info.GVR, k8sNS(n.namespace), n.name))
}

// ----------------------------------------------------------------------------
// FileNode — spec.yaml or status.yaml
// ----------------------------------------------------------------------------

// FileNode represents a YAML file (spec.yaml or status.yaml) within a resource
// directory. Reads are served from the watch cache; kernel cache invalidation
// is triggered when the underlying resource changes.
type FileNode struct {
	fs.Inode
	fs        *KubemountFS
	namespace string
	name      string
	info      discovery.ResourceInfo
	isStatus  bool
}

var _ fs.NodeOpener = (*FileNode)(nil)
var _ fs.NodeGetattrer = (*FileNode)(nil)
var _ fs.NodeSetattrer = (*FileNode)(nil)
var _ fs.FileReader = (*FileNode)(nil)
var _ fs.NodeFsyncer = (*FileNode)(nil)
var _ fs.NodeOnForgetter = (*FileNode)(nil)

func (n *FileNode) fileName() string {
	if n.isStatus {
		return "status.yaml"
	}
	return "spec.yaml"
}

func (n *FileNode) inodePath() string {
	return path.Join("/", n.namespace, n.info.DirName, n.name, n.fileName())
}

func (n *FileNode) cacheKey() cache.ResourceKey {
	return cache.ResourceKey{
		GVR:       n.info.GVR,
		Namespace: k8sNS(n.namespace),
		Name:      n.name,
	}
}

// fileMode returns the permission bits (without file-type bits) for this file.
func (n *FileNode) fileMode() uint32 {
	if n.isStatus || n.fs.cfg.ReadOnly {
		return 0444
	}
	return 0644
}

func (n *FileNode) Getattr(_ context.Context, _ fs.FileHandle, out *fuse.AttrOut) syscall.Errno {
	out.SetTimeout(1 * time.Second)
	out.Ino = n.fs.inodes.Get(n.inodePath())
	out.Mode = syscall.S_IFREG | n.fileMode()
	out.Uid = n.fs.cfg.UID
	out.Gid = n.fs.cfg.GID
	t := uint64(mountTime.Unix())
	out.Atime, out.Mtime, out.Ctime = t, t, t

	// Return the actual byte size so tools read the correct amount.
	var data []byte
	if n.isStatus {
		data, _ = n.fs.cache.StatusYAML(n.cacheKey())
	} else {
		data, _ = n.fs.cache.SpecYAML(n.cacheKey())
	}
	out.Size = uint64(len(data))

	return fs.OK
}

// Read serves a range of bytes from the cached YAML. FileNode is returned as
// the FileHandle from Open for read-only opens, so this implements FileReader.
func (n *FileNode) Read(ctx context.Context, dest []byte, off int64) (fuse.ReadResult, syscall.Errno) {
	n.fs.logger.Debug("FileNode.Read",
		"namespace", n.namespace, "resource", n.info.DirName,
		"name", n.name, "file", n.fileName(),
		"offset", off, "size", len(dest))

	key := n.cacheKey()
	var (
		data []byte
		err  error
	)
	if n.isStatus {
		data, err = n.fs.cache.StatusYAML(key)
	} else {
		data, err = n.fs.cache.SpecYAML(key)
	}
	if err != nil {
		return nil, syscall.EIO
	}
	if data == nil {
		// Resource has been deleted from the cache since the node was created.
		return nil, syscall.ENOENT
	}

	// Serve the requested byte range; clamp to actual data length.
	start := int(off)
	if start >= len(data) {
		return fuse.ReadResultData([]byte{}), fs.OK
	}
	end := start + len(dest)
	if end > len(data) {
		end = len(data)
	}
	return fuse.ReadResultData(data[start:end]), fs.OK
}

// Open is called when a file descriptor is opened. For write access on
// spec.yaml it returns a WriteBuffer that accumulates writes until Flush.
// Read-only opens return the node itself as the handle (implements FileReader).
func (n *FileNode) Open(_ context.Context, flags uint32) (fs.FileHandle, uint32, syscall.Errno) {
	n.fs.logger.Debug("FileNode.Open",
		"namespace", n.namespace, "resource", n.info.DirName,
		"name", n.name, "file", n.fileName(), "flags", flags)

	if flags&(syscall.O_WRONLY|syscall.O_RDWR) != 0 {
		if n.isStatus {
			return nil, 0, syscall.EPERM
		}
		if n.fs.cfg.ReadOnly {
			return nil, 0, syscall.EROFS
		}
		return &WriteBuffer{
			key:          n.cacheKey(),
			info:         n.info,
			fieldManager: n.fs.cfg.FieldManager,
			applier:      n.fs.applier,
			cache:        n.fs.cache,
			logger:       n.fs.logger,
		}, 0, fs.OK
	}

	// Read-only open: return the node itself so its Read method is invoked.
	return n, 0, fs.OK
}

// Setattr handles attribute changes (e.g. size=0 truncation before overwrite).
// We silently accept it and return the current attrs; WriteBuffer resets on
// the first Write call.
func (n *FileNode) Setattr(ctx context.Context, fh fs.FileHandle, _ *fuse.SetAttrIn, out *fuse.AttrOut) syscall.Errno {
	n.fs.logger.Debug("FileNode.Setattr",
		"namespace", n.namespace, "resource", n.info.DirName,
		"name", n.name, "file", n.fileName())
	return n.Getattr(ctx, fh, out)
}

// Fsync is a no-op for read-only file handles. Writes go through WriteBuffer
// which has its own FileSyncer implementation.
func (n *FileNode) Fsync(_ context.Context, _ fs.FileHandle, _ uint32) syscall.Errno {
	return fs.OK
}

// OnForget is called when the kernel drops this inode from its cache. We
// remove the node from the live-node registry to stop sending invalidation
// notifications for it.
func (n *FileNode) OnForget() {
	n.fs.unregisterNode(n.inodePath())
}

// ----------------------------------------------------------------------------
// Error mapping: Kubernetes API errors → FUSE errno values
// ----------------------------------------------------------------------------

// mapK8sError converts a Kubernetes API error into the appropriate syscall.Errno.
func mapK8sError(err error) syscall.Errno {
	if err == nil {
		return fs.OK
	}
	switch {
	case apierrors.IsNotFound(err):
		return syscall.ENOENT
	case apierrors.IsForbidden(err), apierrors.IsUnauthorized(err):
		return syscall.EACCES
	case apierrors.IsConflict(err):
		return syscall.ESTALE
	case apierrors.IsInvalid(err), apierrors.IsBadRequest(err):
		return syscall.EINVAL
	case apierrors.IsTimeout(err), apierrors.IsServerTimeout(err):
		return syscall.ETIMEDOUT
	default:
		return syscall.EIO
	}
}
