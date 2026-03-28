package kubefuse

import (
	"context"
	"log/slog"
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	gofs "github.com/hanwen/go-fuse/v2/fs"
	"github.com/hanwen/go-fuse/v2/fuse"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"

	"github.com/hjames9/kubemount/internal/cache"
	"github.com/hjames9/kubemount/internal/config"
	"github.com/hjames9/kubemount/internal/discovery"
	"github.com/hjames9/kubemount/test/testutil"
)

// newTestFileNode builds a FileNode wired to a minimal KubemountFS.
func newTestFileNode(readOnly, isStatus bool, applier *testutil.FakeApplier) *FileNode {
	gvr := schema.GroupVersionResource{Group: "apps", Version: "v1", Resource: "deployments"}
	kfs := &KubemountFS{
		cfg: &config.Config{
			ReadOnly:     readOnly,
			FieldManager: "kubemount",
			UID:          uint32(os.Getuid()),
			GID:          uint32(os.Getgid()),
		},
		cache:   cache.New(nil),
		applier: applier,
		inodes:  NewInodeTable(),
		logger:  slog.Default(),
		nodes:   make(map[string]*gofs.Inode),
	}
	return &FileNode{
		fs:        kfs,
		namespace: "default",
		name:      "nginx",
		info: discovery.ResourceInfo{
			GVR:        gvr,
			Kind:       "Deployment",
			Namespaced: true,
			HasStatus:  true,
			DirName:    "deployments",
		},
		isStatus: isStatus,
	}
}

// ---------------------------------------------------------------------------
// Helper: newTestFS — minimal KubemountFS for node-level tests
// ---------------------------------------------------------------------------

// newTestFS builds a KubemountFS with injected cache and applier.
// Pass readOnly=true to simulate a read-only mount.
func newTestFS(c cache.Cache, applier *testutil.FakeApplier, readOnly bool) *KubemountFS {
	return &KubemountFS{
		cfg: &config.Config{
			ReadOnly:     readOnly,
			FieldManager: "kubemount",
			UID:          uint32(os.Getuid()),
			GID:          uint32(os.Getgid()),
		},
		cache:   c,
		applier: applier,
		inodes:  NewInodeTable(),
		logger:  slog.Default(),
		nodes:   make(map[string]*gofs.Inode),
	}
}

// testDeploymentsInfo is the ResourceInfo used across most node tests.
var testDeploymentsInfo = discovery.ResourceInfo{
	GVR:        schema.GroupVersionResource{Group: "apps", Version: "v1", Resource: "deployments"},
	Kind:       "Deployment",
	Namespaced: true,
	HasStatus:  true,
	DirName:    "deployments",
}

// ---------------------------------------------------------------------------
// mountTestKubeFS — spin up an in-process FUSE mount for Lookup/Readdir tests
// ---------------------------------------------------------------------------

// mountTestKubeFS starts a real FUSE mount backed by kfs.
// Returns the mountpoint path; cleanup is registered with t.Cleanup.
// Tests are skipped automatically if /dev/fuse is unavailable.
func mountTestKubeFS(t *testing.T, kfs *KubemountFS) string {
	t.Helper()

	if _, err := os.Stat("/dev/fuse"); err != nil {
		t.Skip("no /dev/fuse; skipping mount-based test")
	}

	mnt, err := os.MkdirTemp("", "kubemount-unit-*")
	if err != nil {
		t.Fatalf("MkdirTemp: %v", err)
	}

	entryTimeout := 1 * time.Second
	attrTimeout := 1 * time.Second
	server, err := gofs.Mount(mnt, kfs.RootNode(), &gofs.Options{
		EntryTimeout: &entryTimeout,
		AttrTimeout:  &attrTimeout,
	})
	if err != nil {
		os.Remove(mnt) //nolint:errcheck
		t.Fatalf("fs.Mount: %v", err)
	}

	// Wait for the kernel's initial FUSE_INIT exchange to complete.
	if err := server.WaitMount(); err != nil {
		server.Unmount() //nolint:errcheck
		os.Remove(mnt)   //nolint:errcheck
		t.Fatalf("WaitMount: %v", err)
	}

	kfs.SetServer(server)

	t.Cleanup(func() {
		server.Unmount() //nolint:errcheck
		kfs.SetServer(nil)
		os.Remove(mnt) //nolint:errcheck
	})

	return mnt
}

// newTestFSWithDiscovery builds a KubemountFS with an injected discovery
// manager, for tests that need to traverse deeper into the node tree.
func newTestFSWithDiscovery(c cache.Cache, applier *testutil.FakeApplier, disco *testutil.FakeDiscoveryManager, readOnly bool) *KubemountFS {
	return &KubemountFS{
		cfg: &config.Config{
			ReadOnly:     readOnly,
			FieldManager: "kubemount",
			UID:          uint32(os.Getuid()),
			GID:          uint32(os.Getgid()),
		},
		cache:     c,
		applier:   applier,
		discovery: disco,
		inodes:    NewInodeTable(),
		logger:    slog.Default(),
		nodes:     make(map[string]*gofs.Inode),
	}
}

// ---------------------------------------------------------------------------
// TestFileNode_Open_ReadOnly_ReturnsHandleReader
//
// A read-only open must return a handle that implements FileReader so that
// subsequent offset-based reads succeed.
// ---------------------------------------------------------------------------

func TestFileNode_Open_ReadOnly_ReturnsFileReader(t *testing.T) {
	fn := newTestFileNode(false, false, &testutil.FakeApplier{})

	fh, _, errno := fn.Open(context.Background(), syscall.O_RDONLY)
	if errno != gofs.OK {
		t.Fatalf("Open(ReadOnly): unexpected errno: %v", errno)
	}
	if fh == nil {
		t.Fatal("Open(ReadOnly): got nil handle; want non-nil FileReader")
	}
	if _, ok := fh.(gofs.FileReader); !ok {
		t.Errorf("Open(ReadOnly): handle %T does not implement FileReader", fh)
	}
}

// ---------------------------------------------------------------------------
// TestFileNode_Open_WriteOnly_SpecYAML_ReturnsWriteBuffer
// ---------------------------------------------------------------------------

func TestFileNode_Open_WriteOnly_SpecYAML_ReturnsWriteBuffer(t *testing.T) {
	fn := newTestFileNode(false, false, &testutil.FakeApplier{})

	fh, _, errno := fn.Open(context.Background(), syscall.O_WRONLY)
	if errno != gofs.OK {
		t.Fatalf("Open(WriteOnly, spec.yaml): unexpected errno: %v", errno)
	}
	if _, ok := fh.(*WriteBuffer); !ok {
		t.Errorf("Open(WriteOnly, spec.yaml): got handle %T, want *WriteBuffer", fh)
	}
}

// ---------------------------------------------------------------------------
// TestFileNode_Open_WriteOnly_StatusYAML_ReturnsEPERM
// ---------------------------------------------------------------------------

func TestFileNode_Open_WriteOnly_StatusYAML_ReturnsEPERM(t *testing.T) {
	fn := newTestFileNode(false, true /* isStatus */, &testutil.FakeApplier{})

	_, _, errno := fn.Open(context.Background(), syscall.O_WRONLY)
	if errno != syscall.EPERM {
		t.Errorf("Open(WriteOnly, status.yaml): got %v, want EPERM", errno)
	}
}

// ---------------------------------------------------------------------------
// TestFileNode_Open_WriteOnly_ReadOnlyMount_ReturnsEROFS
// ---------------------------------------------------------------------------

func TestFileNode_Open_WriteOnly_ReadOnlyMount_ReturnsEROFS(t *testing.T) {
	fn := newTestFileNode(true /* readOnly */, false, &testutil.FakeApplier{})

	_, _, errno := fn.Open(context.Background(), syscall.O_WRONLY)
	if errno != syscall.EROFS {
		t.Errorf("Open(WriteOnly, read-only mount): got %v, want EROFS", errno)
	}
}

// ---------------------------------------------------------------------------
// TestFileNode_Open_ReadWrite_SpecYAML_ReturnsWriteBuffer
//
// O_RDWR (e.g. some editors) must also get a WriteBuffer.
// ---------------------------------------------------------------------------

func TestFileNode_Open_ReadWrite_SpecYAML_ReturnsWriteBuffer(t *testing.T) {
	fn := newTestFileNode(false, false, &testutil.FakeApplier{})

	fh, _, errno := fn.Open(context.Background(), syscall.O_RDWR)
	if errno != gofs.OK {
		t.Fatalf("Open(ReadWrite, spec.yaml): unexpected errno: %v", errno)
	}
	if _, ok := fh.(*WriteBuffer); !ok {
		t.Errorf("Open(ReadWrite, spec.yaml): got handle %T, want *WriteBuffer", fh)
	}
}

// ---------------------------------------------------------------------------
// RootNode Lookup tests (mount-based: NewPersistentInode requires live inode)
// ---------------------------------------------------------------------------

func TestRootNodeLookup_ClusterNamespace(t *testing.T) {
	kfs := newTestFS(cache.New(nil), &testutil.FakeApplier{}, false)
	mnt := mountTestKubeFS(t, kfs)

	info, err := os.Stat(filepath.Join(mnt, "_cluster"))
	if err != nil {
		t.Fatalf("Stat(_cluster): %v", err)
	}
	if !info.IsDir() {
		t.Errorf("_cluster is not a directory")
	}
}

func TestRootNodeLookup_RegularNamespace(t *testing.T) {
	c := cache.New(nil)
	nsObj := &unstructured.Unstructured{}
	nsObj.SetName("default")
	c.Upsert(namespacesGVR, nsObj)

	kfs := newTestFS(c, &testutil.FakeApplier{}, false)
	mnt := mountTestKubeFS(t, kfs)

	info, err := os.Stat(filepath.Join(mnt, "default"))
	if err != nil {
		t.Fatalf("Stat(default): %v", err)
	}
	if !info.IsDir() {
		t.Errorf("default is not a directory")
	}
}

func TestRootNodeLookup_UnknownName_ReturnsENOENT(t *testing.T) {
	kfs := newTestFS(cache.New(nil), &testutil.FakeApplier{}, false)
	root := &RootNode{fs: kfs}

	// Returns ENOENT before calling NewPersistentInode, so safe to call directly.
	_, errno := root.Lookup(context.Background(), "does-not-exist", &fuse.EntryOut{})
	if errno != syscall.ENOENT {
		t.Errorf("Lookup(unknown): got %v, want ENOENT", errno)
	}
}

// ---------------------------------------------------------------------------
// ResourceTypeNode Readdir
// ---------------------------------------------------------------------------

func TestResourceTypeNodeReaddir_ReturnsAllCachedEntries(t *testing.T) {
	gvr := schema.GroupVersionResource{Group: "apps", Version: "v1", Resource: "deployments"}
	fc := testutil.NewFakeCache()
	obj1 := &unstructured.Unstructured{}
	obj1.SetName("nginx")
	obj2 := &unstructured.Unstructured{}
	obj2.SetName("redis")
	fc.SetEntries(gvr, "default", []*cache.CachedResource{
		{Object: obj1},
		{Object: obj2},
	})

	kfs := newTestFS(fc, &testutil.FakeApplier{}, false)
	node := &ResourceTypeNode{
		fs:        kfs,
		namespace: "default",
		info:      testDeploymentsInfo,
	}

	stream, errno := node.Readdir(context.Background())
	if errno != gofs.OK {
		t.Fatalf("Readdir: unexpected errno: %v", errno)
	}

	var count int
	for stream.HasNext() {
		if _, e := stream.Next(); e != gofs.OK {
			t.Fatalf("DirStream.Next: errno %v", e)
		}
		count++
	}
	if count != 2 {
		t.Errorf("Readdir: got %d entries, want 2", count)
	}
}

// ---------------------------------------------------------------------------
// FileNode Getattr size
// ---------------------------------------------------------------------------

func TestFileNodeAttrSize_MatchesCachedYAML(t *testing.T) {
	fc := testutil.NewFakeCache()
	key := cache.ResourceKey{
		GVR:       schema.GroupVersionResource{Group: "apps", Version: "v1", Resource: "deployments"},
		Namespace: "default",
		Name:      "nginx",
	}
	fc.Specs[key] = []byte("hello")

	fn := newTestFileNode(false, false, &testutil.FakeApplier{})
	fn.fs.cache = fc

	var out fuse.AttrOut
	if errno := fn.Getattr(context.Background(), nil, &out); errno != gofs.OK {
		t.Fatalf("Getattr: unexpected errno: %v", errno)
	}
	if out.Size != 5 {
		t.Errorf("Attr.Size = %d, want 5", out.Size)
	}
}

// ---------------------------------------------------------------------------
// ResourceNode Lookup — status.yaml absent when HasStatus=false
// ---------------------------------------------------------------------------

func TestResourceNodeLookup_NoStatusFile_WhenHasStatusFalse(t *testing.T) {
	kfs := newTestFS(cache.New(nil), &testutil.FakeApplier{}, false)
	info := discovery.ResourceInfo{
		GVR:        schema.GroupVersionResource{Group: "apps", Version: "v1", Resource: "deployments"},
		Kind:       "Deployment",
		Namespaced: true,
		HasStatus:  false,
		DirName:    "deployments",
	}
	node := &ResourceNode{
		fs:        kfs,
		namespace: "default",
		name:      "nginx",
		info:      info,
	}

	// Returns ENOENT before calling NewPersistentInode, so safe to call directly.
	_, errno := node.Lookup(context.Background(), "status.yaml", &fuse.EntryOut{})
	if errno != syscall.ENOENT {
		t.Errorf("Lookup(status.yaml) with HasStatus=false: got %v, want ENOENT", errno)
	}
}

// ---------------------------------------------------------------------------
// ResourceNode Unlink
// ---------------------------------------------------------------------------

func TestResourceNode_Unlink_CallsApplierDelete(t *testing.T) {
	fa := &testutil.FakeApplier{}
	kfs := newTestFS(cache.New(nil), fa, false)
	node := &ResourceNode{
		fs:        kfs,
		namespace: "default",
		name:      "nginx",
		info:      testDeploymentsInfo,
	}

	if errno := node.Unlink(context.Background(), "spec.yaml"); errno != gofs.OK {
		t.Fatalf("Unlink(spec.yaml): unexpected errno: %v", errno)
	}

	if len(fa.DeleteCalls) != 1 {
		t.Fatalf("Delete calls = %d, want 1", len(fa.DeleteCalls))
	}
	dc := fa.DeleteCalls[0]
	wantGVR := schema.GroupVersionResource{Group: "apps", Version: "v1", Resource: "deployments"}
	if dc.GVR != wantGVR {
		t.Errorf("Delete GVR = %v, want %v", dc.GVR, wantGVR)
	}
	if dc.Namespace != "default" {
		t.Errorf("Delete Namespace = %q, want %q", dc.Namespace, "default")
	}
	if dc.Name != "nginx" {
		t.Errorf("Delete Name = %q, want %q", dc.Name, "nginx")
	}
}

func TestResourceNode_Unlink_ReadOnly_ReturnsEROFS(t *testing.T) {
	fa := &testutil.FakeApplier{}
	kfs := newTestFS(cache.New(nil), fa, true /* readOnly */)
	node := &ResourceNode{
		fs:        kfs,
		namespace: "default",
		name:      "nginx",
		info:      testDeploymentsInfo,
	}

	errno := node.Unlink(context.Background(), "spec.yaml")
	if errno != syscall.EROFS {
		t.Errorf("Unlink on read-only mount: got %v, want EROFS", errno)
	}
}

// ---------------------------------------------------------------------------
// FileNode.Getattr — UID and GID propagate from config
// ---------------------------------------------------------------------------

func TestFileNode_Getattr_UIDAndGID(t *testing.T) {
	fn := newTestFileNode(false, false, &testutil.FakeApplier{})

	var out fuse.AttrOut
	if errno := fn.Getattr(context.Background(), nil, &out); errno != gofs.OK {
		t.Fatalf("Getattr: unexpected errno: %v", errno)
	}
	if out.Uid != uint32(os.Getuid()) {
		t.Errorf("Attr.Uid = %d, want %d", out.Uid, os.Getuid())
	}
	if out.Gid != uint32(os.Getgid()) {
		t.Errorf("Attr.Gid = %d, want %d", out.Gid, os.Getgid())
	}
}

// ---------------------------------------------------------------------------
// FileNode.Read — cached YAML served with correct offset slicing
// ---------------------------------------------------------------------------

const testSpecYAML = "apiVersion: apps/v1\nkind: Deployment\n"

func newTestFileNodeWithCache(isStatus bool) (*FileNode, *testutil.FakeCache) {
	fc := testutil.NewFakeCache()
	fn := newTestFileNode(false, isStatus, &testutil.FakeApplier{})
	fn.fs.cache = fc
	key := fn.cacheKey()
	if isStatus {
		fc.Statuses[key] = []byte(testSpecYAML)
	} else {
		fc.Specs[key] = []byte(testSpecYAML)
	}
	return fn, fc
}

func TestFileNode_Read_FullContent(t *testing.T) {
	fn, _ := newTestFileNodeWithCache(false)

	dest := make([]byte, len(testSpecYAML))
	result, errno := fn.Read(context.Background(), dest, 0)
	if errno != gofs.OK {
		t.Fatalf("Read: unexpected errno: %v", errno)
	}
	got, _ := result.Bytes(nil)
	if string(got) != testSpecYAML {
		t.Errorf("Read full: got %q, want %q", got, testSpecYAML)
	}
}

func TestFileNode_Read_AtOffset(t *testing.T) {
	fn, _ := newTestFileNodeWithCache(false)

	const offset = 12
	dest := make([]byte, len(testSpecYAML))
	result, errno := fn.Read(context.Background(), dest, offset)
	if errno != gofs.OK {
		t.Fatalf("Read at offset: unexpected errno: %v", errno)
	}
	got, _ := result.Bytes(nil)
	want := testSpecYAML[offset:]
	if string(got) != want {
		t.Errorf("Read at offset %d: got %q, want %q", offset, got, want)
	}
}

func TestFileNode_Read_BeyondEOF(t *testing.T) {
	fn, _ := newTestFileNodeWithCache(false)

	dest := make([]byte, 64)
	result, errno := fn.Read(context.Background(), dest, int64(len(testSpecYAML)+10))
	if errno != gofs.OK {
		t.Fatalf("Read beyond EOF: unexpected errno: %v", errno)
	}
	got, _ := result.Bytes(nil)
	if len(got) != 0 {
		t.Errorf("Read beyond EOF: got %d bytes, want 0", len(got))
	}
}

func TestFileNode_Read_MissingResource_ReturnsENOENT(t *testing.T) {
	fn := newTestFileNode(false, false, &testutil.FakeApplier{})
	// Cache has no entry for this key — SpecYAML returns nil.
	fn.fs.cache = testutil.NewFakeCache()

	dest := make([]byte, 64)
	_, errno := fn.Read(context.Background(), dest, 0)
	if errno != syscall.ENOENT {
		t.Errorf("Read missing resource: got %v, want ENOENT", errno)
	}
}

func TestFileNode_Read_StatusYAML(t *testing.T) {
	fn, _ := newTestFileNodeWithCache(true /* isStatus */)

	dest := make([]byte, len(testSpecYAML))
	result, errno := fn.Read(context.Background(), dest, 0)
	if errno != gofs.OK {
		t.Fatalf("Read status.yaml: unexpected errno: %v", errno)
	}
	got, _ := result.Bytes(nil)
	if string(got) != testSpecYAML {
		t.Errorf("Read status.yaml: got %q, want %q", got, testSpecYAML)
	}
}

// ---------------------------------------------------------------------------
// ResourceNode.Lookup — spec.yaml and status.yaml present (mount-based)
// ---------------------------------------------------------------------------

// newPopulatedFS returns a KubemountFS with a "default" namespace, a
// "deployments" resource type, and an "nginx" deployment in the cache,
// ready for full-tree FUSE traversal.
func newPopulatedFS(t *testing.T) *KubemountFS {
	t.Helper()
	c := cache.New(nil)

	nsObj := &unstructured.Unstructured{}
	nsObj.SetName("default")
	c.Upsert(namespacesGVR, nsObj)

	depObj := &unstructured.Unstructured{}
	depObj.SetName("nginx")
	depObj.SetNamespace("default")
	c.Upsert(testDeploymentsInfo.GVR, depObj)

	disco := &testutil.FakeDiscoveryManager{
		Resources: []discovery.ResourceInfo{testDeploymentsInfo},
	}
	return newTestFSWithDiscovery(c, &testutil.FakeApplier{}, disco, false)
}

func TestResourceNodeLookup_SpecYAML_Present(t *testing.T) {
	kfs := newPopulatedFS(t)
	mnt := mountTestKubeFS(t, kfs)

	info, err := os.Stat(filepath.Join(mnt, "default", "deployments", "nginx", "spec.yaml"))
	if err != nil {
		t.Fatalf("Stat(spec.yaml): %v", err)
	}
	if info.IsDir() {
		t.Error("spec.yaml should be a regular file, not a directory")
	}
}

func TestResourceNodeLookup_StatusYAML_Present_WhenHasStatus(t *testing.T) {
	kfs := newPopulatedFS(t)
	mnt := mountTestKubeFS(t, kfs)

	info, err := os.Stat(filepath.Join(mnt, "default", "deployments", "nginx", "status.yaml"))
	if err != nil {
		t.Fatalf("Stat(status.yaml): %v", err)
	}
	if info.IsDir() {
		t.Error("status.yaml should be a regular file, not a directory")
	}
}

// ---------------------------------------------------------------------------
// Pod log file tests
// ---------------------------------------------------------------------------

// testPodsInfo is the ResourceInfo for the core pods resource.
var testPodsInfo = discovery.ResourceInfo{
	GVR:        schema.GroupVersionResource{Group: "", Version: "v1", Resource: "pods"},
	Kind:       "Pod",
	Namespaced: true,
	HasStatus:  true,
	DirName:    "pods",
}

// newPopulatedFSWithPod returns a KubemountFS with a "default" namespace and
// a "my-pod" pod whose containers are given by the containers parameter.
func newPopulatedFSWithPod(t *testing.T, containers ...string) *KubemountFS {
	t.Helper()
	c := cache.New(nil)

	nsObj := &unstructured.Unstructured{}
	nsObj.SetName("default")
	c.Upsert(namespacesGVR, nsObj)

	containerList := make([]interface{}, 0, len(containers))
	for _, cname := range containers {
		containerList = append(containerList, map[string]interface{}{"name": cname})
	}
	podObj := &unstructured.Unstructured{Object: map[string]interface{}{
		"spec": map[string]interface{}{"containers": containerList},
	}}
	podObj.SetName("my-pod")
	podObj.SetNamespace("default")
	c.Upsert(testPodsInfo.GVR, podObj)

	disco := &testutil.FakeDiscoveryManager{
		Resources: []discovery.ResourceInfo{testPodsInfo},
	}
	return newTestFSWithDiscovery(c, &testutil.FakeApplier{}, disco, false)
}

func TestResourceNode_Readdir_IncludesLogFile_ForPods(t *testing.T) {
	kfs := newPopulatedFSWithPod(t, "app")
	mnt := mountTestKubeFS(t, kfs)

	entries, err := os.ReadDir(filepath.Join(mnt, "default", "pods", "my-pod"))
	if err != nil {
		t.Fatalf("ReadDir(pod dir): %v", err)
	}
	names := make([]string, 0, len(entries))
	for _, e := range entries {
		names = append(names, e.Name())
	}

	found := false
	for _, n := range names {
		if n == "log" {
			found = true
			break
		}
	}
	if !found {
		t.Errorf("pod dir entries %v do not contain 'log'", names)
	}
}

func TestResourceNode_Readdir_IncludesPerContainerLogFiles(t *testing.T) {
	kfs := newPopulatedFSWithPod(t, "nginx", "sidecar")
	mnt := mountTestKubeFS(t, kfs)

	entries, err := os.ReadDir(filepath.Join(mnt, "default", "pods", "my-pod"))
	if err != nil {
		t.Fatalf("ReadDir(multi-container pod dir): %v", err)
	}
	names := make([]string, 0, len(entries))
	for _, e := range entries {
		names = append(names, e.Name())
	}

	for _, want := range []string{"log", "log.nginx", "log.sidecar"} {
		found := false
		for _, n := range names {
			if n == want {
				found = true
				break
			}
		}
		if !found {
			t.Errorf("pod dir entries %v missing %q", names, want)
		}
	}
}

func TestResourceNode_Lookup_LogFile_IsRegular0444(t *testing.T) {
	kfs := newPopulatedFSWithPod(t, "app")
	mnt := mountTestKubeFS(t, kfs)

	info, err := os.Stat(filepath.Join(mnt, "default", "pods", "my-pod", "log"))
	if err != nil {
		t.Fatalf("Stat(log): %v", err)
	}
	if info.IsDir() {
		t.Error("log should be a regular file, not a directory")
	}
	if info.Mode()&0777 != 0444 {
		t.Errorf("log mode = %04o, want 0444", info.Mode()&0777)
	}
}

func TestResourceNode_Lookup_UnknownContainer_ReturnsENOENT(t *testing.T) {
	c := cache.New(nil)
	podObj := &unstructured.Unstructured{Object: map[string]interface{}{
		"spec": map[string]interface{}{
			"containers": []interface{}{
				map[string]interface{}{"name": "app"},
			},
		},
	}}
	podObj.SetName("my-pod")
	podObj.SetNamespace("default")
	c.Upsert(testPodsInfo.GVR, podObj)

	kfs := newTestFS(c, &testutil.FakeApplier{}, false)
	node := &ResourceNode{
		fs:        kfs,
		namespace: "default",
		name:      "my-pod",
		info:      testPodsInfo,
	}

	// Returns ENOENT before calling NewPersistentInode; safe to call directly.
	_, errno := node.Lookup(context.Background(), "log.nonexistent", &fuse.EntryOut{})
	if errno != syscall.ENOENT {
		t.Errorf("Lookup(log.nonexistent): got %v, want ENOENT", errno)
	}
}

// ---------------------------------------------------------------------------
// RootNode.Mkdir — create Kubernetes Namespace
// ---------------------------------------------------------------------------

func TestRootNode_Mkdir_ReadOnly_ReturnsEROFS(t *testing.T) {
	kfs := newTestFS(cache.New(nil), &testutil.FakeApplier{}, true /* readOnly */)
	node := &RootNode{fs: kfs}
	_, errno := node.Mkdir(context.Background(), "new-ns", 0o755, &fuse.EntryOut{})
	if errno != syscall.EROFS {
		t.Errorf("Mkdir on read-only mount: got %v, want EROFS", errno)
	}
}

func TestRootNode_Mkdir_ClusterScope_ReturnsEEXIST(t *testing.T) {
	kfs := newTestFS(cache.New(nil), &testutil.FakeApplier{}, false)
	node := &RootNode{fs: kfs}
	_, errno := node.Mkdir(context.Background(), clusterScope, 0o755, &fuse.EntryOut{})
	if errno != syscall.EEXIST {
		t.Errorf("Mkdir(_cluster): got %v, want EEXIST", errno)
	}
}

func TestRootNode_Mkdir_ApplyError_PropagatesErrno(t *testing.T) {
	applier := &testutil.FakeApplier{ApplyErr: apierrors.NewForbidden(
		schema.GroupResource{Resource: "namespaces"}, "restricted", nil)}
	kfs := newTestFS(cache.New(nil), applier, false)
	node := &RootNode{fs: kfs}
	_, errno := node.Mkdir(context.Background(), "restricted", 0o755, &fuse.EntryOut{})
	if errno != syscall.EACCES {
		t.Errorf("Mkdir with forbidden error: got %v, want EACCES", errno)
	}
}

func TestRootNode_Mkdir_Success_CallsApplierAndUpdatesCache(t *testing.T) {
	applier := &testutil.FakeApplier{}
	c := cache.New(nil)
	kfs := newTestFS(c, applier, false)
	mnt := mountTestKubeFS(t, kfs)

	if err := os.Mkdir(filepath.Join(mnt, "staging"), 0o755); err != nil {
		t.Fatalf("mkdir staging: %v", err)
	}

	// Applier must have been called once (no dry-run — namespace has no schema to validate).
	if n := applier.RealApplyCallCount(); n != 1 {
		t.Fatalf("Apply called %d times, want 1", n)
	}
	call, ok := applier.LastApplyCall()
	if !ok {
		t.Fatal("no Apply call recorded")
	}
	if call.GVR != namespacesGVR {
		t.Errorf("GVR = %v, want %v", call.GVR, namespacesGVR)
	}
	if call.Obj.GetName() != "staging" {
		t.Errorf("name = %q, want %q", call.Obj.GetName(), "staging")
	}
	if call.Namespace != "" {
		t.Errorf("namespace = %q, want empty (Namespaces are cluster-scoped)", call.Namespace)
	}
	if !call.Opts.Force {
		t.Error("expected Force=true")
	}

	// Namespace must be in the cache immediately after mkdir.
	key := cache.ResourceKey{GVR: namespacesGVR, Name: "staging"}
	if _, ok := c.Get(key); !ok {
		t.Error("namespace not found in cache after mkdir")
	}
}

func TestRootNode_Mkdir_Success_DirectoryAppearsInReaddir(t *testing.T) {
	nsObj := &unstructured.Unstructured{}
	nsObj.SetName("default")
	c := cache.New(nil)
	c.Upsert(namespacesGVR, nsObj)

	applier := &testutil.FakeApplier{}
	kfs := newTestFS(c, applier, false)
	mnt := mountTestKubeFS(t, kfs)

	if err := os.Mkdir(filepath.Join(mnt, "staging"), 0o755); err != nil {
		t.Fatalf("mkdir staging: %v", err)
	}

	entries, err := os.ReadDir(mnt)
	if err != nil {
		t.Fatalf("ReadDir: %v", err)
	}
	found := false
	for _, e := range entries {
		if e.Name() == "staging" {
			found = true
		}
	}
	if !found {
		t.Error("staging not found in root directory listing after mkdir")
	}
}

// ---------------------------------------------------------------------------
// RootNode.Rmdir — delete Kubernetes Namespace
// ---------------------------------------------------------------------------

func TestRootNode_Rmdir_ReadOnly_ReturnsEROFS(t *testing.T) {
	kfs := newTestFS(cache.New(nil), &testutil.FakeApplier{}, true /* readOnly */)
	node := &RootNode{fs: kfs}
	if errno := node.Rmdir(context.Background(), "default"); errno != syscall.EROFS {
		t.Errorf("Rmdir on read-only mount: got %v, want EROFS", errno)
	}
}

func TestRootNode_Rmdir_ClusterScope_ReturnsEPERM(t *testing.T) {
	kfs := newTestFS(cache.New(nil), &testutil.FakeApplier{}, false)
	node := &RootNode{fs: kfs}
	if errno := node.Rmdir(context.Background(), clusterScope); errno != syscall.EPERM {
		t.Errorf("Rmdir(_cluster): got %v, want EPERM", errno)
	}
}

func TestRootNode_Rmdir_DeleteError_PropagatesErrno(t *testing.T) {
	applier := &testutil.FakeApplier{DeleteErr: apierrors.NewNotFound(
		schema.GroupResource{Resource: "namespaces"}, "gone")}
	kfs := newTestFS(cache.New(nil), applier, false)
	node := &RootNode{fs: kfs}
	if errno := node.Rmdir(context.Background(), "gone"); errno != syscall.ENOENT {
		t.Errorf("Rmdir with not-found error: got %v, want ENOENT", errno)
	}
}

func TestRootNode_Rmdir_Success_CallsDeleteAndEvictsCache(t *testing.T) {
	applier := &testutil.FakeApplier{}
	c := cache.New(nil)
	nsObj := &unstructured.Unstructured{}
	nsObj.SetName("staging")
	c.Upsert(namespacesGVR, nsObj)

	kfs := newTestFS(c, applier, false)
	mnt := mountTestKubeFS(t, kfs)

	if err := os.Remove(filepath.Join(mnt, "staging")); err != nil {
		t.Fatalf("rmdir staging: %v", err)
	}

	// Delete must have been called with the correct GVR and name.
	calls := applier.GetDeleteCalls()
	if len(calls) != 1 {
		t.Fatalf("Delete called %d times, want 1", len(calls))
	}
	if calls[0].GVR != namespacesGVR {
		t.Errorf("GVR = %v, want %v", calls[0].GVR, namespacesGVR)
	}
	if calls[0].Name != "staging" {
		t.Errorf("name = %q, want %q", calls[0].Name, "staging")
	}
	if calls[0].Namespace != "" {
		t.Errorf("namespace = %q, want empty (Namespaces are cluster-scoped)", calls[0].Namespace)
	}

	// Namespace must be gone from the cache immediately.
	if _, ok := c.Get(cache.ResourceKey{GVR: namespacesGVR, Name: "staging"}); ok {
		t.Error("namespace still in cache after rmdir")
	}
}

func TestRootNode_Rmdir_Success_DirectoryDisappearsFromReaddir(t *testing.T) {
	applier := &testutil.FakeApplier{}
	c := cache.New(nil)
	for _, name := range []string{"default", "staging"} {
		obj := &unstructured.Unstructured{}
		obj.SetName(name)
		c.Upsert(namespacesGVR, obj)
	}

	kfs := newTestFS(c, applier, false)
	mnt := mountTestKubeFS(t, kfs)

	if err := os.Remove(filepath.Join(mnt, "staging")); err != nil {
		t.Fatalf("rmdir staging: %v", err)
	}

	entries, err := os.ReadDir(mnt)
	if err != nil {
		t.Fatalf("ReadDir: %v", err)
	}
	for _, e := range entries {
		if e.Name() == "staging" {
			t.Error("staging still appears in root directory listing after rmdir")
		}
	}
}

func TestResourceNode_Readdir_NoLogFiles_ForNonPods(t *testing.T) {
	kfs := newPopulatedFS(t) // deployments resource, not pods
	mnt := mountTestKubeFS(t, kfs)

	entries, err := os.ReadDir(filepath.Join(mnt, "default", "deployments", "nginx"))
	if err != nil {
		t.Fatalf("ReadDir(deployment dir): %v", err)
	}
	for _, e := range entries {
		if e.Name() == "log" {
			t.Errorf("non-pod resource dir should not contain 'log', but got entry %q", e.Name())
		}
	}
}
