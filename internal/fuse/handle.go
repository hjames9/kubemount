package kubefuse

import (
	"context"
	"log/slog"
	"sync"
	"syscall"
	"time"

	"github.com/hanwen/go-fuse/v2/fs"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"sigs.k8s.io/yaml"

	"github.com/hjames9/kubemount/internal/cache"
	"github.com/hjames9/kubemount/internal/discovery"
	"github.com/hjames9/kubemount/internal/k8s"
)

// WriteBuffer is a FUSE file handle returned by FileNode.Open when the file is
// opened for writing. It accumulates Write calls into an in-memory buffer and
// applies the result to the Kubernetes API on Flush (i.e. when the file is
// closed). Reads still go through the node's Read method (cache lookup).
type WriteBuffer struct {
	key          cache.ResourceKey
	info         discovery.ResourceInfo
	fieldManager string
	applier      k8s.Applier
	cache        cache.Cache
	logger       *slog.Logger

	mu      sync.Mutex
	buf     []byte
	flushed bool
}

var _ fs.FileWriter = (*WriteBuffer)(nil)
var _ fs.FileFlusher = (*WriteBuffer)(nil)
var _ fs.FileReleaser = (*WriteBuffer)(nil)
var _ fs.FileFsyncer = (*WriteBuffer)(nil)

// Write appends data at the given offset into the in-memory buffer, growing it
// as necessary. Concurrent writes are serialised by the mutex.
func (b *WriteBuffer) Write(_ context.Context, data []byte, off int64) (uint32, syscall.Errno) {
	b.mu.Lock()
	defer b.mu.Unlock()

	end := int(off) + len(data)
	if end > len(b.buf) {
		b.buf = append(b.buf, make([]byte, end-len(b.buf))...)
	}
	copy(b.buf[off:], data)
	return uint32(len(data)), fs.OK
}

// Flush is called when the file descriptor is closed. It parses the accumulated
// buffer as YAML, performs a dry-run server-side apply for validation, then
// applies for real. On success the cache is updated immediately (the watch
// informer will also deliver the event shortly after).
func (b *WriteBuffer) Flush(ctx context.Context) syscall.Errno {
	b.mu.Lock()
	defer b.mu.Unlock()

	if b.flushed || len(b.buf) == 0 {
		return fs.OK
	}

	// Parse the YAML written by the editor.
	obj := &unstructured.Unstructured{}
	if err := yaml.Unmarshal(b.buf, &obj.Object); err != nil {
		b.logger.Warn("write flush: invalid YAML", "key", b.key, "error", err)
		return syscall.EINVAL
	}

	// Ensure identity fields are set correctly regardless of what the editor wrote.
	obj.SetNamespace(b.key.Namespace)
	obj.SetName(b.key.Name)

	// managedFields must be absent from SSA apply requests; the API server
	// rejects any payload that includes them. Strip here as a safety net even
	// if RenderSpec already omitted them, to handle YAML pasted from outside
	// the filesystem (e.g. kubectl get -o yaml).
	obj.SetManagedFields(nil)

	opts := k8s.ApplyOptions{
		FieldManager: b.fieldManager,
		Force:        true, // take ownership of fields managed by other actors
	}

	tctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()

	// Phase 1: dry-run validates the object against the server schema without
	// persisting anything. Any error here aborts the write.
	opts.DryRun = true
	if _, err := b.applier.Apply(tctx, b.info.GVR, b.key.Namespace, obj, opts); err != nil {
		b.logger.Warn("write flush: dry-run failed", "key", b.key, "error", err)
		return mapK8sError(err)
	}

	// Phase 2: real apply.
	opts.DryRun = false
	result, err := b.applier.Apply(tctx, b.info.GVR, b.key.Namespace, obj, opts)
	if err != nil {
		b.logger.Warn("write flush: apply failed", "key", b.key, "error", err)
		return mapK8sError(err)
	}

	// Update the cache immediately so reads see the new content before the
	// watch event arrives.
	b.cache.Upsert(b.info.GVR, result)
	b.flushed = true

	b.logger.Info("applied resource", "key", b.key,
		"resourceVersion", result.GetResourceVersion())
	return fs.OK
}

// Fsync is called when the kernel requests a data sync (e.g. vim calls fsync
// before closing the fd). Writes are buffered in memory and applied to
// Kubernetes on Flush (close), so there is nothing extra to do here. We return
// OK so that callers do not see ENOSYS and treat the write as failed.
func (b *WriteBuffer) Fsync(_ context.Context, _ uint32) syscall.Errno {
	return fs.OK
}

// Release is called when the last reference to the file handle is dropped.
// The buffer is discarded; if Flush was not called (e.g. the editor quit
// without saving) any accumulated data is simply lost.
func (b *WriteBuffer) Release(_ context.Context) syscall.Errno {
	b.mu.Lock()
	b.buf = nil
	b.mu.Unlock()
	return fs.OK
}
