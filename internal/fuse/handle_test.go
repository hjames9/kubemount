package kubefuse

import (
	"context"
	"log/slog"
	"syscall"
	"testing"

	gofs "github.com/hanwen/go-fuse/v2/fs"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"

	"github.com/hjames9/kubemount/internal/cache"
	"github.com/hjames9/kubemount/internal/discovery"
	"github.com/hjames9/kubemount/test/testutil"
)

// newTestWriteBuffer builds a WriteBuffer wired to the supplied applier.
// A real cache is used so that Upsert behaviour can be observed.
func newTestWriteBuffer(applier *testutil.FakeApplier) *WriteBuffer {
	gvr := schema.GroupVersionResource{Group: "apps", Version: "v1", Resource: "deployments"}
	return &WriteBuffer{
		key: cache.ResourceKey{
			GVR:       gvr,
			Namespace: "default",
			Name:      "nginx",
		},
		info: discovery.ResourceInfo{
			GVR:        gvr,
			Kind:       "Deployment",
			Namespaced: true,
			HasStatus:  true,
		},
		fieldManager: "kubemount",
		applier:      applier,
		cache:        cache.New(nil),
		logger:       slog.Default(),
	}
}

// validDeploymentYAML is minimal YAML that unmarshals successfully.
const validDeploymentYAML = `apiVersion: apps/v1
kind: Deployment
metadata:
  name: nginx
  namespace: default
  resourceVersion: "42"
spec:
  replicas: 1
`

// writeAll is a helper that calls Write once with the full payload at offset 0.
func writeAll(t *testing.T, wb *WriteBuffer, data []byte) {
	t.Helper()
	n, errno := wb.Write(context.Background(), data, 0)
	if errno != gofs.OK {
		t.Fatalf("Write: unexpected errno: %v", errno)
	}
	if int(n) != len(data) {
		t.Fatalf("Write: got n=%d, want %d", n, len(data))
	}
}

// ---------------------------------------------------------------------------
// TestWriteBuffer_Write_AccumulatesBytes
// ---------------------------------------------------------------------------

func TestWriteBuffer_Write_AccumulatesBytes(t *testing.T) {
	wb := newTestWriteBuffer(&testutil.FakeApplier{})

	chunk1 := []byte("hello ")
	chunk2 := []byte("world")

	if n, errno := wb.Write(context.Background(), chunk1, 0); errno != gofs.OK || int(n) != len(chunk1) {
		t.Fatalf("Write chunk1: n=%d errno=%v", n, errno)
	}

	if n, errno := wb.Write(context.Background(), chunk2, int64(len(chunk1))); errno != gofs.OK || int(n) != len(chunk2) {
		t.Fatalf("Write chunk2: n=%d errno=%v", n, errno)
	}

	want := "hello world"
	if got := string(wb.buf); got != want {
		t.Errorf("accumulated buf = %q, want %q", got, want)
	}
}

// ---------------------------------------------------------------------------
// TestWriteBuffer_Flush_ParsesYAML
// ---------------------------------------------------------------------------

func TestWriteBuffer_Flush_ParsesYAML(t *testing.T) {
	fa := &testutil.FakeApplier{}
	wb := newTestWriteBuffer(fa)

	writeAll(t, wb, []byte(validDeploymentYAML))

	if errno := wb.Flush(context.Background()); errno != gofs.OK {
		t.Fatalf("Flush: unexpected errno: %v", errno)
	}

	// Apply should have been called (dry-run + real).
	if fa.RealApplyCallCount() != 1 {
		t.Errorf("real Apply calls = %d, want 1", fa.RealApplyCallCount())
	}
}

// ---------------------------------------------------------------------------
// TestWriteBuffer_Flush_ExtractsResourceVersion
// ---------------------------------------------------------------------------

func TestWriteBuffer_Flush_ExtractsResourceVersion(t *testing.T) {
	fa := &testutil.FakeApplier{}
	wb := newTestWriteBuffer(fa)

	writeAll(t, wb, []byte(validDeploymentYAML))

	if errno := wb.Flush(context.Background()); errno != gofs.OK {
		t.Fatalf("Flush: unexpected errno: %v", errno)
	}

	// The parsed object passed to Apply must carry the resourceVersion from YAML.
	if len(fa.ApplyCalls) == 0 {
		t.Fatal("no Apply calls recorded")
	}
	got := fa.ApplyCalls[0].Obj.GetResourceVersion()
	if got != "42" {
		t.Errorf("resourceVersion in Apply object = %q, want %q", got, "42")
	}
}

// ---------------------------------------------------------------------------
// TestWriteBuffer_Flush_DryRunFirst
// ---------------------------------------------------------------------------

func TestWriteBuffer_Flush_DryRunFirst(t *testing.T) {
	fa := &testutil.FakeApplier{}
	wb := newTestWriteBuffer(fa)

	writeAll(t, wb, []byte(validDeploymentYAML))

	if errno := wb.Flush(context.Background()); errno != gofs.OK {
		t.Fatalf("Flush: unexpected errno: %v", errno)
	}

	// First call must be dry-run, second must be the real apply.
	if len(fa.ApplyCalls) < 2 {
		t.Fatalf("expected at least 2 Apply calls, got %d", len(fa.ApplyCalls))
	}
	if !fa.ApplyCalls[0].Opts.DryRun {
		t.Error("first Apply call was not dry-run")
	}
	if fa.ApplyCalls[1].Opts.DryRun {
		t.Error("second Apply call was dry-run (expected real apply)")
	}
}

// ---------------------------------------------------------------------------
// TestWriteBuffer_Flush_DryRunFails_NoRealApply
// ---------------------------------------------------------------------------

func TestWriteBuffer_Flush_DryRunFails_NoRealApply(t *testing.T) {
	fa := &testutil.FakeApplier{
		DryRunErr: apierrors.NewInvalid(
			schema.GroupKind{Group: "apps", Kind: "Deployment"},
			"nginx", nil,
		),
	}
	wb := newTestWriteBuffer(fa)

	writeAll(t, wb, []byte(validDeploymentYAML))

	errno := wb.Flush(context.Background())
	if errno == gofs.OK {
		t.Fatal("Flush: expected non-OK errno, got OK")
	}
	if fa.RealApplyCallCount() != 0 {
		t.Errorf("real Apply calls = %d, want 0 (dry-run should abort)", fa.RealApplyCallCount())
	}
}

// ---------------------------------------------------------------------------
// TestWriteBuffer_Flush_ConflictReturnsESTALE
// ---------------------------------------------------------------------------

func TestWriteBuffer_Flush_ConflictReturnsESTALE(t *testing.T) {
	conflictErr := apierrors.NewConflict(
		schema.GroupResource{Group: "apps", Resource: "deployments"},
		"nginx",
		nil,
	)
	fa := &testutil.FakeApplier{ApplyErr: conflictErr}
	wb := newTestWriteBuffer(fa)

	writeAll(t, wb, []byte(validDeploymentYAML))

	errno := wb.Flush(context.Background())
	if errno != syscall.ESTALE {
		t.Errorf("Flush on conflict: got %v, want syscall.ESTALE", errno)
	}
}

// ---------------------------------------------------------------------------
// TestWriteBuffer_Flush_InvalidYAML_ReturnsEINVAL
// ---------------------------------------------------------------------------

func TestWriteBuffer_Flush_InvalidYAML_ReturnsEINVAL(t *testing.T) {
	wb := newTestWriteBuffer(&testutil.FakeApplier{})

	writeAll(t, wb, []byte("{{not: valid: yaml::"))

	errno := wb.Flush(context.Background())
	if errno != syscall.EINVAL {
		t.Errorf("Flush on invalid YAML: got %v, want syscall.EINVAL", errno)
	}
}

// ---------------------------------------------------------------------------
// TestWriteBuffer_Flush_EmptyBuffer_IsNoop
// ---------------------------------------------------------------------------

func TestWriteBuffer_Flush_EmptyBuffer_IsNoop(t *testing.T) {
	fa := &testutil.FakeApplier{}
	wb := newTestWriteBuffer(fa)

	// Flush without any Write calls — should be a no-op.
	if errno := wb.Flush(context.Background()); errno != gofs.OK {
		t.Errorf("Flush on empty buffer: unexpected errno: %v", errno)
	}
	if len(fa.ApplyCalls) != 0 {
		t.Errorf("Apply called %d times on empty-buffer flush, want 0", len(fa.ApplyCalls))
	}
}

// ---------------------------------------------------------------------------
// TestWriteBuffer_Flush_UpsertsCacheOnSuccess
// ---------------------------------------------------------------------------

func TestWriteBuffer_Flush_UpsertsCacheOnSuccess(t *testing.T) {
	// Build a result object with a bumped resourceVersion so we can detect it.
	result := &unstructured.Unstructured{}
	result.SetName("nginx")
	result.SetNamespace("default")
	result.SetResourceVersion("43")

	fa := &testutil.FakeApplier{ApplyResult: result}
	wb := newTestWriteBuffer(fa)

	writeAll(t, wb, []byte(validDeploymentYAML))

	if errno := wb.Flush(context.Background()); errno != gofs.OK {
		t.Fatalf("Flush: unexpected errno: %v", errno)
	}

	// Cache should now contain the updated object.
	key := wb.key
	entry, ok := wb.cache.Get(key)
	if !ok {
		t.Fatal("cache.Get: resource not found after flush")
	}
	if entry.ResourceVersion != "43" {
		t.Errorf("cached resourceVersion = %q, want %q", entry.ResourceVersion, "43")
	}
}
