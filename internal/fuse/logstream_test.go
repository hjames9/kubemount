package kubefuse

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"os"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	gofs "github.com/hanwen/go-fuse/v2/fs"
	"github.com/hanwen/go-fuse/v2/fuse"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/hjames9/kubemount/internal/cache"
	"github.com/hjames9/kubemount/internal/config"
	"github.com/hjames9/kubemount/test/testutil"
)

// errReadCloser returns a non-EOF error on every Read.
type errReadCloser struct{ err error }

func (e *errReadCloser) Read([]byte) (int, error) { return 0, e.err }
func (e *errReadCloser) Close() error             { return nil }

// trackingCloser records whether Close was called.
type trackingCloser struct {
	io.Reader
	closed bool
}

func (t *trackingCloser) Close() error { t.closed = true; return nil }

// readWithTimeout calls LogStream.Read with a 5-second deadline. Tests
// should not need a real timeout, but the deadline prevents test hangs on bugs.
func readWithTimeout(t *testing.T, s *LogStream, dest []byte, off int64) (fuse.ReadResult, syscall.Errno) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	return s.Read(ctx, dest, off)
}

// ----------------------------------------------------------------------------
// LogStream tests
// ----------------------------------------------------------------------------

func TestLogStream_Read_ReturnsData(t *testing.T) {
	const content = "line1\nline2\n"
	s := newLogStream(io.NopCloser(strings.NewReader(content)), nil, nil, "")

	dest := make([]byte, len(content))
	result, errno := readWithTimeout(t, s, dest, 0)
	if errno != gofs.OK {
		t.Fatalf("expected OK, got %v", errno)
	}
	got, _ := result.Bytes(nil)
	if string(got) != content {
		t.Fatalf("expected %q, got %q", content, string(got))
	}
}

func TestLogStream_Read_EOF(t *testing.T) {
	s := newLogStream(io.NopCloser(strings.NewReader("")), nil, nil, "")

	dest := make([]byte, 64)
	result, errno := readWithTimeout(t, s, dest, 0)
	if errno != gofs.OK {
		t.Fatalf("expected OK on EOF, got %v", errno)
	}
	got, _ := result.Bytes(nil)
	if len(got) != 0 {
		t.Errorf("expected empty data on EOF, got %q", got)
	}
}

func TestLogStream_Read_Error(t *testing.T) {
	s := newLogStream(&errReadCloser{err: errors.New("connection reset")}, nil, nil, "")

	dest := make([]byte, 64)
	_, errno := readWithTimeout(t, s, dest, 0)
	if errno != syscall.EIO {
		t.Fatalf("expected EIO, got %v", errno)
	}
}

func TestLogStream_Release_ClosesBody(t *testing.T) {
	tc := &trackingCloser{Reader: strings.NewReader("data")}
	s := newLogStream(tc, nil, nil, "")

	if errno := s.Release(context.Background()); errno != gofs.OK {
		t.Fatalf("expected OK, got %v", errno)
	}
	if !tc.closed {
		t.Fatal("expected Close to be called on Release")
	}
}

func TestLogStream_Read_SeekableOffset(t *testing.T) {
	// Verify that re-reads at an earlier offset return buffered data.
	// Content must end with '\n' so readLoop flushes it to buf.
	const content = "ABCDEF\n"
	s := newLogStream(io.NopCloser(strings.NewReader(content)), nil, nil, "")

	// Read the whole content first.
	dest := make([]byte, len(content))
	readWithTimeout(t, s, dest, 0) //nolint:errcheck

	// Now re-read from offset 2 — must work (seekable).
	result, errno := readWithTimeout(t, s, dest, 2)
	if errno != gofs.OK {
		t.Fatalf("seek read: expected OK, got %v", errno)
	}
	got, _ := result.Bytes(nil)
	if string(got) != "CDEF\n" {
		t.Errorf("seek read: got %q, want %q", string(got), "CDEF\n")
	}
}

func TestLogStream_Read_ContextCancel_ReturnsEINTR(t *testing.T) {
	// A blocking Read on an empty, non-terminating stream should unblock
	// when the context is cancelled.
	pr, pw := io.Pipe()
	s := newLogStream(pr, nil, nil, "")
	defer pw.Close()
	defer pr.Close()

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan syscall.Errno, 1)
	go func() {
		dest := make([]byte, 64)
		_, errno := s.Read(ctx, dest, 0)
		done <- errno
	}()

	// Give the goroutine time to block, then cancel.
	time.Sleep(20 * time.Millisecond)
	cancel()

	select {
	case errno := <-done:
		if errno != syscall.EINTR {
			t.Errorf("expected EINTR after cancel, got %v", errno)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Read did not unblock after context cancel")
	}
}

// seqStreamer is a LogStreamer that returns pre-configured ReadClosers in
// order. Once the list is exhausted it returns a blocking pipe so the
// readLoop goroutine does not spin after the test assertions finish.
type seqStreamer struct {
	mu  sync.Mutex
	rcs []io.ReadCloser
	idx int
}

func (s *seqStreamer) StreamLogs(_ context.Context, _, _, _ string, _ bool, _ int64) (io.ReadCloser, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.idx < len(s.rcs) {
		rc := s.rcs[s.idx]
		s.idx++
		return rc, nil
	}
	pr, _ := io.Pipe() // block forever once list is exhausted
	return pr, nil
}

// TestLogStream_EmptyEOF_TriggersRetryAndResumesData is a regression test for
// the "tail -f stalls after initial batch" bug.
//
// When readLoop gets EOF with freshBytes==0 (the typical outcome after CopyN
// positions the new stream exactly at the current log end), it must retry
// rather than treating the stream as permanently terminated.
func TestLogStream_EmptyEOF_TriggersRetryAndResumesData(t *testing.T) {
	// Stream sequence:
	//   initial:      "" → EOF            (freshBytes=0: triggers consecutive-EOF path)
	//   reconnect #1: "world" → <blocks>  (skip=0 because buf is empty; "world" is new)
	pr, pw := io.Pipe()
	streamer := &seqStreamer{rcs: []io.ReadCloser{
		io.NopCloser(io.MultiReader(strings.NewReader("world\n"), pr)),
	}}

	kfs := &KubemountFS{
		cfg:         &config.Config{UID: uint32(os.Getuid()), GID: uint32(os.Getgid())},
		cache:       cache.New(nil),
		logStreamer: streamer,
		inodes:      NewInodeTable(),
		logger:      slog.Default(),
		nodes:       make(map[string]*gofs.Inode),
	}
	node := &LogNode{kfs: kfs, namespace: "ns", podName: "pod", container: "app"}
	s := newLogStream(io.NopCloser(strings.NewReader("")), nil, node, "app")
	// Release sets closing=true first; pw.Close() then unblocks the readLoop's
	// pr.Read so the background goroutine can exit cleanly.
	defer pw.Close()
	defer s.Release(context.Background())

	// "world" must arrive at offset 0 after the 1-second retry sleep.
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	dest := make([]byte, 5)
	result, errno := s.Read(ctx, dest, 0)
	if errno != gofs.OK {
		t.Fatalf("Read after empty-EOF retry: %v", errno)
	}
	got, _ := result.Bytes(nil)
	if string(got) != "world" {
		t.Fatalf("expected 'world', got %q", got)
	}
}

// ----------------------------------------------------------------------------
// LogNode tests
// ----------------------------------------------------------------------------

// newTestLogNode creates a bare LogNode with a minimal KubemountFS for unit
// testing. The embedded fs.Inode is zero-valued; Getattr and Open are safe to
// call without a live FUSE mount.
func newTestLogNode(namespace, podName, container string, streamer *testutil.FakeLogStreamer, c cache.Cache) *LogNode {
	if c == nil {
		c = cache.New(nil)
	}
	kfs := &KubemountFS{
		cfg: &config.Config{
			UID: uint32(os.Getuid()),
			GID: uint32(os.Getgid()),
		},
		cache:       c,
		logStreamer: streamer,
		inodes:      NewInodeTable(),
		logger:      slog.Default(),
		nodes:       make(map[string]*gofs.Inode),
	}
	return &LogNode{
		kfs:       kfs,
		namespace: namespace,
		podName:   podName,
		container: container,
	}
}

func TestLogNode_Getattr_IsRegular0444(t *testing.T) {
	n := newTestLogNode("default", "my-pod", "app", &testutil.FakeLogStreamer{}, nil)

	var out fuse.AttrOut
	errno := n.Getattr(context.Background(), nil, &out)
	if errno != gofs.OK {
		t.Fatalf("expected OK, got %v", errno)
	}
	if out.Mode&syscall.S_IFMT != syscall.S_IFREG {
		t.Errorf("expected regular file, got mode %o", out.Mode)
	}
	if out.Mode&0777 != 0444 {
		t.Errorf("expected 0444 permissions, got %04o", out.Mode&0777)
	}
}

func TestLogNode_Getattr_AttrValidIsZero(t *testing.T) {
	n := newTestLogNode("default", "my-pod", "app", &testutil.FakeLogStreamer{}, nil)

	var out fuse.AttrOut
	n.Getattr(context.Background(), nil, &out) //nolint:errcheck
	if out.AttrValid != 0 {
		t.Errorf("expected AttrValid=0 (never cache), got %d", out.AttrValid)
	}
}

func TestLogNode_Getattr_SizeReflectsBufferedBytes(t *testing.T) {
	streamer := &testutil.FakeLogStreamer{Content: "hello world\n"}
	n := newTestLogNode("default", "my-pod", "app", streamer, nil)

	fh, _, errno := n.Open(context.Background(), 0)
	if errno != gofs.OK {
		t.Fatalf("Open: %v", errno)
	}
	ls := fh.(*LogStream)

	// Read until we have data; this lets readLoop populate the buffer.
	dest := make([]byte, 64)
	readWithTimeout(t, ls, dest, 0)

	var out fuse.AttrOut
	n.Getattr(context.Background(), nil, &out)
	if out.Size == 0 {
		t.Error("expected Size > 0 after buffering log data, got 0")
	}
}

func TestLogNode_Open_FlagsHaveDirectIO_NotNonSeekable(t *testing.T) {
	streamer := &testutil.FakeLogStreamer{Content: ""}
	n := newTestLogNode("default", "my-pod", "app", streamer, nil)

	_, flags, errno := n.Open(context.Background(), 0)
	if errno != gofs.OK {
		t.Fatalf("expected OK, got %v", errno)
	}
	if flags&fuse.FOPEN_DIRECT_IO == 0 {
		t.Error("expected FOPEN_DIRECT_IO flag to be set")
	}
	if flags&fuse.FOPEN_NONSEEKABLE != 0 {
		t.Error("expected FOPEN_NONSEEKABLE to be clear (file must be seekable for tail -f)")
	}
}

func TestLogNode_Open_NamedContainer_UsesExplicitContainer(t *testing.T) {
	streamer := &testutil.FakeLogStreamer{Content: "hello logs\n"}
	n := newTestLogNode("default", "my-pod", "app", streamer, nil)

	fh, _, errno := n.Open(context.Background(), 0)
	if errno != gofs.OK {
		t.Fatalf("expected OK, got %v", errno)
	}
	if len(streamer.Calls) != 1 {
		t.Fatalf("expected 1 StreamLogs call, got %d", len(streamer.Calls))
	}
	if streamer.Calls[0].Container != "app" {
		t.Errorf("expected container 'app', got %q", streamer.Calls[0].Container)
	}
	if !streamer.Calls[0].Follow {
		t.Error("expected Follow=true")
	}
	if streamer.Calls[0].TailLines != logTailLines {
		t.Errorf("expected TailLines=%d (fast-startup tail), got %d", logTailLines, streamer.Calls[0].TailLines)
	}

	// Verify data flows through the returned handle.
	ls, ok := fh.(*LogStream)
	if !ok {
		t.Fatalf("expected *LogStream, got %T", fh)
	}
	dest := make([]byte, 64)
	result, errno2 := readWithTimeout(t, ls, dest, 0)
	if errno2 != gofs.OK {
		t.Fatalf("Read: unexpected errno %v", errno2)
	}
	got, _ := result.Bytes(nil)
	if string(got) != "hello logs\n" {
		t.Errorf("expected 'hello logs\\n', got %q", string(got))
	}
}

func TestLogNode_Open_DefaultContainer_ResolvesFromCache(t *testing.T) {
	c := cache.New(nil)
	pod := &unstructured.Unstructured{Object: map[string]interface{}{
		"apiVersion": "v1",
		"kind":       "Pod",
		"metadata":   map[string]interface{}{"name": "my-pod", "namespace": "default"},
		"spec": map[string]interface{}{
			"containers": []interface{}{
				map[string]interface{}{"name": "first"},
				map[string]interface{}{"name": "second"},
			},
		},
	}}
	c.Upsert(podsGVR, pod)

	streamer := &testutil.FakeLogStreamer{Content: "pod log"}
	// container="" → resolve first container from cache
	n := newTestLogNode("default", "my-pod", "", streamer, c)

	_, _, errno := n.Open(context.Background(), 0)
	if errno != gofs.OK {
		t.Fatalf("expected OK, got %v", errno)
	}
	if len(streamer.Calls) != 1 {
		t.Fatalf("expected 1 StreamLogs call, got %d", len(streamer.Calls))
	}
	if streamer.Calls[0].Container != "first" {
		t.Errorf("expected first container 'first', got %q", streamer.Calls[0].Container)
	}
}

func TestLogNode_Open_DefaultContainer_NoCacheEntry_CallsWithEmpty(t *testing.T) {
	// No pod in cache — container stays "" and we still call StreamLogs.
	streamer := &testutil.FakeLogStreamer{Content: ""}
	n := newTestLogNode("default", "no-such-pod", "", streamer, nil)

	_, _, errno := n.Open(context.Background(), 0)
	if errno != gofs.OK {
		t.Fatalf("expected OK, got %v", errno)
	}
	if len(streamer.Calls) != 1 {
		t.Fatalf("expected 1 call, got %d", len(streamer.Calls))
	}
	if streamer.Calls[0].Container != "" {
		t.Errorf("expected empty container, got %q", streamer.Calls[0].Container)
	}
}

func TestLogNode_Open_StreamError_ReturnsErrno(t *testing.T) {
	streamer := &testutil.FakeLogStreamer{Err: errors.New("forbidden")}
	n := newTestLogNode("default", "my-pod", "app", streamer, nil)

	_, _, errno := n.Open(context.Background(), 0)
	if errno == gofs.OK {
		t.Error("expected non-OK errno when StreamLogs fails, got OK")
	}
}

// ----------------------------------------------------------------------------
// containerNames tests
// ----------------------------------------------------------------------------

func TestContainerNames_SingleContainer(t *testing.T) {
	c := cache.New(nil)
	pod := &unstructured.Unstructured{Object: map[string]interface{}{
		"metadata": map[string]interface{}{"name": "pod1", "namespace": "ns1"},
		"spec": map[string]interface{}{
			"containers": []interface{}{
				map[string]interface{}{"name": "only"},
			},
		},
	}}
	c.Upsert(podsGVR, pod)

	kfs := &KubemountFS{cache: c}
	names := kfs.containerNames("ns1", "pod1")
	if len(names) != 1 || names[0] != "only" {
		t.Errorf("expected [only], got %v", names)
	}
}

func TestContainerNames_MultipleContainers(t *testing.T) {
	c := cache.New(nil)
	pod := &unstructured.Unstructured{Object: map[string]interface{}{
		"metadata": map[string]interface{}{"name": "pod1", "namespace": "ns1"},
		"spec": map[string]interface{}{
			"containers": []interface{}{
				map[string]interface{}{"name": "alpha"},
				map[string]interface{}{"name": "beta"},
				map[string]interface{}{"name": "gamma"},
			},
		},
	}}
	c.Upsert(podsGVR, pod)

	kfs := &KubemountFS{cache: c}
	names := kfs.containerNames("ns1", "pod1")
	if len(names) != 3 {
		t.Fatalf("expected 3 containers, got %v", names)
	}
	if names[0] != "alpha" || names[1] != "beta" || names[2] != "gamma" {
		t.Errorf("unexpected container names: %v", names)
	}
}

func TestContainerNames_PodNotInCache_ReturnsNil(t *testing.T) {
	kfs := &KubemountFS{cache: cache.New(nil)}
	names := kfs.containerNames("ns1", "missing-pod")
	if names != nil {
		t.Errorf("expected nil, got %v", names)
	}
}

func TestContainerNames_NoSpecField_ReturnsNil(t *testing.T) {
	c := cache.New(nil)
	pod := &unstructured.Unstructured{Object: map[string]interface{}{
		"metadata": map[string]interface{}{"name": "pod1", "namespace": "ns1"},
		// no "spec" field
	}}
	c.Upsert(podsGVR, pod)

	kfs := &KubemountFS{cache: c}
	names := kfs.containerNames("ns1", "pod1")
	if names != nil {
		t.Errorf("expected nil, got %v", names)
	}
}
