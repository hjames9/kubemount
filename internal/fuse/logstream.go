package kubefuse

import (
	"bytes"
	"context"
	"io"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/hanwen/go-fuse/v2/fs"
	"github.com/hanwen/go-fuse/v2/fuse"
	"k8s.io/apimachinery/pkg/runtime/schema"

	"github.com/hjames9/kubemount/internal/cache"
)

// podsGVR is the canonical GVR for core pods. Only pods expose log files.
var podsGVR = schema.GroupVersionResource{Group: "", Version: "v1", Resource: "pods"}

func isPodGVR(gvr schema.GroupVersionResource) bool { return gvr == podsGVR }

// containerNames returns the ordered container names from the pod's cached spec.
// Returns nil if the pod is not in the cache or has no spec.containers field.
func (kfs *KubemountFS) containerNames(namespace, podName string) []string {
	cr, ok := kfs.cache.Get(cache.ResourceKey{
		GVR:       podsGVR,
		Namespace: namespace,
		Name:      podName,
	})
	if !ok {
		return nil
	}
	spec, ok := cr.Object.Object["spec"].(map[string]interface{})
	if !ok {
		return nil
	}
	raw, ok := spec["containers"].([]interface{})
	if !ok {
		return nil
	}
	names := make([]string, 0, len(raw))
	for _, c := range raw {
		if cm, ok := c.(map[string]interface{}); ok {
			if name, ok := cm["name"].(string); ok && name != "" {
				names = append(names, name)
			}
		}
	}
	return names
}

// ----------------------------------------------------------------------------
// LogNode — a streaming log file for a pod container
// ----------------------------------------------------------------------------

// LogNode is a read-only streaming file that exposes pod logs.
// It appears as "log" or "log.<container>" inside a pod's ResourceNode directory.
type LogNode struct {
	fs.Inode
	kfs       *KubemountFS
	namespace string
	podName   string
	container string // "" = resolve default (first) container at Open time

	// size is the high-water mark of bytes buffered by open LogStream handles.
	// It only ever increases, so tail(1) never observes a false truncation.
	size atomic.Int64
}

var _ fs.NodeGetattrer = (*LogNode)(nil)
var _ fs.NodeOpener = (*LogNode)(nil)

func (n *LogNode) Getattr(_ context.Context, fh fs.FileHandle, out *fuse.AttrOut) syscall.Errno {
	// 1 ns bypasses go-fuse's zero-AttrTimeout override (see Lookup comment)
	// while still expiring on the next kernel jiffies tick.
	out.AttrValid = 0
	out.AttrValidNsec = 1
	out.Mode = syscall.S_IFREG | 0444
	out.Uid = n.kfs.cfg.UID
	out.Gid = n.kfs.cfg.GID
	// Use the open LogStream's own buffer length as the file size.
	// The Linux kernel does not pass the file handle in GETATTR requests;
	// go-fuse substitutes the first open handle for the inode (see the
	// FUSE_GETATTR_FH comment in go-fuse/fs/bridge.go). Each LogStream has
	// an independent buffer starting from the most recent logTailLines lines,
	// so its len(buf) is the correct size for the fd that tail(1) has open.
	// Falling back to n.size (global high-water mark) for stat() calls that
	// arrive before any handle is open; that path is used by ls(1) etc.
	if ls, ok := fh.(*LogStream); ok {
		ls.mu.Lock()
		out.Size = uint64(len(ls.buf))
		ls.mu.Unlock()
	} else {
		out.Size = uint64(n.size.Load())
	}
	return fs.OK
}

// logTailLines is the number of log lines fetched on the initial open and on
// every reconnect. 100 lines is small enough that the Kubernetes API delivers
// them all within one HTTP response chunk — well under the waitInitialBuf
// 500 ms window — while being large enough that the anchor (last 3 complete
// lines of the buffer) is always contained in the reconnect stream, making
// skipOverlap reliable.
const logTailLines int64 = 100

// Open starts a streaming log connection for this pod container.
// FOPEN_DIRECT_IO bypasses the kernel page cache so that each open fd has its
// own independent stream. FOPEN_NONSEEKABLE is intentionally NOT set: the
// LogStream buffer makes all past offsets available, so lseek(2) calls from
// tools like tail(1) succeed and return correct data without an ESPIPE error.
func (n *LogNode) Open(_ context.Context, _ uint32) (fs.FileHandle, uint32, syscall.Errno) {
	container := n.container
	if container == "" {
		if names := n.kfs.containerNames(n.namespace, n.podName); len(names) > 0 {
			container = names[0]
		}
	}
	// A cancellable context is critical: when the idle watchdog detects that
	// the Kubernetes API has gone silent (open Follow=true stream, no bytes),
	// it calls cancelRc() to interrupt the pending rc.Read() in readLoop.
	// Using rc.Close() alone is insufficient because the Go HTTP transport
	// does not interrupt a blocked Read on close — only context cancellation
	// reliably unblocks it.
	ctx, cancelRc := context.WithCancel(context.Background())
	rc, err := n.kfs.logStreamer.StreamLogs(ctx, n.namespace, n.podName, container, true, logTailLines)
	if err != nil {
		cancelRc()
		return nil, 0, mapK8sError(err)
	}
	ls := newLogStream(rc, cancelRc, n, container)
	// Wait briefly for the initial batch so that the kernel's cached i_size
	// is non-zero by the time Open returns. The readLoop calls
	// InodeNotifyStoreCache on each chunk, which updates i_size directly in
	// the kernel inode (lseek(SEEK_END) reads i_size without triggering
	// GETATTR, so this is the only mechanism that works). Without this wait
	// there is a race where tail(1) calls lseek(SEEK_END) before the first
	// chunk arrives and gets 0, causing it to stream the entire log history.
	ls.waitInitialBuf(500 * time.Millisecond)
	return ls, fuse.FOPEN_DIRECT_IO, fs.OK
}

// ----------------------------------------------------------------------------
// LogStream — per-open file handle for a streaming pod log connection
// ----------------------------------------------------------------------------

// LogStream is the per-open file handle returned by LogNode.Open.
// A background goroutine reads from the HTTP body and appends bytes to an
// in-memory buffer. Read calls serve data from that buffer by offset, blocking
// until the requested bytes are available. This makes the file seekable, which
// allows tail(1) -f to function correctly.
//
// The Kubernetes API returns io.EOF after delivering all current log data even
// with Follow=true on some clusters (notably kind). readLoop reconnects
// transparently on every such EOF so that tail(1) -f continues to receive new
// lines as the container produces them. Each reconnect fetches the last
// logTailLines lines and uses skipOverlap to resume from the correct position.
//
// On clusters that keep the Follow=true stream open but stop sending bytes
// (silent stream stall), the idle watchdog detects the stall after idleTimeout
// and cancels the stream context so that readLoop's blocked rc.Read unblocks
// and triggers a reconnect.
type LogStream struct {
	mu      sync.Mutex
	cond    *sync.Cond
	buf     []byte // growing log content buffer; never shrinks; always ends on a '\n' boundary
	done    bool   // true once readLoop has exited permanently
	closing bool   // set by Release; tells reconnect to stop retrying
	err     error  // set before done if the stream ended with a non-recoverable error

	// partialLine buffers bytes received from the current stream that have not
	// yet been terminated by '\n'. It is never flushed to buf until a '\n'
	// arrives. This keeps buf anchor-clean (no partial lines), so that
	// skipOverlap's anchor is always a sequence of complete newline-terminated
	// lines that TailLines history is guaranteed to reproduce exactly.
	// partialLine is only accessed by the readLoop goroutine (no mutex needed).
	partialLine []byte

	rc        io.ReadCloser
	cancelRc  context.CancelFunc // cancels s.rc's HTTP request context; nil for non-HTTP streams (tests)
	logNode   *LogNode           // may be nil in tests
	container string             // resolved container name; set by LogNode.Open for reconnect use
}

var _ fs.FileReader = (*LogStream)(nil)
var _ fs.FileReleaser = (*LogStream)(nil)

// newLogStream creates a LogStream and starts its background reader goroutine.
// cancelRc cancels the HTTP request context for rc; pass nil for non-HTTP
// streams in tests (in which case Release falls back to rc.Close only).
// container must be the fully-resolved container name (not empty unless the
// pod has no containers) so that reconnect can re-open the correct stream.
func newLogStream(rc io.ReadCloser, cancelRc context.CancelFunc, node *LogNode, container string) *LogStream {
	s := &LogStream{rc: rc, cancelRc: cancelRc, logNode: node, container: container}
	s.cond = sync.NewCond(&s.mu)
	go s.readLoop()
	return s
}

// eofRetryDelay is how long readLoop sleeps before reconnecting when the
// Kubernetes API closes the Follow=true stream without delivering new bytes.
// Some Kubernetes API server implementations close Follow=true streams
// immediately after delivering the current log history instead of keeping
// the connection open. In that case readLoop polls by reconnecting every
// eofRetryDelay seconds until a new line appears or the file is closed.
const eofRetryDelay = 2 * time.Second

// idleTimeout is how long readLoop waits for the Kubernetes API to send bytes
// before cancelling and reconnecting the stream. Some K8s implementations
// (notably kind) keep the Follow=true connection open after delivering initial
// log data but stop sending new bytes — the stream goes silent without EOF.
// The idle watchdog detects this condition by cancelling the HTTP request
// context, which reliably unblocks the pending rc.Read in readLoop (unlike
// rc.Close, which the Go HTTP transport does not honour for in-progress reads).
// The value is chosen to be safely above the longest normal inter-log pause.
const idleTimeout = 15 * time.Second

// readLoop reads from the HTTP body and appends bytes to buf until the stream
// ends permanently. It reconnects on any premature stream close:
//
//   - Non-EOF error (including idle watchdog context cancellation, HTTP reset,
//     GOAWAY, etc.): reconnect immediately.
//   - io.EOF after delivering new bytes: the Kubernetes API returns EOF after
//     all current log data even with Follow=true on some clusters. Reconnect
//     immediately so tail(1) -f sees the next line without delay.
//   - io.EOF with zero new bytes: the stream is caught up to the live log end
//     (no new lines since last reconnect). Sleep eofRetryDelay then retry.
//     This polling loop runs indefinitely until Release() closes the stream.
func (s *LogStream) readLoop() {
	defer func() {
		s.mu.Lock()
		s.done = true
		s.cond.Broadcast()
		s.mu.Unlock()
	}()

	tmp := make([]byte, 32*1024)
	// freshBytes counts complete-line bytes flushed to buf from the current
	// stream connection. It is reset to 0 after each successful reconnect.
	// Only complete-line bytes count; partial bytes buffered in partialLine
	// are not counted until they are flushed on the next '\n'.
	freshBytes := 0

	// startWatchdog returns a pair of functions: reset (call after each chunk
	// of bytes arrives to postpone the deadline) and stop (call before
	// cancelling/reconnecting so the timer does not fire on a stale context).
	// The watchdog reads s.cancelRc under the lock at fire time, so it always
	// cancels the context that is currently active for s.rc.
	startWatchdog := func() (reset func(), stop func()) {
		t := time.AfterFunc(idleTimeout, func() {
			s.mu.Lock()
			cancelRc := s.cancelRc
			closing := s.closing
			s.mu.Unlock()
			if !closing && cancelRc != nil {
				// Cancel the HTTP request context so that the pending
				// s.rc.Read in readLoop returns immediately with an error.
				// This is the only reliable way to unblock a Go HTTP read.
				cancelRc()
			}
		})
		return func() { t.Reset(idleTimeout) }, func() { t.Stop() }
	}

	resetWatchdog, stopWatchdog := startWatchdog()

	for {
		n, err := s.rc.Read(tmp)
		if n > 0 {
			resetWatchdog() // bytes received; postpone idle deadline
			// Split on newlines: only flush complete lines to buf. Partial
			// bytes (no trailing '\n') are held in partialLine. This keeps
			// buf anchor-clean so that skipOverlap's anchor is always a
			// sequence of complete lines that TailLines history reproduces
			// exactly, preventing "diverged" anchor corruption.
			data := tmp[:n]
			for len(data) > 0 {
				nl := bytes.IndexByte(data, '\n')
				if nl < 0 {
					// No newline in this chunk; buffer it.
					s.partialLine = append(s.partialLine, data...)
					break
				}
				// Complete a line: flush partialLine + data[0:nl+1] to buf.
				line := data[:nl+1]
				data = data[nl+1:]
				s.mu.Lock()
				if len(s.partialLine) > 0 {
					s.buf = append(s.buf, s.partialLine...)
					freshBytes += len(s.partialLine)
					s.partialLine = s.partialLine[:0]
				}
				s.buf = append(s.buf, line...)
				freshBytes += len(line)
				newLen := int64(len(s.buf))
				if s.logNode != nil {
					s.updateNodeSize(newLen)
				}
				s.cond.Broadcast()
				s.mu.Unlock()
			}
		}
		if err != nil {
			stopWatchdog()
			if err == io.EOF {
				if s.logNode != nil {
					s.mu.Lock()
					closing := s.closing
					bufLen := len(s.buf)
					s.mu.Unlock()
					s.logNode.kfs.logger.Debug("readLoop EOF",
						"freshBytes", freshBytes, "closing", closing, "bufLen", bufLen)
					if !closing {
						if freshBytes == 0 {
							// No new bytes since the last reconnect: we are
							// caught up to the live log end. Sleep briefly so
							// the container can produce new output before the
							// next reconnect attempt.
							time.Sleep(eofRetryDelay)
						}
						ok := s.reconnect()
						s.logNode.kfs.logger.Debug("reconnect result", "ok", ok)
						if ok {
							freshBytes = 0
							s.partialLine = s.partialLine[:0] // discard stale partial bytes
							resetWatchdog, stopWatchdog = startWatchdog()
							continue
						}
					}
				}
				// File closed (closing=true) or reconnect failed.
				return
			}
			// Non-EOF error (includes context cancellation from idle watchdog,
			// network reset, HTTP/2 GOAWAY, etc.) — reconnect to survive.
			if s.logNode != nil {
				s.logNode.kfs.logger.Debug("readLoop non-EOF error", "err", err)
			}
			if s.logNode != nil && s.reconnect() {
				freshBytes = 0
				s.partialLine = s.partialLine[:0]
				resetWatchdog, stopWatchdog = startWatchdog()
				continue
			}
			// No logNode (unit tests) or reconnect exhausted: report EIO.
			s.mu.Lock()
			s.err = err
			s.mu.Unlock()
			return
		}
	}
}

// reconnect closes the current HTTP body and opens a fresh log stream from the
// Kubernetes API, using skipOverlap to find the overlap point and resume from
// there. It retries up to maxReconnectAttempts times with exponential backoff
// (1 s → 60 s). Returns true if a working stream is now in s.rc; false if all
// attempts failed or Release was called.
//
// Each attempt creates a fresh cancellable context so that the idle watchdog
// can interrupt a silent stream by cancelling the context rather than just
// closing the body (which the Go HTTP transport does not honour mid-read).
const maxReconnectAttempts = 10

func (s *LogStream) reconnect() bool {
	s.mu.Lock()
	if s.closing {
		s.mu.Unlock()
		return false
	}
	oldRc := s.rc
	oldCancelRc := s.cancelRc
	s.mu.Unlock()

	// Cancel the old HTTP stream context (may already be cancelled by the
	// watchdog or a network error; cancelling an already-cancelled context
	// is a no-op). Then close the body to release transport resources.
	if oldCancelRc != nil {
		oldCancelRc()
	}
	oldRc.Close()

	backoff := time.Second
	for i := 0; i < maxReconnectAttempts; i++ {
		s.mu.Lock()
		if s.closing {
			s.mu.Unlock()
			return false
		}
		s.mu.Unlock()

		ctx, cancelRc := context.WithCancel(context.Background())
		rc, err := s.logNode.kfs.logStreamer.StreamLogs(
			ctx, s.logNode.namespace, s.logNode.podName, s.container, true, logTailLines)
		if err != nil {
			cancelRc()
			time.Sleep(backoff)
			backoff = min(backoff*2, 60*time.Second)
			continue
		}

		// skipOverlap always closes rc (on both failure and success).
		newRc, ok := s.skipOverlap(rc)
		if !ok {
			// skipOverlap closed rc; cancel the context too.
			cancelRc()
			time.Sleep(backoff)
			backoff = min(backoff*2, 60*time.Second)
			continue
		}

		// skipOverlap closed the HTTP body; cancel the context to release
		// transport resources. newRc is a NopCloser(bytes.Reader) that never
		// blocks, so there is no live HTTP stream to cancel going forward.
		cancelRc()

		// One final closing check before committing the new stream.
		s.mu.Lock()
		if s.closing {
			s.mu.Unlock()
			newRc.Close()
			return false
		}
		s.rc = newRc
		s.cancelRc = nil // no live HTTP stream; watchdog has nothing to cancel
		s.mu.Unlock()
		return true
	}
	return false
}

// skipAnchorLines is the number of complete (newline-terminated) log lines
// used as the overlap anchor on reconnect. Using whole lines keeps the anchor
// byte-aligned with pod output and means the anchor is found near the end of
// the reconnect stream's tail-limited history.
const skipAnchorLines = 3

// skipOverlap reads from the reconnect stream rc until it finds the last
// skipAnchorLines complete lines of s.buf (the "anchor"), then returns a
// ReadCloser that delivers only the genuinely new bytes that follow.
//
// Because buf always ends on a '\n' boundary (readLoop only flushes complete
// lines), the anchor is always a clean sequence of newline-terminated lines
// that TailLines history is guaranteed to reproduce. There are no
// "trailingIncomplete" partial bytes to account for.
//
// The returned ReadCloser is always a NopCloser wrapping a bytes.Reader; it
// never holds a reference to rc. rc is always closed by skipOverlap (on both
// success and failure) so the caller must not close it. Closing rc immediately
// prevents the live HTTP stream from delivering bytes that K8s has not yet
// committed to TailLines history, which would otherwise corrupt the anchor on
// the next reconnect. readLoop becomes a pure polling loop: it reads the
// confirmed TailLines bytes, hits EOF, sleeps eofRetryDelay if nothing new
// arrived, then reconnects and polls again.
func (s *LogStream) skipOverlap(rc io.ReadCloser) (io.ReadCloser, bool) {
	s.mu.Lock()
	anchor := lastCompleteLines(s.buf, skipAnchorLines)
	s.mu.Unlock()

	if len(anchor) == 0 {
		// Buffer has no complete lines yet: nothing to skip, deliver rc directly.
		return rc, true
	}

	// Read from rc incrementally until the anchor is found.
	// maxSearch is generous enough to cover the full tail-limited history
	// (logTailLines lines × typical line size) with room to spare.
	maxSearch := max(len(anchor)*20, 64*1024)
	prebuf := make([]byte, 0, min(maxSearch, 8*1024))
	tmp := make([]byte, 4*1024)
	var loopErr error
	for len(prebuf) < maxSearch {
		n, err := rc.Read(tmp)
		prebuf = append(prebuf, tmp[:n]...)
		if err != nil {
			loopErr = err
			break
		}
		if bytes.Contains(prebuf, anchor) {
			break
		}
	}

	idx := bytes.LastIndex(prebuf, anchor)
	if s.logNode != nil {
		s.logNode.kfs.logger.Debug("skipOverlap",
			"anchorLen", len(anchor), "prebufLen", len(prebuf),
			"found", idx >= 0, "loopErr", loopErr)
	}
	if idx < 0 {
		// Anchor not found: the reconnect stream does not overlap with the
		// current buffer (possible if the pod produces log lines faster than
		// logTailLines can cover). Signal failure so the caller retries.
		rc.Close()
		return nil, false
	}

	// afterAnchor holds any complete lines from TailLines that come after the
	// anchor — i.e., lines not yet in buf. Close rc immediately so the live
	// HTTP stream cannot deliver uncommitted bytes that would corrupt future
	// anchors.
	afterAnchor := prebuf[idx+len(anchor):]
	_ = loopErr
	rc.Close()

	if s.logNode != nil {
		s.logNode.kfs.logger.Debug("skipOverlap result",
			"afterAnchorLen", len(afterAnchor))
	}
	return io.NopCloser(bytes.NewReader(afterAnchor)), true
}

// lastCompleteLines returns the last n complete (newline-terminated) lines
// from buf. Returns nil if buf contains fewer than one complete line.
func lastCompleteLines(buf []byte, n int) []byte {
	end := len(buf)
	// Trim any trailing incomplete line.
	for end > 0 && buf[end-1] != '\n' {
		end--
	}
	if end == 0 {
		return nil
	}
	start := end
	count := 0
	// Count n+1 newlines backward to find the start of the n-th line from end.
	for start > 0 && count <= n {
		start--
		if buf[start] == '\n' {
			count++
		}
	}
	if start > 0 {
		start++ // advance past the '\n' that precedes our window
	}
	return buf[start:end]
}

// quiesceFor is how long the stream must be idle (no new bytes) before
// waitInitialBuf concludes that the Kubernetes API has finished delivering
// the initial log history and the buffer is complete. 150 ms is enough for
// typical inter-log pauses while still being fast for the Open call.
const quiesceFor = 150 * time.Millisecond

// waitInitialBuf blocks until the initial log history has been fully buffered
// or timeout elapses. It is called from LogNode.Open so that fstat() sees the
// correct file size and tail(1) -f can seek to the true end of the initial
// history before following live output.
//
// The wait has two phases:
//  1. Block until any bytes arrive (the stream is alive).
//  2. Wait for the stream to quiesce — no new bytes for quiesceFor — which
//     signals that the Kubernetes API has finished delivering historical lines.
//     Each time new data arrives the quiesce clock resets.
func (s *LogStream) waitInitialBuf(timeout time.Duration) {
	deadline := time.Now().Add(timeout)

	// Phase 1: wait for first data.
	first := time.AfterFunc(timeout, s.cond.Broadcast)
	s.mu.Lock()
	for len(s.buf) == 0 && !s.done && time.Now().Before(deadline) {
		s.cond.Wait()
	}
	if len(s.buf) == 0 || s.done {
		s.mu.Unlock()
		first.Stop()
		return
	}
	s.mu.Unlock()
	first.Stop()

	// Phase 2: wait for quiescence.
	// Each time new bytes arrive, cond.Broadcast is called by readLoop;
	// we reset the quiesce timer and loop. When the timer fires with no
	// new bytes, we declare the initial burst complete.
	for time.Now().Before(deadline) {
		s.mu.Lock()
		before := len(s.buf)
		s.mu.Unlock()

		qt := time.AfterFunc(quiesceFor, s.cond.Broadcast)
		end := time.Now().Add(quiesceFor)

		s.mu.Lock()
		for len(s.buf) == before && !s.done && time.Now().Before(end) {
			s.cond.Wait()
		}
		after := len(s.buf)
		s.mu.Unlock()
		qt.Stop()

		if after == before || s.done {
			return // quiesced — initial burst is complete
		}
		// New data arrived; reset quiesce clock.
	}
}

// updateNodeSize atomically sets logNode.size to max(current, newSize).
func (s *LogStream) updateNodeSize(newSize int64) {
	for {
		old := s.logNode.size.Load()
		if newSize <= old || s.logNode.size.CompareAndSwap(old, newSize) {
			return
		}
	}
}

// Read serves bytes from the in-memory buffer at the requested offset. It
// blocks until data is available at that offset, the stream ends, or ctx is
// cancelled. The offset is fully honoured: seeks to any previously-buffered
// position return the correct data, making tail(1) -f work without errors.
func (s *LogStream) Read(ctx context.Context, dest []byte, off int64) (fuse.ReadResult, syscall.Errno) {
	offset := int(off)

	// Monitor ctx cancellation and wake any blocked cond.Wait so the FUSE
	// request does not block indefinitely after the fd is closed or the mount
	// is unmounted.
	stopped := make(chan struct{})
	go func() {
		select {
		case <-ctx.Done():
			s.cond.Broadcast()
		case <-stopped:
		}
	}()
	defer close(stopped)

	s.mu.Lock()
	defer s.mu.Unlock()

	for offset >= len(s.buf) && !s.done {
		if ctx.Err() != nil {
			return nil, syscall.EINTR
		}
		s.cond.Wait()
	}

	if ctx.Err() != nil {
		return nil, syscall.EINTR
	}
	if offset >= len(s.buf) {
		// Stream ended with no data at this offset.
		if s.err != nil {
			return nil, syscall.EIO
		}
		return fuse.ReadResultData(nil), fs.OK // EOF — cat exits cleanly
	}

	end := offset + len(dest)
	if end > len(s.buf) {
		end = len(s.buf)
	}
	data := make([]byte, end-offset)
	copy(data, s.buf[offset:end])
	return fuse.ReadResultData(data), fs.OK
}

// Release cancels the HTTP request context and closes the body, terminating
// the server-side log stream and signalling the readLoop not to reconnect.
// Cancelling the context is the reliable way to unblock a pending rc.Read in
// the Go HTTP transport; rc.Close alone is not sufficient.
func (s *LogStream) Release(_ context.Context) syscall.Errno {
	s.mu.Lock()
	s.closing = true
	rc := s.rc
	cancelRc := s.cancelRc
	s.mu.Unlock()
	if cancelRc != nil {
		cancelRc()
	}
	rc.Close()
	return fs.OK
}
