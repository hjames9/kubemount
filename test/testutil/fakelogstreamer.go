package testutil

import (
	"context"
	"io"
	"strings"

	"github.com/hjames9/kubemount/internal/k8s"
)

// StreamCall records a single call to FakeLogStreamer.StreamLogs.
type StreamCall struct {
	Namespace string
	Pod       string
	Container string
	Follow    bool
	TailLines int64
}

// FakeLogStreamer is a test double for k8s.LogStreamer.
type FakeLogStreamer struct {
	// Calls accumulates all StreamLogs invocations.
	Calls []StreamCall

	// Content is returned as the stream body. Reused for all calls.
	Content string

	// Err, if set, is returned instead of a stream.
	Err error
}

var _ k8s.LogStreamer = (*FakeLogStreamer)(nil)

// StreamLogs records the call and returns a reader over Content followed by a
// blocking pipe, or Err. The blocking pipe ensures the readLoop never sees EOF
// (simulating a live, running container) so reconnect is not triggered in tests.
func (f *FakeLogStreamer) StreamLogs(_ context.Context, namespace, pod, container string, follow bool, tailLines int64) (io.ReadCloser, error) {
	f.Calls = append(f.Calls, StreamCall{
		Namespace: namespace,
		Pod:       pod,
		Container: container,
		Follow:    follow,
		TailLines: tailLines,
	})
	if f.Err != nil {
		return nil, f.Err
	}
	// Deliver Content, then block indefinitely on a pipe whose writer is never
	// closed. This simulates an open log stream from a still-running container.
	pr, _ := io.Pipe()
	return io.NopCloser(io.MultiReader(strings.NewReader(f.Content), pr)), nil
}
