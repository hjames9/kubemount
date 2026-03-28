package k8s

import (
	"context"
	"io"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/client-go/kubernetes"
)

// LogStreamer opens a streaming connection to the Kubernetes pod log endpoint.
// Separated as an interface so the FUSE log path can be tested without a real cluster.
//
// tailLines, when > 0, limits the historical log lines returned before the live
// stream begins. Pass 0 to receive the full log history (used on reconnect where
// already-buffered bytes are skipped via io.CopyN).
type LogStreamer interface {
	StreamLogs(ctx context.Context, namespace, pod, container string, follow bool, tailLines int64) (io.ReadCloser, error)
}

type k8sLogStreamer struct{ clientset kubernetes.Interface }

// NewLogStreamer returns a LogStreamer backed by the typed Kubernetes client in c.
func (c *Clients) NewLogStreamer() LogStreamer {
	return &k8sLogStreamer{clientset: c.Typed}
}

func (s *k8sLogStreamer) StreamLogs(ctx context.Context, namespace, pod, container string, follow bool, tailLines int64) (io.ReadCloser, error) {
	opts := &corev1.PodLogOptions{
		Follow:    follow,
		Container: container,
	}
	if tailLines > 0 {
		opts.TailLines = &tailLines
	}
	return s.clientset.CoreV1().Pods(namespace).GetLogs(pod, opts).Stream(ctx)
}
