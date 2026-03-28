package watch

import (
	"context"
	"log/slog"
	"time"

	"k8s.io/apimachinery/pkg/runtime/schema"
	toolscache "k8s.io/client-go/tools/cache"
)

const (
	initialBackoff = 1 * time.Second
	maxBackoff     = 5 * time.Minute
)

// reconnectLoop runs informer.Run(ctx.Done()) in a loop, restarting it with
// exponential backoff if it exits unexpectedly (e.g. due to a panic in an
// event handler or a fatal watch error). When ctx is cancelled the loop exits.
//
// Note: client-go's SharedIndexInformer handles normal watch reconnection
// (including 410 Gone / relist) internally. This loop exists primarily to
// recover from panics in our own event handlers.
func reconnectLoop(
	ctx context.Context,
	gvr schema.GroupVersionResource,
	informer toolscache.SharedIndexInformer,
	logger *slog.Logger,
) {
	backoff := initialBackoff

	for {
		func() {
			defer func() {
				if r := recover(); r != nil {
					logger.Error("informer panic recovered; will restart",
						"gvr", gvr, "panic", r)
				}
			}()
			// informer.Run blocks until ctx.Done() is closed or the informer
			// encounters an unrecoverable error.
			informer.Run(ctx.Done())
		}()

		// If the context was cancelled, exit cleanly.
		if ctx.Err() != nil {
			return
		}

		logger.Warn("informer exited unexpectedly; restarting",
			"gvr", gvr, "backoff", backoff)

		select {
		case <-ctx.Done():
			return
		case <-time.After(backoff):
			backoff = min(backoff*2, maxBackoff)
		}
	}
}

func min(a, b time.Duration) time.Duration {
	if a < b {
		return a
	}
	return b
}
