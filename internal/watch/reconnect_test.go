package watch

import (
	"context"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/runtime/schema"
	toolscache "k8s.io/client-go/tools/cache"
)

// compile-time assertion that stubInformer satisfies the interface.
var _ toolscache.SharedIndexInformer = (*stubInformer)(nil)

// stubInformer implements toolscache.SharedIndexInformer for reconnectLoop
// tests. Only Run has meaningful behaviour; all other methods are no-ops.
type stubInformer struct {
	runFn func(stopCh <-chan struct{})
}

func (s *stubInformer) Run(stopCh <-chan struct{}) {
	if s.runFn != nil {
		s.runFn(stopCh)
		return
	}
	<-stopCh
}

func (s *stubInformer) HasSynced() bool                                         { return true }
func (s *stubInformer) IsStopped() bool                                         { return false }
func (s *stubInformer) LastSyncResourceVersion() string                         { return "" }
func (s *stubInformer) GetStore() toolscache.Store                              { return nil }
func (s *stubInformer) GetController() toolscache.Controller                    { return nil }
func (s *stubInformer) GetIndexer() toolscache.Indexer                          { return nil }
func (s *stubInformer) AddIndexers(toolscache.Indexers) error                   { return nil }
func (s *stubInformer) SetWatchErrorHandler(toolscache.WatchErrorHandler) error { return nil }
func (s *stubInformer) SetTransform(toolscache.TransformFunc) error             { return nil }
func (s *stubInformer) AddEventHandler(toolscache.ResourceEventHandler) (toolscache.ResourceEventHandlerRegistration, error) {
	return nil, nil
}
func (s *stubInformer) AddEventHandlerWithResyncPeriod(toolscache.ResourceEventHandler, time.Duration) (toolscache.ResourceEventHandlerRegistration, error) {
	return nil, nil
}
func (s *stubInformer) AddEventHandlerWithOptions(toolscache.ResourceEventHandler, toolscache.HandlerOptions) (toolscache.ResourceEventHandlerRegistration, error) {
	return nil, nil
}
func (s *stubInformer) RemoveEventHandler(toolscache.ResourceEventHandlerRegistration) error {
	return nil
}
func (s *stubInformer) RunWithContext(ctx context.Context) { s.Run(ctx.Done()) }
func (s *stubInformer) SetWatchErrorHandlerWithContext(toolscache.WatchErrorHandlerWithContext) error {
	return nil
}

var testGVR = schema.GroupVersionResource{Group: "apps", Version: "v1", Resource: "deployments"}

// ---------------------------------------------------------------------------
// TestReconnectLoop_ExitsOnContextCancel
// ---------------------------------------------------------------------------

func TestReconnectLoop_ExitsOnContextCancel(t *testing.T) {
	// stubInformer blocks until stopCh is closed (default behaviour).
	stub := &stubInformer{}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		reconnectLoop(ctx, testGVR, stub, silentLogger())
		close(done)
	}()

	cancel()

	select {
	case <-done:
		// reconnectLoop exited cleanly after context cancel.
	case <-time.After(5 * time.Second):
		t.Fatal("reconnectLoop did not exit after context cancel")
	}
}

// ---------------------------------------------------------------------------
// TestReconnectLoop_PanicRecovery
//
// A panic inside Run must be caught; the loop must not propagate the panic to
// the caller. After cancelling the context the loop should exit cleanly.
// ---------------------------------------------------------------------------

func TestReconnectLoop_PanicRecovery(t *testing.T) {
	panicked := make(chan struct{})

	stub := &stubInformer{
		runFn: func(stopCh <-chan struct{}) {
			select {
			case <-panicked:
				// Second and subsequent calls: block normally.
				<-stopCh
			default:
				close(panicked)
				panic("simulated informer panic")
			}
		},
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		reconnectLoop(ctx, testGVR, stub, silentLogger())
		close(done)
	}()

	// Wait for the panic to be recovered.
	select {
	case <-panicked:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for informer panic")
	}

	// Cancel context so the loop exits from the backoff select.
	cancel()

	select {
	case <-done:
		// Loop exited cleanly — panic was recovered and did not propagate.
	case <-time.After(5 * time.Second):
		t.Fatal("reconnectLoop did not exit after context cancel following panic")
	}
}
