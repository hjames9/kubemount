package cmd

import (
	"bytes"
	"context"
	"io"
	"log/slog"
	"os"
	"strings"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/runtime/schema"

	"github.com/hjames9/kubemount/internal/discovery"
	"github.com/hjames9/kubemount/rbac"
)

func silentLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

// ---------------------------------------------------------------------------
// stubWatchManager — minimal watch.Manager for waitForSync tests
// ---------------------------------------------------------------------------

type stubWatchManager struct {
	synced func() bool
}

func (s *stubWatchManager) Start(context.Context)                       {}
func (s *stubWatchManager) AddGVR(discovery.ResourceInfo)               {}
func (s *stubWatchManager) RemoveGVR(schema.GroupVersionResource)       {}
func (s *stubWatchManager) WatchDiscovery(<-chan discovery.ChangeEvent) {}
func (s *stubWatchManager) Synced() bool                                { return s.synced() }

// ---------------------------------------------------------------------------
// waitForSync
// ---------------------------------------------------------------------------

func TestWaitForSync_ExitsWhenSynced(t *testing.T) {
	wm := &stubWatchManager{synced: func() bool { return true }}
	ctx := context.Background()

	done := make(chan struct{})
	go func() {
		waitForSync(ctx, wm, silentLogger())
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("waitForSync did not return after Synced() became true")
	}
}

func TestWaitForSync_ExitsOnContextCancel(t *testing.T) {
	// Synced() never returns true, so the only exit is context cancellation.
	wm := &stubWatchManager{synced: func() bool { return false }}
	ctx, cancel := context.WithCancel(context.Background())

	done := make(chan struct{})
	go func() {
		waitForSync(ctx, wm, silentLogger())
		close(done)
	}()

	cancel()

	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("waitForSync did not return after context cancellation")
	}
}

// ---------------------------------------------------------------------------
// runRBACPrint
// ---------------------------------------------------------------------------

// captureStdout redirects os.Stdout for the duration of fn and returns what
// was written.
func captureStdout(t *testing.T, fn func()) string {
	t.Helper()
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatalf("os.Pipe: %v", err)
	}
	old := os.Stdout
	os.Stdout = w

	fn()

	w.Close()
	os.Stdout = old

	var buf bytes.Buffer
	if _, err := io.Copy(&buf, r); err != nil {
		t.Fatalf("read captured stdout: %v", err)
	}
	r.Close()
	return buf.String()
}

func TestRunRBACPrint_OutputContainsBothDocuments(t *testing.T) {
	out := captureStdout(t, func() {
		if err := runRBACPrint(nil, nil); err != nil {
			t.Fatalf("runRBACPrint: %v", err)
		}
	})

	if !strings.Contains(out, string(rbac.ClusterRole)) {
		t.Error("output does not contain ClusterRole manifest")
	}
	if !strings.Contains(out, string(rbac.ClusterRoleBinding)) {
		t.Error("output does not contain ClusterRoleBinding manifest")
	}
}

func TestRunRBACPrint_DocumentsSeparatedByDashes(t *testing.T) {
	out := captureStdout(t, func() {
		if err := runRBACPrint(nil, nil); err != nil {
			t.Fatalf("runRBACPrint: %v", err)
		}
	})

	// The two YAML documents must be separated by a "---" line.
	if !strings.Contains(out, "\n---\n") {
		t.Errorf("output does not contain document separator (---); got:\n%s", out)
	}
}

func TestRunRBACPrint_SeparatorBetweenDocuments(t *testing.T) {
	out := captureStdout(t, func() {
		if err := runRBACPrint(nil, nil); err != nil {
			t.Fatalf("runRBACPrint: %v", err)
		}
	})

	// ClusterRole must appear before the separator, ClusterRoleBinding after.
	sepIdx := strings.Index(out, "\n---\n")
	if sepIdx < 0 {
		t.Fatal("no document separator found")
	}
	crEnd := strings.Index(out, string(rbac.ClusterRole))
	crbStart := strings.Index(out, string(rbac.ClusterRoleBinding))
	if crEnd > sepIdx {
		t.Error("ClusterRole content appears after the separator")
	}
	if crbStart < sepIdx {
		t.Error("ClusterRoleBinding content appears before the separator")
	}
}
