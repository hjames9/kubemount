package daemon

import (
	"crypto/sha256"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// expectedHash returns the 8-hex-char suffix that DefaultPidFile / DefaultLogFile
// embed for a given mountpoint, so tests stay in sync with the implementation.
func expectedHash(mountpoint string) string {
	h := sha256.Sum256([]byte(mountpoint))
	return fmt.Sprintf("%x", h[:4])
}

// ---------------------------------------------------------------------------
// DefaultPidFile
// ---------------------------------------------------------------------------

func TestDefaultPidFile_HasPidExtension(t *testing.T) {
	path := DefaultPidFile("/mnt/k8s")
	if !strings.HasSuffix(path, ".pid") {
		t.Errorf("DefaultPidFile = %q, want suffix .pid", path)
	}
}

func TestDefaultPidFile_ContainsMountpointHash(t *testing.T) {
	mountpoint := "/mnt/k8s"
	path := DefaultPidFile(mountpoint)
	hash := expectedHash(mountpoint)
	base := filepath.Base(path)
	if !strings.Contains(base, hash) {
		t.Errorf("DefaultPidFile basename %q does not contain hash %q", base, hash)
	}
}

func TestDefaultPidFile_Deterministic(t *testing.T) {
	if DefaultPidFile("/mnt/a") != DefaultPidFile("/mnt/a") {
		t.Error("DefaultPidFile returned different values for the same mountpoint")
	}
}

func TestDefaultPidFile_DifferentMountpoints_DifferentPaths(t *testing.T) {
	a := DefaultPidFile("/mnt/a")
	b := DefaultPidFile("/mnt/b")
	if a == b {
		t.Errorf("DefaultPidFile returned same path %q for different mountpoints", a)
	}
}

// ---------------------------------------------------------------------------
// DefaultLogFile
// ---------------------------------------------------------------------------

func TestDefaultLogFile_HasLogExtension(t *testing.T) {
	path := DefaultLogFile("/mnt/k8s")
	if !strings.HasSuffix(path, ".log") {
		t.Errorf("DefaultLogFile = %q, want suffix .log", path)
	}
}

func TestDefaultLogFile_SameHashAsPidFile(t *testing.T) {
	// Both files for the same mountpoint should share the same hash component
	// so operators can correlate them easily.
	mountpoint := "/mnt/k8s"
	pidBase := strings.TrimSuffix(filepath.Base(DefaultPidFile(mountpoint)), ".pid")
	logBase := strings.TrimSuffix(filepath.Base(DefaultLogFile(mountpoint)), ".log")
	if pidBase != logBase {
		t.Errorf("pid base %q != log base %q for mountpoint %q", pidBase, logBase, mountpoint)
	}
}

// ---------------------------------------------------------------------------
// WritePID — intermediate directory creation
// ---------------------------------------------------------------------------

func TestWritePID_CreatesIntermediateDirectories(t *testing.T) {
	dir := t.TempDir()
	// Nest several levels that do not yet exist.
	pidFile := filepath.Join(dir, "a", "b", "c", "test.pid")

	if err := WritePID(pidFile); err != nil {
		t.Fatalf("WritePID: %v", err)
	}
	if _, err := os.Stat(pidFile); err != nil {
		t.Errorf("PID file not found after WritePID: %v", err)
	}
}

// ---------------------------------------------------------------------------
// RemovePID — error on missing file
// ---------------------------------------------------------------------------

func TestRemovePID_ErrorOnMissingFile(t *testing.T) {
	dir := t.TempDir()
	if err := RemovePID(filepath.Join(dir, "nonexistent.pid")); err == nil {
		t.Error("RemovePID on nonexistent file should return an error, got nil")
	}
}
