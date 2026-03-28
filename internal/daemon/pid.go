package daemon

import (
	"crypto/sha256"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
)

// DefaultPidFile returns the default PID file path for a given mountpoint.
// The filename is derived from a short SHA-256 hash of the mountpoint path
// so that multiple kubemount instances on the same host have distinct files.
//
// Example: ~/.kubemount/kubemount-a1b2c3d4.pid
func DefaultPidFile(mountpoint string) string {
	return defaultPath(mountpoint, ".pid")
}

// DefaultLogFile returns the default log file path for a daemon running
// against the given mountpoint. Uses the same naming scheme as DefaultPidFile.
//
// Example: ~/.kubemount/kubemount-a1b2c3d4.log
func DefaultLogFile(mountpoint string) string {
	return defaultPath(mountpoint, ".log")
}

func defaultPath(mountpoint, ext string) string {
	h := sha256.Sum256([]byte(mountpoint))
	name := fmt.Sprintf("kubemount-%x%s", h[:4], ext)
	home, err := os.UserHomeDir()
	if err != nil {
		home = "/tmp"
	}
	return filepath.Join(home, ".kubemount", name)
}

// WritePID writes the current process PID to pidFile. Intermediate
// directories are created if they do not exist.
func WritePID(pidFile string) error {
	if err := os.MkdirAll(filepath.Dir(pidFile), 0o755); err != nil {
		return fmt.Errorf("create PID file directory: %w", err)
	}
	content := strconv.Itoa(os.Getpid()) + "\n"
	return os.WriteFile(pidFile, []byte(content), 0o644)
}

// RemovePID removes the PID file at pidFile.
func RemovePID(pidFile string) error {
	return os.Remove(pidFile)
}
