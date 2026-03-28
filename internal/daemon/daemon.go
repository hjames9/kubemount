// Package daemon implements background-process management for kubemount.
// It provides a re-exec-based daemonization mechanism: the parent process
// launches a child copy of itself with a sentinel environment variable set,
// waits for a readiness signal over a pipe, then exits. The child runs the
// full mount lifecycle and signals readiness just before serving FUSE requests.
package daemon

import (
	"fmt"
	"io"
	"os"
	"os/exec"
	"strconv"
	"time"
)

const (
	// envDaemon is set to "1" in the daemon child's environment so it can
	// distinguish itself from the original parent process.
	envDaemon = "KUBEMOUNT_DAEMON"

	// envReadyFD holds the file descriptor number of the write-end of the
	// readiness pipe, passed from parent to child via ExtraFiles.
	envReadyFD = "KUBEMOUNT_READY_FD"

	// readyTimeout is how long the parent waits for the daemon child to
	// signal readiness before giving up.
	readyTimeout = 30 * time.Second
)

// IsDaemon reports whether the current process is a daemon child launched by
// a parent that called Daemonize. It checks for the KUBEMOUNT_DAEMON=1 env
// variable set by osDaemonizer.Daemonize.
func IsDaemon() bool {
	return os.Getenv(envDaemon) == "1"
}

// Daemonizer manages the parent-to-child re-exec daemonization lifecycle.
type Daemonizer interface {
	// Daemonize re-execs the current binary as a background process, waits
	// up to 30 seconds for the child to call NotifyReady, then causes the
	// parent to exit with os.Exit(0). Returns an error if the child cannot
	// be started or the timeout expires.
	Daemonize() error

	// NotifyReady signals the parent that the daemon is fully initialized
	// and ready to serve requests. Must be called by the daemon child.
	// It is a no-op when not running as a daemon child.
	NotifyReady() error
}

// New returns a production Daemonizer that performs real re-exec.
func New() Daemonizer {
	return &osDaemonizer{}
}

// NewNoop returns a no-op Daemonizer that succeeds without doing anything.
// Intended for use in unit tests.
func NewNoop() Daemonizer {
	return &noopDaemonizer{}
}

// osDaemonizer is the production implementation of Daemonizer.
type osDaemonizer struct{}

// Daemonize re-execs the current binary as a background process.
//
// Mechanism:
//  1. Create an OS pipe (r, w).
//  2. Start a child process with os.Args, KUBEMOUNT_DAEMON=1, and
//     KUBEMOUNT_READY_FD=3 in its environment. The write-end of the pipe (w)
//     is passed as ExtraFiles[0], which becomes fd 3 in the child.
//  3. Close the write-end in the parent (only the child writes).
//  4. Read one byte from the read-end with a 30-second timeout. A successful
//     read means the child is ready; the parent calls os.Exit(0).
//  5. On timeout the parent returns an error; the child is left orphaned and
//     will eventually fail when its own timeout expires.
func (d *osDaemonizer) Daemonize() error {
	r, w, err := os.Pipe()
	if err != nil {
		return fmt.Errorf("create readiness pipe: %w", err)
	}

	cmd := exec.Command(os.Args[0], os.Args[1:]...)
	cmd.Stdin = os.Stdin
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr
	cmd.Env = append(os.Environ(),
		envDaemon+"=1",
		envReadyFD+"=3", // ExtraFiles[0] lands at fd 3 in the child
	)
	cmd.ExtraFiles = []*os.File{w} // fd 3

	if err := cmd.Start(); err != nil {
		r.Close()
		w.Close()
		return fmt.Errorf("start daemon child: %w", err)
	}
	w.Close() // parent never writes to the pipe

	// Wait for readiness signal from child.
	type result struct{ err error }
	done := make(chan result, 1)
	go func() {
		buf := make([]byte, 1)
		_, err := r.Read(buf)
		if err != nil && err != io.EOF {
			done <- result{fmt.Errorf("read readiness pipe: %w", err)}
			return
		}
		done <- result{}
	}()

	select {
	case res := <-done:
		r.Close()
		if res.err != nil {
			return res.err
		}
		// Child signalled readiness — parent's job is done.
		os.Exit(0)
	case <-time.After(readyTimeout):
		r.Close()
		return fmt.Errorf("timed out waiting for daemon readiness (%s)", readyTimeout)
	}

	return nil // unreachable; os.Exit above terminates the parent
}

// NotifyReady signals the parent that the daemon is fully ready. It writes
// one byte to the file descriptor named by KUBEMOUNT_READY_FD and then
// closes it. If the env variable is not set (i.e. not running as daemon
// child) this is a no-op.
func (d *osDaemonizer) NotifyReady() error {
	fdStr := os.Getenv(envReadyFD)
	if fdStr == "" {
		return nil
	}
	fd, err := strconv.Atoi(fdStr)
	if err != nil {
		return fmt.Errorf("invalid %s %q: %w", envReadyFD, fdStr, err)
	}
	f := os.NewFile(uintptr(fd), "readiness-pipe")
	if f == nil {
		return fmt.Errorf("invalid file descriptor %d for readiness pipe", fd)
	}
	_, err = f.Write([]byte{1})
	f.Close()
	return err
}

// noopDaemonizer is a no-op Daemonizer for use in tests.
type noopDaemonizer struct{}

func (d *noopDaemonizer) Daemonize() error   { return nil }
func (d *noopDaemonizer) NotifyReady() error { return nil }
