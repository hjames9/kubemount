package daemon

import (
	"os"
	"strconv"
	"testing"
)

func TestIsDaemon_False_WithoutEnvVar(t *testing.T) {
	t.Setenv(envDaemon, "")
	if IsDaemon() {
		t.Error("IsDaemon() = true, want false when env var is unset")
	}
}

func TestIsDaemon_True_WithEnvVar(t *testing.T) {
	t.Setenv(envDaemon, "1")
	if !IsDaemon() {
		t.Error("IsDaemon() = false, want true when KUBEMOUNT_DAEMON=1")
	}
}

func TestNotifyReady_WritesPipeAndCloses(t *testing.T) {
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatalf("os.Pipe: %v", err)
	}
	defer r.Close()

	// Point KUBEMOUNT_READY_FD at the write-end of the pipe.
	t.Setenv(envReadyFD, strconv.Itoa(int(w.Fd())))

	d := &osDaemonizer{}
	if err := d.NotifyReady(); err != nil {
		t.Fatalf("NotifyReady: %v", err)
	}

	// NotifyReady closes w; read should return immediately.
	buf := make([]byte, 1)
	n, err := r.Read(buf)
	if err != nil {
		t.Fatalf("read from pipe: %v", err)
	}
	if n != 1 {
		t.Errorf("read %d bytes, want 1", n)
	}
	if buf[0] != 1 {
		t.Errorf("pipe byte = %d, want 1", buf[0])
	}
}

func TestNotifyReady_Noop_WhenEnvNotSet(t *testing.T) {
	t.Setenv(envReadyFD, "")
	d := &osDaemonizer{}
	if err := d.NotifyReady(); err != nil {
		t.Errorf("NotifyReady without env should be noop, got error: %v", err)
	}
}

func TestWritePID_CreatesFileWithCorrectPID(t *testing.T) {
	dir := t.TempDir()
	pidFile := dir + "/test.pid"

	if err := WritePID(pidFile); err != nil {
		t.Fatalf("WritePID: %v", err)
	}

	data, err := os.ReadFile(pidFile)
	if err != nil {
		t.Fatalf("read PID file: %v", err)
	}

	// File should contain "<pid>\n".
	content := string(data)
	if len(content) == 0 {
		t.Fatal("PID file is empty")
	}
	// Strip trailing newline.
	if content[len(content)-1] == '\n' {
		content = content[:len(content)-1]
	}
	pid, err := strconv.Atoi(content)
	if err != nil {
		t.Fatalf("PID file content %q is not an integer: %v", content, err)
	}
	if pid != os.Getpid() {
		t.Errorf("PID file contains %d, want %d (current PID)", pid, os.Getpid())
	}
}

func TestRemovePID_RemovesFile(t *testing.T) {
	dir := t.TempDir()
	pidFile := dir + "/test.pid"

	if err := WritePID(pidFile); err != nil {
		t.Fatalf("setup WritePID: %v", err)
	}

	if err := RemovePID(pidFile); err != nil {
		t.Fatalf("RemovePID: %v", err)
	}

	if _, err := os.Stat(pidFile); !os.IsNotExist(err) {
		t.Errorf("PID file still exists after RemovePID (stat err: %v)", err)
	}
}
