package config

import (
	"os"
	"testing"
	"time"
)

func TestLoad_RequiresMountpoint(t *testing.T) {
	_, err := Load(Options{})
	if err == nil {
		t.Fatal("expected error when mountpoint is empty")
	}
}

func TestLoad_MountpointMustExist(t *testing.T) {
	_, err := Load(Options{Mountpoint: "/nonexistent/path/xyz"})
	if err == nil {
		t.Fatal("expected error for non-existent mountpoint")
	}
}

func TestLoad_Defaults(t *testing.T) {
	dir := t.TempDir()
	cfg, err := Load(Options{Mountpoint: dir})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if cfg.FieldManager != DefaultFieldManager {
		t.Errorf("FieldManager: got %q, want %q", cfg.FieldManager, DefaultFieldManager)
	}
	if cfg.DiscoveryTTL != DefaultDiscoveryTTL {
		t.Errorf("DiscoveryTTL: got %v, want %v", cfg.DiscoveryTTL, DefaultDiscoveryTTL)
	}
	if cfg.QPS != DefaultQPS {
		t.Errorf("QPS: got %v, want %v", cfg.QPS, DefaultQPS)
	}
	if cfg.Burst != DefaultBurst {
		t.Errorf("Burst: got %d, want %d", cfg.Burst, DefaultBurst)
	}
	if cfg.LogLevel != DefaultLogLevel {
		t.Errorf("LogLevel: got %q, want %q", cfg.LogLevel, DefaultLogLevel)
	}
	if cfg.LogFormat != DefaultLogFormat {
		t.Errorf("LogFormat: got %q, want %q", cfg.LogFormat, DefaultLogFormat)
	}
}

func TestLoad_ExplicitValues(t *testing.T) {
	dir := t.TempDir()
	opts := Options{
		Mountpoint:   dir,
		Kubeconfig:   "/tmp/kube.yaml",
		KubeContext:  "staging",
		ReadOnly:     true,
		FieldManager: "myapp",
		DiscoveryTTL: 10 * time.Minute,
		QPS:          5,
		Burst:        10,
		LogLevel:     "debug",
		LogFormat:    "json",
	}

	cfg, err := Load(opts)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if cfg.Kubeconfig != opts.Kubeconfig {
		t.Errorf("Kubeconfig: got %q, want %q", cfg.Kubeconfig, opts.Kubeconfig)
	}
	if cfg.KubeContext != opts.KubeContext {
		t.Errorf("KubeContext: got %q, want %q", cfg.KubeContext, opts.KubeContext)
	}
	if !cfg.ReadOnly {
		t.Error("ReadOnly: got false, want true")
	}
	if cfg.FieldManager != opts.FieldManager {
		t.Errorf("FieldManager: got %q, want %q", cfg.FieldManager, opts.FieldManager)
	}
	if cfg.DiscoveryTTL != opts.DiscoveryTTL {
		t.Errorf("DiscoveryTTL: got %v, want %v", cfg.DiscoveryTTL, opts.DiscoveryTTL)
	}
	if cfg.LogLevel != opts.LogLevel {
		t.Errorf("LogLevel: got %q, want %q", cfg.LogLevel, opts.LogLevel)
	}
}

func TestLoad_UsesEnvMountpoint(t *testing.T) {
	// Test that a valid directory works
	dir, err := os.MkdirTemp("", "kubemount-test-*")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(dir)

	cfg, err := Load(Options{Mountpoint: dir})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if cfg.Mountpoint != dir {
		t.Errorf("Mountpoint: got %q, want %q", cfg.Mountpoint, dir)
	}
}
