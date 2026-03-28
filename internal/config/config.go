package config

import (
	"errors"
	"fmt"
	"os"
	"time"
)

// Config holds all runtime configuration for a kubemount mount. It is
// constructed once at startup from CLI flags and passed read-only to every
// component.
type Config struct {
	// Kubernetes access
	Kubeconfig  string
	KubeContext string
	Server      string
	Token       string
	ClientCert  string
	ClientKey   string
	CAFile      string

	// Mount target
	Mountpoint string

	// Behaviour flags
	ReadOnly   bool
	AllowOther bool
	Namespace  string // if set, restrict to a single namespace
	UID        uint32 // inode owner uid; defaults to process uid
	GID        uint32 // inode owner gid; defaults to process gid

	// Write path
	FieldManager string // server-side apply field manager; default "kubemount"

	// Discovery
	DiscoveryTTL time.Duration // how often to re-run discovery; 0 means once at startup

	// API client rate limiting
	QPS   float32
	Burst int

	// Logging
	LogLevel  string // debug, info, warn, error
	LogFormat string // text, json
	LogFile   string // empty = stderr

	// Daemon mode
	DaemonMode bool
	PidFile    string
}

// Defaults applied when not overridden by flags.
const (
	DefaultFieldManager = "kubemount"
	DefaultDiscoveryTTL = 5 * time.Minute
	DefaultQPS          = float32(20)
	DefaultBurst        = 30
	DefaultLogLevel     = "info"
	DefaultLogFormat    = "text"
)

// Options is the input to Load, populated by the CLI layer.
type Options struct {
	Kubeconfig  string
	KubeContext string
	Server      string
	Token       string
	ClientCert  string
	ClientKey   string
	CAFile      string

	Mountpoint string

	ReadOnly   bool
	AllowOther bool
	Namespace  string
	UID        uint32
	GID        uint32

	FieldManager string

	DiscoveryTTL time.Duration

	QPS   float32
	Burst int

	LogLevel  string
	LogFormat string
	LogFile   string

	DaemonMode bool
	PidFile    string
}

// Load validates opts and returns a ready-to-use Config, or an error if
// required fields are missing or inconsistent.
func Load(opts Options) (*Config, error) {
	if opts.Mountpoint == "" {
		return nil, errors.New("mountpoint is required")
	}

	if _, err := os.Stat(opts.Mountpoint); err != nil {
		return nil, fmt.Errorf("mountpoint %q: %w", opts.Mountpoint, err)
	}

	fm := opts.FieldManager
	if fm == "" {
		fm = DefaultFieldManager
	}

	discoveryTTL := opts.DiscoveryTTL
	if discoveryTTL == 0 {
		discoveryTTL = DefaultDiscoveryTTL
	}

	qps := opts.QPS
	if qps == 0 {
		qps = DefaultQPS
	}

	burst := opts.Burst
	if burst == 0 {
		burst = DefaultBurst
	}

	logLevel := opts.LogLevel
	if logLevel == "" {
		logLevel = DefaultLogLevel
	}

	logFormat := opts.LogFormat
	if logFormat == "" {
		logFormat = DefaultLogFormat
	}

	return &Config{
		Kubeconfig:   opts.Kubeconfig,
		KubeContext:  opts.KubeContext,
		Server:       opts.Server,
		Token:        opts.Token,
		ClientCert:   opts.ClientCert,
		ClientKey:    opts.ClientKey,
		CAFile:       opts.CAFile,
		Mountpoint:   opts.Mountpoint,
		ReadOnly:     opts.ReadOnly,
		AllowOther:   opts.AllowOther,
		Namespace:    opts.Namespace,
		UID:          opts.UID,
		GID:          opts.GID,
		FieldManager: fm,
		DiscoveryTTL: discoveryTTL,
		QPS:          qps,
		Burst:        burst,
		LogLevel:     logLevel,
		LogFormat:    logFormat,
		LogFile:      opts.LogFile,
		DaemonMode:   opts.DaemonMode,
		PidFile:      opts.PidFile,
	}, nil
}
