package cmd

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	gofs "github.com/hanwen/go-fuse/v2/fs"
	gofuse "github.com/hanwen/go-fuse/v2/fuse"
	"github.com/spf13/cobra"
	k8sdiscovery "k8s.io/client-go/discovery"
	"k8s.io/client-go/discovery/cached/memory"
	"k8s.io/client-go/rest"

	"github.com/hjames9/kubemount/internal/cache"
	"github.com/hjames9/kubemount/internal/config"
	"github.com/hjames9/kubemount/internal/daemon"
	"github.com/hjames9/kubemount/internal/discovery"
	kubefuse "github.com/hjames9/kubemount/internal/fuse"
	"github.com/hjames9/kubemount/internal/k8s"
	"github.com/hjames9/kubemount/internal/watch"
)

// mountFlags holds the raw CLI flag values before they are validated into a
// config.Config.
var mountFlags struct {
	kubeconfig   string
	context      string
	server       string
	token        string
	clientCert   string
	clientKey    string
	caFile       string
	namespace    string
	readOnly     bool
	allowOther   bool
	uid          int
	gid          int
	fieldManager string
	discoveryTTL time.Duration
	qps          float32
	burst        int
	logLevel     string
	logFormat    string
	logFile      string
	daemon       bool
	pidFile      string
}

var mountCmd = &cobra.Command{
	Use:   "mount <mountpoint>",
	Short: "Mount the Kubernetes cluster at the given directory",
	Long: `Mount a Kubernetes cluster as a FUSE filesystem at <mountpoint>.

The mountpoint must be an existing, empty directory. kubemount runs in the
foreground by default; press Ctrl-C or send SIGTERM to unmount cleanly.

Use --daemon to run in the background. In daemon mode kubemount re-execs
itself as a background process, waits until the filesystem is ready, then
returns. Logs are written to ~/.kubemount/<hash>.log unless --log-file is set.

Examples:
  kubemount mount /mnt/k8s
  kubemount mount --daemon /mnt/k8s
  kubemount mount --context staging /mnt/k8s
  kubemount mount --kubeconfig /etc/k8s/prod.yaml --read-only /mnt/k8s`,
	Args: cobra.ExactArgs(1),
	RunE: runMount,
}

func init() {
	rootCmd.AddCommand(mountCmd)

	f := mountCmd.Flags()

	// Kubernetes access
	f.StringVar(&mountFlags.kubeconfig, "kubeconfig", "",
		"path to kubeconfig file (defaults to $KUBECONFIG or ~/.kube/config)")
	f.StringVar(&mountFlags.context, "context", "",
		"kubeconfig context to use (defaults to current context)")
	f.StringVar(&mountFlags.server, "server", "",
		"kubernetes API server URL (overrides kubeconfig)")
	f.StringVar(&mountFlags.token, "token", "",
		"bearer token for authentication (use with --server)")
	f.StringVar(&mountFlags.clientCert, "client-certificate", "",
		"path to client certificate file")
	f.StringVar(&mountFlags.clientKey, "client-key", "",
		"path to client key file")
	f.StringVar(&mountFlags.caFile, "certificate-authority", "",
		"path to certificate authority file")

	// Mount options
	f.StringVar(&mountFlags.namespace, "namespace", "",
		"restrict to a single namespace (empty = all namespaces)")
	f.BoolVar(&mountFlags.readOnly, "read-only", false,
		"mount the filesystem read-only")
	f.BoolVar(&mountFlags.allowOther, "allow-other", false,
		"allow other users to access the mount (requires user_allow_other in /etc/fuse.conf)")
	f.IntVar(&mountFlags.uid, "uid", -1,
		"uid that owns all inodes (default: process uid)")
	f.IntVar(&mountFlags.gid, "gid", -1,
		"gid that owns all inodes (default: process gid)")

	// Write path
	f.StringVar(&mountFlags.fieldManager, "field-manager", config.DefaultFieldManager,
		"server-side apply field manager name")

	// Discovery
	f.DurationVar(&mountFlags.discoveryTTL, "discovery-ttl", config.DefaultDiscoveryTTL,
		"how often to refresh the API resource list (0 = once at startup)")

	// Rate limiting
	f.Float32Var(&mountFlags.qps, "qps", config.DefaultQPS,
		"maximum API requests per second")
	f.IntVar(&mountFlags.burst, "burst", config.DefaultBurst,
		"maximum burst size for API requests")

	// Logging
	f.StringVar(&mountFlags.logLevel, "log-level", config.DefaultLogLevel,
		"log verbosity level: debug, info, warn, error")
	f.StringVar(&mountFlags.logFormat, "log-format", config.DefaultLogFormat,
		"log output format: text, json")
	f.StringVar(&mountFlags.logFile, "log-file", "",
		"write logs to this file instead of stderr")

	// Daemon mode
	f.BoolVarP(&mountFlags.daemon, "daemon", "d", false,
		"run in the background as a daemon process")
	f.StringVar(&mountFlags.pidFile, "pid-file", "",
		"path to PID file (default: ~/.kubemount/<hash>.pid, only used in daemon mode)")
}

func runMount(cmd *cobra.Command, args []string) error {
	mountpoint := args[0]

	// Daemon mode: if the user asked for --daemon and this is the parent
	// process, re-exec as a background child and wait for its readiness
	// signal. Daemonize() calls os.Exit(0) on success so the parent never
	// reaches the code below.
	if mountFlags.daemon && !daemon.IsDaemon() {
		if err := daemon.New().Daemonize(); err != nil {
			return fmt.Errorf("daemonize: %w", err)
		}
	}

	// Daemon child: if no log file was specified, redirect output to a
	// stable per-mountpoint file so logs are not lost when the parent exits.
	if mountFlags.daemon && mountFlags.logFile == "" {
		mountFlags.logFile = daemon.DefaultLogFile(mountpoint)
	}

	// Resolve uid/gid: -1 means "use process identity".
	uid := os.Getuid()
	if mountFlags.uid >= 0 {
		uid = mountFlags.uid
	}
	gid := os.Getgid()
	if mountFlags.gid >= 0 {
		gid = mountFlags.gid
	}

	// Build and validate config.
	opts := config.Options{
		Kubeconfig:   mountFlags.kubeconfig,
		KubeContext:  mountFlags.context,
		Server:       mountFlags.server,
		Token:        mountFlags.token,
		ClientCert:   mountFlags.clientCert,
		ClientKey:    mountFlags.clientKey,
		CAFile:       mountFlags.caFile,
		Mountpoint:   mountpoint,
		ReadOnly:     mountFlags.readOnly,
		AllowOther:   mountFlags.allowOther,
		Namespace:    mountFlags.namespace,
		UID:          uint32(uid),
		GID:          uint32(gid),
		FieldManager: mountFlags.fieldManager,
		DiscoveryTTL: mountFlags.discoveryTTL,
		QPS:          mountFlags.qps,
		Burst:        mountFlags.burst,
		LogLevel:     mountFlags.logLevel,
		LogFormat:    mountFlags.logFormat,
		LogFile:      mountFlags.logFile,
		DaemonMode:   mountFlags.daemon,
		PidFile:      mountFlags.pidFile,
	}

	cfg, err := config.Load(opts)
	if err != nil {
		return fmt.Errorf("configuration error: %w", err)
	}

	// Set up structured logger.
	logger := buildLogger(cfg)

	logger.Info("kubemount starting",
		"mountpoint", cfg.Mountpoint,
		"context", cfg.KubeContext,
		"read-only", cfg.ReadOnly,
		"uid", cfg.UID,
		"gid", cfg.GID,
		"daemon", cfg.DaemonMode,
	)

	// Warn if the resolved uid/gid differs from the process identity but
	// --allow-other is not set: FUSE restricts mount access to the mounting
	// process, so the target user would be locked out.
	if (cfg.UID != uint32(os.Getuid()) || cfg.GID != uint32(os.Getgid())) && !cfg.AllowOther {
		logger.Warn("--uid/--gid differs from process identity but --allow-other is not set; " +
			"the target user will not be able to access the mount")
	}

	// Build Kubernetes clients.
	clients, err := k8s.NewClients(cfg)
	if err != nil {
		return fmt.Errorf("create k8s clients: %w", err)
	}

	// Validate credentials eagerly before mounting (surfaces auth errors early).
	healthCtx, healthCancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer healthCancel()

	if err := clients.HealthCheck(healthCtx); err != nil {
		return fmt.Errorf("kubernetes API unreachable: %w", err)
	}
	logger.Info("kubernetes API reachable")

	// Build a dedicated discovery client with a lower rate limit and an
	// in-memory HTTP cache (etag-based) to reduce load on the API server.
	discoCfg := rest.CopyConfig(clients.Config)
	discoCfg.QPS = 2
	discoCfg.Burst = 4
	rawDiscoClient, err := k8sdiscovery.NewDiscoveryClientForConfig(discoCfg)
	if err != nil {
		return fmt.Errorf("create discovery client: %w", err)
	}
	cachedDiscoClient := memory.NewMemCacheClient(rawDiscoClient)

	// Run resource discovery.
	disco := discovery.NewManager(cachedDiscoClient, cfg, logger)
	if err := disco.Start(healthCtx); err != nil {
		return fmt.Errorf("resource discovery: %w", err)
	}
	resources := disco.AllResources()
	logger.Info("discovery complete", "resources", len(resources))

	// Create the in-process resource cache and watch manager.
	c := cache.New(nil)
	watchMgr := watch.New(clients.Dynamic, c, cfg.Namespace, logger)

	// The root context governs the entire lifecycle of the watch goroutines.
	// It is cancelled when the FUSE server exits (or on signal).
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	watchMgr.Start(ctx)
	// Subscribe to discovery changes so informers start/stop as CRDs are
	// installed or removed.
	watchMgr.WatchDiscovery(disco.Subscribe())
	for _, info := range resources {
		watchMgr.AddGVR(info)
	}

	// Wait until all informers have completed their initial list+watch sync,
	// so the cache is fully populated before we start serving FUSE requests.
	waitForSync(ctx, watchMgr, logger)

	// Build the FUSE filesystem.
	applier := k8s.NewApplier(clients)
	filesys := kubefuse.New(cfg, clients, disco, c, watchMgr, applier, clients.NewLogStreamer(), logger)

	// Wire cache invalidation → kernel cache invalidation.
	c.RegisterInvalidationCallback(filesys.HandleInvalidation)

	// Configure FUSE mount options.
	entryTimeout := 1 * time.Second
	attrTimeout := 1 * time.Second
	gofsOpts := &gofs.Options{
		EntryTimeout: &entryTimeout,
		AttrTimeout:  &attrTimeout,
		MountOptions: gofuse.MountOptions{
			FsName:     "kubemount",
			Name:       "kubemount",
			AllowOther: cfg.AllowOther,
		},
	}
	if cfg.ReadOnly {
		gofsOpts.MountOptions.Options = append(gofsOpts.MountOptions.Options, "ro")
	}

	// Mount FUSE.
	server, err := gofs.Mount(cfg.Mountpoint, filesys.RootNode(), gofsOpts)
	if err != nil {
		return fmt.Errorf("fuse mount: %w", err)
	}

	logger.Info("filesystem mounted", "mountpoint", cfg.Mountpoint)

	filesys.SetServer(server)

	// Subscribe to discovery changes so the FUSE layer can log changes when
	// resource types are added or removed. Short EntryTimeout handles refresh.
	filesys.StartDiscoveryWatcher(ctx, disco.Subscribe())

	// Write PID file so external tools (scripts, init systems) can track the
	// daemon. The file is removed on clean exit via defer.
	pidFile := cfg.PidFile
	if pidFile == "" && cfg.DaemonMode {
		pidFile = daemon.DefaultPidFile(cfg.Mountpoint)
	}
	if pidFile != "" {
		if err := daemon.WritePID(pidFile); err != nil {
			logger.Warn("failed to write PID file", "path", pidFile, "error", err)
		} else {
			defer func() {
				if err := daemon.RemovePID(pidFile); err != nil {
					logger.Warn("failed to remove PID file", "path", pidFile, "error", err)
				}
			}()
		}
	}

	// Notify the parent process that the daemon is ready. The parent will
	// call os.Exit(0) upon receiving this signal, detaching the child.
	if cfg.DaemonMode {
		if err := daemon.New().NotifyReady(); err != nil {
			logger.Warn("failed to notify daemon parent of readiness", "error", err)
		}
	}

	// Handle SIGINT and SIGTERM for clean unmount. A 10-second force-exit
	// timer ensures the process never hangs indefinitely during shutdown.
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, os.Interrupt, syscall.SIGTERM)
	go func() {
		sig := <-sigCh
		logger.Info("received signal, unmounting", "signal", sig)
		time.AfterFunc(10*time.Second, func() {
			logger.Warn("shutdown timed out after 10s; force-exiting")
			os.Exit(1)
		})
		if err := server.Unmount(); err != nil {
			logger.Warn("graceful unmount failed; run 'fusermount -u <mountpoint>' manually",
				"error", err)
		}
		cancel() // stop watch goroutines
	}()

	// Block until the FUSE connection is closed.
	server.Wait()

	return nil
}

// waitForSync blocks until all registered watch informers have completed their
// initial list+watch sync, or until the timeout (60s) expires.
func waitForSync(ctx context.Context, wm watch.Manager, logger *slog.Logger) {
	logger.Info("waiting for watch informers to sync...")

	timeout := time.NewTimer(60 * time.Second)
	defer timeout.Stop()
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()

	for {
		select {
		case <-timeout.C:
			logger.Warn("timed out waiting for informers to sync; mounting anyway")
			return
		case <-ctx.Done():
			return
		case <-ticker.C:
			if wm.Synced() {
				logger.Info("all watch informers synced")
				return
			}
		}
	}
}

// buildLogger constructs a *slog.Logger from the provided config.
func buildLogger(cfg *config.Config) *slog.Logger {
	var level slog.Level
	switch cfg.LogLevel {
	case "debug":
		level = slog.LevelDebug
	case "warn":
		level = slog.LevelWarn
	case "error":
		level = slog.LevelError
	default:
		level = slog.LevelInfo
	}

	opts := &slog.HandlerOptions{Level: level}

	var output *os.File
	if cfg.LogFile != "" {
		f, err := os.OpenFile(cfg.LogFile, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0644)
		if err != nil {
			slog.Default().Warn("failed to open log file, falling back to stderr",
				"file", cfg.LogFile, "error", err)
			output = os.Stderr
		} else {
			output = f
		}
	} else {
		output = os.Stderr
	}

	var handler slog.Handler
	if cfg.LogFormat == "json" {
		handler = slog.NewJSONHandler(output, opts)
	} else {
		handler = slog.NewTextHandler(output, opts)
	}

	return slog.New(handler)
}
