# kubemount

Mount a Kubernetes cluster as a FUSE filesystem. Browse, edit, and delete any
resource with your normal shell tools — `cat`, `vim`, `rm`, `grep`, `diff`.

> **Security warning:** kubemount exposes every resource your kubeconfig can
> reach, including Secrets. Anyone with access to the mountpoint can read Secret
> data as plain YAML. Mount only on trusted hosts and unmount when you are done.

## Filesystem layout

```
<mountpoint>/
├── _cluster/                    # cluster-scoped resources
│   ├── nodes/
│   │   └── control-plane/
│   │       └── spec.yaml
│   ├── clusterroles/
│   └── …
└── <namespace>/                 # one directory per namespace
    ├── deployments/
    │   └── nginx/
    │       ├── spec.yaml        # desired state  (readable + writable)
    │       └── status.yaml      # observed state (read-only)
    ├── pods/
    ├── services/
    └── …
```

Every resource type discovered from the API server gets its own directory.
Custom resources appear automatically once their CRD is installed.

## Requirements

* **Linux** — FUSE via `/dev/fuse`; `fusermount` must be in PATH (ships with `fuse` / `fuse3` on most distros)
* **macOS** — [macFUSE](https://osxfuse.github.io/) or [FUSE-T](https://www.fuse-t.org/) must be installed
* A valid kubeconfig or in-cluster service account

## Installation

**From source:**

```bash
go install github.com/hjames9/kubemount@latest
```

**Pre-built binaries:** see the [Releases](../../releases) page.

## Authentication

kubemount uses your kubeconfig exactly like `kubectl`:

| Scenario | How it works |
|----------|--------------|
| Local workstation | `~/.kube/config` is used automatically |
| Multiple contexts | `--context staging` selects a context |
| Custom kubeconfig | `--kubeconfig /path/to/config` |
| In-cluster pod | Service account token is auto-detected |
| Bearer token | `--server https://… --token <token>` |

For in-cluster use, create a ServiceAccount and bind the supplied ClusterRole:

```bash
# From the binary (no source tree needed)
kubemount rbac print | kubectl apply -f -

# Or from source
kubectl apply -f rbac/kubemount-clusterrole.yaml
kubectl apply -f rbac/kubemount-clusterrolebinding.yaml
```

The ClusterRoleBinding targets the `kubemount` ServiceAccount in the `default`
namespace. Edit `subjects[0].namespace` before applying if your deployment
differs.

## Usage

### Mount (foreground)

```bash
mkdir /mnt/k8s
kubemount mount /mnt/k8s
```

Press `Ctrl-C` or `kill <pid>` to unmount cleanly.

### Mount (daemon)

```bash
kubemount mount --daemon /mnt/k8s
# Returns immediately; logs go to ~/.kubemount/<hash>.log
```

Stop the daemon:

```bash
kill $(cat ~/.kubemount/*.pid)
```

### Common options

| Flag | Default | Description |
|------|---------|-------------|
| `--kubeconfig` | `$KUBECONFIG` / `~/.kube/config` | Path to kubeconfig |
| `--context` | current context | kubeconfig context to use |
| `--namespace` | (all) | Restrict to a single namespace |
| `--read-only` | false | Mount read-only (no writes or deletes) |
| `--daemon`, `-d` | false | Run as a background daemon |
| `--pid-file` | `~/.kubemount/<hash>.pid` | PID file path (daemon mode) |
| `--log-level` | `info` | `debug`, `info`, `warn`, `error` |
| `--log-file` | stderr | Redirect logs to a file |
| `--discovery-ttl` | `5m` | How often to refresh the API resource list |
| `--field-manager` | `kubemount` | Server-side apply field manager name |

### Examples

```bash
# Read a deployment
cat /mnt/k8s/default/deployments/nginx/spec.yaml

# Edit a deployment in-place
vim /mnt/k8s/default/deployments/nginx/spec.yaml

# Check deployment status
cat /mnt/k8s/default/deployments/nginx/status.yaml

# Delete a deployment
rm /mnt/k8s/default/deployments/nginx/spec.yaml

# Diff two environments (requires two mounts)
diff /mnt/staging/default/deployments/api/spec.yaml \
     /mnt/prod/default/deployments/api/spec.yaml

# List all namespaces
ls /mnt/k8s/

# List all pods in kube-system
ls /mnt/k8s/kube-system/pods/

# Search all configmaps for a value
grep -r "my-setting" /mnt/k8s/default/configmaps/

# List cluster-scoped nodes
ls /mnt/k8s/_cluster/nodes/

# Mount a single namespace, read-only
kubemount mount --namespace default --read-only /mnt/k8s

# Stream logs from a pod (single container)
cat /mnt/k8s/default/pods/my-pod/log

# Stream logs from a specific container in a multi-container pod
cat /mnt/k8s/default/pods/my-pod/log.sidecar
```

## How writes work

Writes use Kubernetes **server-side apply** with optimistic concurrency control:

1. Your editor writes to `spec.yaml` (buffered in memory until `close`).
2. On file close, kubemount parses the YAML and performs a **dry-run apply**
   to validate the object server-side. Any schema errors are returned as
   `EINVAL` before any state is changed.
3. If the dry-run succeeds, the real apply is submitted.
4. If the resource was modified since your last read (resourceVersion mismatch),
   the server returns a `409 Conflict`, which kubemount surfaces as `ESTALE`.
   Re-read the file and try again.

## Known limitations

| Limitation | Notes |
|------------|-------|
| **macOS kernel cache invalidation** | `NotifyContent` is a no-op on macOS (OSXFUSE limitation); stale reads resolve within `AttrTimeout` (1 s) |
| **Eventual consistency** | The filesystem reflects the watch cache, which lags behind the API by ~100 ms–1 s |
| **`find` is slow** | `find` stat-walks every inode; use `ls` for large clusters |
| **Secrets are exposed** | Secret data appears as plain YAML at `<ns>/secrets/<name>/spec.yaml` |
| **No sub-resource writes** | Only the main resource can be written; `status.yaml` is always read-only |

## Running integration tests

Integration tests require `kind` and `kubectl` in `$PATH` and a working
`/dev/fuse` device:

```bash
go test -tags=integration -timeout=10m -v ./test/integration/
```

To use an existing cluster instead of creating a kind cluster:

```bash
KUBEMOUNT_TEST_KUBECONFIG=~/.kube/config \
  go test -tags=integration -timeout=10m -v ./test/integration/
```

## License

Apache-2.0 — see [LICENSE](LICENSE).
