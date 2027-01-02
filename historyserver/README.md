# KubeRay History Server

This project is under active development.
See [#ray-history-server](https://app.slack.com/client/TN4768NRM/C09QLLU8HTL) channel to provide feedback.

Ray History Server is a service for collecting, storing, and viewing historical logs and metadata from Ray clusters.
It provides a web interface to explore the history of Ray jobs, tasks, actors, and other cluster activities.

## Components

The History Server consists of two main components:

1. **Collector**: Runs as a sidecar container in Ray clusters to collect logs and metadata
2. **History Server**: Serves a Ray Dashboard compatible HTTP API and ingests cluster sessions' events on demand

## Building

### Prerequisites

- Go 1.19 or higher
- Docker (for building container images)
- Make

### Building Binaries

To build the binaries locally:

```bash
make build
```

This will generate two binaries in the `output/bin/` directory:

- `collector`: The collector service that runs alongside Ray nodes
- `historyserver`: The main history server service

You can also build individual components:

```bash
make buildcollector      # Build only the collector
make buildhistoryserver  # Build only the history server
```

### Building Docker Images

To build a Docker image:

```bash
make localimage
```

This creates a Docker image named `historyserver:laster` with both binaries and necessary assets.

For multi-platform builds, you can use:

```bash
docker buildx build -t <image-name>:<tag> --platform linux/amd64,linux/arm64 . --push
```

## Configuration

### History Server Configuration

The history server can be configured using command-line flags:

- `--storage-backend`: Storage backend type (e.g., "s3", "aliyunoss", "localtest")
- `--storage-root-dir`: Root directory for archived sessions in the storage backend
- `--kubeconfigs`: Path to kubeconfig file(s) for accessing Kubernetes clusters
- `--dashboard-dir`: Directory containing dashboard assets (default: "/dashboard")
- `--storage-backend-config-path`: Path to storage backend configuration file
- `--enable-live-clusters`: Serve RayClusters that are still running by reverse-proxying to their
  head dashboard (default: `false`). When disabled, a running RayCluster is served from storage
  using whatever the collector has uploaded so far. By default the server still needs Kubernetes
  access to check for RayCluster deletion and reload the snapshot after the final uploads.
- `--storage-only` (default: `false`): Use storage for both replay and refresh. The server skips
  Kubernetes client setup and RayCluster lookups. Incompatible with `--enable-live-clusters`.
- `--storage-refresh-interval` (default: `1m`): Minimum time between storage checks for each
  active session in storage-only mode. Must be a positive Go duration, such as `30s` or `5m`.
  The environment variables `STORAGE_ONLY` and `STORAGE_REFRESH_INTERVAL` override the corresponding flags.

> [!WARNING]
> The history server does not authenticate its own callers, and the RayCluster it proxies to is
> chosen from a client-supplied cookie. With `--enable-live-clusters` enabled, anyone who can reach
> the history server can reach the Ray Dashboard API of every RayCluster the history server can
> access. Only turn it on where that access is already restricted by other means.

### Collector Configuration

The collector can be configured using command-line flags:

- `--role`: Node role ("Head" or "Worker")
- `--storage-backend`: Storage backend type (e.g., "s3", "aliyunoss")
- `--ray-cluster-name`: Name of the Ray cluster
- `--ray-cluster-namespace`: Namespace of the Ray cluster
- `--ray-root-dir`: Root directory for Ray logs
- `--log-batching`: Number of log entries to batch before writing
- `--events-port`: Port for the events server
- `--push-interval`: Interval between pushes to storage
- `--storage-backend-config-path`: Path to storage backend configuration file

And using environment variables:

- `RAY_COLLECTOR_LOG_UPLOAD_INTERVAL`: How often the collector uploads rotated log backups
  and new active log content (default: `5m`). Shorter intervals produce more log chunks for
  the History Server to merge on read.

#### Active log upload

On the same schedule the collector also uploads the active logs of a running cluster.
`debug_state.txt` is rewritten by Ray on every dump and is re-uploaded in full each pass. Every
other log under `logs/` is append-only and uploads only the bytes added since the previous pass,
as one object per pass under `<file>.chunks/<offset>`.

The History Server joins the chunks when reading. On shutdown and on a session change the collector uploads
the remaining tail as one more chunk. Ray log rotation is not supported for chunked uploads yet.

#### Rotated log collection

Ray keeps only a limited number of local rotation backups per log stream (`raylet.out.1`,
`raylet.out.2`, ...) and overwrites the oldest as the ring advances. The collector periodically
scans the active session for those backups and uploads each one before Ray can overwrite it,
highest rotation index first because that is the generation Ray evicts next.

Collection is best effort: a backup Ray removes before the collector reaches it is lost, so set
`RAY_COLLECTOR_LOG_UPLOAD_INTERVAL` shorter than the time Ray takes to cycle through its
rotation backups. That time depends on `RAY_ROTATION_MAX_BYTES`, `RAY_ROTATION_BACKUP_COUNT` and
how fast the node writes logs; see the
[Ray log rotation docs](https://docs.ray.io/en/latest/ray-observability/user-guides/configure-logging.html#log-rotation).

Rotation indexes are reused as the ring advances, so an uploaded backup is named after the
generation it holds rather than its index: `raylet.out.2` is stored as
`raylet.rotated.<modification-time-ns>-<inode>.out`. Rotated objects are listed and can be
fetched by explicit filename; `task_id`, `actor_id` and `pid` lookups continue to resolve the
canonical active log, since one worker stream can span several generations.

## Supported Storage Backends

History Server supports multiple storage backends:

1. **S3**: For AWS S3 or S3-compatible storage (e.g. RustFS)
2. **Aliyun OSS**: For Alibaba Cloud Object Storage Service
3. **OCI Object Storage**: For Oracle Cloud Infrastructure Object Storage
4. **Local Test**: For local testing and development

Each backend requires specific configuration parameters passed through environment variables or configuration files.

## Running

### Running the History Server

```bash
./output/bin/historyserver \
  --storage-backend=s3 \
  --storage-root-dir=archives
```

#### Replay without Kubernetes access

Use storage-only mode to inspect archives from another Kubernetes cluster or after the source
cluster has been retired. Configure the usual storage credentials with list and read access.
The collector and archive layout stay the same.

```bash
./output/bin/historyserver \
  --storage-backend=s3 \
  --storage-root-dir=archives \
  --storage-only \
  --storage-refresh-interval=1m
```

The first dashboard request after the interval triggers a background check for that session.
Requests continue to use the current snapshot until a refresh succeeds. Idle sessions cause
no periodic reads. The server checks mutable event logs even if the set of rotated Ray event
files has not changed. Older collectors that reuse hourly filenames require a full reread.
Use the reload button on the cluster selector or pass `?reload=true` to `/enter_cluster/...`
to force a reread immediately.

### Running the Collector

```bash
./output/bin/collector \
  --role=Head \
  --storage-backend=s3 \
  --ray-cluster-name=my-cluster \
  --ray-root-dir=/path/to/logs
```

## Development

### Code Structure

- `cmd/`: Main applications (collector and historyserver)
- `pkg/`: Core logic for storage backends and collection
- `pkg/collector/`: Collector-specific code
- `pkg/storage/`: Storage backend implementations
- `dashboard/`: Web UI files

### Testing

To run tests:

```bash
make test
```

### Linting

To run lint checks:

```bash
make lint
```

## Smoke Tests

### 1. Deploy History Server

Apply RustFS and the History Server manifests:

```bash
kubectl apply -f historyserver/config/rustfs.yaml
kubectl apply -f historyserver/config/service_account.yaml
kubectl apply -f historyserver/config/historyserver.yaml
```

Port-forward the HS service:

```bash
kubectl port-forward svc/historyserver 8080:30080
```

### 2. Generate a Dead Session

Submit the sample RayJob; it creates its own cluster with the collector sidecar, runs a
deterministic workload, and shuts the cluster down after the job finishes:

```bash
kubectl apply -f historyserver/config/rayjob.yaml
kubectl wait rayjob/rayjob-historyserver --for=jsonpath='{.status.jobStatus}=SUCCEEDED' --timeout=5m

# The cluster shuts down automatically 30s after the job finishes
# (shutdownAfterJobFinishes + ttlSecondsAfterFinished), producing a 'dead' session.
# Delete the RayJob only to skip the TTL wait:
kubectl delete -f historyserver/config/rayjob.yaml

# Discover the session name. /clusters lists dead sessions, plus live ones when
# --enable-live-clusters is set; dead sessions carry the `session_*` name you'll
# feed into /enter_cluster.
curl -sS http://localhost:8080/clusters
```

### 3. Cold Path (first visit)

Trigger the lazy load synchronously. Replace `<session>` with the session name from §2:

```bash
time curl -s -o /dev/null \
  http://localhost:8080/enter_cluster/default/rayjob/rayjob-historyserver/<session>
```

> [!NOTE]
> The first visit parses events synchronously and probes Kubernetes unless storage-only mode is enabled.
> Subsequent requests to `/api/jobs/` and `/api/v0/tasks` read the cached snapshot.

### 4. Warm Path (subsequent visits on same replica)

Re-enter the same cluster:

```bash
time curl -s -o /dev/null \
  http://localhost:8080/enter_cluster/default/rayjob/rayjob-historyserver/<session>
```

> [!NOTE]
> A cache hit returns immediately. After a restart, the next visit loads the archive again.

### 5. Tail Logs

```bash
kubectl logs -f -l app=historyserver --tail=50
```

You should see one `current eventFileList for cluster ...` line (and the per-file `Reading event file: ...` entries)
on the first load. Further reads can occur on a manual reload or a background refresh.

## Deployment

History Server can be deployed in Kubernetes using the manifests in the `config/` directory.
Examples are provided for different storage backends including S3 (RustFS) and Aliyun OSS.
