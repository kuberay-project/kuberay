# Native TOS storage

Set `--storage-backend=tos` (or `STORAGE_BACKEND=tos`) on both the Collector
and History Server to use Volcengine TOS through its native Go SDK.

## Configuration

| Preferred environment variable | Legacy fallback | Backend JSON field | Description |
| --- | --- | --- | --- |
| `RAY_HISTORY_TOS_BUCKET` | `TOS_BUCKET` | `tosBucket` | Required existing bucket |
| `RAY_HISTORY_TOS_REGION` | `TOS_REGION` | `tosRegion` | Required region, for example `cn-beijing` |
| `RAY_HISTORY_TOS_ENDPOINT` | `TOS_ENDPOINT` | `tosEndpoint` | Required native endpoint, for example `https://tos-cn-beijing.ivolces.com` |
| `RAY_HISTORY_TOS_ACCESS_KEY` | `TOS_ACCESS_KEY` | Environment only | Required access key |
| `RAY_HISTORY_TOS_SECRET_KEY` | `TOS_SECRET_KEY` | Environment only | Required secret key |
| `RAY_HISTORY_TOS_SECURITY_TOKEN` | `TOS_SECURITY_TOKEN` | Environment only | Optional temporary credential token |
| `STORAGE_ROOT_DIR` | — | Common CLI flag `--storage-root-dir` | Object prefix shared by both components |

For each variable independently, a nonempty `RAY_HISTORY_TOS_*` value takes
precedence. When that value is unset or empty, the corresponding `TOS_*` value is
used. JSON fields explicitly provided through `--storage-backend-config-path`
override either environment name; omitted fields retain the selected environment
value. Access key, secret key, and token are selected independently, so configure
values belonging to the same credential set. Reading the configuration does not
modify either set of process environment variables.

Set the preferred variables only on the Collector and History Server containers.
Business Ray containers and the Dashboard viewer do not need History storage
credentials. Existing manifests that supply only `TOS_*` continue to work.

An endpoint without a scheme uses HTTPS. Endpoints may not contain bucket paths,
credentials, query strings, or fragments. Use a TOS native endpoint rather than
a TOS S3 compatibility endpoint with this backend.

Backend JSON, passed through `--storage-backend-config-path`, overrides only the
fields supplied in the file. Other fields retain their environment values:

```json
{
  "tosBucket": "ray-history",
  "tosRegion": "cn-beijing",
  "tosEndpoint": "https://tos-cn-beijing.ivolces.com"
}
```

Credentials are supplied through the environment, including Kubernetes Secrets.
The backend does not create buckets or check bucket administration permissions.
The Collector needs object read/head and write permissions; the History Server
needs object read and list permissions on the configured prefix. Static temporary
credentials must be renewed by the deployment before they expire.

## Archive format and failure handling

The native backend retains the community archive format:

```text
<root>/cluster-metadata/raycluster/<namespace>_<cluster>/<session>
<root>/cluster-history/raycluster/<namespace>/<cluster>/<session>/<node>/logs/...
<root>/cluster-history/raycluster/<namespace>/<cluster>/<session>/<node>/node_events/...
<root>/cluster-history/raycluster/<namespace>/<cluster>/<session>/<node>/job_events/...
```

RayJob and RayService archives use the corresponding community owner paths.
The bucket and root prefix must match on both components. The root is an object
key prefix, such as `ray-history`, rather than a `tos://` URI.

Listings follow all continuation tokens, including listings with common
prefixes. Directory markers do not become sessions or files. A failed page
discards the partial listing; invalid pagination tokens terminate the listing.
On failure, `StorageReader` returns an empty list or nil content. When reading
objects, the History Server logs `NoSuchKey` at debug level because some files
are optional. It logs other read failures at error level. The Collector receives
writer errors directly.

The backend reads and closes each download before returning and retains SDK CRC
verification. Each operation has a 30-second deadline, including the full object
download. Each list page gets its own 30-second deadline so healthy large archives
can be enumerated completely. Connection establishment has a 5-second timeout.

## Build and deploy

From the KubeRay repository root, build images containing this backend:

```sh
make -C historyserver localimage-build \
  COLLECTOR_IMG="$COLLECTOR_IMAGE" \
  HISTORYSERVER_IMG="$HISTORY_SERVER_IMAGE"
```

Publish the images to a registry accessible to your cluster, or load them into
Kind. Existing community images do not include this patch.

Prepare an existing TOS bucket, KubeRay v1.7+, Ray v2.55+, and a Secret named
`tos-credentials` in the target namespace. The Secret needs `access-key` and
`secret-key`; `security-token` is optional. For example, create it from credential
files managed outside the repository:

```sh
export NAMESPACE=default
kubectl -n "$NAMESPACE" create secret generic tos-credentials \
  --from-file=access-key=/path/to/access-key \
  --from-file=secret-key=/path/to/secret-key
# Add --from-file=security-token=/path/to/security-token for temporary credentials.
```

Set the image names and shared storage settings, then render and apply:

```sh
export COLLECTOR_IMAGE='<your-collector-image>'
export HISTORY_SERVER_IMAGE='<your-history-server-image>'
export RAY_HISTORY_TOS_BUCKET='<existing-bucket>'
export RAY_HISTORY_TOS_REGION=cn-beijing
export RAY_HISTORY_TOS_ENDPOINT=https://tos-cn-beijing.ivolces.com
export STORAGE_ROOT_DIR=ray-history

envsubst '${NAMESPACE} ${HISTORY_SERVER_IMAGE} ${RAY_HISTORY_TOS_BUCKET} ${RAY_HISTORY_TOS_REGION} ${RAY_HISTORY_TOS_ENDPOINT} ${STORAGE_ROOT_DIR}' \
  < historyserver/config/historyserver-tos.yaml | kubectl -n "$NAMESPACE" apply -f -
envsubst '${COLLECTOR_IMAGE} ${RAY_HISTORY_TOS_BUCKET} ${RAY_HISTORY_TOS_REGION} ${RAY_HISTORY_TOS_ENDPOINT} ${STORAGE_ROOT_DIR}' \
  < historyserver/config/raycluster-tos.yaml | kubectl -n "$NAMESPACE" apply -f -
```

The RayCluster example shares `/tmp/ray` and runs Ray and the Collector with the
same UID so the Collector can access local logs and the event socket.
Each Collector queries the Ray Dashboard at `FQ_RAY_IP` and matches `POD_IP`
against the live nodes returned by `/api/v0/nodes` to discover its Ray node ID.

Use the cluster, wait for Collector uploads, then delete the RayCluster to test
historical replay. Port-forward the History Server and discover archived sessions:

```sh
kubectl -n "$NAMESPACE" port-forward svc/historyserver-tos 8080:30080
curl -fsS http://localhost:8080/clusters
```

Use the normal History Server `/enter_cluster` and Dashboard workflow described
in [the History Server guide](../../../docs/set_up_historyserver.md).

## Tests

```sh
cd historyserver
go test -race ./pkg/storage/tos ./pkg/collector
```

The default tests use a local HTTP service and the real TOS SDK. They cover native
signing, temporary credentials, archive round trips, pagination, permissions,
configuration validation, and checksum failures.

An opt-in test writes a small archive to a real bucket. Set the normal TOS
environment variables and choose a new isolated prefix:

```sh
TOS_LIVE_TEST=1 TOS_LIVE_ROOT="tmp/ray-history-tos-test/$(date -u +%Y%m%dT%H%M%SZ)" \
  go test -count=1 -v ./pkg/storage/tos -run '^TestLiveTOSArchiveRoundTrip$'
```

The test reports the prefix and leaves its objects available for inspection.
