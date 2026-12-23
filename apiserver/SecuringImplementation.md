<!-- markdownlint-disable MD013 -->
# Setup APIServer with Security

The KubeRay APIServer does not implement authentication or authorization directly. To restrict access to its HTTP and gRPC endpoints, run an authorization reverse-proxy sidecar in the same pod:

![Overall security implementation](img/authorization.png)

This architecture lets you integrate a sidecar implementation that fits your organization's requirements, such as [oauth2-proxy](https://github.com/oauth2-proxy/oauth2-proxy) or an internal authenticating reverse proxy.

## Configuration

The `kuberay-apiserver` Helm chart supports binding the APIServer HTTP and gRPC listeners to a loopback address so traffic reaches them only through a sidecar container in the same pod:

- `bindAddress`: set to `"127.0.0.1"` (or `"::1"` for IPv6 loopback) to pass `--httpPortFlag=<host>:<httpPort>` and `--rpcPortFlag=<host>:<grpcPort>` to the APIServer. When `security` is configured, `bindAddress` defaults to `"127.0.0.1"` automatically.
- `healthProbe.port`: dedicated port (default `8889`) serving only `/healthz` when `bindAddress` is a loopback address, so kubelet liveness and readiness probes continue to succeed without exposing the API ports. All other paths on this port return `404`.
- `networkPolicy.enabled`: optionally creates a `NetworkPolicy` that admits ingress only to the exposed `Service` target ports (and optional `networkPolicy.from` peers).

### Example with `sidecarContainers`

Point `service.ports[*].targetPort` to the sidecar's listening port and configure `bindAddress: "127.0.0.1"`:

```yaml
bindAddress: "127.0.0.1"

healthProbe:
  port: 8889

service:
  type: ClusterIP
  ports:
    - name: http
      protocol: TCP
      port: 8888
      targetPort: 4180

networkPolicy:
  enabled: true

sidecarContainers:
  - name: oauth2-proxy
    image: quay.io/oauth2-proxy/oauth2-proxy:v7.6.0
    args:
      - --http-address=0.0.0.0:4180
      - --upstream=http://127.0.0.1:8888
      # Configure your identity provider flags here.
    ports:
      - name: http
        containerPort: 4180
        protocol: TCP
```

### Example with `security`

If you run a custom proxy image that reads `HTTP_LOCAL_PORT`, `GRPC_LOCAL_PORT`, `HTTP_REMOTE_PORT`, and `GRPC_REMOTE_PORT`, configure it under `security` in your Helm values. The chart automatically binds the APIServer to `127.0.0.1`, enables the dedicated `/healthz` probe port, and routes the `Service` (and optional `NetworkPolicy`) to the sidecar ports:

```yaml
security:
  proxy:
    repository: my-registry/my-auth-proxy
    tag: v1.0.0
    pullPolicy: IfNotPresent
  env:
    HTTP_LOCAL_PORT: 8988
    GRPC_LOCAL_PORT: 8987

networkPolicy:
  enabled: true
```

## Installation

Install the chart with your custom values file:

```sh
helm install kuberay-apiserver helm-chart/kuberay-apiserver -f values-auth.yaml
```

### Clean up

```sh
helm uninstall kuberay-apiserver
```
