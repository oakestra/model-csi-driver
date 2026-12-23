# Getting Started with Model CSI Driver

Model CSI Driver is a Kubernetes CSI driver for serving OCI model artifacts, which are bundled based on [Model Spec](https://github.com/modelpack/model-spec). This guide will help you deploy and use the Model CSI Driver in your Kubernetes cluster.

## Overview

The Model CSI Driver simplifies and accelerates model deployment in Kubernetes by:

- Seamlessly mount model artifacts as volumes into pod
- Compatible with older Kubernetes versions
- Natively supports P2P-accelerated distribution

## Prerequisites

Before getting started, ensure you have:

- `kubectl` configured to access your Kubernetes cluster
- Helm v3.x (recommended for installation)

## Installation

### Helm Installation

1. Create custom configuration:

```yaml
# values-custom.yaml
config:
  # Root working directory for model storage and metadata,
  # must be writable and have enough disk space
  rootDir: /var/lib/model-csi
  # Configuration for private registry auth
  registryAuths:
    # Registry host:port
    registry.example.com:
      # Based64 encoded username:password
      auth: dXNlcm5hbWU6cGFzc3dvcmQ=
      # Registry server scheme, http or https
      serverscheme: https
```

   Charts up to `0.1.5-oak.1` default to an image that doesn't exist. For those,
   also set `image.repository` to `ghcr.io/oakestra/model-csi-driver` and
   `image.tag` to the release tag, e.g. `v0.1.5-oak.1`. Newer charts use the
   image of their own release.

2. Install the driver using Helm:
```bash
helm upgrade --install model-csi-driver \
    oci://ghcr.io/oakestra/charts/model-csi-driver \
    --version <x.y.z-oak.n> \
    --namespace model-csi \
    --create-namespace \
    -f values-custom.yaml
```

   Releases are semver prereleases, which Helm skips unless you pass `--version`
   (or `--devel` for the newest one).

3. Verify the installation:
```bash
kubectl get pods -n model-csi
```

The chart supports inline volumes only. It creates a `model-image` StorageClass,
but no controller that could provision volumes for it. Set
`storageClass.create: false` if you don't run your own.

### Registry Credentials

`registryAuths` ends up in a Secret that the chart creates. To keep credentials
out of the Helm values, point the chart at an existing Secret instead:

```yaml
config:
  registryAuthsSecret:
    # Secret in the namespace of the driver
    name: registry-credentials
    # Default, the key of kubernetes.io/dockerconfigjson Secrets
    key: .dockerconfigjson
```

The value has to be a Docker `config.json`. For a registry that only speaks HTTP,
add `"serverscheme": "http"` to its entry under `auths`.

Charts up to `0.1.5-oak.1` stored `registryAuths` in a ConfigMap. If you used it,
rotate those credentials after upgrading.

### Optional Settings

```yaml
# values-custom.yaml
config:
  # Prometheus metrics on /metrics, the mounted models on /metrics/detail.
  # Keep $POD_IP as it is, the driver replaces it.
  metricsAddr: tcp://$POD_IP:5244
  # CSI calls from outside the node, requires a token
  externalCSIEndpoint: tcp://0.0.0.0:5243
  externalCSIAuthorization: <token>
  # OpenTelemetry collector (OTLP over HTTP)
  traceEndpoint: http://otel-collector.monitoring:4318
  # Go pprof, has no authentication
  pprofAddr: tcp://localhost:5245
  features:
    # Let volumes request a disk space check, see "Volume Attributes"
    check_disk_quota: true
    # Maximum size of rootDir. Without it the free disk space is the limit.
    disk_usage_limit: 10TiB
  pullConfig:
    # Abort a pull when no bytes arrive for this many seconds
    pull_layer_timeout_in_seconds: 600
    # Pull through Dragonfly. The chart mounts the directory of the socket.
    dragonfly_endpoint: unix:///var/run/dragonfly/dfdaemon.sock
```

Changing `metricsAddr`, `externalCSIEndpoint`, `traceEndpoint` or `pprofAddr`
restarts the driver pods. `features`, `pullConfig` and the token are reloaded
without a restart, which can take a minute or two to reach the pods.

`pull_layer_timeout_in_seconds` is a stall timeout, not a limit on the download
time, so large layers are safe. When it is unset, `async-mount` pulls are aborted
after 10 minutes without data and normal mounts have no stall timeout. It isn't
applied to pulls through Dragonfly.

`pullConfig.proxy_url` only covers full model pulls. Mirror probing, manifest
inspection and pulls that exclude files connect directly, because modctl has no
proxy support for them.

Use `env`, `volumes` and `volumeMounts` to extend the driver container.

### Registry Mirrors

Models can be pulled through a registry mirror or pull-through cache such as a
Harbor proxy cache project. For each pull the driver tries the mirrors of the
model's registry in order and falls back to the registry itself. A mirror is
skipped if it can't resolve the model's manifest. If it serves the manifest but
keeps failing on a layer or stops sending data, the driver starts over with the
next endpoint that has the model. If there is none, it keeps retrying. An unreachable
mirror is only tried after the registry itself for about a minute.

A reference with both a tag and a digest (`model:v1@sha256:...`) is pulled by tag
and verified against the digest. References with only a digest aren't supported by
modctl.

Mirrors can be listed in the driver config:

```yaml
# values-custom.yaml
config:
  pullConfig:
    mirrors:
      # Registry host as it appears in the model reference
      # (Docker Hub is docker.io).
      docker.io:
        # The URL path is a repository prefix, so
        # docker.io/library/model:v1 is pulled as
        # harbor.example.com/dockerhub-proxy/library/model:v1
        - https://harbor.example.com/dockerhub-proxy
      ghcr.io:
        - http://10.0.0.10:5000
  registryAuths:
    # Credentials for a mirror are looked up under the mirror's host.
    harbor.example.com:
      auth: dXNlcm5hbWU6cGFzc3dvcmQ=
```

The driver can also read the mirror configuration containerd already uses on
the node. Set `registryConfigPath` and the chart mounts that directory read-only:

```yaml
config:
  registryConfigPath: /etc/containerd/certs.d
```

As in containerd, the driver reads `hosts.toml` from the first of these
directories that exists:

1. `<registryConfigPath>/<host>_<port>_`, for a registry with a port
2. `<registryConfigPath>/<registry>`
3. `<registryConfigPath>/_default`

It reads the file on every pull, so changes take effect without a restart. A
registry listed under `mirrors` ignores its `hosts.toml`. In `hosts.toml` the
driver honours the order of the `[host]` entries, `capabilities` (a host always
needs both `pull` and `resolve`, which is also the default) and `override_path`,
which is how a Harbor proxy project is addressed:

```toml
# /etc/containerd/certs.d/docker.io/hosts.toml
server = "https://registry-1.docker.io"

[host."https://harbor.example.com/v2/dockerhub-proxy"]
  capabilities = ["pull", "resolve"]
  override_path = true
```

Some `hosts.toml` features aren't supported:

- `server` is ignored. The fallback is always the registry in the model
  reference.
- `ca`, `client` and `header` are ignored. TLS verification is already skipped
  for all pulls.
- A host whose API root is not `/v2` or `/v2/<prefix>` is skipped with a warning.
  One example is `https://mirror/some/path` without `override_path`. The other
  hosts in the file are still used. If the file isn't valid TOML, the driver logs
  a warning and pulls from the upstream registry.

## Basic Usage

### Create Model Artifact with modctl

Follow the [guide](https://github.com/modelpack/modctl/blob/main/docs/getting-started.md) to build and push a model artifact to an OCI distribution-compatible registry.

### Create a Pod with Model Volume

The Model CSI Driver uses inline volume directly in pod spec, here's a basic example:

```yaml
apiVersion: v1
kind: Pod
metadata:
  name: model-inference-pod
spec:
  containers:
  - name: inference-server
    image: ubuntu:24.04
    command: ["sleep", "infinity"]
    volumeMounts:
    - name: model-volume
      mountPath: /model
      readOnly: true
  volumes:
  - name: model-volume
    csi:
      driver: model.csi.modelpack.org
      volumeAttributes:
        model.csi.modelpack.org/reference: "registry.example.com/models/qwen3-0.6b:latest"
```

### Volume Attributes

All attributes are prefixed with the driver name, e.g.
`model.csi.modelpack.org/reference`. Values are always strings, so quote booleans.

| Attribute | Description |
| --- | --- |
| `reference` | Model to mount. Without it the volume is a [dynamic volume](#dynamic-volumes). |
| `async-mount` | `"true"` keeps the pull running past kubelet's mount timeout, see [Large Models](#large-models). |
| `exclude-model-weights` | `"true"` skips the weight files, e.g. to mount only configs and tokenizer. |
| `exclude-file-patterns` | JSON array of gitignore-style patterns for files to skip. They match the file name without its directory. The last match wins, `!` includes a file again. Takes precedence over `exclude-model-weights`. |
| `check-disk-quota` | `"true"` checks before the pull whether the model fits on the disk. Needs `features.check_disk_quota` in the driver config. |

```yaml
      volumeAttributes:
        model.csi.modelpack.org/reference: "registry.example.com/models/qwen3-0.6b:latest"
        model.csi.modelpack.org/exclude-file-patterns: '["*.safetensors", "!model-00001-of-00002.safetensors"]'
```

### Large Models

kubelet gives each volume mount 2 minutes. If a model takes longer than that to download, the pull gets canceled on every attempt and the pod never starts. Set `async-mount` to keep pulling past that timeout:

```yaml
  volumes:
  - name: model-volume
    csi:
      driver: model.csi.modelpack.org
      volumeAttributes:
        model.csi.modelpack.org/reference: "registry.example.com/models/qwen3-32b:latest"
        model.csi.modelpack.org/async-mount: "true"
```

The pod stays in `ContainerCreating` until the download is done and the volume is only mounted after that, so the container never sees a partial model. Until then you'll see `FailedMount` events with the progress, that's fine:

```
model pull still in progress: 42% (4.2 GB / 10 GB, 3/7 layers)
```

If an earlier attempt failed in the background, the message includes that error too. The driver also logs `pulled layer` for each finished layer. Deleting the pod cancels the pull.

### Dynamic Volumes

A volume without a `reference` starts out empty, and the pod mounts models into it at runtime:

```yaml
apiVersion: v1
kind: Pod
metadata:
  name: dynamic-models
spec:
  initContainers:
  # The CLI is a static binary in the driver image.
  - name: copy-cli
    image: ghcr.io/oakestra/model-csi-driver:<vx.y.z-oak.n>
    command: ["cp", "/usr/bin/model-csi-cli", "/tools/"]
    volumeMounts:
    - name: tools
      mountPath: /tools
  containers:
  - name: main
    image: ubuntu:24.04
    command: ["sleep", "infinity"]
    volumeMounts:
    - name: models
      mountPath: /models
    - name: tools
      mountPath: /tools
  volumes:
  - name: tools
    emptyDir: {}
  - name: models
    csi:
      driver: model.csi.modelpack.org
```

Run the CLI inside the pod as root, with the mount path as `--workdir`:

```bash
# Returns when the model is pulled, it's then in /models/models/qwen/model
/tools/model-csi-cli --workdir /models mount \
    --mount-id qwen --reference registry.example.com/models/qwen3-0.6b:latest
# Shows the state and progress of every mount
/tools/model-csi-cli --workdir /models list
/tools/model-csi-cli --workdir /models umount --mount-id qwen
```

The CLI talks to the HTTP API on `csi/csi.sock` in the volume. It doesn't work for volumes with a `reference`, which have no socket.

The volume is mounted read-only, so the pod can't write files into it. The socket still works, and mounts can only be created through it.

Repeating a mount with the same mount ID and reference reuses the finished pull. If you moved a tag such as `latest` to a new model, unmount first or use a new mount ID to get it.

## Troubleshooting

### Pod stuck in Pending or ContainerCreating
  ```bash
  # Describe a pod with issues
  kubectl describe pod <pod-name>

  # Find the driver pod on the node of that pod
  kubectl get pods -n model-csi -l app.kubernetes.io/name=model-csi-driver \
      --field-selector spec.nodeName=<node-name>

  # Check its logs
  kubectl logs -n model-csi <driver-pod-name> -c model-csi-driver --tail=200

  # Or check the logs of all driver pods
  kubectl logs -n model-csi -l app.kubernetes.io/name=model-csi-driver \
      -c model-csi-driver --tail=200 --prefix
  ```
