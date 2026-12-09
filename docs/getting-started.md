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
image:
  # Model csi driver daemonset image
  repository: ghcr.io/modelpack/model-csi-driver
  pullPolicy: IfNotPresent
  tag: latest
```

2. Install the driver using Helm:
```bash
helm upgrade --install model-csi-driver \
    oci://ghcr.io/modelpack/charts/model-csi-driver \
    --namespace model-csi \
    --create-namespace \
    -f values-custom.yaml
```

3. Verify the installation:
```bash
kubectl get pods -n model-csi
```

### Registry Mirrors

Models can be pulled through a registry mirror or pull-through cache such as a
Harbor proxy cache project. For each pull the driver tries the mirrors of the
model's registry in order. It uses the first one that can resolve the model's
manifest. If none can, it falls back to the registry itself.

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

The driver reads `<registryConfigPath>/<registry>/hosts.toml`, or
`<registryConfigPath>/_default/hosts.toml` if the registry has no directory of
its own. It reads the file on every pull, so changes take effect without a
restart. A registry listed under `mirrors` ignores its `hosts.toml`. In
`hosts.toml` the driver honours the order of the `[host]` entries,
`capabilities` (a host needs `pull`, plus `resolve` for tag references) and
`override_path`, which is how a Harbor proxy project is addressed:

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
- A host whose API root is not `/v2` or `/v2/<prefix>` is rejected. One example
  is `https://mirror/some/path` without `override_path`. If `hosts.toml` can't be
  used, the driver logs a warning and pulls from the upstream registry.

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

The pod stays in `ContainerCreating` until the download is done and the volume is only mounted after that, so the container never sees a partial model. Until then you'll see `FailedMount` events with `model pull still in progress`, that's fine. Deleting the pod cancels the pull.

## Troubleshooting

### Pod stuck in Pending or ContainerCreating
  ```bash
  # Describe a pod with issues
  kubectl describe pod <pod-name>

  # Check model csi driver logs
  kubectl logs -c model-csi-driver -n model-csi
  ```
