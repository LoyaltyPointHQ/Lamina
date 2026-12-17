# Lamina Helm Chart

This Helm chart deploys the Lamina application on Kubernetes or OpenShift clusters with automatic platform detection.

## Versioning

For every Lamina release, keep the application `Version` in `Lamina/Lamina.csproj`
and both `version` and `appVersion` in `Chart.yaml` equal to the release tag
without its leading `v`. For example, release `v1.12.2` uses `1.12.2` in all
three fields. Verify this before tagging with
`bash tests/chart/check-version.sh v1.12.2`. CI rejects mismatched release tags
before publishing. Non-tag builds use a matching SemVer prerelease such as
`1.12.2-dev.sha<full-commit-sha>` for the application, image tag, chart version
and `appVersion`; they do not overwrite the release chart version. Publishing
the matching image and chart remains a separate release operation.

## Features

- **Automatic Platform Detection**: Automatically detects whether it's being deployed to Kubernetes or OpenShift
- **OpenShift Support**:
  - Creates Route instead of Ingress when on OpenShift
  - Supports ImageStream for OpenShift image management
  - Configures appropriate security contexts for OpenShift
- **Kubernetes Support**:
  - Standard Ingress resource for external access
  - Support for multiple Ingress controllers
- **Storage Options**:
  - In-memory storage (default)
  - Filesystem storage with optional persistent volumes
- **Authentication**: Optional AWS Signature V4 authentication
- **Auto-scaling**: HorizontalPodAutoscaler support
- **Monitoring**: Health checks, readiness probes, and optional Prometheus metrics

## Prerequisites

- Kubernetes 1.19+ or OpenShift 4.x+
- Helm 3.x
- kubectl or oc CLI configured to access your cluster

## Installation

### Basic Installation

```bash
# Install with default values
helm install lamina oci://ghcr.io/loyaltypointhq/lamina/lamina

# Install with custom release name
helm install my-s3-api oci://ghcr.io/loyaltypointhq/lamina/lamina

# Install in specific namespace
helm install lamina oci://ghcr.io/loyaltypointhq/lamina/lamina -n lamina --create-namespace
```

### Installation with Custom Values

```bash
# Install with custom values file
helm install lamina oci://ghcr.io/loyaltypointhq/lamina/lamina -f my-values.yaml

# Install with specific parameters
helm install lamina oci://ghcr.io/loyaltypointhq/lamina/lamina \
  --set config.StorageType=Filesystem \
  --set persistentVolume.enabled=true \
  --set config.Authentication.Enabled=true
```

## Configuration

Key configuration options:

| Parameter | Description | Default |
|-----------|-------------|---------|
| `platform.type` | Platform type (`auto`, `kubernetes`, `openshift`) | `auto` |
| `replicaCount` | Number of replicas | `1` |
| `image.repository` | Container image repository | `ghcr.io/loyaltypointhq/lamina` |
| `image.tag` | Container image tag; use an immutable version with ImageStream | `Chart.AppVersion` |
| `imageStream.enabled` | Enable ImageStream (OpenShift) | `auto` |
| `service.type` | Kubernetes service type | `ClusterIP` |
| `service.port` | Service port | `80` |
| `metrics.enabled` | Enable the dedicated metrics listener and internal Service | `false` |
| `metrics.port` | Port for metrics (must differ from the S3 container port) | `9464` |
| `metrics.serviceMonitor.enabled` | Create a Prometheus Operator ServiceMonitor | `false` |
| `metrics.serviceMonitor.interval` | Scrape interval | `30s` |
| `metrics.serviceMonitor.scrapeTimeout` | Maximum time allowed per scrape | `5s` |
| `ingress.enabled` | Enable Ingress (Kubernetes) | `false` |
| `route.enabled` | Enable Route (OpenShift) | `false` |
| `persistentVolume.enabled` | Enable persistent volume for data | `false` |
| `metadataPersistentVolume.enabled` | Enable persistent volume for metadata | `false` |
| `config` | Application configuration (JSON object) | `{}` |
| `env` | Extra container environment variables, rendered as given | `[]` |

`config` is rendered into a ConfigMap as plain text. Keep secrets such as
`SqlStorage.ConnectionString` out of it and supply them through `env` with
`valueFrom`; environment variables override `config`:

```yaml
env:
  - name: SqlStorage__ConnectionString
    valueFrom:
      secretKeyRef:
        name: lamina-sql
        key: connection-string
```

Entries are standard Kubernetes `EnvVar` objects, so `value` must be a string.
Configure the Redis connection string as described in
[Storage Coordination via Redis](#storage-coordination-via-redis), not through `env`.

### Storage Configuration

#### In-Memory Storage (Default)

```yaml
config:
  StorageType: InMemory
```

#### Filesystem Storage with Persistent Volume

```yaml
config:
  StorageType: Filesystem
  FilesystemStorage:
    DataDirectory: /data
    MetadataDirectory: /metadata
    MetadataMode: SeparateDirectory

persistentVolume:
  enabled: true
  storageClass: standard
  size: 10Gi

metadataPersistentVolume:
  enabled: true
  storageClass: standard
  size: 5Gi
```

#### Filesystem Storage with Single Volume (Inline Metadata)

```yaml
config:
  StorageType: Filesystem
  FilesystemStorage:
    DataDirectory: /data
    MetadataMode: Inline

persistentVolume:
  enabled: true
  storageClass: standard
  size: 10Gi

sameVolumeForDataAndMeta: true
```

### Authentication Configuration

**Important**: For security, authentication credentials should be stored in Kubernetes Secrets, not ConfigMaps.

#### Using Kubernetes Secrets (Recommended)

When `secrets.create=true`, sensitive fields (AccessKeyId, SecretAccessKey) are automatically moved from ConfigMap to Secrets:

```yaml
# Define users in config as normal - sensitive fields will be moved to secrets automatically
config:
  Authentication:
    Enabled: true
    Users:
      - AccessKeyId: admin
        SecretAccessKey: "admin-super-secret-key"
        Name: admin-user
        BucketPermissions:
          - BucketName: "*"
            Permissions: ["*"]
      - AccessKeyId: readonly
        SecretAccessKey: "readonly-secret-key"
        Name: readonly-user
        BucketPermissions:
          - BucketName: "public-*"
            Permissions: ["read", "list"]

# Enable automatic secret creation
secrets:
  create: true
```

Install with secrets:
```bash
helm install lamina oci://ghcr.io/loyaltypointhq/lamina/lamina \
  --set secrets.create=true \
  --set config.Authentication.Enabled=true \
  --set config.Authentication.Users[0].AccessKeyId=admin \
  --set-string config.Authentication.Users[0].SecretAccessKey="admin-super-secret" \
  --set config.Authentication.Users[0].Name=admin-user
```

#### Using Existing Kubernetes Secret

```yaml
secrets:
  create: false
  existingSecret: "my-lamina-secrets"

# Still define your users in config (without sensitive fields)
config:
  Authentication:
    Enabled: true
    Users:
      - Name: admin-user
        BucketPermissions:
          - BucketName: "*"
            Permissions: ["*"]

# Your existing secret must contain keys like:
# authentication__users__0__accesskeyid: <base64-encoded-access-key>
# authentication__users__0__secretaccesskey: <base64-encoded-secret-key>
```

#### Legacy Configuration (Less Secure)

For development or non-production environments, you can still store credentials in ConfigMaps:

```yaml
config:
  Authentication:
    Enabled: true
    Users:
      - AccessKeyId: admin
        SecretAccessKey: supersecret  # Not recommended for production
        Name: admin-user
        BucketPermissions:
          - BucketName: "*"
            Permissions: ["*"]
```

### Storage Coordination via Redis

Use an image that supports the new coordinator schema. A matching image is
available only after it has been built and published; before then set `image.tag`
to a compatible build. Migrate
the old scalar and sections as described in the [application configuration
guide](../README.md#storage-coordination). Redis-only locking uses
`config.StorageCoordinator.ListingIndex.Enabled=false` on all writers.

For a pre-provisioned connection string, put the `redis-connection` key in an
existing Kubernetes Secret in the release namespace and configure its name:

```yaml
config:
  StorageCoordinator:
    Driver: Redis
    ListingIndex:
      Enabled: false
    Drivers:
      Redis:
        LockExpirySeconds: 30
        Database: 0

secrets:
  existingSecret: lamina-runtime
```

With no `existingSecret`, the chart generates a Secret from
`config.StorageCoordinator.Drivers.Redis.ConnectionString`, or from the Redis
subchart settings if `redis.enabled=true`. These sources require
`secrets.create=true`. An existing Secret takes precedence over both sources.
The Deployment reads the connection string as
`StorageCoordinator__Drivers__Redis__ConnectionString` through a `secretKeyRef`;
it is not rendered into the ConfigMap or as an inline environment value.
Prefer an existing Secret in production, as inline chart values can also be
retained in Helm release metadata. Restart the pods after updating a connection
string supplied through a Secret.

For the shared filesystem LIST index, enable
`config.StorageCoordinator.ListingIndex.Enabled`. The Redis driver settings
`Database` (default `0`) and `KeyPrefix` (default empty) apply to both locks and
the index. Keep them, the endpoint and LIST index mode identical on all writers.
Lamina creates the LIST epoch automatically. The absolute index lifetime defaults
to 30 minutes and the idle timeout defaults to 30 seconds; configure them under
`config.StorageCoordinator.ListingIndex`. Size Redis for the shared index and
keep `maxmemory-policy noeviction`.

The Redis subchart defaults to memory-only standalone mode. If it loses lock
state, prevent writers from reaching Redis again until all previously admitted
filesystem operations have finished. Automatic index recovery does not recover
publication locks. See [shared index deployment and recovery](../README.md#shared-filesystem-list-index).

### Storage Coordination without Redis (Cluster)

```yaml
replicaCount: 3
config:
  StorageCoordinator:
    Driver: Cluster
```

The replicas of the release find each other through the Kubernetes API and form an in-memory
cluster for locks and the LIST name index; no Redis and nothing persisted. The chart then sets
the discovery environment (pod IP, this release's pod label selector, remoting port
`cluster.remotingPort` 4053, management port `cluster.managementPort` 8558, and
`RequiredContactPoints` = min(replicas, 2) unless `cluster.requiredContactPoints` is set),
switches the readiness probe from `/health` to `/health/ready` (a replica is ready once it has
joined and its lock shards have passed their startup grace period), and creates a Role/RoleBinding allowing the service account to list pods
(`rbac.create`, default `true`). Network policies must allow pod-to-pod traffic on both ports.

Background tasks run on one replica (`config.BackgroundLeadership.Driver`, default `Auto`). With
`Kubernetes`, the chart grants `get/create/update` on Leases and names them after the release.

With the chart dependencies present locally, `bash tests/chart/cluster-coordinator.sh` checks the
rendered discovery settings and RBAC.

### Platform-Specific Configuration

#### Force Kubernetes Mode

```yaml
platform:
  type: kubernetes
ingress:
  enabled: true
  className: nginx
  hosts:
    - host: s3api.example.com
      paths:
        - path: /
          pathType: Prefix
```

#### Force OpenShift Mode

```yaml
platform:
  type: openshift
route:
  enabled: true
  host: s3api.apps.openshift.example.com
  tls:
    enabled: true
    termination: edge
imageStream:
  enabled: true
```

#### Versioned ImageStreams on OpenShift

With ImageStream enabled, both the imported tag and the Deployment's image in
the integrated registry use `image.tag` (or `Chart.AppVersion` if unset). A new
tag changes the Pod template and triggers a rollout, even if nothing else in
the chart changes. Import is asynchronous: new Pods retry if the new tag is not
yet available. Periodic import remains enabled so OpenShift can retry after an
upstream outage. The chart rejects `image.tag: latest` in ImageStream mode. Use
a new tag whenever the image content changes; don't republish a release tag.

`referencePolicy: Local` uses the integrated registry for ImageStream-based
pull references. The registry can serve cached images during an upstream outage,
but importing a tag alone does not copy its layers. For offline upgrades and
rollbacks, mirror the required images (including manifests and layers for the
target architectures) ahead of time into a registry with persistent storage
and verify they can be pulled without the source registry. See the [OpenShift
ImageStream API](https://docs.redhat.com/en/documentation/openshift_container_platform/4.18/html/image_apis/imagestream-image-openshift-io-v1).

When upgrading a release that previously used `:latest`, keep the same
ImageStream and upgrade it in place. The chart stops tracking `latest`; it does
not repoint it to the new version. Retain the old imported tags and registry
content while existing Pods or Helm rollback revisions still reference them.
Check that the old reference is pullable before upgrading; rolling back to a
pre-migration chart still uses `:latest`. If `imageStream.namespace` points to a
different project, ensure the matching version tag exists in that shared
ImageStream too.

## Usage Examples

### Deploy to OpenShift with Persistent Storage

```bash
helm install lamina oci://ghcr.io/loyaltypointhq/lamina/lamina \
  --set config.StorageType=Filesystem \
  --set persistentVolume.enabled=true \
  --set persistentVolume.size=20Gi \
  --set metadataPersistentVolume.enabled=true \
  --set metadataPersistentVolume.size=5Gi
```

### Deploy to Kubernetes with Ingress

```bash
helm install lamina oci://ghcr.io/loyaltypointhq/lamina/lamina \
  --set ingress.enabled=true \
  --set ingress.hosts[0].host=s3.mydomain.com \
  --set ingress.className=nginx
```

### Deploy with Authentication and Custom Limits

```bash
helm install lamina oci://ghcr.io/loyaltypointhq/lamina/lamina \
  --set config.Authentication.Enabled=true \
  --set 'config.Authentication.Users[0].AccessKeyId=admin' \
  --set 'config.Authentication.Users[0].SecretAccessKey=secret123' \
  --set 'config.Authentication.Users[0].Name=admin'
```

## Testing the Deployment

After installation, test the S3 API:

```bash
# Get the service URL (varies by configuration)
# For NodePort/LoadBalancer:
kubectl get svc lamina

# For Ingress:
kubectl get ingress lamina

# For OpenShift Route:
oc get route lamina

# Test with curl
export S3_ENDPOINT=<your-endpoint-url>
curl -X PUT $S3_ENDPOINT/test-bucket

# Test with AWS CLI
aws s3 --endpoint-url $S3_ENDPOINT ls
aws s3 --endpoint-url $S3_ENDPOINT mb s3://test-bucket
```

## Monitoring

```bash
# Check pod status
kubectl get pods -l app.kubernetes.io/name=lamina

# View logs
kubectl logs -l app.kubernetes.io/name=lamina --tail=100

# Check health endpoint
curl $S3_ENDPOINT/health
```

### Prometheus metrics

Use an image with metrics support (Lamina `1.11.0` or later). To let a
Prometheus Operator instance discover metrics, enable both options:

```yaml
metrics:
  enabled: true
  serviceMonitor:
    enabled: true
```

The ServiceMonitor CRD is required only when `serviceMonitor.enabled` is set.
Without it, Prometheus can still scrape `/metrics` from the dedicated
`<release-fullname>-metrics` ClusterIP Service. The S3 Service, Ingress, and
OpenShift Route do not expose this port. The metrics listener has no S3
authentication. Use your cluster network policy to restrict access to the
scraper without changing reachability of the S3 port.

With the chart dependencies present locally, `bash tests/chart/metrics.sh`
checks the opt-in manifests, including port isolation and disabled defaults.
It requires Helm, yq v4 and jq and does not fetch dependencies.

## Uninstallation

```bash
# Uninstall the release
helm uninstall lamina

# Uninstall and delete namespace
helm uninstall lamina -n lamina
kubectl delete namespace lamina
```

## Troubleshooting

### ImagePullBackOff on OpenShift

If the integrated registry cannot serve the version used by the Deployment,
check or retry the import of that tag. For a release named `lamina` in the
`lamina` namespace using version `1.12.2` and the default ImageStream name:

```bash
oc get imagestream lamina-lamina-chart -n lamina
oc get istag lamina-lamina-chart:1.12.2 -n lamina
oc import-image lamina-lamina-chart:1.12.2 -n lamina
```

### Permission Denied on OpenShift

OpenShift has stricter security policies. Ensure the security context is appropriate:

```yaml
podSecurityContext:
  runAsNonRoot: true
  runAsUser: 1001
```

### PVC Not Binding

Check available storage classes:

```bash
kubectl get storageclass
```

Then update the chart values:

```yaml
config:
  filesystemStorage:
    persistentVolume:
      storageClass: your-storage-class
```

### Secrets Not Working

If authentication or Redis secrets aren't being applied:

1. Check if the secret exists:
   ```bash
   kubectl get secrets
   kubectl describe secret <release-name>-secrets
   ```

2. Check the Deployment's `valueFrom.secretKeyRef` names and keys without
   printing Secret values or the container's environment. Redis should reference
   `redis-connection` via `StorageCoordinator__Drivers__Redis__ConnectionString`.
   Inspect the pod events for missing Secret or key errors.

## Development

### Testing Locally with Kind/Minikube

```bash
# Start local cluster
kind create cluster
# or
minikube start

# Build and load local image
docker build -t lamina:dev .
kind load docker-image lamina:dev
# or
minikube image load lamina:dev

# Install with local image
helm install lamina oci://ghcr.io/loyaltypointhq/lamina/lamina \
  --set image.repository=lamina \
  --set image.tag=dev \
  --set image.pullPolicy=Never
```

### Dry Run

```bash
# Generate manifests without installing
helm install lamina oci://ghcr.io/loyaltypointhq/lamina/lamina --dry-run --debug

# Template specific values
helm template lamina oci://ghcr.io/loyaltypointhq/lamina/lamina -f values-prod.yaml
```

Run the ImageStream render regression checks with Helm, Mike Farah `yq` v4 and
`jq` after fetching chart dependencies:

```bash
helm dependency update chart
bash tests/chart/imagestream.sh
```

## License

See LICENSE file in the repository root.
