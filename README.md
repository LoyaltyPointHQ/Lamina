# Lamina

**Lamina** is a lightweight, high-performance S3-compatible storage gateway that exposes filesystem directories as S3 buckets. Built with .NET 10.0, Lamina provides a standards-compliant Amazon S3 REST
API interface while storing data directly on your local filesystem or network storage.

[![Docker Image](https://img.shields.io/badge/docker-ghcr.io%2Floyaltypointhq%2Flamina-blue)](https://github.com/LoyaltyPointHQ/Lamina/pkgs/container/lamina)
[![GitHub Repository](https://img.shields.io/badge/github-LoyaltyPointHQ%2FLamina-blue)](https://github.com/LoyaltyPointHQ/Lamina)

## 🎯 Key Features

- **Full S3 API Compatibility**: Implements the official Amazon S3 REST API specification with strict compliance
- **High-Performance Listing**: Optimized code paths for delimiter-based listing, but maintaining compatibility with other listing queries (albeit slow)
- **Flexible Metadata Storage**: Four metadata backend options - separate directories, inline storage, POSIX extended attributes (Linux/macOS), or SQL databases (SQLite/PostgreSQL)
- **Network Filesystem Ready**: Special support for CIFS and NFS with retry logic and atomic operations
- **Distributed Locking**: Redis-based distributed locking for safe multi-instance deployments
- **Background Services**: Automatic cleanup of temporary files, orphaned metadata, and stale multipart uploads

## 🚀 Quick Start

### Using Docker

```bash
# Run with in-memory storage (development)
docker run -p 8080:8080 ghcr.io/loyaltypointhq/lamina:latest

# Run with filesystem storage
docker run -p 8080:8080 \
  -v /your/data/path:/app/data \
  -e StorageType=Filesystem \
  -e FilesystemStorage__DataDirectory=/app/data \
  ghcr.io/loyaltypointhq/lamina:latest
```

### Local Development

```bash
# Clone the repository
git clone https://github.com/LoyaltyPointHQ/Lamina.git
cd Lamina

# Build and run
dotnet build
dotnet run --project Lamina/Lamina.csproj
```

The API will be available at `http://localhost:5214` (or `https://localhost:7179` for HTTPS).

### Using Helm (Kubernetes/OpenShift)

Deploy to Kubernetes or OpenShift using the Helm chart hosted as an OCI image in GHCR with automatic platform detection:

```bash
# Basic installation with in-memory storage
helm install lamina oci://ghcr.io/loyaltypointhq/lamina/lamina

# Install with persistent filesystem storage
helm install lamina oci://ghcr.io/loyaltypointhq/lamina/lamina \
  --set config.StorageType=Filesystem \
  --set persistentVolume.enabled=true \
  --set persistentVolume.size=20Gi

# Install with authentication enabled
helm install lamina oci://ghcr.io/loyaltypointhq/lamina/lamina \
  --set config.Authentication.Enabled=true \
  --set config.Authentication.Users[0].AccessKeyId=admin \
  --set config.Authentication.Users[0].SecretAccessKey=secret123
```

**Platform-Specific Features:**

- **Kubernetes**: Automatic Ingress configuration for external access
- **OpenShift**: Route creation with TLS termination and ImageStream support
- **Auto-Detection**: Automatically detects platform and configures appropriate resources (i.e. Route instead of Ingress)

For detailed Helm chart configuration, see [`chart/README.md`](chart/README.md).

## 🏗️ Architecture

Lamina uses a **data-first architecture** where:

- **Data is the source of truth** - object existence is determined by data presence
- **Metadata is optional** - automatically generated when missing
- **Content-Type detection** - intelligent MIME type detection based on file extensions
- **Retained integrity** - API uploads and copies persist their already-calculated ETag, avoiding full-content hashing on later listings
- **Direct filesystem modification safe** - Lamina handles files being added, modified, or deleted directly on the filesystem and regenerates metadata on-the-fly as needed

### Storage Options

Lamina supports multiple storage backends for both data and metadata:

#### Data Storage

- **In-Memory**: Fast, ephemeral storage for development and testing
- **Filesystem**: Production-ready local or network filesystem storage (CIFS, NFS)

#### Metadata Storage

- **In-Memory**: Ephemeral metadata storage for development and testing
- **Filesystem**: Multiple modes for persistent metadata
- **SQL Database**: SQLite or PostgreSQL for scalable metadata management

#### Filesystem Metadata Modes

**1. Separate Directory Mode** (default)

```
/data/bucket/object.txt          # Object data
/metadata/bucket/object.txt.json # Object metadata
```

**2. Inline Mode**

```
/data/bucket/object.txt                    # Object data
/data/bucket/.lamina-meta/object.txt.json  # Object metadata
```

**3. Extended Attributes Mode** (Linux/macOS)

```
/data/bucket/object.txt  # Object data + metadata as xattrs
```

## 📊 S3 API Compatibility

Lamina implements comprehensive S3 API compatibility. Here's how it compares to other S3-compatible storage solutions:

| Feature                    | Lamina | MinIO | SeaweedFS | Garage |
|----------------------------|--------|-------|-----------|--------|
| **Core Object Operations** |
| GetObject                  | ✅      | ✅     | ✅         | ✅      |
| PutObject                  | ✅      | ✅     | ✅         | ✅      |
| DeleteObject               | ✅      | ✅     | ✅         | ✅      |
| HeadObject                 | ✅      | ✅     | ✅         | ✅      |
| ListObjects                | ✅      | ✅     | ✅         | ✅      |
| ListObjectsV2              | ✅      | ✅     | ✅         | ✅      |
| **Bucket Operations**      |
| CreateBucket               | ✅      | ✅     | ✅         | ✅      |
| DeleteBucket               | ✅      | ✅     | ✅         | ✅      |
| HeadBucket                 | ✅      | ✅     | ✅         | ✅      |
| ListBuckets                | ✅      | ✅     | ✅         | ✅      |
| **Multipart Uploads**      |
| CreateMultipartUpload      | ✅      | ✅     | ✅         | ✅      |
| UploadPart                 | ✅      | ✅     | ✅         | ✅      |
| UploadPartCopy             | ✅      | ✅     | ✅         | ❌      |
| CompleteMultipartUpload    | ✅      | ✅     | ✅         | ✅      |
| AbortMultipartUpload       | ✅      | ✅     | ✅         | ✅      |
| ListParts                  | ✅      | ✅     | ✅         | ✅      |
| ListMultipartUploads       | ✅      | ✅     | ✅         | ✅      |
| **Data Integrity**         |
| Checksums (CRC32)          | ✅      | ✅     | ❌         | ❌      |
| Checksums (CRC32C)         | ✅      | ✅     | ❌         | ❌      |
| Checksums (SHA1)           | ✅      | ✅     | ❌         | ❌      |
| Checksums (SHA256)         | ✅      | ✅     | ❌         | ❌      |
| Checksums (CRC64NVME)      | ⚠️     | ✅     | ❌         | ❌      |
| **Authentication**         |
| AWS Signature V4           | ✅      | ✅     | ✅         | ✅      |
| AWS Signature V2           | ❌      | ✅     | ❌         | ❌      |
| Streaming Auth             | ✅      | ✅     | ❌         | ❌      |
| **Advanced Features**      |
| Server-Side Encryption     | ❌      | ✅     | ✅         | ✅      |
| Versioning                 | ❌      | ✅     | ❌         | ❌      |
| Object Locking             | ❌      | ✅     | ❌         | ❌      |
| Lifecycle Management       | ❌      | ✅     | ❌         | ❌      |
| **Storage Focus**          |
| Filesystem Gateway         | ✅      | ❌     | ⚠️        | ❌      |
| Distributed Storage        | ❌      | ✅     | ✅         | ✅      |
| Cloud-Native               | ❌      | ✅     | ✅         | ✅      |

**Legend**: ✅ Supported | ❌ Not supported | ⚠️ Partial support

### Known S3 API Limitations

#### Region Support

Lamina operates as a **single-region storage system** and does not implement AWS region-specific functionality:

- ❌ **Bucket regions**: All buckets exist in a virtual single region
- ❌ **Cross-region replication**: Not applicable in single-region architecture
- ❌ **Region-specific endpoints**: All requests handled by single instance
- ✅ **Region in authentication**: Any region accepted in AWS Signature V4 for client compatibility
- ⚠️ **Bucket creation**: Region parameter accepted but ignored

**Impact**: Applications expecting region-specific behavior (cross-region replication, region constraints) will not function as expected, though standard S3 operations remain fully compatible.

### Why Choose Lamina?

- **🎯 Focused Purpose**: Specifically designed as a filesystem-to-S3 gateway with performance optimizations
- **🔧 Simple Setup**: No complex clustering or distributed storage configuration
- **📁 Direct Filesystem Access**: Data remains accessible and modifiable via standard filesystem tools - Lamina safely handles concurrent filesystem changes
- **🚀 Hierarchical Data Optimized**: Ideal for document management, backups, media libraries, and structured data
- **💪 Filesystem-Resilient**: Lamina tolerates direct filesystem modifications (files added/modified/deleted outside of API) and regenerates metadata automatically

## ⚙️ Configuration

### Storage Configuration

Configure storage backend in `appsettings.json`:

#### Filesystem Storage

```json
{
  "StorageType": "Filesystem",
  "FilesystemStorage": {
    "DataDirectory": "/data",
    "MetadataMode": "Inline",
    "MetadataDirectory": "/metadata",
    "InlineMetadataDirectoryName": ".lamina-meta",
    "NetworkMode": "None",
    "RetryCount": 3,
    "RetryDelayMs": 100
  }
}
```

#### Listing Performance

For filesystem listing acceleration (enabled by default), see
[Listing Index and Background Integrity Persistence](CLAUDE.md#listing-index-and-background-integrity-persistence).
The name index uses a 300-second absolute / 10-second sliding lifetime and a bounded
memory budget; external and other-replica changes can remain invisible until rebuild.
Generated ETags can also be persisted through an independently enabled background
queue, which remains disabled by default. Set `ListingIndex:Enabled` to `false`
(environment variable `ListingIndex__Enabled=false`) to opt out of the name index;
bounded filesystem page reads work without it. Multi-replica background persistence
requires shared Redis publication locks.

Partial prefixes in the same directory share a name index. All object-listing
scans, including uncached fallbacks, use bounded admission (`FilesystemScans`:
`MaxConcurrency=2`, `QueueCapacity=64`, `MaxBackgroundConcurrency=1`). Cleanup
shares that budget with foreground priority. Integrity rereads have a separate
bounded budget (`IntegrityHashing`: `MaxConcurrency=4`, `QueueCapacity=64`);
concurrent reads of the same observed version share hashing. Streaming uploads
do not consume this reread budget. Exhausted admission returns S3 `503 SlowDown`
with `Retry-After: 1`, rather than starting more storage work.

PUT and Copy retain minimal integrity metadata even when user metadata is default.
Missing or externally modified files still use data-first regeneration; a LIST
retries a detected version conflict at most twice for that object, not the whole
page. Persistent conflicts and genuine I/O failures remain errors.

`/health` is liveness only. `/health/ready` reports admission saturation without
performing filesystem scans or Redis probes; it is **not** proof of NAS availability
or S3 latency. When deploying an image containing these changes, set
`readinessProbe.httpGet.path=/health/ready`; keep liveness at `/health`.
The chart's existing default image version predates this endpoint, so its default
probe remains backward compatible until the image is explicitly updated.
See the detailed settings and diagnostic meters in the linked section above.

#### SQL Metadata Storage

For SQLite metadata storage (recommended for single-instance deployments):

```json
{
  "StorageType": "Filesystem",
  "MetadataStorageType": "Sql",
  "FilesystemStorage": {
    "DataDirectory": "/data"
  },
  "SqlStorage": {
    "Provider": "SQLite",
    "ConnectionString": "Data Source=/data/metadata.db",
    "MigrateOnStartup": true,
    "CommandTimeout": 30,
    "EnableDetailedErrors": true
  }
}
```

For PostgreSQL metadata storage (recommended for multi-instance deployments):

```json
{
  "StorageType": "Filesystem",
  "MetadataStorageType": "Sql",
  "FilesystemStorage": {
    "DataDirectory": "/data"
  },
  "SqlStorage": {
    "Provider": "PostgreSQL",
    "ConnectionString": "Host=postgres;Database=lamina_metadata;Username=lamina;Password=secure_password",
    "MigrateOnStartup": true,
    "CommandTimeout": 60,
    "EnableDetailedErrors": false
  }
}
```

### Distributed Locking

**Redis is only required for multi-instance deployments with file-based metadata storage.** Single-instance deployments or those using SQL metadata storage do not need Redis.

For multi-instance deployments, enable Redis-based distributed locking to ensure safe concurrent access to shared storage:

```json
{
  "LockManager": "Redis",
  "Redis": {
    "ConnectionString": "redis:6379",
    "LockExpirySeconds": 30,
    "RetryCount": 3,
    "RetryDelayMs": 100,
    "LockKeyPrefix": "lamina:lock"
  }
}
```

#### Docker Compose Examples

**Multi-Instance with Redis Locking:**

```yaml
version: '3.8'
services:
  redis:
    image: redis:7-alpine
    restart: unless-stopped
    ports:
      - "6379:6379"

  lamina-1:
    image: ghcr.io/loyaltypointhq/lamina:latest
    environment:
      - LockManager=Redis
      - Redis__ConnectionString=redis:6379
      - Redis__LockKeyPrefix=lamina-prod:lock
      - StorageType=Filesystem
      - FilesystemStorage__DataDirectory=/app/data
    volumes:
      - ./data:/app/data
    ports:
      - "8080:8080"
    depends_on:
      - redis

  lamina-2:
    image: ghcr.io/loyaltypointhq/lamina:latest
    environment:
      - LockManager=Redis
      - Redis__ConnectionString=redis:6379
      - Redis__LockKeyPrefix=lamina-prod:lock
      - StorageType=Filesystem
      - FilesystemStorage__DataDirectory=/app/data
    volumes:
      - ./data:/app/data
    ports:
      - "8081:8080"
    depends_on:
      - redis
```

**Filesystem Storage with PostgreSQL Metadata:**

```yaml
version: '3.8'
services:
  postgres:
    image: postgres:16
    environment:
      - POSTGRES_DB=lamina_metadata
      - POSTGRES_USER=lamina
      - POSTGRES_PASSWORD=secure_password
    volumes:
      - postgres_data:/var/lib/postgresql/data
    restart: unless-stopped

  lamina:
    image: ghcr.io/loyaltypointhq/lamina:latest
    environment:
      - StorageType=Filesystem
      - MetadataStorageType=Sql
      - FilesystemStorage__DataDirectory=/app/data
      - SqlStorage__Provider=PostgreSQL
      - SqlStorage__ConnectionString=Host=postgres;Database=lamina_metadata;Username=lamina;Password=secure_password
      - SqlStorage__MigrateOnStartup=true
    volumes:
      - ./data:/app/data
    ports:
      - "8080:8080"
    depends_on:
      - postgres
    restart: unless-stopped

volumes:
  postgres_data:
```

#### When to Use Redis Locking

- **Single Instance**: Use default `InMemory` lock manager (no Redis needed)
- **SQL Metadata Storage**: No Redis needed regardless of instance count (database handles locking)
- **Multi-Instance with File-Based Metadata**: Use `Redis` lock manager for:
    - Load balancing across multiple Lamina instances
    - High availability deployments
    - Shared storage (NFS, CIFS, cloud volumes)
    - Kubernetes deployments with multiple replicas

#### Metadata Modes

**Separate Directory** - Metadata stored in separate directory tree:

```json
{
  "MetadataMode": "SeparateDirectory",
  "MetadataDirectory": "/metadata"
}
```

**Inline** - Metadata stored alongside data:

```json
{
  "MetadataMode": "Inline",
  "InlineMetadataDirectoryName": ".lamina-meta"
}
```

**Extended Attributes** - Metadata stored as POSIX xattrs (Linux/macOS):

```json
{
  "MetadataMode": "Xattr",
  "XattrPrefix": "user.lamina"
}
```

### Authentication Configuration

```json
{
  "Authentication": {
    "Enabled": true,
    "Users": [
      {
        "AccessKeyId": "your-access-key",
        "SecretAccessKey": "your-secret-key",
        "Name": "username",
        "BucketPermissions": [
          {
            "BucketName": "*",
            "Permissions": [
              "*"
            ]
          }
        ]
      }
    ]
  }
}
```

### Cleanup Services Configuration

```json
{
  "MultipartUploadCleanup": {
    "Enabled": true,
    "CleanupIntervalMinutes": 60,
    "UploadTimeoutHours": 24
  },
  "MetadataCleanup": {
    "Enabled": true,
    "CleanupIntervalMinutes": 120,
    "BatchSize": 1000
  },
  "TempFileCleanup": {
    "Enabled": true,
    "CleanupIntervalMinutes": 60,
    "TempFileAgeMinutes": 30,
    "BatchSize": 100
  }
}
```

## 🛠️ Development

### Build Requirements

- .NET 10.0 SDK
- Optional: Docker for containerized development

### Real-client E2E tests

The [S3 E2E suite](tests/e2e/README.md) runs a real Lamina process using boto3,
AWS CLI, rclone and MinIO Client. It defaults to Filesystem + Inline metadata and
can cover 11 data/metadata combinations, including Xattr, SQLite and PostgreSQL.
Runtime storage is isolated under `/tmp` and cleaned after each run. Existing
compatibility failures remain visible; no production behavior is changed by the suite.

## 📚 Use Cases

### Production Scenarios

- **Filesystem Bridge**: Expose existing filesystem data via S3 API with exceptional listing performance
- **Edge Computing**: S3 API at edge locations with local storage and fast directory navigation
- **Backup Solutions**: S3-compatible interface for backup applications with optimized browsing of time-based structures
- **Legacy System Integration**: Add S3 capability to existing file-based systems while maintaining performance
- **Document Management**: High-performance S3 interface for organized document hierarchies

### Network Storage Integration

- **NAS Exposure**: Make NAS devices accessible via S3 API
- **CIFS/SMB Gateway**: S3 interface for Windows file shares
- **NFS Gateway**: S3 API for Unix network filesystems

## 📄 License

This project is licensed under the MIT License - see the [LICENSE](LICENSE) file for details.

## 🙏 Acknowledgments

- **Amazon S3**: For defining the de-facto object storage API standard
- **MinIO**: For S3 compatibility reference implementations
- **Garage**: For comprehensive S3 compatibility documentation and comparison tables
- **.NET Community**: For excellent tooling and framework support
