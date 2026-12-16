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
Chart release versions match the Lamina application version; see the
[versioning policy](chart/README.md#versioning). Updating version metadata does
not itself publish the corresponding image or chart.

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

#### Prometheus diagnostics

Set `Metrics__Enabled=true` to serve a private Prometheus registry at
`http://<pod>:9464/metrics` (override with `Metrics__Port`). Disabled by default.
This is a **separate HTTP listener**, not a new S3 path. Restrict its network access
to your monitoring system; it does not authenticate S3 requests. The [Helm chart](chart/README.md)
can expose an internal metrics Service and ServiceMonitor. Scraping only observes
process memory and does not probe data storage, acquire Redis locks, or enumerate buckets.

Use these signals together, filtered by the same service/pod and time window:

| Question | Evidence |
| --- | --- |
| Is the service idle, unreachable, or stuck? | Check Prometheus `up`, `rate(lamina_s3_requests_started_total[5m])`, then `lamina_s3_requests_active` and `lamina_s3_requests_oldest_seconds` by operation/phase. A missing target or a series never observed is **not** a measured zero. |
| Is the client waiting for headers or transferring? | Compare `lamina_s3_response_start_seconds` with `lamina_s3_request_duration_seconds` and the rate of `lamina_s3_transfer_bytes_total`. The start metric measures server header commit, not network TTFB. Response bytes are accepted by the HTTP output pipeline, not proof of delivery. A 2xx may still have a `lamina_s3_stream_aborts_total` event. |
| Why is LIST slow? | Compare `lamina_listing_scan_waiting`, `lamina_listing_scan_wait_seconds`, `lamina_listing_scan_duration_seconds`, index hits/builds/fallbacks, scanned entries vs `lamina_storage_list_returned_total`, and `lamina_listing_phase_duration_seconds`. A page with one object need not be cheap. |
| Is the storage doing work without HTTP payload? | Look at `lamina_storage_io_active`, `lamina_storage_io_bytes_total`, `lamina_integrity_hash_bytes_total` and `lamina_integrity_refresh_total`. A metadata cache miss alone does not imply a full reread for hashing. |
| Which resource is under pressure? | Compare scan/hash waiting and active workers with `lamina_storage_admission_limit`, lock waits/timeouts, I/O errors/retries, and `lamina_cleanup_duration_seconds`. For PUT compare pending request-body reads and read time, storage stream time and metadata commit. Durations can overlap; do not sum them. |

For a LIST latency spike, compare storage page preparation p95 by execution path
with its sample count and the mean number of filesystem entries inspected per page:

```promql
histogram_quantile(0.95, sum by (le, path) (rate(lamina_listing_page_duration_seconds_bucket{operation="ListObjectsV2",outcome="completed"}[10m])))
sum by (path) (increase(lamina_listing_page_duration_seconds_count{operation="ListObjectsV2",outcome="completed"}[10m]))
sum by (path) (rate(lamina_listing_page_entries_scanned_sum{operation="ListObjectsV2"}[10m])) / sum by (path) (rate(lamina_listing_page_entries_scanned_count{operation="ListObjectsV2"}[10m]))
```

`path` is a fixed classification, **not** an object path. An `index_hit` can
still spend time reading metadata; a `shared_build` page can wait a long time
with zero filesystem entries charged to it, including time queued for scan
admission. A LIST never scans without attempting to build: it is served by an
index, joins the build of its scope or queues its own build. Too many
concurrent builds therefore show up as scan queue wait
(`lamina_listing_scan_waiting`, `lamina_listing_scan_wait_seconds`) and, once
`StorageCoordinator:Scans:QueueCapacity` is exceeded, as `503 SlowDown`; there
is no `fallback_build_saturation` path anymore. Redis-backed requests also wait
for shared builds of other replicas; monitor `lamina_listing_index_shared_waiters`
and `lamina_listing_index_shared_wait_rejected_total` for that queue. Entry counts
describe completed filesystem pages,
not metadata reads or HTTP payloads. Compare with `lamina_listing_scan_wait_seconds`
(queued acquisitions only) and `lamina_listing_scan_duration_seconds` (physical
walk after admission). These populations differ: their p95s are not additive.
Page duration excludes HTTP serialization/transfer and is separate from the
existing end-to-end S3 histograms.

To tell why the index was discarded and how many LIST requests fell back,
compare these counters over the same window:

```promql
sum by (pod, reason, state) (increase(lamina_listing_index_removals_total[10m]))
sum by (pod, reason) (increase(lamina_listing_index_fallbacks_total[10m]))
```

A removal counts one index generation, whether it was still `building`
(including waiting for scan admission) or already `ready`. The counters are
not one-to-one: the owner of a discarded build and the waiters asking for the same
page receive the page its scan selected. Other waiters of the in-memory index are
served from the complete scan when it only could not be kept (`symlink`,
`absolute_ttl`: page path `index_snapshot`, current with the writes made during the
scan) and otherwise receive `503 SlowDown`, without another scan. A scope whose index
did not fit (`budget_exhausted`) is remembered as unbuildable for the sliding expiration
time counted from the failed build (rejected requests do not extend it): its listings are
rejected with `503 SlowDown` until it expires or the bucket is invalidated. Rejections are
counted by `lamina_listing_index_rejections_total` (by `reason`). A LIST is never served by
a scan that does not build the index.
Evicting a ready index can cause no immediate fallback.

The **first cause wins**: when a removed index makes a request fall back, the
removal and fallback counters have the same `reason`, and the LIST page
histograms report `path="fallback_<reason>"`. If a build fails or the caller
cancels, there need not be a completed fallback page. On upgrade, update queries
that filter on the old reasons `invalidated`, `expired`, `unretained_build`,
`mutation_race` or `budget`: use the specific reasons below. Page paths formerly grouped as
`fallback_other` or `fallback_budget` are now split by reason as well.

| Removal reason | What discarded the index |
| --- | --- |
| `write_race` | Redis only: the build lost its lease or its staged payload before publication. Writes during a build do not discard it: they are journaled and applied before the index is served. |
| `mutation_probe_error` | A check of the changed object or common prefix threw before its ready index could be updated. |
| `idle_ttl`, `absolute_ttl` | The index expired from inactivity or reached its maximum lifetime. Expiry is counted when the index is removed, not when the TTL elapses. |
| `budget_eviction`, `budget_exhausted` | Another index needed room, or this index itself could not fit. These refer to Lamina's index budget, not the pod memory limit. |
| `symlink`, `directory_alias` | Filesystem layout prevented safe use of the index. |
| `unprojectable_key` | A key the filesystem resolves to another path (`.`/`..` segments, `//`) was written; the in-memory index of its bucket is rebuilt. Hidden keys and internal directories no longer invalidate: they update their visible parent. |
| `hidden_key` | Unused since the internal metadata root is no longer listable through the shared index (such a LIST is refused). |
| `unusual_delimiter` | Only for callers of the index API that do not canonicalize the scope. A delimiter other than `/` is served from the full-key index of its prefix directory and rolled up when a page is read. |
| `bucket_created`, `bucket_deleted`, `explicit_bucket_reset`, `explicit_global_reset` | A bucket was created or deleted, or the caller explicitly invalidated one bucket or the entire index. |
| `scan_admission_rejected` | A build was created but the filesystem scan queue was already full; the scan never started. |
| `no_waiters`, `scan_error`, `shutdown` | The build lost its last waiter, scanning failed, or the index was disposed. |

Times are in seconds and payloads in bytes. Filesystem byte counters track logical
data/part reads and writes (including kernel-assisted copies), not physical NAS
traffic; metadata files are timed separately. Read/write stream busy time is
reported when the stream closes; use the in-flight gauges while it remains open.
For completed requests, read `outcome` together with `status_class`: a delivered
4xx or 5xx response can have `outcome="completed"`. A request-body timeout raised
by Kestrel (408) and propagated to the metrics middleware is counted as `timeout`.
Counters reset on restart. Quantiles describe finished observations only: inspect
their count and active request ages for low-volume or stalled operations. Use
platform PVC metrics for capacity when available. Metric labels never include
bucket names, paths, tenants, digests, request IDs, credentials or exception text.

#### Listing Performance

For filesystem listing acceleration (enabled by default), see
[Listing Index and Background Integrity Persistence](CLAUDE.md#listing-index-and-background-integrity-persistence).
Both local and shared name indexes default to a 30-minute absolute lifetime and a
30-second idle timeout, with a bounded memory budget. Configure these defaults with
`StorageCoordinator:ListingIndex:AbsoluteExpirationSeconds` and `StorageCoordinator:ListingIndex:SlidingExpirationSeconds`.
Existing Redis entries retain the absolute deadline recorded when they were built.
External changes can remain invisible until rebuild; with the local index this also
applies to changes from other replicas.

Two opt-in settings (both `false` by default) use the index more aggressively; they apply to
every driver (InMemory, Redis and Cluster) alike:

- `StorageCoordinator:ListingIndex:ContinueAbandonedBuilds`: a started build is completed and
  its index retained even after every request waiting for it has left (for example a client
  with a short timeout on a large bucket). It is bounded by one absolute index lifetime and
  still occupies scan admission while it runs. When `false`, every driver cancels a build
  nobody waits for: the local index when its last waiter leaves, the Cluster owner when the
  requesting replica cancels (or its `ListingTimeoutSeconds` passes), and Redis when the owner
  request leaves and no request of any replica still polls for the build. Redis builds were
  previously completed regardless.
- `StorageCoordinator:ListingIndex:ServeStaleWhileRebuilding`: an index past its absolute or
  idle lifetime is not discarded. The next LIST it can serve is answered from it at once
  (`stale` index outcome, `listing.index.stale_hits`) and starts one background rebuild of
  the scope, admitted with background priority (`StorageCoordinator:Scans:MaxBackgroundConcurrency`,
  shared with cleanup). The published rebuild replaces the expired index with a fresh lifetime;
  a failed rebuild leaves it serving and the next read retries (`listing.index.refreshes` by
  `outcome`). Writes through Lamina keep maintaining expired indexes exactly like active ones,
  so only external changes (and, with the local index, other replicas' changes) remain stale
  until the rebuild publishes. Expired indexes are kept until the memory budget evicts them
  (least recently read first; a rebuild evicts the index it replaces last, so it never makes
  its own scope unbuildable) or an invalidation removes them. Redis additionally removes them
  one absolute lifetime after the later of their expiry and their last read, because every key
  of the noeviction namespace must expire. Every retained scope is probed by each write to its
  bucket.

On shutdown every driver cancels its builds and background rebuilds; Redis releases their
leases at once instead of leaving them to expire. Use the
[shared index](#shared-filesystem-list-index) for coordinated multi-replica writes.
Generated ETags can also be persisted through an independently enabled background
queue, which remains disabled by default. Set `StorageCoordinator:ListingIndex:Enabled` to `false`
(environment variable `StorageCoordinator__ListingIndex__Enabled=false`) to opt out of the name index;
bounded filesystem page reads work without it. Multi-replica background persistence
requires shared Redis publication locks.

Writes during a local build do not discard it. The changed paths are journaled (charged to
the index budget); once the scan finishes, the names are published to writers and the
journal is replayed as checks of the affected names before any request is served from the
new index. The replayed journal is cleared and its budget released. A path is projected per
scope like in Redis: a hidden file or internal directory updates the visible directory above
it, if any. A delimiter other than `/` uses the full-key index of its prefix directory,
shared with listings without a delimiter, and is rolled up into common prefixes when a page
is read.

On a ready local index, writes to distinct names can check the filesystem concurrently;
the in-memory updates are applied under the cache lock. If two writes affect the
same listed name (including different children under one common prefix), a late
result cannot overwrite a newer update that was already applied. Each notification
checks the name once per affected ready index; it does not retry the check when
another write arrives. Each notification retains a snapshot of affected index
references and prepares only one probe at a time; it does not evict cached entries
to make room for an overwrite. Possible case aliases invalidate the affected index
rather than guessing the on-disk spelling. A current probe's I/O failure discards
its index instead of treating the name as missing or failing an already published
mutation.

Partial prefixes in the same directory share a name index in the local backend and
for GeneralPurpose listings in Redis. All object-listing
scans, including uncached fallbacks, use bounded admission (`FilesystemScans`:
`MaxConcurrency=2`, `QueueCapacity=64`, `MaxBackgroundConcurrency=1`). Index builds
of the in-memory index are limited only by this admission: at most `MaxConcurrency`
scans run, further builds wait in FIFO order, one build per scope however many
requests wait for it. Cleanup
shares that budget with foreground priority. Integrity rereads have a separate
bounded budget (`IntegrityHashing`: `MaxConcurrency=4`, `QueueCapacity=64`);
concurrent reads of the same observed version share hashing. Streaming uploads
do not consume this reread budget. Exhausted admission returns S3 `503 SlowDown`
with `Retry-After: 1`, rather than starting more storage work.

On an uncached lexicographical page, the walker skips directory subtrees whose
keys all precede the continuation cursor. A build that can still populate the
shared index must cover the full index scope. If it loses its memory budget
mid-scan, it continues with the requesting page's prefix and cursor instead of
finishing the broader walk or starting a second one. This does not avoid reading
the entries of a large flat directory, and cursor pruning does not apply to a
first page or to directory-bucket hash ordering.

PUT and Copy retain minimal integrity metadata even when user metadata is default.
Missing or externally modified files still use data-first regeneration; a LIST
retries a detected version conflict at most twice for that object, not the whole
page. Persistent conflicts and genuine I/O failures remain errors.

`/health` is liveness only. `/health/ready` reports admission saturation without
performing filesystem scans or Redis probes; it is **not** proof of NAS availability
or S3 latency. When deploying an image containing these changes, set
`readinessProbe.httpGet.path=/health/ready`; keep liveness at `/health`.
The chart keeps `/health` as its default readiness probe for compatibility;
configure `/health/ready` explicitly when the selected image supports it.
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

### Storage Coordination

The common storage coordinator owns file and publication locks, LIST coordination, and
filesystem scan and listing-read admission. `StorageCoordinator:Driver` selects `InMemory` (default, local locks and local filesystem LIST index),
`Cluster` (the replicas' own in-memory cluster, see below) or
`Redis` (distributed locks and a shared filesystem LIST index). Replicas writing to the same
filesystem must use the same Redis endpoint, database, key prefix, and listing-index
configuration. If the replicas share filesystem metadata, keep its mount paths identical because
the existing file locks use absolute paths. Use `StorageCoordinator:ListingIndex:Enabled=false` on all replicas for
Redis locking without indexing.

**Breaking configuration change:** replace the old scalar `StorageCoordinator` with
`StorageCoordinator:Driver`, and migrate the old sections as follows:

| Old section or key | New path |
|---|---|
| `Redis:*` | `StorageCoordinator:Drivers:Redis:*` |
| `ListingIndex:*` | `StorageCoordinator:ListingIndex:*` |
| `ListingIndex:RedisSizeLimit`, `StorageCoordinator:Drivers:Redis:ListingIndexSizeLimit` | removed; use `StorageCoordinator:ListingIndex:SizeLimit` |
| `FilesystemScans:*` | `StorageCoordinator:Scans:*` |
| `FilesystemListingReads:*` | `StorageCoordinator:ListingReads:*` |

In environment variables replace each colon with a double underscore. Remove old
keys, including the former `LockManager` setting. Existing Redis key names are
unchanged when the database and prefix stay the same. During a rolling upgrade,
ensure each pod uses the schema its image understands and the same Redis endpoint,
database, prefix and LIST index mode. Changing the database or prefix changes
the lock namespace; quiesce all writers first.

```json
{
  "StorageCoordinator": {
    "Driver": "Redis",
    "Drivers": {
      "Redis": {
        "ConnectionString": "redis:6379",
        "Database": 0,
        "KeyPrefix": "",
        "LockExpirySeconds": 30
      }
    }
  }
}
```

#### Cluster driver (no external coordinator)

With `StorageCoordinator:Driver=Cluster` the replicas join an Akka.NET cluster and coordinate
among themselves: no Redis and no state outside the storage, so a Lamina used as a backup
target can be rebuilt from its storage alone. Each lock is a sharded entity owned by one
replica; leases (`LockLeaseSeconds`, default 15) are renewed five times per lease, and after a
replica leaves or fails, the shards it owned grant nothing until the surviving holders have
reclaimed their leases. The filesystem LIST index is sharded by bucket: the owning replica keeps
the bucket's names in memory, writers register each object change with it before their disk
work, and every replica's listings are served by the owner (read-after-write across replicas).
A replica that loses its owner's answer scans locally. Losing a replica only discards the
indexes it owned; they are rebuilt from the filesystem.

```json
{
  "StorageCoordinator": {
    "Driver": "Cluster",
    "Drivers": {
      "Cluster": {
        "Discovery": "Kubernetes",
        "KubernetesPodLabelSelector": "app.kubernetes.io/instance=lamina",
        "Port": 4053,
        "ManagementPort": 8558,
        "RequiredContactPoints": 2
      }
    }
  }
}
```

`Discovery=Kubernetes` finds the pods matching the selector through the Kubernetes API (the
service account must be allowed to list pods; the Helm chart creates the Role). All matching
replicas must use the same `ManagementPort` for bootstrap probes. The discovery does not depend
on container port names or require the management port to be declared. `Discovery=Config`
uses `SeedNodes` (`akka.tcp://lamina@host:4053`); without seeds a replica forms a cluster of its own.
`/health/ready` reports ready only once the replica is an Up member and every lock shard has
passed its startup grace period (shards are started together at startup and re-touched every lease,
so a shard moved by a rebalance restarts before traffic reaches it). A replica downed by the split
brain resolver (`SplitBrainStrategy`: `keep-majority` or `keep-oldest`) stops so the orchestrator
restarts it. During a network partition or a pause longer than a lease, two holders of one lock
remain possible; this is the residual risk of lease-based locks.

Hosts can register another driver with
`services.AddStorageCoordinatorDriver<MyDriver>("MyDriver")` from
`Lamina.Storage.Filesystem.Coordination` and select it through
`StorageCoordinator:Driver`. The driver implements
`Lamina.Storage.Core.Coordination.IStorageCoordinationDriver.AcquireAsync(CoordinationLock, LockMode, …)`:
shared leases coexist and an exclusive lease excludes every other one, for files, object
publications, multipart uploads, bucket configuration and background tasks. **Breaking:** this
single method replaces the former `AcquireFileAsync` and `AcquireObjectPublicationAsync`. Its
`ListingStrategy` provides the LIST index; register a driver that supplies one with
`providesListingIndex: true`. A LIST is never served without the index: selecting a driver
that does not provide one while `StorageCoordinator:ListingIndex:Enabled` is `true` fails at
startup (set it to `false` to list by scanning). Register the driver during host composition;
assemblies are not dynamically loaded from configuration.

#### Shared filesystem LIST index

The index shares names and common prefixes, not object metadata or file contents. A replica
reads at most one page of candidates from Redis and still stats files and reads metadata as
before. `StorageCoordinator:Drivers:Redis:Database` selects the logical database for both locks and LIST (default `0`).
`StorageCoordinator:Drivers:Redis:KeyPrefix` optionally prepends the same prefix to both sets of keys (default `""`).
For example, `media` yields `media:lamina:lock:...` and `media:lamina:list:v2:...`.
The `v2` LIST schema (incremental maintenance, below) does not share indexes with `v1`;
replace every replica of a namespace together when upgrading across it.
Deployments with different filesystems sharing a Redis server must use different databases
or prefixes. A prefix must not contain a per-pod name or mount path.
In Filesystem SeparateDirectory mode, data and metadata roots must be physically
disjoint, including when accessed via symlinks or bind mounts. The data backend also
uses the metadata directory for multipart parts when object metadata is provided by SQL.
Keep the configured temporary-file prefix (without glob wildcards) and inline metadata
directory as single path components. The internal metadata tree must not alias visible
data through symlinks or bind mounts. All replicas must observe the same filesystem
namespace; invalidating an index cannot override filesystem client caching.
`StorageCoordinator:ListingIndex:SizeLimit` sets the estimated byte budget of the index (default 128 MiB, at most 1 TiB).
With the Redis driver it is the aggregate budget per storage namespace, including builds, and also
bounds each replica's local build workspace. There is no separate Redis-specific size limit. Concurrent LIST requests for the same index scope wait
for one build across replicas, then read their own page from Redis. Every replica bounds its builds
by `StorageCoordinator:Scans:MaxConcurrency`, and the same value also limits Redis builds across different
scopes and all replicas together (set it to the same value on every replica). The former
`StorageCoordinator:ListingIndex:MaxConcurrentBuilds` setting was removed and is ignored. Waiters do not
hold filesystem scan slots; their queue is bounded per replica by
`StorageCoordinator:Scans:QueueCapacity` and exceeding it returns `503 SlowDown`.

A builder first obtains filesystem scan admission and then acquires its Redis lease.
The two-minute lease is renewed during scanning and publication, but never beyond the
absolute index lifetime counted from lease acquisition. If a build cannot safely be indexed,
for example because of a symlink or budget limit, the scope is marked briefly (5 seconds) and
the requests that wait for it or arrive meanwhile are rejected with `503 SlowDown` instead of
repeatedly rebuilding it; a LIST is never served by a scan that does not build. Requests are
likewise rejected while Redis is unavailable, and in the Cluster driver while a bucket's
listing owner does not answer. A
request can cancel its own wait without canceling the other waiters. Waiting requests register
themselves with each poll; if the initiating request disconnects, its build is cancelled once no
request of any replica polls for it, unless `ContinueAbandonedBuilds` is set (then it continues
for at most one absolute index lifetime). The lease still cannot outlive the absolute build deadline. Filesystem cancellation is cooperative: it
cannot interrupt a blocked system call. Size Redis with headroom for locks, coordination
keys, server overhead, and other namespaces.

Use an authoritative standalone Redis 6.2+ primary with `maxmemory-policy noeviction`. Its Lamina
user must be allowed to query `INFO` for topology and eviction-policy checks,
in addition to the commands used by locks and the index. Automatic failover,
dynamic policy changes, and restoring older Redis state are not supported in this mode.

Lamina creates the index's internal epoch on demand, including after loss of the LIST epoch.
No manual activation is required.

**Incremental maintenance.** The index assumes Lamina is the only writer of the filesystem.
A change of one path (an object write or delete, an inline metadata sidecar, a created or
pruned directory) does not invalidate indexes. Lamina registers it before the disk
operation; after the operation it assigns the change a per-bucket sequence number, probes the
one name the change can affect in each live scope (an object, or the common prefix of the
directory below the scope) and adds or removes it. A probe never overrides the result of a
probe with a higher sequence number, so concurrent writers of one directory converge on the
filesystem state. A build records the sequence at which it started; changes committed during
its scan are journaled in Redis and reconciled before publication, and once its payload is
uploaded, writers update the staged payload directly. A build is therefore not abandoned
because the bucket is being written to. A change whose writer stops before completing it is
completed by a later LIST of the bucket once its registration expires (5 minutes).

Coarse invalidation remains for events that are not changes of a path inside the bucket:
bucket creation and deletion (that bucket only), aliases and links, and paths outside the
bucket (every bucket). Lamina marks these before the disk operation and invalidates the
current generation on completion, even if the epoch changed; LIST of the affected scopes
waits while a marker is active (in the shared wait queue, like waiting for another replica's
build) and then builds the current generation. A marker of a writer that never completes stops
fencing after 10 minutes, so a LIST can wait that long unless the client gives up first. Scopes containing any symbolic link, including a dangling link to a file, are
never indexed, because Lamina creating a directory elsewhere can change what the link shows.
New visible mutations cannot start without Redis coordination, and LIST is rejected while
the shared index cannot be used.

Changes made outside Lamina become visible when the index expires
(`StorageCoordinator:ListingIndex:SlidingExpirationSeconds` / `AbsoluteExpirationSeconds`)
and is rebuilt, not immediately.

**Index recovery does not recover publication locks.** Redis must not resume serving writers
against reset lock state while earlier filesystem operations can still complete. If Redis loses
its locks, keep writers from reaching it until all writers, including jobs and old replicas,
have stopped and all admitted filesystem operations have finished. A lost pod heartbeat or
expired Redis lock is not sufficient. In particular, automatic restart of memory-only Redis
with active writers on a shared volume is not supported.

Monitor `lamina_listing_index_rejections_total` (notably `redis_unavailable`),
`lamina_listing_index_fallbacks_total`, `lamina_listing_index_shared_waiters`,
`lamina_listing_index_shared_wait_rejected_total`, and
`lamina_listing_index_redis_mutation_unconfirmed_total` (by `phase`).

#### Docker Compose Examples

**Multi-Instance with Redis locking only (enable the shared index using the procedure above):**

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
      - StorageCoordinator__Driver=Redis
      - StorageCoordinator__ListingIndex__Enabled=false
      - StorageCoordinator__Drivers__Redis__ConnectionString=redis:6379
      - StorageCoordinator__Drivers__Redis__Database=0
      - StorageCoordinator__Drivers__Redis__KeyPrefix=lamina-prod
      - StorageType=Filesystem
      - FilesystemStorage__DataDirectory=/app/data
      - FilesystemStorage__MetadataMode=Inline
    volumes:
      - ./data:/app/data
    ports:
      - "8080:8080"
    depends_on:
      - redis

  lamina-2:
    image: ghcr.io/loyaltypointhq/lamina:latest
    environment:
      - StorageCoordinator__Driver=Redis
      - StorageCoordinator__ListingIndex__Enabled=false
      - StorageCoordinator__Drivers__Redis__ConnectionString=redis:6379
      - StorageCoordinator__Drivers__Redis__Database=0
      - StorageCoordinator__Drivers__Redis__KeyPrefix=lamina-prod
      - StorageType=Filesystem
      - FilesystemStorage__DataDirectory=/app/data
      - FilesystemStorage__MetadataMode=Inline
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

Multipart, metadata and temp file cleanup and lifecycle expiration run on one replica at a time,
selected by `BackgroundLeadership:Driver`:

| Driver | Leadership |
|---|---|
| `Auto` (default) | `Cluster` with the Cluster coordination driver, else `Storage` for filesystem data, else `None` |
| `Cluster` | a lock in the replicas' cluster (requires `StorageCoordinator:Driver=Cluster`) |
| `Storage` | a lease file in `<DataDirectory>/.lamina-coordination`, created exclusively and renewed by rewriting it; expiry uses the storage server's modification times. Needs no byte-range locks |
| `Kubernetes` | one `coordination.k8s.io` Lease per task (`<LeasePrefix>-<task>`), needs `get/create/update` on leases |
| `None` | every replica runs every task (the behaviour before this setting existed) |

`BackgroundLeadership:LeaseSeconds` (default 60) is the lease duration; a cycle stops when its
leadership is lost. A replica without leadership skips the cycle and tries again at the next one.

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
