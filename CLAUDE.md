# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Project Overview

.NET 10.0 ASP.NET Core Web API implementing S3-compatible storage API with strict compliance to Amazon S3 REST API specification.

**Repository**: https://github.com/LoyaltyPointHQ/Lamina
**Docker**: `ghcr.io/loyaltypointhq/lamina:latest`

### Storage Backends

- **In-Memory**: Default, uses ConcurrentDictionary
- **Filesystem**: Disk storage with configurable metadata modes
- **SQL**: Entity Framework Core-based storage supporting PostgreSQL and SQLite

### Key Features

- Complete S3 API operations (buckets, objects, multipart uploads)
- AWS Signature V4 authentication with streaming support
- Data-first architecture (data is source of truth)
- Thread-safe operations with distributed locking

## Commands

### Build & Test

```bash
# Build and run
dotnet build
dotnet run --project Lamina/Lamina.csproj

# Test all projects
dotnet test

# Test specific projects
dotnet test Lamina.Storage.Core.Tests
dotnet test Lamina.Storage.Filesystem.Tests
dotnet test Lamina.Storage.Sql.Tests
dotnet test Lamina.WebApi.Tests
```

### Database Migrations

#### Prerequisites

```bash
# Install Entity Framework CLI tool (if not already installed)
dotnet tool install --global dotnet-ef
```

#### Creating New Migrations

```bash
# For SQLite (default)
dotnet ef migrations add <MigrationName> \
  --context LaminaDbContext \
  --output-dir Migrations/Sqlite \
  --project Lamina/Lamina.csproj \
  -- --SqlStorage:Provider=SQLite

# For PostgreSQL
dotnet ef migrations add <MigrationName> \
  --context LaminaDbContext \
  --output-dir Migrations/PostgreSql \
  --project Lamina/Lamina.csproj \
  -- --SqlStorage:Provider=PostgreSQL

# Note: After creating PostgreSQL migrations, update the timestamp by 1 second
# to avoid conflicts with SQLite migrations (e.g., 20250925003327 -> 20250925003328)
```

#### Applying Migrations

Migrations are automatically applied on startup when `SqlStorage.MigrateOnStartup` is set to `true` (default).

To manually apply migrations:

```bash
# For SQLite
dotnet ef database update \
  --context LaminaDbContext \
  --project Lamina/Lamina.csproj \
  -- --SqlStorage:Provider=SQLite \
     --SqlStorage:ConnectionString="Data Source=/path/to/lamina.db"

# For PostgreSQL
dotnet ef database update \
  --context LaminaDbContext \
  --project Lamina/Lamina.csproj \
  -- --SqlStorage:Provider=PostgreSQL \
     --SqlStorage:ConnectionString="Host=localhost;Database=lamina;Username=user;Password=pass"
```

#### Migration Structure

- `Migrations/Sqlite/` - SQLite-specific migrations
- `Migrations/PostgreSql/` - PostgreSQL-specific migrations
- Both sets of migrations are maintained in parallel
- The application automatically uses the correct migrations based on the configured provider

#### Environment Variables for Migrations

The `LaminaDbContextFactory` supports environment variables for easier CI/CD:

```bash
# Set database provider
export LAMINA_DB_PROVIDER=PostgreSQL  # or SQLite

# Set connection string
export LAMINA_DB_CONNECTION_STRING="Host=localhost;Database=lamina;Username=user;Password=pass"

# Then run migrations without command line arguments
dotnet ef migrations add <MigrationName> --context LaminaDbContext --output-dir Migrations/PostgreSql
```

### Docker

```bash
docker build -f Lamina.WebApi/Dockerfile -t lamina .
docker run -p 8080:8080 lamina
```

### Helm Deployment

```bash
# Basic deployment
helm install lamina ./chart

# Production with persistent storage
helm install lamina ./chart \
  --set config.StorageType=Filesystem \
  --set persistentVolume.enabled=true \
  --set persistentVolume.size=50Gi
```

## Project Structure

### Multi-Project Architecture

The solution is organized into multiple projects for better separation of concerns:

#### Main Projects

- **Lamina**: Simple startup project and main entry point
- **Lamina.Core**: Core models, interfaces, and shared types
- **Lamina.Storage.Core**: Storage abstractions, facades, and helpers
- **Lamina.Storage.Filesystem**: Filesystem-based storage implementation
- **Lamina.Storage.InMemory**: In-memory storage implementation
- **Lamina.Storage.Sql**: SQL database storage implementation (SQLite/PostgreSQL)
- **Lamina.WebApi**: ASP.NET Core Web API implementation and controllers
- **Lamina.Coordination.Cluster**: `Cluster` coordination driver (Akka.NET: sharded locks and LIST index, background leadership)

#### Test Projects

- **Lamina.Storage.Core.Tests**: Tests for storage abstractions and facades
- **Lamina.Storage.Filesystem.Tests**: Tests for filesystem storage implementation
- **Lamina.Storage.Sql.Tests**: Tests for SQL storage implementation
- **Lamina.WebApi.Tests**: Tests for controllers, services, authentication, and integration
- **Lamina.Coordination.Cluster.Tests**: In-process multi-node cluster tests (driver contract, failover, listing, leadership)

### Core Components

- **Controllers**: `S3BucketsController`, `S3ObjectsController`, `S3MultipartController` (all inherit from `S3ControllerBase`)
- **Authentication**: ASP.NET Core authentication with S3-specific handlers
- **Authorization**: Policy-based authorization with S3AuthorizeAttribute
- **Storage Layer**: Facade pattern with separate Data/Metadata components
    - **Abstract**: Interfaces and facades
    - **InMemory**: ConcurrentDictionary implementations
    - **Filesystem**: Disk-based storage with 3 metadata modes
- **Streaming**: AWS chunked encoding and signature validation
- **Services**: Cleanup services (multipart, metadata, temp files)

### Storage Implementations

- **InMemory**: Thread-safe dictionaries
- **Filesystem**:
    - **SeparateDirectory**: `DataDir/` + `MetadataDir/` (default)
    - **Inline**: Metadata in `.lamina-meta/` subdirectories
    - **Xattr**: POSIX extended attributes (Linux/macOS only)
- **SQL**: Entity Framework Core storage
    - **SQLite**: Lightweight file-based database
    - **PostgreSQL**: Full-featured relational database
    - Metadata stored in database, data still on filesystem
    - Supports migrations for schema updates

### Controller Attributes

- **RequireQueryParameterAttribute**: Routes actions based on presence of specific query parameters
- **RequireNoQueryParametersAttribute**: Routes actions when no query parameters are present
- These attributes enable S3 operation differentiation on the same route patterns

## Authentication & Authorization

### ASP.NET Core Integration

Lamina uses standard ASP.NET Core authentication and authorization framework:

- **S3AuthenticationHandler**: Validates AWS Signature V4 authentication (middleware-based)
- **IAuthenticationService**: Legacy authentication service used by controllers for direct validation
- **IStreamingAuthenticationService**: Handles streaming requests with chunked signature validation
- **S3AuthorizationHandler**: Enforces bucket and object permissions
- **S3AuthorizeAttribute**: Declarative authorization for controllers

Note: The system currently maintains both the ASP.NET Core authentication handler and the legacy `IAuthenticationService` for backward compatibility and direct validation needs.

### S3 Operations

The following operations are supported for authorization:

- `S3Operations.Read`: GET, HEAD operations
- `S3Operations.Write`: PUT, POST operations
- `S3Operations.Delete`: DELETE operations
- `S3Operations.List`: Bucket and object listing operations
- `S3Operations.All`: Wildcard for all operations

### Usage Example

```csharp
[S3Authorize(S3Operations.Write, S3ResourceType.Object)]
public async Task<IActionResult> PutObject(string bucketName, string key)
{
    // Implementation
}
```

## Configuration

### Storage

```json
{
  "StorageType": "InMemory",
  // or "Filesystem" or "Sql"
  "MetadataStorageType": "InMemory",
  // or "Filesystem" or "Sql" (defaults to StorageType)
  "FilesystemStorage": {
    "DataDirectory": "/tmp/laminas/data",
    "MetadataDirectory": "/tmp/laminas/metadata",
    "MetadataMode": "SeparateDirectory",
    // or "Inline" or "Xattr"
    "NetworkMode": "None",
    // or "CIFS" or "NFS"
    "UseZeroCopyCompleteMultipart": true
    // default true; set false to force userspace read/write during CompleteMultipartUpload
    // (escape hatch if a specific kernel/FS combo misbehaves with copy_file_range)
  },
  "SqlStorage": {
    "Provider": "SQLite",
    // or "PostgreSQL"
    "ConnectionString": "Data Source=/tmp/lamina/metadata.db",
    // SQLite example
    // "ConnectionString": "Host=localhost;Database=lamina;Username=user;Password=pass",  // PostgreSQL example
    "MigrateOnStartup": true,
    "CommandTimeout": 30,
    "EnableSensitiveDataLogging": false,
    "EnableDetailedErrors": false
  }
}
```

### Authentication

```json
{
  "Authentication": {
    "Enabled": false,
    "Users": [
      {
        "AccessKeyId": "key",
        "SecretAccessKey": "secret",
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

Note: Authentication now uses the standard ASP.NET Core authentication framework with S3-specific handlers.

### Storage Coordination

The singleton `StorageCoordinator` implements `IStorageCoordinator` and is
shared by filesystem storage, object publication and maintenance. It owns common
file I/O, LIST routing and per-process admission. A driver provides one primitive,
`AcquireAsync(CoordinationLock, LockMode)`: shared/exclusive leases on files, object
publications, multipart uploads (`ForUpload`, replacing the former process-local semaphore),
bucket configuration (tags/lifecycle read-modify-write) and background tasks. Its optional
listing strategy implements index-specific coordination. A driver registered without
`providesListingIndex: true` cannot be selected while the listing index is enabled (startup
error; a LIST is never served without the index). Integrity hashing admission remains separate.

GET opens the data and reads its metadata under a shared publication lease
(`IObjectStorageFacade.OpenObjectAsync`), then streams from the open handle: headers and
body come from one version. HEAD/`GetObjectInfoAsync` read under the same shared lease;
metadata resolution (hashing, integrity queue) happens after it is released. Lifecycle
expiration deletes through `DeleteObjectIfAsync`, re-evaluating the rule under the
exclusive lease. On CIFS, `AtomicMoveAsync` is a single replacing rename (no backup file).

Drivers: `InMemory` (default), `Redis` (unchanged lock keys for files/publications) and
`Cluster` (project `Lamina.Coordination.Cluster`, `StorageCoordinator:Drivers:Cluster`):
replicas form an Akka.NET cluster (discovery `Kubernetes` via pod label selector, or `Config`
seeds; no seeds = single-node cluster). Lock entities are sharded (`lamina-lock`, ddata,
nothing persisted); leases renew every TTL/5 and a new shard incarnation on a node (detected
by the entity's parent Shard actor) grants nothing for a grace period while holders reclaim.
The LIST index is sharded per bucket (`lamina-listing`): the owner serves listings from its
local `FilesystemListingIndex`; writers register object changes (Begin before disk work,
End after) so listings probe changes in progress; volume-wide invalidations use
DistributedPubSub. `ClusterNodeHost` starts the node only for the Cluster driver; a downed
node stops the application; `/health/ready` waits for Up membership plus one grace period after
touching one entity of every lock shard (`TouchLock`, repeated every lease so rebalanced shards
restart before traffic, instead of each shard's first lock waiting for its own grace period).

```json
{
  "StorageCoordinator": {
    "Driver": "Redis",
    "Drivers": {
      "Redis": {
        "ConnectionString": "localhost:6379",
        "Database": 0,
        "KeyPrefix": "",
        "LockExpirySeconds": 30
      }
    }
  }
}
```

`StorageCoordinator:Driver` defaults to `InMemory`. Redis locks and LIST share
the database (default `0`) and optional key prefix (default empty) under
`StorageCoordinator:Drivers:Redis`. See the [migration and deployment guidance](README.md#storage-coordination).

Redis lock acquisition failures are infrastructure errors, not evidence of a missing
bucket/upload. Multipart requests return safe `InternalError` XML (HTTP 500), not
`NoSuchUpload`; completion retains S3's HTTP 200 + Error XML behavior only after a
heartbeat has started the response. Genuine missing-upload results remain 404.

Additional `StorageCoordinator:Drivers:Redis` options:
- `AcquisitionTimeoutMs` (nullable): explicit acquisition wait parameter. If omitted,
  the legacy `RetryCount * RetryDelayMs` applies (defaults: 3 * 100 = 300 ms).
  These legacy settings do not specify the number or cadence of actual attempts.
- `MinBusyWaitSleepTimeMs` / `MaxBusyWaitSleepTimeMs` (nullable): polling range;
  omitted values retain the library defaults of 10 / 800 ms. No FIFO guarantee.
- `LockExpirySeconds` now configures the actual lease expiry (default 30 s), with
  automatic renewal by DistributedLock.Redis. It is not the acquisition timeout.
- Invalid settings fail validation on startup. The acquisition wait is not a hard
  wall-clock deadline for Redis commands; cancellation is propagated separately.

Request logging scopes include S3 request ID, operation, upload ID and part number.
Redis acquisition failures log the lock key, wait duration and configured timeout;
Debug logs additionally report hold/release duration. Tune timeouts using observed storage/Redis latency,
not by assuming every unsuccessful acquisition represents contention.

Generic filesystem read callbacks remain under their read lock: metadata caching
requires content and mtime to be observed together. Multipart listing alone reads
a detached text snapshot and deserializes it after releasing the lock.

Redis integration tests explicitly require an isolated instance through
`LAMINA_TEST_REDIS_CONNECTION_STRING`. If unset, tests are reported as skipped;
an explicitly configured but unavailable instance fails tests. CI provides Redis.

### Build Identity

Startup logs contain the assembly informational version, embedded Git revision
and .NET runtime version. Local Git builds obtain the revision from the SDK.
Container builds must pass `SOURCE_REVISION` (CI passes `github.sha`); it is embedded
in the published assembly and the `org.opencontainers.image.revision` image label.
Without provenance, the container explicitly reports `unknown`, not a guessed tag.

### Metadata Caching

Lamina supports in-memory caching of object metadata to reduce disk/database reads:

```json
{
  "MetadataCache": {
    "Enabled": true,
    "SizeLimit": 104857600,
    "AbsoluteExpirationMinutes": 60,
    "SlidingExpirationMinutes": 15
  }
}
```

**Configuration Options:**

- `Enabled`: Enable/disable metadata caching (default: `true`)
- `SizeLimit`: Maximum cache size in bytes (default: 100MB)
- `AbsoluteExpirationMinutes`: Cache entries expire after this time regardless of access
- `SlidingExpirationMinutes`: Cache entries expire if not accessed within this time

**Staleness Detection:**
Filesystem JSON storage caches detached raw metadata snapshots, validated against
the metadata file version. Data freshness is checked separately by the object
facade against the snapshot's persisted data timestamp, even on cache hits.
Missing/stale integrity fields are regenerated from data by the facade; storage
does not read object content or calculate checksums to serve metadata.

**Cache Entry Size Estimation:**
Each cache entry's size is estimated based on:

- Fixed overhead: ~200 bytes (object structure, DateTime fields)
- String fields: key, ETag, content type, owner info (UTF-16, 2 bytes per char)
- Metadata dictionary: sum of all key-value pair lengths
- Checksum strings: CRC32, CRC32C, CRC64NVME, SHA1, SHA256

The cache respects the configured size limit and evicts entries as needed.

### Auto Bucket Creation

Lamina can pre-create buckets (and apply lifecycle configurations) at startup.

```json
{
  "AutoBucketCreation": {
    "Enabled": true,
    "Buckets": [
      {
        "Name": "logs",
        "Type": "GeneralPurpose",
        "Lifecycle": {
          "Rules": [
            {
              "Id": "expire-logs-7d",
              "Status": "Enabled",
              "Filter": { "Prefix": "" },
              "Expiration": { "Days": 7 }
            },
            {
              "Id": "abort-stale-mpu",
              "Status": "Enabled",
              "Filter": { "Prefix": "" },
              "AbortIncompleteMultipartUpload": { "DaysAfterInitiation": 3 }
            }
          ]
        }
      }
    ]
  }
}
```

Behavior:
- `Lifecycle` is optional; buckets without it are created plain
- Lifecycle is applied both for newly-created buckets and for pre-existing ones (idempotent)
- Invalid configurations (e.g. `Days=0`, missing action, >1000 rules) are logged and skipped — the bucket itself is still created
- Uses the same domain validator (`LifecycleConfigurationValidator`) as the XML API path

## S3 Implementation Notes

### Routing

- Buckets: `/{bucketName}`
- Objects: `/{bucketName}/{*key}`
- Query parameters determine operations (`?uploads`, `?partNumber=N`)

### Multipart Upload Flow

1. Initiate: `POST /{bucket}/{key}?uploads`
2. Upload Part: `PUT /{bucket}/{key}?partNumber=N&uploadId=ID`
    - Regular upload: Send data in request body
    - Copy from existing object: Include `x-amz-copy-source` header
    - Copy byte range: Include `x-amz-copy-source-range: bytes=start-end` header
3. Complete: `POST /{bucket}/{key}?uploadId=ID`

#### UploadPartCopy Support

Lamina supports S3 UploadPartCopy for server-side copying of data:

- Copy entire objects or byte ranges to multipart upload parts
- Enables efficient deduplication (e.g., Docker registry layer sharing)
- Supports cross-bucket copying
- No data transfer through client - server-side operation
- Detects copy operation via `x-amz-copy-source` header presence

### Data-First Architecture

- **Object existence** determined by data presence, not metadata
- **Metadata is optional** - generated on-the-fly when missing
- **Content type detection** based on file extensions
- **Retained integrity** - API uploads and copies persist their calculated ETag and observed data version, even with default user metadata
- **Filesystem-safe** - direct filesystem modifications (files added/modified/deleted outside API) are handled correctly, with metadata regenerated on-demand

### Content Integrity and Storage Boundaries

- Object and multipart **facades own integrity policy**: ETags, checksum selection,
  validation, refresh, and multipart checksum composition.
- Shared `UploadContentProcessor` decodes signed uploads through the existing
  chunk parser and calculates MD5/checksums in one pass over decoded bytes. It
  writes into a borrowed storage staging stream; it never publishes the data.
- Data storage provides raw reads, staging streams, seal/commit/abort, copying
  and multipart assembly. Invalid uploads are discarded before commit, preserving
  existing objects/parts. Filesystem kernel-copy optimizations remain in storage.
- Metadata storage returns detached `ObjectMetadataSnapshot` values, including a
  nullable persisted data timestamp. GET, HEAD and listing share facade refresh
  logic. Integrity-only updates preserve user metadata, tags, content type and
  ownership. Legacy synchronous updates do not create missing records; the opt-in
  background persistence capability can conditionally create generated metadata.
- Refresh recomputes only previously stored checksum algorithms. Existing
  multipart ETags are preserved; objects without metadata get generated defaults.
  A data-version change observed during hashing fails rather than persisting a
  checksum for a different observed version. This uses size/mtime observations,
  not a transactional filesystem snapshot or protection against hostile edits
  that restore the original timestamps.
- Xattr persists all five checksum fields. PostgreSQL metadata timestamps round
  up to microsecond precision to avoid perpetual refresh of finer filesystem times.
- `ListParts` and completion share facade-level fallback hashing when persisted
  part integrity metadata is absent; raw part discovery does not hash content.

These are internal storage interface changes: custom providers must implement
the staging/raw-read and metadata snapshot/integrity-update contracts. No database
migration or configuration change is required.

### Performance Optimizations

- **Bounded object listing**: The uncached scanner retains at most `max-keys + 1` candidates; GeneralPurpose uses UTF-8 lexicographical order. Filesystem retains a query-specific name index by default in a separately bounded memory budget, with an opt-out (see below).
- **Early listing filtering**: Metadata directories (`.lamina-meta` and configured inline name), temporary files and other internal entries are excluded before selection/sorting; metadata subtrees are not traversed.
- **Directory pagination**: Stable FNV-1a ordering with full-key collision tie-breaking and stateless `d1:` tokens works across replicas. Old Directory listings must restart after upgrade; all serving replicas must understand the new token. Explicit `start-after` is rejected; Lamina's Directory V1 extension carries the token in `marker`/`NextMarker`.
- **Delimiter-based listing**: Single directory scans for `delimiter="/"`; object and multipart common prefixes share the page limit.
- **Streaming multipart assembly**: No memory overhead for large uploads
- **Optimized metadata**: Uploads/copies retain already-calculated integrity; optional background persistence retains integrity generated for missing/stale metadata after reads.

### Listing Index and Background Integrity Persistence

**INVARIANT — a LIST always goes through the name index.** It is served by a ready index, a
build it joins, or a build of its own queued for scan admission. Serving a LIST with a scan
that does not build an index ("fallback scanning") is forbidden: it repeats a full enumeration
of the scope for every page and concurrent client and is the shortest way to overload the
storage and the server. When the index cannot serve a request, reject it
(`StorageOverloadedException` → `503 SlowDown`; Redis unavailable, uncacheable Redis scopes,
an unavailable Cluster listing owner and unbuildable local scopes are all rejected). Never
add a scan-without-index path. The only sanctioned exception is
`StorageCoordinator:ListingIndex:Enabled=false`, an explicit operator choice.

The filesystem listing index is enabled by default; background integrity persistence
is independently opt-in. Example settings with both enabled:

```json
{
  "StorageCoordinator": {
    "ListingIndex": {
      "Enabled": true,
      "AbsoluteExpirationSeconds": 1800,
      "SlidingExpirationSeconds": 30,
      "SizeLimit": 134217728
    },
    "ListingReads": { "MaxConcurrency": 8 },
    "Scans": { "MaxConcurrency": 2, "QueueCapacity": 64, "MaxBackgroundConcurrency": 1 }
  },
  "IntegrityHashing": { "MaxConcurrency": 4, "QueueCapacity": 64 },
  "IntegrityPersistence": { "Enabled": true, "Capacity": 4096, "Workers": 2 }
}
```

- `StorageCoordinator:ListingIndex:Enabled` defaults to `true`;
  `IntegrityPersistence.Enabled` defaults to `false`. To disable the index,
  set `StorageCoordinator__ListingIndex__Enabled=false` and restart Lamina.
  Other values shown are defaults; numeric limits must be positive and are validated at startup.
- In memory mode the filesystem name index is keyed by storage root/bucket, canonical directory
  prefix, delimiter and order, not token/page size. Partial prefixes within one
  directory share scans for absent or `/` delimiters. A delimiter other than `/`
  (GeneralPurpose only) is served from the full-key scope of its prefix directory,
  shared with listings without a delimiter, and rolled up into common prefixes when
  the page is read (local `FilesystemListingIndex.Page`, Redis `ReadOrAcquire`).
  Broader shared indexes use the same memory budget.
  It stores objects and common prefixes,
  including visible empty directories. Multipart prefixes remain freshly merged
  by the facade. GeneralPurpose/Directory ordering and token formats are unchanged.
- The absolute lifetime defaults to 30 minutes from scan start; listing reads extend
  only the 30-second idle lifetime. Mutations do not extend either lifetime. By default
  expired indexes are rebuilt before serving. A pause of at least 30 seconds or a traversal
  of at least 30 minutes can cause additional scans.
- Build lifetime policy is shared by every driver in `ListingBuildCoordinator`
  (`Coordination/`): detached builds, waiter counting, abandonment, background refresh
  (one per scope, background scan priority), shutdown. Drivers keep only index-specific parts.
  `ListingIndex:ContinueAbandonedBuilds` (default false) completes builds nobody waits for
  (bounded by one absolute lifetime); when false every driver cancels them (Cluster: requester
  sends `CancelListing`, the owner also stops after `ListingTimeout`; Redis: pollers register in
  `{scope}:waiters`, an abandoned build stops when none remain).
  `ListingIndex:ServeStaleWhileRebuilding` (default false): an expired index (absolute or idle;
  expiry is sticky) keeps serving (`stale` outcome) while a background rebuild replaces it;
  writes maintain expired indexes like active ones. Local: the expired state stays in
  `_states`, its rebuild is `State.Refresh` until swapped; budget eviction takes the replaced
  index last and hands the scope to its rebuild. Redis: manifest `used`/`expired` fields, keys
  retained one absolute lifetime after the later of expiry and last read, `Reserve` keeps the
  predecessor and evicts other scopes by last read (`lru`, `lru-scopes`), `Publish` swaps.
  The Redis driver and index are disposable: shutdown releases build leases at once.
- Every LIST either hits an index, joins the build of its scope or queues its own build;
  there is no scan that does not build (except `ListingIndex:Enabled=false`). When a build is discarded, its owner and waiters of the same page get
  the page its scan selected; other waiters get the complete journaled snapshot if the scan
  only could not be kept (`symlink`, `absolute_ttl`; outcome `snapshot`), otherwise
  `StorageOverloadedException` (503 SlowDown), never another scan. `budget_exhausted` marks
  the scope unbuildable (expires after the sliding TTL counted from the failed build, at most
  the absolute TTL; rejections do not extend it; cleared by bucket/global invalidation): its
  LISTs are rejected with 503 SlowDown (`listing.index.rejections`). A replayed journal
  releases its budget.
  In memory mode builds are bounded only by `FilesystemScanCoordinator` admission
  (`Scans:MaxConcurrency`, FIFO, `503 SlowDown` beyond `QueueCapacity`);
  Redis builds additionally share a cluster-wide limit equal to `Scans:MaxConcurrency`
  (the former `ListingIndex:MaxConcurrentBuilds` was removed and is ignored).
- In memory mode publish/delete operations update cached names. Mutations are bucket-relative
  paths projected per scope with `ListingPathProjection` (hidden files and internal
  directories update their visible parent; keys that are not canonical paths invalidate the
  bucket as `unprojectable_key`). During a build changed paths are journaled; after the scan
  the names are published to writers and the journal is replayed as ordered ready probes
  before the index is served, so writes never discard a build (`write_race` is Redis-only).
  Directory aliases use conservative invalidation. Other replicas and
  direct filesystem changes are observed on rebuild, so the enabled index weakens
  cross-replica listing freshness. It is not an AWS strong-consistency guarantee
  or a frozen pagination snapshot.
- In Redis mode, GeneralPurpose shares a canonical directory index and Directory
  indexes the exact request prefix, so each read returns only the bounded ordered page.
  Lamina is assumed to be the only filesystem writer (keys `lamina:list:v2`). A change of
  one bucket-relative path (object, inline sidecar, created/pruned directory) is
  registered before the disk work, then sequenced per bucket, probed and applied to every
  live scope (`ListingPathProjection` mirrors the walker); a probe with a lower sequence
  never overrides a higher one. Live scopes are registered by their folded directory and a
  writer consults only the registries of the changed path's ancestor directories, so write
  cost does not grow with unrelated live scopes. A lost per-bucket sequence retires that
  bucket's generation and journal instead of restarting below applied sequences. Builds
  journal changes from their start, reconcile them
  after uploading the scan, and writers update the staged payload directly
  (`RedisListingScripts.CommitChange/ApplyChange/OpenStaging`). Unfinished changes are
  completed by readers after 5 minutes. Only bucket create/delete, aliases/links and paths
  outside the bucket mark and invalidate generations (markers expire after 10 minutes);
  LIST waits for an active marker like for another replica's build, then builds;
  scopes containing a directory symlink are never indexed. File symlinks are not detected
  (that would stat every file): creating or removing a file link's target elsewhere is
  observed only when the scope is rebuilt. Lamina creates the internal index epoch
  on demand without operator activation. This behavior applies to the name index, not to
  recovery of lost Redis locks.
- The estimated 128 MiB local budget includes names, build state and mutation journals.
  Memory pressure evicts least-recently-used indexes. Oversized builds and directory
  symlinks discard the build; its owner (and identical waiters) get the page its scan selected.
  GeneralPurpose lookup uses a binary-search prefix range; Directory partial-prefix
  lookup filters hash-sorted names in O(N). Sorted-list insertion/removal can be O(N).
  No mandatory stat is performed for every indexed file (important on Linux/SMB).
- Filesystem batch stat and metadata reads share a singleton concurrency limiter;
  only the final page is read, in response order after batching. SQL retains one
  batch query and never uses a single DbContext concurrently. Cached names never
  replace fresh data/metadata version checks.
- Every object name scan, including cache-disabled scans and index builds, enters the
  singleton `FilesystemScanCoordinator`. Foreground work has
  priority over cleanup; background concurrency cannot exceed total concurrency.
  Queues are bounded; exhaustion throws `StorageOverloadedException`, mapped to
  safe S3 `503 SlowDown` with `Retry-After: 1`. Multipart completion after a heartbeat
  retains HTTP 200 and carries `SlowDown` in Error XML instead. A rejected build
  retains its owner's bounded page so it does not need a second enumeration.
  Token cancellation stops queued work and checks between filesystem operations;
  it cannot interrupt an already blocked SMB syscall. A shared build survives one
  disconnected caller but is cancelled when its last waiter leaves.
- `IntegrityHashCoordinator` bounds concurrent and queued integrity rereads for
  objects, copies and multipart fallback. Same-storage, same-key/version/algorithm
  reads share a hash; returned checksum dictionaries are detached. The owning
  request joins work before disposing its scope; a new caller does not inherit
  cancellation from an abandoned job. Streaming upload processing stays outside
  this reread budget. LIST retries only typed data-version conflicts, at most twice
  per object, reloading stat and metadata; persistent conflicts and genuine I/O
  failures still fail the page rather than advertising an unverified ETag.
- After hashing, GET/HEAD/LIST enqueue detached integrity results. A full bounded
  queue applies backpressure: the request waits for capacity, not the actual write.
  Identical queued writes are coalesced; different expected states/results are not.
  Workers use fresh DI scopes and compare current data size/mtime plus expected
  metadata integrity. Conditional create requires absent metadata; refresh preserves
  current user fields and never recreates a deleted record. Xattr conditional reads
  distinguish missing attributes from I/O errors; its watermark is written last.
- Publication locks cover final PUT/Copy/Complete publication, deletes, tag writes,
  metadata cleanup and worker validation/write. They do not cover payload upload,
  hashing or queue admission. Default overwrites remove previous metadata after
  successful data publication and persist minimal integrity with the observed
  data timestamp, reusing the ETag calculated during PUT/Copy. Old user fields are
  not retained. This adds a metadata write for default uploads but avoids later
  full-content rehashing. Failed metadata removal/persistence is not reported as success.
- Multi-replica writers must use Redis with a shared lock namespace; logical
  object lock names do not depend on mount paths. Upgrade all writers before
  enabling background persistence. InMemory locking protects only one instance;
  external filesystem writers do not participate. Size/mtime checks cannot detect
  replacements deliberately preserving those observations.
- Transient persistence failures receive at most three attempts (1/2-second backoff).
  Conflicts are discarded; failures are logged. Graceful shutdown drains within
  the host timeout; crashes can lose queued work, which a later read regenerates.
  Disabling background persistence restores legacy synchronous refresh behavior.
- Custom providers may opt into `IBatchObjectDataInfoStorage` and
  `IConditionalObjectIntegrityStorage`; providers without these capabilities retain
  fallback behavior. Custom coordination drivers implement `IStorageCoordinationDriver.AcquireAsync`
  and receive cancellation for every lease. No database migration or new
  dependency is needed.
- Metrics use meters `Lamina.Storage.Listing`, `Lamina.Storage.Cleanup`, `Lamina.Integrity`,
  `Lamina.Integrity.Hashing` and `Lamina.Integrity.Persistence`: index hits/builds/fallbacks/estimated bytes,
  scan count/duration, hash bytes/duration, queue wait/pending count and persistence
  outcomes. Admission meters include active/waiting/rejected work and queue wait;
  index fallbacks carry low-cardinality reasons. Listing phase times are recorded
  also on failure, separating scan, stat, metadata read and integrity resolution.
  Debug logs correlate bucket/prefix/delimiter and index outcome with the S3 request
  scope; object names are not metric dimensions. Cleanup records cycle duration,
  outcome and processed/deleted items, and temp enumeration streams depth-first
  without retaining all sibling directory names. These .NET meters can be consumed
  by an external listener. To expose selected series together with S3 request and
  storage I/O metrics for Prometheus, set `Metrics__Enabled=true`. The exporter
  serves `/metrics` on a separate port (default 9464, set by `Metrics__Port`);
  the S3 port still treats `/metrics` as a bucket. Restrict network access to the
  monitoring port because it does not use S3 authentication.
- `/health` is an authentication-free, storage-independent liveness endpoint.
  `/health/ready` checks whether scan/hash admission queues are saturated and
  returns 503 for degradation, without generating extra filesystem or Redis I/O.
  It does not certify dependency availability or storage latency. With an updated
  image, set Helm `readinessProbe.httpGet.path=/health/ready`; leave liveness at
  `/health` to avoid storage-induced restart loops. The chart keeps `/health` as
  its default readiness probe for compatibility; publishing an image and chart
  remains a separate release operation.

Validation includes 100,000 synthetic names traversed in 100 pages with one scan
for both bucket orders, provided no expiry/eviction occurs. This validates scan
elimination, not an SMB latency claim; measure cold/warm listing and p50/p95 on the
actual mount before production rollout.

## Key Implementation Details

### Checksum Support

Lamina implements S3-compliant checksum validation for data integrity:

- **Supported Algorithms**: CRC32, CRC32C, CRC64NVME, SHA1, SHA256
- **Validation**: Automatic checksum validation on object upload when client provides checksums
- **Storage**: Checksums stored with object metadata and returned in responses
- **API Compliance**: Full support for `x-amz-checksum-*` headers and `x-amz-checksum-algorithm` parameter
- **Performance**: Single-pass chunked checksum calculation to minimize memory usage

### Lifecycle Management

Lamina supports S3 Bucket Lifecycle Configuration for automatic per-bucket object expiration and stale multipart upload cleanup.

**Endpoints:**
- `PUT /{bucket}?lifecycle` - `PutBucketLifecycleConfiguration` (XML body)
- `GET /{bucket}?lifecycle` - `GetBucketLifecycleConfiguration` (returns XML, 404 `NoSuchLifecycleConfiguration` if unset)
- `DELETE /{bucket}?lifecycle` - `DeleteBucketLifecycle`

**Supported actions:**
- `Expiration.Days` - delete objects N days after creation (rounded up to next midnight UTC per AWS spec)
- `Expiration.Date` - delete objects after specific ISO 8601 date
- `AbortIncompleteMultipartUpload.DaysAfterInitiation` - abort stale multipart uploads (per-bucket, overrides global cleanup timeout)

**Supported filters:**
- `Prefix` (both Filter.Prefix and legacy Rule.Prefix formats)
- `Tag` (single tag match against object tags)
- `ObjectSizeGreaterThan` / `ObjectSizeLessThan`
- `And` (combination of prefix + tags + size)

**Not supported (returns 501 NotImplemented):**
- `Transition` / `NoncurrentVersionTransition` - no storage class tiers
- `NoncurrentVersionExpiration` - no versioning
- `ExpiredObjectDeleteMarker` - no delete markers

Validation errors on supported elements (malformed XML, `Days=0`, >1000 rules, missing action) still return `400 MalformedXML`.

**Limits (S3 spec):**
- Max 1000 rules per configuration
- Rule ID max 255 characters
- `Expiration` requires exactly one of `Days` or `Date`; `Days > 0`
- `AbortIncompleteMultipartUpload.DaysAfterInitiation > 0`
- `Filter` must contain exactly one top-level criterion (Prefix/Tag/ObjectSize*/And)

**Execution:**
- `LifecycleExpirationService` (`BackgroundService`) runs periodically (`LifecycleExpiration:CheckIntervalMinutes`, default 60)
- For each bucket: loads config → evaluates every Enabled rule against every object → deletes matching objects
- AbortIncompleteMultipartUpload iterates multipart uploads (tag filter is ignored per AWS spec)
- Expiration is asynchronous - there may be a delay between eligibility and actual deletion

**Configuration:**
```json
{
  "LifecycleExpiration": {
    "Enabled": true,
    "CheckIntervalMinutes": 60
  }
}
```

**Storage:**
- SQL: `LifecycleConfigurationJson` column on `BucketEntity` (TEXT for SQLite, jsonb for PostgreSQL, nullable)
- Filesystem: JSON file alongside bucket metadata (all modes)
- InMemory: `ConcurrentDictionary<string, LifecycleConfiguration>`

### Object Tagging

Lamina supports S3 Object Tagging - a separate concept from user-metadata (`x-amz-meta-*`). Tags are mutable without re-uploading the object and are used for fine-grained policies, lifecycle filters, and categorization.

**Endpoints:**
- `PUT /{bucket}/{key}?tagging` - `PutObjectTagging` (XML body with `Tagging`/`TagSet`/`Tag`)
- `GET /{bucket}/{key}?tagging` - `GetObjectTagging`
- `DELETE /{bucket}/{key}?tagging` - `DeleteObjectTagging`

**Integration with existing operations:**
- `PutObject` accepts `x-amz-tagging: k1=v1&k2=v2` URL-encoded header
- `CreateMultipartUpload` accepts `x-amz-tagging` header (tags applied on Complete)
- `CopyObject` supports `x-amz-tagging-directive: COPY|REPLACE` (default: `COPY` - copies from source)
- `GetObject` / `HeadObject` return `x-amz-tagging-count` header with number of tags

**Limits (S3 spec):**
- Max 10 tags per object
- Key: 1-128 Unicode characters (case-sensitive)
- Value: 0-256 Unicode characters (case-sensitive)
- Each key must be unique per object

**Errors:**
- `InvalidTag` (400) - limits exceeded, empty key, duplicate keys
- `MalformedXML` (400) - unparseable XML body
- `NoSuchKey` (404) - object does not exist

**Storage:**
- SQL: `TagsJson` column on `ObjectEntity` and `MultipartUploadEntity` (TEXT for SQLite, jsonb for PostgreSQL)
- Filesystem: Tags stored in metadata blob (all modes: SeparateDirectory, Inline, Xattr)
- InMemory: `Dictionary<string,string>` on `S3Object`

**Not supported:**
- `s3:PutObjectVersionTagging` - Lamina has no versioning

### ETag Handling

- MD5 hash for S3 compatibility (centralized in `ETagHelper`)
- Stored without quotes, returned with quotes

### XML Responses

- S3-compliant XML with namespace support
- Both namespaced and non-namespaced XML accepted

### Known S3 Incompatibilities

- **Single-region system**: Region constraints accepted but ignored
- **No cross-region replication**
- **No region-specific endpoints**

## Development Tasks

### Adding S3 Operations

1. Consult official S3 API documentation
2. Add XML models to `S3XmlResponses.cs`
3. Update controllers with exact S3 routing
4. Implement in both storage backends
5. Add comprehensive tests

### Testing Filesystem Storage

```bash
# Create test data via API
curl -X PUT http://localhost:5214/test-bucket
echo "content" | curl -X PUT --data-binary @- http://localhost:5214/test-bucket/test.txt

# Check storage structure
ls -la /tmp/laminas/data/test-bucket/
ls -la /tmp/laminas/metadata/test-bucket/  # SeparateDirectory mode

# Test direct filesystem modification (this is safe and supported!)
echo "direct write" > /tmp/laminas/data/test-bucket/direct.txt
mkdir -p /tmp/laminas/data/test-bucket/new-folder
# Lamina will detect these files and serve them via S3 API with auto-generated metadata
```

### S3 Client Testing

- AWS CLI: `aws s3 --endpoint-url http://localhost:5214`
- MinIO Client: `mc alias set local http://localhost:5214`

## Helm Chart Features

- **Platform detection**: Kubernetes vs OpenShift
- **OpenShift ImageStream**: The Deployment pulls the release tag from the
  integrated registry (`image.tag` or `Chart.AppVersion`), not `latest`.
  Scheduled imports retry after upstream failures; `referencePolicy: Local`
  supports pull-through caching. Offline rollout and rollback require images
  mirrored ahead of time, including their layers. See the [chart guide](chart/README.md#versioned-imagestreams-on-openshift).
- **Storage options**: In-memory or filesystem with PVs
- **Redis integration**: Optional distributed locking
- **Cluster coordination**: `config.StorageCoordinator.Driver: Cluster` sets discovery env, ports,
  `/health/ready` readiness and a pods Role; Kubernetes background leadership adds a leases Role
  (`rbac.create`, test `tests/chart/cluster-coordinator.sh`)
- **Security**: Automatic secret management
- **Extra env**: `env` is rendered as given, so `valueFrom` works (e.g. `SqlStorage__ConnectionString` from a
  Secret instead of the plain-text config ConfigMap); test `tests/chart/env.sh`
- **Auto-scaling**: HPA support

## Cleanup Services

Three background services handle maintenance:

- **Multipart Upload Cleanup**: Removes stale uploads
- **Metadata Cleanup**: Removes orphaned metadata
- **Temp File Cleanup**: Removes interrupted upload temp files

They and lifecycle expiration run each cycle through `IBackgroundLeadership.RunIfLeaderAsync`:
one replica per task. `BackgroundLeadership:Driver` = `Auto` (default: `Cluster` with the
Cluster driver, `Storage` for filesystem data, `None` for in-memory data), `Cluster`,
`Storage` (lease files in `<DataDirectory>/.lamina-coordination`, never listed as a bucket;
expiry by storage-server mtimes; holder TTL recorded in the file), `Kubernetes` (one Lease per
task, KubernetesClient 17: newer majors break Akka.Discovery.KubernetesApi's pod listing at run
time, guarded by `KubernetesClientCompatibilityTests`) or `None`.
`BackgroundLeadership:LeaseSeconds` defaults to 60; losing leadership cancels the cycle.

Metadata enumeration excludes internal storage roots (including the configured
inline metadata directory). Concurrently removed directories/files are skipped;
other I/O failures remain visible instead of silently producing a partial listing.
Multipart cleanup scans all upload metadata once per cycle, then filters/groups it
by existing buckets, rather than scanning the global tree once for each bucket.
Custom storage providers must implement `IMultipartUploadMetadataStorage.ListAllUploadsAsync`;
custom multipart facades must implement `ListAllMultipartUploadsAsync`.

## Release Process

When user says "release vX.X.X", perform these steps:

1. Set `Lamina/Lamina.csproj` `Version` and both `version` and `appVersion` in `chart/Chart.yaml` to `X.X.X`. These values must match the release tag without `v`; run `bash tests/chart/check-version.sh vX.X.X` and ensure the version changes are committed before tagging. CI rejects mismatches before pushing; non-tag builds use `X.X.X-dev.sha<full-commit-sha>` consistently for the application, image tag and chart.
2. Check commits since last release with `git log --oneline $(git describe --tags --abbrev=0)..HEAD` to identify [Feature], [Enhancement], [Fix], [Refactor], and [Breaking] commits for release notes.
3. Create annotated git tag: `git tag -a vX.X.X -m "Release vX.X.X\n\n[organize commits by type with Features/Enhancements/Bug Fixes/Refactorings/Breaking Changes sections]"`.
4. Push tag: `git push origin vX.X.X`.
5. Create GitHub release:
   `gh release create vX.X.X --title "Release vX.X.X" --notes "[organize by sections: ## Features, ## Enhancements, ## Bug Fixes, ## Refactorings, ## Breaking Changes as applicable]"`

### Release Notes Convention

When making commits that introduce features or changes that should appear in release notes, include them in commit messages with the format:

```
[Feature] Brief description of the feature
[Enhancement] Brief description of the improvement
[Fix] Brief description of the bug fix (only for user-facing fixes)
[Refactor] Brief description of code improvement (internal changes, no user-facing impact)
[Breaking] Brief description of breaking change
```

This helps identify release-worthy changes when creating GitHub releases.

## Auto-Update Instructions

Update CLAUDE.md after significant changes:

- New S3 operations or features
- Storage implementation changes
- Configuration modifications
- Architectural changes
- New dependencies/services

Do not update for minor bug fixes or refactoring.
