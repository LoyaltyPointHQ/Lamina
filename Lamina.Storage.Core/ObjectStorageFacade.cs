using Lamina.Storage.Core.Coordination;
using Lamina.Storage.Core.Integrity;
using System.IO.Pipelines;
using System.Diagnostics;
using System.Diagnostics.Metrics;
using Lamina.Core.Models;
using Lamina.Core.Streaming;
using Lamina.Storage.Core.Abstract;
using Lamina.Storage.Core.Diagnostics;
using Lamina.Storage.Core.Helpers;
using Lamina.Storage.Core.Listing;
using Microsoft.Extensions.Logging;

namespace Lamina.Storage.Core;

public class ObjectStorageFacade : IObjectStorageFacade
{
    private static readonly Meter IntegrityMeter = new("Lamina.Integrity");
    private static readonly Counter<long> Refreshes = IntegrityMeter.CreateCounter<long>("integrity.refresh");
    private static readonly Meter ListingMeter = new("Lamina.Storage.Listing");
    private static readonly Histogram<double> ListingPhaseDuration = ListingMeter.CreateHistogram<double>("listing.phase.duration", "ms");
    private static readonly Histogram<double> ListingPageDuration = ListingMeter.CreateHistogram<double>("listing.page.duration", "ms");
    private static readonly Histogram<long> ListingPageEntriesScanned = ListingMeter.CreateHistogram<long>("listing.page.entries_scanned");
    private readonly IObjectDataStorage _dataStorage;
    private readonly IObjectMetadataStorage _metadataStorage;
    private readonly IBucketStorageFacade _bucketStorage;
    private readonly IMultipartUploadStorageFacade _multipartUploadStorage;
    private readonly ILogger<ObjectStorageFacade> _logger;
    private readonly IContentTypeDetector _contentTypeDetector;
    private readonly UploadContentProcessor _processor;
    private readonly IStorageCoordinator _coordinator;
    private readonly IntegrityPersistenceQueue? _integrityQueue;
    private readonly IntegrityHashCoordinator _hashCoordinator;

    public ObjectStorageFacade(
        IObjectDataStorage dataStorage,
        IObjectMetadataStorage metadataStorage,
        IBucketStorageFacade bucketStorage,
        IMultipartUploadStorageFacade multipartUploadStorage,
        ILogger<ObjectStorageFacade> logger,
        IContentTypeDetector contentTypeDetector,
        IStorageCoordinator coordinator,
        IChunkedDataParser? chunkedDataParser = null,
        IntegrityPersistenceQueue? integrityQueue = null,
        IntegrityHashCoordinator? hashCoordinator = null)
    {
        _dataStorage = dataStorage;
        _metadataStorage = metadataStorage;
        _bucketStorage = bucketStorage;
        _multipartUploadStorage = multipartUploadStorage;
        _logger = logger;
        _contentTypeDetector = contentTypeDetector;
        _processor = new UploadContentProcessor(chunkedDataParser);
        _coordinator = coordinator;
        _integrityQueue = integrityQueue;
        _hashCoordinator = hashCoordinator ?? IntegrityHashCoordinator.Default;
    }

    public async Task<StorageResult<S3Object>> PutObjectAsync(string bucketName, string key, PipeReader dataReader, PutObjectRequest? request = null, byte[]? expectedMd5 = null, CancellationToken cancellationToken = default)
    {
        return await PutObjectAsync(bucketName, key, dataReader, null, request, expectedMd5, cancellationToken);
    }

    public async Task<StorageResult<S3Object>> PutObjectAsync(string bucketName, string key, PipeReader dataReader, IChunkSignatureValidator? chunkValidator, PutObjectRequest? request = null, byte[]? expectedMd5 = null, CancellationToken cancellationToken = default)
    {
        try
        {
            // Create ChecksumRequest from PutObjectRequest
            ChecksumRequest? checksumRequest = null;
            if (request != null)
            {
                checksumRequest = new ChecksumRequest
                {
                    Algorithm = request.ChecksumAlgorithm,
                    ProvidedChecksums = new Dictionary<string, string>()
                };

                if (!string.IsNullOrEmpty(request.ChecksumCRC32))
                    checksumRequest.ProvidedChecksums["CRC32"] = request.ChecksumCRC32;
                if (!string.IsNullOrEmpty(request.ChecksumCRC32C))
                    checksumRequest.ProvidedChecksums["CRC32C"] = request.ChecksumCRC32C;
                if (!string.IsNullOrEmpty(request.ChecksumCRC64NVME))
                    checksumRequest.ProvidedChecksums["CRC64NVME"] = request.ChecksumCRC64NVME;
                if (!string.IsNullOrEmpty(request.ChecksumSHA1))
                    checksumRequest.ProvidedChecksums["SHA1"] = request.ChecksumSHA1;
                if (!string.IsNullOrEmpty(request.ChecksumSHA256))
                    checksumRequest.ProvidedChecksums["SHA256"] = request.ChecksumSHA256;

                // Pre-register any algorithms the client will deliver via chunked trailer so the
                // streaming calculator activates their hash state from byte 0. The actual trailer
                // value is merged into the calculator by the shared upload processor.
                if (request.ExpectedChecksumTrailers.Count > 0)
                {
                    checksumRequest = TrailerChecksumMerger.RegisterExpectedTrailers(request.ExpectedChecksumTrailers, checksumRequest);
                }
            }

            await using var staging = await _dataStorage.BeginWriteAsync(bucketName, key, cancellationToken);
            var processed = await _processor.ProcessAsync(dataReader, staging.Stream, chunkValidator, checksumRequest, expectedMd5, cancellationToken);
            if (!processed.IsSuccess)
                return StorageResult<S3Object>.Error(processed.ErrorCode!, processed.ErrorMessage!);

            using var preparedData = await staging.SealAsync(cancellationToken);
            var size = preparedData.Size;
            var etag = processed.Value!.ETag;
            var checksums = processed.Value.Checksums;
            if (size != processed.Value.Size)
                throw new IOException("Prepared data size does not match the validated payload.");

            await using var publication = await _coordinator.AcquireObjectPublicationAsync(bucketName, key, cancellationToken);
            if (ShouldStoreMetadata(key, request))
            {
                // Xattr backends bind metadata to the data file, so commit must happen first.
                if (_metadataStorage is IRequiresDataFileForMetadata)
                {
                    await _dataStorage.CommitPreparedDataAsync(preparedData, cancellationToken);

                    var s3Object = await _metadataStorage.StoreMetadataAsync(bucketName, key, etag, size, request, checksums, DateTime.UtcNow, cancellationToken);
                    if (s3Object == null)
                    {
                        await _dataStorage.DeleteDataAsync(bucketName, key, cancellationToken);
                        _logger.LogError("Failed to store metadata for object {Key} in bucket {BucketName}", key, bucketName);
                        return StorageResult<S3Object>.Error("InternalError", "Failed to store metadata");
                    }

                    return StorageResult<S3Object>.Success(s3Object);
                }

                // Default: metadata-before-data. Pass explicit LastModified — FileInfo on the
                // yet-uncommitted path returns Windows epoch (1601-01-01 UTC), which would make
                // GET stale-detect and trigger a full ETag recompute after commit.
                var s3ObjectDefault = await _metadataStorage.StoreMetadataAsync(bucketName, key, etag, size, request, checksums, DateTime.UtcNow, cancellationToken);

                if (s3ObjectDefault == null)
                {
                    await _dataStorage.AbortPreparedDataAsync(preparedData, cancellationToken);
                    _logger.LogError("Failed to store metadata for object {Key} in bucket {BucketName}", key, bucketName);
                    return StorageResult<S3Object>.Error("InternalError", "Failed to store metadata");
                }

                try
                {
                    await _dataStorage.CommitPreparedDataAsync(preparedData, cancellationToken);
                }
                catch (Exception ex)
                {
                    await _metadataStorage.DeleteMetadataAsync(bucketName, key, cancellationToken);
                    _logger.LogError(ex, "Failed to commit data for object {Key} in bucket {BucketName}", key, bucketName);
                    return StorageResult<S3Object>.Error("InternalError", "Failed to commit data");
                }

                return StorageResult<S3Object>.Success(s3ObjectDefault);
            }
            else
            {
                // Publishing defaults replaces any persisted metadata belonging to the prior version.
                await _dataStorage.CommitPreparedDataAsync(preparedData, cancellationToken);
                await RemovePreviousMetadataAsync(bucketName, key, cancellationToken);

                var dataPath = await _dataStorage.GetDataInfoAsync(bucketName, key, cancellationToken);
                if (dataPath == null)
                {
                    _logger.LogError("Data was stored but cannot be retrieved for object {Key} in bucket {BucketName}", key, bucketName);
                    return StorageResult<S3Object>.Error("InternalError", "Failed to retrieve stored data");
                }

                var contentType = GetContentTypeFromKey(key);
                var s3Object = new S3Object
                {
                    Key = key,
                    BucketName = bucketName,
                    Size = size,
                    LastModified = dataPath.Value.lastModified,
                    ETag = etag,
                    ContentType = contentType,
                    Metadata = new Dictionary<string, string>(),
                    OwnerId = request?.OwnerId,
                    OwnerDisplayName = request?.OwnerDisplayName
                };

                if (checksums.TryGetValue("CRC32", out var crc32))
                    s3Object.ChecksumCRC32 = crc32;
                if (checksums.TryGetValue("CRC32C", out var crc32c))
                    s3Object.ChecksumCRC32C = crc32c;
                if (checksums.TryGetValue("CRC64NVME", out var crc64nvme))
                    s3Object.ChecksumCRC64NVME = crc64nvme;
                if (checksums.TryGetValue("SHA1", out var sha1))
                    s3Object.ChecksumSHA1 = sha1;
                if (checksums.TryGetValue("SHA256", out var sha256))
                    s3Object.ChecksumSHA256 = sha256;

                await PersistDefaultIntegrityAsync(bucketName, key, etag, size, dataPath.Value.lastModified, request, checksums, cancellationToken);
                return StorageResult<S3Object>.Success(s3Object);
            }
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "Error storing object {Key} in bucket {BucketName} with chunk validation", key, bucketName);
            // PreparedData cleanup is handled by using/Dispose
            throw;
        }
    }

    public async Task<bool> WriteObjectToStreamAsync(string bucketName, string key, PipeWriter writer, long? byteRangeStart = null, long? byteRangeEnd = null, CancellationToken cancellationToken = default)
    {
        return await _dataStorage.WriteDataToPipeAsync(bucketName, key, writer, byteRangeStart, byteRangeEnd, cancellationToken);
    }

    public async Task<bool> DeleteObjectIfAsync(string bucketName, string key, Func<S3ObjectInfo, bool> condition,
        CancellationToken cancellationToken = default)
    {
        await using var publication = await _coordinator.AcquireObjectPublicationAsync(bucketName, key, cancellationToken);
        var data = await _dataStorage.GetDataInfoAsync(bucketName, key, cancellationToken);
        if (data == null) return false;
        var snapshot = await _metadataStorage.GetMetadataAsync(bucketName, key, cancellationToken);
        // No integrity resolution here: it may hash or wait for the integrity queue, whose
        // workers need this exclusive lease.
        if (!condition(DescribeCurrentVersion(key, snapshot, data.Value))) return false;
        return await DeleteUnderPublicationAsync(bucketName, key, cancellationToken);
    }

    public async Task<bool> DeleteObjectAsync(string bucketName, string key, CancellationToken cancellationToken = default)
    {
        await using var publication = await _coordinator.AcquireObjectPublicationAsync(bucketName, key, cancellationToken);
        return await DeleteUnderPublicationAsync(bucketName, key, cancellationToken);
    }

    private async Task<bool> DeleteUnderPublicationAsync(string bucketName, string key, CancellationToken cancellationToken)
    {
        var dataDeleted = await _dataStorage.DeleteDataAsync(bucketName, key, cancellationToken);
        var metadataDeleted = await _metadataStorage.DeleteMetadataAsync(bucketName, key, cancellationToken);

        return dataDeleted || metadataDeleted; // Return true if at least one was deleted
    }

    /// <summary>
    /// The current version's user-visible fields without resolving integrity: persisted metadata when it
    /// still describes the data (same freshness rule as reads), otherwise only what the data shows.
    /// </summary>
    private S3ObjectInfo DescribeCurrentVersion(string key, ObjectMetadataSnapshot? snapshot, (long size, DateTime lastModified) data)
    {
        if (snapshot is { DataLastModified: { } recorded } && snapshot.Metadata.Size == data.size && data.lastModified <= recorded)
            return ObjectMetadataSnapshot.CloneMetadata(snapshot.Metadata);
        return new S3ObjectInfo
        {
            Key = key,
            Size = data.size,
            LastModified = data.lastModified,
            ContentType = GetContentTypeFromKey(key)
        };
    }

    public async Task<ObjectReadHandle?> OpenObjectAsync(string bucketName, string key, CancellationToken cancellationToken = default)
    {
        Stream? content = null;
        try
        {
            (long size, DateTime lastModified)? data;
            ObjectMetadataSnapshot? snapshot;
            // The open stream keeps reading this version after a later publication replaces it.
            await using (await AcquireReadLeaseAsync(bucketName, key, cancellationToken))
            {
                content = await _dataStorage.OpenReadAsync(bucketName, key, cancellationToken);
                if (content == null) return null;
                data = await _dataStorage.GetDataInfoAsync(bucketName, key, cancellationToken);
                if (data == null) { await content.DisposeAsync(); return null; }
                snapshot = await _metadataStorage.GetMetadataAsync(bucketName, key, cancellationToken);
            }
            var info = await ResolveMetadataAsync(bucketName, key, snapshot, data.Value, cancellationToken);
            if (info == null) { await content.DisposeAsync(); return null; }
            return new ObjectReadHandle(info, content);
        }
        catch
        {
            if (content != null) await content.DisposeAsync();
            throw;
        }
    }

    public async Task<S3ObjectInfo?> GetObjectInfoAsync(string bucketName, string key, CancellationToken cancellationToken = default)
    {
        (long size, DateTime lastModified)? data;
        ObjectMetadataSnapshot? snapshot;
        await using (await AcquireReadLeaseAsync(bucketName, key, cancellationToken))
        {
            data = await _dataStorage.GetDataInfoAsync(bucketName, key, cancellationToken);
            if (data == null) return null;
            snapshot = await _metadataStorage.GetMetadataAsync(bucketName, key, cancellationToken);
        }
        // Resolution may hash the data or wait for the integrity queue, whose workers need an
        // exclusive publication lease: never hold the shared lease meanwhile.
        return await ResolveMetadataAsync(bucketName, key, snapshot, data.Value, cancellationToken);
    }

    /// <summary>Data and metadata read together see one publication, never two halves of different ones.</summary>
    private ValueTask<IAsyncDisposable> AcquireReadLeaseAsync(string bucketName, string key, CancellationToken cancellationToken) =>
        _coordinator.AcquireAsync(CoordinationLock.ForObjectPublication(bucketName, key), LockMode.Shared, cancellationToken);

    private async Task<S3ObjectInfo?> ResolveMetadataAsync(string bucketName, string key, ObjectMetadataSnapshot? snapshot,
        (long size, DateTime lastModified) data, CancellationToken cancellationToken)
    {
        var metadata = snapshot == null ? null : ObjectMetadataSnapshot.CloneMetadata(snapshot.Metadata);
        if (metadata == null)
        {
            Refreshes.Add(1, new KeyValuePair<string, object?>("reason", "missing_metadata"));
            return await GenerateMetadataOnTheFlyAsync(bucketName, key, data.size, data.lastModified, cancellationToken);
        }
        if (string.IsNullOrEmpty(metadata.ETag) || metadata.Size != data.size || snapshot!.DataLastModified == null || data.lastModified > snapshot.DataLastModified)
        {
            var reason = string.IsNullOrEmpty(metadata.ETag) ? "missing_etag"
                : metadata.Size != data.size ? "size_changed"
                : snapshot!.DataLastModified == null ? "missing_timestamp" : "newer_timestamp";
            Refreshes.Add(1, new KeyValuePair<string, object?>("reason", reason));
            var storedChecksums = new Dictionary<string, string?>
            {
                ["CRC32"] = metadata.ChecksumCRC32,
                ["CRC32C"] = metadata.ChecksumCRC32C,
                ["CRC64NVME"] = metadata.ChecksumCRC64NVME,
                ["SHA1"] = metadata.ChecksumSHA1,
                ["SHA256"] = metadata.ChecksumSHA256
            };
            var integrity = await ComputeObservedIntegrityAsync(bucketName, key, data,
                storedChecksums.Where(x => !string.IsNullOrEmpty(x.Value)).Select(x => x.Key), cancellationToken);
            if (integrity == null) return null;
            var (etag, checksums) = integrity.Value;
            if (ETagHelper.IsMultipartETag(metadata.ETag)) etag = metadata.ETag;
            if (CanQueueIntegrity)
                await _integrityQueue!.EnqueueAsync(new(bucketName, key, data.size, data.lastModified,
                    ObjectIntegrityState.FromSnapshot(snapshot!), etag, checksums, metadata.ContentType), cancellationToken);
            else if (!await _metadataStorage.UpdateIntegrityAsync(bucketName, key, etag, data.size, data.lastModified, checksums, cancellationToken))
                throw new IOException("Unable to persist refreshed integrity metadata.");
            metadata.ETag = etag;
            metadata.ChecksumCRC32 = checksums.GetValueOrDefault("CRC32");
            metadata.ChecksumCRC32C = checksums.GetValueOrDefault("CRC32C");
            metadata.ChecksumCRC64NVME = checksums.GetValueOrDefault("CRC64NVME");
            metadata.ChecksumSHA1 = checksums.GetValueOrDefault("SHA1");
            metadata.ChecksumSHA256 = checksums.GetValueOrDefault("SHA256");
        }
        metadata.Size = data.size;
        metadata.LastModified = data.lastModified;
        return metadata;
    }

    public async Task<StorageResult<ListObjectsResponse>> ListObjectsAsync(string bucketName, ListObjectsRequest? request = null, CancellationToken cancellationToken = default)
    {
        var requestStarted = Stopwatch.GetTimestamp();
        request ??= new ListObjectsRequest();
        var isV2 = request.ListType == 2;
        var operation = isV2 ? "ListObjectsV2" : "ListObjects";
        ListingQuery? query = null;
        ListObjectsResponse? response = null;
        var statistics = new ListingStatistics();
        var started = requestStarted;
        var scanElapsed = TimeSpan.Zero;
        var metadataElapsed = TimeSpan.Zero;
        long? metadataStarted = null;
        var versionRetries = 0;
        var outcome = "completed";
        var path = "unresolved";
        StorageResult<ListObjectsResponse> InvalidListArguments(string message)
        {
            outcome = "error";
            return StorageResult<ListObjectsResponse>.Error("InvalidArgument", message);
        }
        var phaseTimes = new Dictionary<string, TimeSpan>
        {
            ["stat"] = TimeSpan.Zero,
            ["metadata_read"] = TimeSpan.Zero,
            ["resolve"] = TimeSpan.Zero
        };
        async Task<T> MeasureAsync<T>(string phase, Func<Task<T>> action)
        {
            var phaseStarted = Stopwatch.GetTimestamp();
            try { return await action(); }
            finally { phaseTimes[phase] += Stopwatch.GetElapsedTime(phaseStarted); }
        }
        try
        {
            cancellationToken.ThrowIfCancellationRequested();
            if (request.MaxKeys < 0)
                return InvalidListArguments("max-keys must not be negative.");

            var bucket = await _bucketStorage.GetBucketAsync(bucketName, cancellationToken);
            var bucketType = bucket?.Type ?? BucketType.GeneralPurpose;
            var isDirectory = bucketType == BucketType.Directory;
            var validationError = ValidateDirectoryBucketListRequest(bucketType, request.Prefix, request.Delimiter);
            if (validationError != null)
                return InvalidListArguments(validationError);

            ListingPosition? after = null;
            if (isDirectory)
            {
                if (!string.IsNullOrEmpty(request.StartAfter))
                    return InvalidListArguments("Directory buckets do not support start-after; use a continuation token.");
                if (!string.IsNullOrEmpty(request.ContinuationToken)
                    && !DirectoryListingToken.TryDecode(request.ContinuationToken, bucketName, request.Prefix, request.Delimiter, out after))
                    return InvalidListArguments("Invalid Directory continuation token or query context. Restart listing without a token.");
            }
            else
            {
                var key = isV2
                    ? (!string.IsNullOrEmpty(request.ContinuationToken)
                        ? ContinuationToken.Decode(request.ContinuationToken) ?? request.ContinuationToken
                        : request.StartAfter)
                    : request.ContinuationToken;
                if (!string.IsNullOrEmpty(key))
                    after = new ListingPosition(ListingOrder.Lexicographical, key);
            }

            query = new ListingQuery(bucketType, request.Prefix, request.Delimiter, after, request.MaxKeys);
            response = new ListObjectsResponse
            {
                Prefix = request.Prefix,
                Delimiter = request.Delimiter,
                MaxKeys = query.MaxKeys
            };
            started = Stopwatch.GetTimestamp();
            if (query.MaxKeys == 0)
            {
                path = "not_used";
                return StorageResult<ListObjectsResponse>.Success(response);
            }

            var data = await _dataStorage.ListDataCandidatesAsync(bucketName, query, cancellationToken);
            statistics = data.Statistics;
            path = ListingPath(statistics.IndexOutcome);
            var selector = new ListingPageSelector(query, statistics);
            foreach (var entry in data.Entries)
                selector.ConsiderEntry(entry.Name, entry.IsCommonPrefix);

            if (isDirectory && query.Delimiter != null)
            {
                await foreach (var key in _multipartUploadStorage.EnumerateUploadKeysAsync(bucketName, cancellationToken))
                {
                    cancellationToken.ThrowIfCancellationRequested();
                    statistics.MultipartUploads++;
                    if (_dataStorage is IObjectListingFilter filter && !filter.IsVisibleInListing(key))
                    {
                        statistics.ExcludedEntries++;
                        continue;
                    }
                    selector.ConsiderKey(key, prefixesOnly: true);
                }
            }

            var combined = selector.Finish();
            var page = combined.Entries.Take(query.MaxKeys).ToArray();
            response.IsTruncated = combined.Entries.Count > query.MaxKeys;
            if (response.IsTruncated)
            {
                var last = page[^1].Name;
                response.NextContinuationToken = isDirectory
                    ? DirectoryListingToken.Encode(bucketName, query, last)
                    : (isV2 ? ContinuationToken.Encode(last) : last);
            }
            foreach (var entry in page)
                if (entry.IsCommonPrefix)
                    response.CommonPrefixes.Add(entry.Name);
            var keys = page.Where(e => !e.IsCommonPrefix).Select(e => e.Name).ToArray();
            scanElapsed = Stopwatch.GetElapsedTime(started);
            metadataStarted = Stopwatch.GetTimestamp();

            Dictionary<string, ObjectMetadataSnapshot?>? batch = null;
            if (keys.Length > 0 && _metadataStorage is IBatchObjectMetadataStorage batchStorage)
                batch = await MeasureAsync("metadata_read", () => batchStorage.GetMetadataBatchAsync(bucketName, keys, cancellationToken));
            IReadOnlyDictionary<string, (long size, DateTime lastModified)?>? dataBatch = null;
            if (keys.Length > 0 && _dataStorage is IBatchObjectDataInfoStorage batchDataStorage)
                dataBatch = await MeasureAsync("stat", () => batchDataStorage.GetDataInfoBatchAsync(bucketName, keys, cancellationToken));
            foreach (var key in keys)
            {
                cancellationToken.ThrowIfCancellationRequested();
                try
                {
                    var snapshot = batch != null ? batch.GetValueOrDefault(key)
                        : await MeasureAsync("metadata_read", () => _metadataStorage.GetMetadataAsync(bucketName, key, cancellationToken));
                    var info = dataBatch != null ? dataBatch.GetValueOrDefault(key)
                        : await MeasureAsync("stat", () => _dataStorage.GetDataInfoAsync(bucketName, key, cancellationToken));
                    S3ObjectInfo? meta;
                    for (var attempt = 0; ; attempt++)
                    {
                        try
                        {
                            meta = info == null ? null : await MeasureAsync("resolve", () => ResolveMetadataAsync(bucketName, key, snapshot, info.Value, cancellationToken));
                            break;
                        }
                        catch (ObjectDataVersionChangedException) when (attempt < 2)
                        {
                            versionRetries++;
                            cancellationToken.ThrowIfCancellationRequested();
                            info = await MeasureAsync("stat", () => _dataStorage.GetDataInfoAsync(bucketName, key, cancellationToken));
                            snapshot = await MeasureAsync("metadata_read", () => _metadataStorage.GetMetadataAsync(bucketName, key, cancellationToken));
                        }
                    }
                    if (meta != null)
                        response.Contents.Add(meta);
                }
                catch (Exception ex) when (ex is FileNotFoundException or DirectoryNotFoundException)
                {
                    // Data can disappear between selecting a page and reading its metadata.
                    // Keep the selected boundary so pagination still makes progress.
                }
            }
            metadataElapsed = Stopwatch.GetElapsedTime(metadataStarted.Value);
            cancellationToken.ThrowIfCancellationRequested();
            StorageMetrics.CountListing(response.Contents.Count, response.CommonPrefixes.Count);
            return StorageResult<ListObjectsResponse>.Success(response);
        }
        catch (OperationCanceledException)
        {
            outcome = "cancelled";
            throw;
        }
        catch
        {
            outcome = "error";
            throw;
        }
        finally
        {
            ListingPageDuration.Record(Stopwatch.GetElapsedTime(requestStarted).TotalMilliseconds,
                new("path", path), new("outcome", outcome), new("operation", operation));
            if (outcome == "completed" && path is not ("unresolved" or "not_used"))
                ListingPageEntriesScanned.Record(statistics.ScannedEntries, new("path", path), new("operation", operation));

            if (query != null && response != null)
            {
                if (metadataStarted is { } phaseStarted)
                    metadataElapsed = Stopwatch.GetElapsedTime(phaseStarted);
                else
                    scanElapsed = Stopwatch.GetElapsedTime(started);
                phaseTimes["scan"] = scanElapsed;
                foreach (var (phase, duration) in phaseTimes)
                    ListingPhaseDuration.Record(duration.TotalMilliseconds,
                        new KeyValuePair<string, object?>("phase", phase), new KeyValuePair<string, object?>("outcome", outcome));
                _logger.LogDebug(
                    "Object listing {Outcome}: bucket={Bucket} prefix={Prefix} delimiter={Delimiter} index={IndexOutcome} statMs={StatMs} metadataReadMs={MetadataReadMs} resolveMs={ResolveMs} order={Order} scanned={Scanned} excluded={Excluded} excludedSubtrees={ExcludedSubtrees} uploads={Uploads} peakCandidatesPerSelector={PeakCandidates} objects={Objects} prefixes={Prefixes} versionRetries={VersionRetries} scanMs={ScanMs} metadataMs={MetadataMs} totalMs={TotalMs}",
                    outcome, bucketName, query.Prefix, query.Delimiter, statistics.IndexOutcome,
                    phaseTimes["stat"].TotalMilliseconds, phaseTimes["metadata_read"].TotalMilliseconds, phaseTimes["resolve"].TotalMilliseconds,
                    query.Order, statistics.ScannedEntries, statistics.ExcludedEntries, statistics.ExcludedSubtrees,
                    statistics.MultipartUploads, statistics.PeakCandidates, response.Contents.Count, response.CommonPrefixes.Count, versionRetries,
                    scanElapsed.TotalMilliseconds, metadataElapsed.TotalMilliseconds, Stopwatch.GetElapsedTime(started).TotalMilliseconds);
            }
        }
    }

    // Never use a backend-provided string as a metric label without normalizing it.
    private static string ListingPath(string indexOutcome) => indexOutcome switch
    {
        "hit" => "index_hit",
        "build" => "index_build",
        "shared_build" => "shared_build",
        _ when ListingIndexRemovalReason.IsFallbackPath(indexOutcome) => indexOutcome,
        "fallback_budget" => "fallback_budget",
        "fallback_saturation" or "fallback_build_saturation" => "fallback_build_saturation",
        "fallback_disabled" => "fallback_disabled",
        "fallback_unretained_build" or "fallback_invalidated"
            or "fallback_expired" or "fallback_mutation_race" => "fallback_other",
        "not_used" => "not_used",
        _ => "unresolved"
    };

    public async Task<bool> ObjectExistsAsync(string bucketName, string key, CancellationToken cancellationToken = default)
    {
        // Check data existence first (source of truth)
        return await _dataStorage.DataExistsAsync(bucketName, key, cancellationToken);
    }

    public bool IsValidObjectKey(string key) => _metadataStorage.IsValidObjectKey(key);

    private async Task<S3ObjectInfo?> GenerateMetadataOnTheFlyAsync(string bucketName, string key, long size, DateTime lastModified, CancellationToken cancellationToken)
    {
        var integrity = await ComputeObservedIntegrityAsync(bucketName, key, (size, lastModified), [], cancellationToken);
        if (integrity == null) return null;
        var (etag, _) = integrity.Value;

        // Determine content type based on file extension
        var contentType = GetContentTypeFromKey(key);
        if (CanQueueIntegrity)
            await _integrityQueue!.EnqueueAsync(new(bucketName, key, size, lastModified, null, etag,
                new Dictionary<string, string>(), contentType), cancellationToken);

        return new S3ObjectInfo
        {
            Key = key,
            LastModified = lastModified,
            ETag = etag,
            Size = size,
            ContentType = contentType,
            Metadata = new Dictionary<string, string>()
        };
    }

    private Task<(string ETag, Dictionary<string, string> Checksums)?> ComputeObservedIntegrityAsync(
        string bucketName, string key, (long size, DateTime lastModified) data,
        IEnumerable<string> algorithms, CancellationToken cancellationToken)
    {
        var selected = algorithms.Order(StringComparer.Ordinal).ToArray();
        return _hashCoordinator.RunAsync(_dataStorage, bucketName, key, data.size, data.lastModified,
            string.Join(",", selected), async token =>
            {
                await using var stream = await OpenIntegrityReadAsync(bucketName, key, data, token);
                if (stream == null) return null;
                var integrity = await ChecksumHelper.ComputeETagAndChecksumsFromStreamAsync(stream, selected, token);
                var after = await _dataStorage.GetDataInfoAsync(bucketName, key, token);
                if (after == null) return null;
                if (after.Value != data)
                    throw new ObjectDataVersionChangedException("Object changed while calculating integrity metadata.");
                return integrity;
            }, cancellationToken);
    }

    private async Task<Stream?> OpenIntegrityReadAsync(string bucketName, string key,
        (long size, DateTime lastModified) observed, CancellationToken cancellationToken)
    {
        if (!CanQueueIntegrity)
            return await _dataStorage.OpenReadAsync(bucketName, key, cancellationToken);
        await using var publication = await _coordinator.AcquireObjectPublicationAsync(bucketName, key, cancellationToken);
        var current = await _dataStorage.GetDataInfoAsync(bucketName, key, cancellationToken);
        if (current == null) return null;
        if (current.Value != observed)
            throw new ObjectDataVersionChangedException("Object changed before opening its integrity stream.");
        // Acquire a stable handle while local publications are excluded; hashing happens outside the lock.
        return await _dataStorage.OpenReadAsync(bucketName, key, cancellationToken);
    }

    private bool CanQueueIntegrity => _integrityQueue?.Enabled == true && _metadataStorage is IConditionalObjectIntegrityStorage;

    private string GetContentTypeFromKey(string key)
    {
        // Try to determine content type from file extension
        if (_contentTypeDetector.TryGetContentType(key, out var contentType) && contentType != null)
        {
            return contentType;
        }

        // Check for some common extensions that might not be in the default provider
        var extension = Path.GetExtension(key).ToLowerInvariant();
        return extension switch
        {
            ".log" => "text/plain",
            ".yaml" or ".yml" => "text/yaml",
            ".toml" => "text/plain",
            ".env" => "text/plain",
            ".dockerfile" => "text/plain",
            ".gitignore" => "text/plain",
            ".editorconfig" => "text/plain",
            ".properties" => "text/plain",
            ".conf" or ".config" => "text/plain",
            _ => "application/octet-stream" // Default fallback
        };
    }

    private async Task PersistDefaultIntegrityAsync(string bucketName, string key, string etag, long size,
        DateTime modified, PutObjectRequest? request, Dictionary<string, string>? checksums, CancellationToken cancellationToken)
    {
        // Replace previous user fields with defaults; retain the hash already calculated during upload/copy.
        var defaults = new PutObjectRequest
        {
            ContentType = GetContentTypeFromKey(key),
            OwnerId = request?.OwnerId,
            OwnerDisplayName = request?.OwnerDisplayName
        };
        if (await _metadataStorage.StoreMetadataAsync(bucketName, key, etag, size, defaults, checksums, modified, cancellationToken) == null)
            throw new IOException("Unable to persist published object integrity metadata.");
    }

    private async Task RemovePreviousMetadataAsync(string bucketName, string key, CancellationToken cancellationToken)
    {
        if (!await _metadataStorage.DeleteMetadataAsync(bucketName, key, cancellationToken)
            && await _metadataStorage.MetadataExistsAsync(bucketName, key, cancellationToken))
            throw new IOException("Unable to remove metadata belonging to the previous object version.");
    }

    private bool ShouldStoreMetadata(string key, PutObjectRequest? request)
    {
        // If no request provided, no metadata to store
        if (request == null)
        {
            return false;
        }

        // Get the auto-detected content type for comparison
        var autoDetectedContentType = GetContentTypeFromKey(key);

        // Check if provided content type differs from auto-detected
        var providedContentType = request.ContentType ?? autoDetectedContentType;
        if (!string.Equals(providedContentType, autoDetectedContentType, StringComparison.OrdinalIgnoreCase))
        {
            return true; // Content type is custom, store metadata
        }

        // Check if there's any user metadata
        if (request.Metadata is { Count: > 0 })
        {
            return true; // User metadata exists, store metadata
        }

        // Check if there are any checksums that need to be persisted
        if (!string.IsNullOrEmpty(request.ChecksumCRC32) ||
            !string.IsNullOrEmpty(request.ChecksumCRC32C) ||
            !string.IsNullOrEmpty(request.ChecksumCRC64NVME) ||
            !string.IsNullOrEmpty(request.ChecksumSHA1) ||
            !string.IsNullOrEmpty(request.ChecksumSHA256) ||
            !string.IsNullOrEmpty(request.ChecksumAlgorithm))
        {
            return true; // Checksums present, store metadata to preserve them
        }

        // Check if there are any tags that need to be persisted
        if (request.Tags is { Count: > 0 })
        {
            return true; // Tags present, store metadata to preserve them
        }

        // Metadata matches defaults, no need to store
        return false;
    }

    private string? ValidateDirectoryBucketListRequest(BucketType bucketType, string? prefix, string? delimiter)
    {
        if (bucketType != BucketType.Directory)
        {
            return null; // No validation needed for general-purpose buckets
        }

        // For Directory buckets, validate delimiter constraints
        // Only "/" delimiter is supported for Directory buckets
        if (!string.IsNullOrEmpty(delimiter) && delimiter != "/")
            return "Directory buckets only support '/' as a delimiter";

        // When delimiter is specified, prefix must end with delimiter (if prefix is not empty)
        if (!string.IsNullOrEmpty(delimiter) && !string.IsNullOrEmpty(prefix) && !prefix.EndsWith(delimiter))
            return "For Directory buckets, prefixes must end with the delimiter";

        return null; // Validation passed
    }

    public async Task<DeleteMultipleObjectsResponse> DeleteMultipleObjectsAsync(string bucketName, List<ObjectIdentifier> objectsToDelete, bool quiet = false, CancellationToken cancellationToken = default)
    {
        var deleted = new List<DeletedObjectResult>();
        var errors = new List<DeleteErrorResult>();

        foreach (var objectToDelete in objectsToDelete)
        {
            try
            {
                // Validate the object key
                if (!IsValidObjectKey(objectToDelete.Key))
                {
                    errors.Add(new DeleteErrorResult(objectToDelete.Key, "InvalidObjectName", "Object key forbidden", objectToDelete.VersionId));
                    continue;
                }

                // Attempt to delete the object
                _ = await DeleteObjectAsync(bucketName, objectToDelete.Key, cancellationToken);

                // S3 delete operations always report success for non-existing objects
                // (idempotent operation), so we don't check the return value
                deleted.Add(new DeletedObjectResult(objectToDelete.Key, objectToDelete.VersionId));

                _logger.LogDebug("Successfully deleted object {Key} from bucket {BucketName}", objectToDelete.Key, bucketName);
            }
            catch (Exception ex)
            {
                _logger.LogWarning(ex, "Failed to delete object {Key} from bucket {BucketName}", objectToDelete.Key, bucketName);
                errors.Add(new DeleteErrorResult(objectToDelete.Key, "InternalError", "Internal error occurred during delete", objectToDelete.VersionId));
            }
        }

        // In quiet mode, return only errors
        if (quiet)
        {
            return new DeleteMultipleObjectsResponse(new List<DeletedObjectResult>(), errors);
        }

        return new DeleteMultipleObjectsResponse(deleted, errors);
    }

    public async Task<S3Object?> CopyObjectAsync(
        string sourceBucketName,
        string sourceKey,
        string destBucketName,
        string destKey,
        string? metadataDirective = null,
        PutObjectRequest? request = null,
        string? taggingDirective = null,
        CancellationToken cancellationToken = default)
    {
        try
        {
            // Validate keys
            if (!IsValidObjectKey(sourceKey) || !IsValidObjectKey(destKey))
            {
                _logger.LogWarning("Invalid object key: source={SourceKey}, dest={DestKey}", sourceKey, destKey);
                return null;
            }

            // Check if source object exists
            var sourceInfo = await GetObjectInfoAsync(sourceBucketName, sourceKey, cancellationToken);
            if (sourceInfo == null)
            {
                _logger.LogWarning("Source object {SourceKey} not found in bucket {SourceBucket}", sourceKey, sourceBucketName);
                return null;
            }

            // Phase 1: Prepare copy (temp file, not yet visible)
            using var preparedData = await _dataStorage.PrepareCopyDataAsync(sourceBucketName, sourceKey, destBucketName, destKey, cancellationToken);
            if (preparedData == null)
            {
                _logger.LogError("Failed to copy data from {SourceBucket}/{SourceKey} to {DestBucket}/{DestKey}",
                    sourceBucketName, sourceKey, destBucketName, destKey);
                return null;
            }

            var size = preparedData.Size;
            var copiedIntegrity = await _hashCoordinator.RunAsync(preparedData, destBucketName, destKey, size, DateTime.UnixEpoch,
                "", async token =>
                {
                    await using var preparedStream = await _dataStorage.OpenPreparedReadAsync(preparedData, token);
                    return await ChecksumHelper.ComputeETagAndChecksumsFromStreamAsync(preparedStream, [], token);
                }, cancellationToken);
            var etag = copiedIntegrity!.Value.ETag;

            // Preserve source checksum semantics (including composite checksums), but never
            // attach them to a copy prepared from a different observed source version.
            var currentSource = await _dataStorage.GetDataInfoAsync(sourceBucketName, sourceKey, cancellationToken);
            if (currentSource == null || currentSource.Value.size != sourceInfo.Size
                || currentSource.Value.lastModified != sourceInfo.LastModified)
                throw new IOException("Copy source changed during preparation.");

            // Determine metadata handling based on directive
            // Default is "COPY" per S3 spec
            var directive = metadataDirective?.ToUpperInvariant() ?? "COPY";

            PutObjectRequest effectiveRequest;
            if (directive == "REPLACE" && request != null)
            {
                // Use the provided metadata
                effectiveRequest = request;
            }
            else
            {
                // COPY mode: use source object's metadata and checksums
                effectiveRequest = new PutObjectRequest
                {
                    Key = destKey,
                    ContentType = sourceInfo.ContentType,
                    Metadata = new Dictionary<string, string>(sourceInfo.Metadata),
                    OwnerId = request?.OwnerId ?? sourceInfo.OwnerId,
                    OwnerDisplayName = request?.OwnerDisplayName ?? sourceInfo.OwnerDisplayName,
                    ChecksumCRC32 = sourceInfo.ChecksumCRC32,
                    ChecksumCRC32C = sourceInfo.ChecksumCRC32C,
                    ChecksumSHA1 = sourceInfo.ChecksumSHA1,
                    ChecksumSHA256 = sourceInfo.ChecksumSHA256,
                    ChecksumCRC64NVME = sourceInfo.ChecksumCRC64NVME
                };
            }

            // Tagging directive: default COPY per S3 spec. REPLACE uses request.Tags.
            var tagDirective = taggingDirective?.ToUpperInvariant() ?? "COPY";
            if (tagDirective == "REPLACE")
            {
                effectiveRequest.Tags = request?.Tags ?? new Dictionary<string, string>();
            }
            else
            {
                effectiveRequest.Tags = new Dictionary<string, string>(sourceInfo.Tags);
            }

            await using var publication = await _coordinator.AcquireObjectPublicationAsync(destBucketName, destKey, cancellationToken);
            if (ShouldStoreMetadata(destKey, effectiveRequest))
            {
                if (_metadataStorage is IRequiresDataFileForMetadata)
                {
                    await _dataStorage.CommitPreparedDataAsync(preparedData, cancellationToken);

                    var s3Object = await _metadataStorage.StoreMetadataAsync(destBucketName, destKey, etag, size, effectiveRequest, null, DateTime.UtcNow, cancellationToken);
                    if (s3Object == null)
                    {
                        await _dataStorage.DeleteDataAsync(destBucketName, destKey, cancellationToken);
                        _logger.LogError("Failed to store metadata for copied object {DestKey} in bucket {DestBucket}", destKey, destBucketName);
                        return null;
                    }

                    return s3Object;
                }

                // Default: metadata-before-data. Pass explicit LastModified — FileInfo on the
                // yet-uncommitted dest path returns Windows epoch, which would cause stale-detect
                // and trigger a full ETag recompute from file bytes after commit.
                var s3ObjectDefault = await _metadataStorage.StoreMetadataAsync(destBucketName, destKey, etag, size, effectiveRequest, null, DateTime.UtcNow, cancellationToken);

                if (s3ObjectDefault == null)
                {
                    await _dataStorage.AbortPreparedDataAsync(preparedData, cancellationToken);
                    _logger.LogError("Failed to store metadata for copied object {DestKey} in bucket {DestBucket}", destKey, destBucketName);
                    return null;
                }

                try
                {
                    await _dataStorage.CommitPreparedDataAsync(preparedData, cancellationToken);
                }
                catch (Exception ex)
                {
                    await _metadataStorage.DeleteMetadataAsync(destBucketName, destKey, cancellationToken);
                    _logger.LogError(ex, "Failed to commit copied data for object {DestKey} in bucket {DestBucket}", destKey, destBucketName);
                    return null;
                }

                return s3ObjectDefault;
            }
            else
            {
                // Publishing defaults replaces any persisted metadata belonging to the prior version.
                await _dataStorage.CommitPreparedDataAsync(preparedData, cancellationToken);
                await RemovePreviousMetadataAsync(destBucketName, destKey, cancellationToken);

                var dataInfo = await _dataStorage.GetDataInfoAsync(destBucketName, destKey, cancellationToken);
                if (dataInfo == null)
                {
                    _logger.LogError("Data was copied but cannot be retrieved for object {DestKey} in bucket {DestBucket}", destKey, destBucketName);
                    return null;
                }

                var contentType = GetContentTypeFromKey(destKey);
                await PersistDefaultIntegrityAsync(destBucketName, destKey, etag, size, dataInfo.Value.lastModified, effectiveRequest, null, cancellationToken);
                return new S3Object
                {
                    Key = destKey,
                    BucketName = destBucketName,
                    Size = size,
                    LastModified = dataInfo.Value.lastModified,
                    ETag = etag,
                    ContentType = contentType,
                    Metadata = new Dictionary<string, string>(),
                    OwnerId = effectiveRequest.OwnerId,
                    OwnerDisplayName = effectiveRequest.OwnerDisplayName
                };
            }
        }
        catch (StorageOverloadedException) { throw; }
        catch (OperationCanceledException) { throw; }
        catch (Exception ex)
        {
            _logger.LogError(ex, "Error copying object from {SourceBucket}/{SourceKey} to {DestBucket}/{DestKey}",
                sourceBucketName, sourceKey, destBucketName, destKey);
            return null;
        }
    }

    public async Task<UploadPart?> CopyObjectPartAsync(
        string sourceBucketName,
        string sourceKey,
        string destBucketName,
        string destKey,
        string uploadId,
        int partNumber,
        long? byteRangeStart = null,
        long? byteRangeEnd = null,
        ChecksumRequest? checksumRequest = null,
        CancellationToken cancellationToken = default)
    {
        try
        {
            // Validate keys
            if (!IsValidObjectKey(sourceKey) || !IsValidObjectKey(destKey))
            {
                _logger.LogWarning("Invalid object key: source={SourceKey}, dest={DestKey}", sourceKey, destKey);
                return null;
            }

            // Check if source object exists and get its info
            var sourceInfo = await GetObjectInfoAsync(sourceBucketName, sourceKey, cancellationToken);
            if (sourceInfo == null)
            {
                _logger.LogWarning("Source object {SourceKey} not found in bucket {SourceBucket}", sourceKey, sourceBucketName);
                return null;
            }

            // Validate byte range
            if (byteRangeStart.HasValue || byteRangeEnd.HasValue)
            {
                long startByte = byteRangeStart ?? 0;
                long endByte = byteRangeEnd ?? (sourceInfo.Size - 1);

                if (startByte < 0 || endByte >= sourceInfo.Size || startByte > endByte)
                {
                    _logger.LogWarning("Invalid byte range: {Start}-{End} for object size {Size}",
                        startByte, endByte, sourceInfo.Size);
                    return null;
                }
            }

            // Create a pipe to stream data from source to destination
            var pipe = new Pipe();

            // Start a background task to write source data (or byte range) to the pipe
            using var copyCancellation = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
            var writeTask = Task.Run(async () =>
            {
                try
                {
                    if (!await _dataStorage.WriteDataToPipeAsync(sourceBucketName, sourceKey, pipe.Writer, byteRangeStart, byteRangeEnd, copyCancellation.Token))
                        throw new IOException("Copy source disappeared during reading.");
                    await pipe.Writer.CompleteAsync();
                }
                catch (Exception ex)
                {
                    _logger.LogError(ex, "Error writing source data to pipe for {SourceBucket}/{SourceKey}",
                        sourceBucketName, sourceKey);
                    await pipe.Writer.CompleteAsync(ex);
                }
            });

            try
            {
                // Upload the data (or byte range) as a multipart part
                var uploadPartResult = await _multipartUploadStorage.UploadPartAsync(
                    destBucketName, destKey, uploadId, partNumber, pipe.Reader, checksumRequest, expectedMd5: null, cancellationToken);

                if (!uploadPartResult.IsSuccess)
                    return null;

                _logger.LogInformation("Copied part {PartNumber} from {SourceBucket}/{SourceKey} (bytes {Start}-{End}) to {DestBucket}/{DestKey} upload {UploadId}",
                    partNumber, sourceBucketName, sourceKey, byteRangeStart ?? 0, byteRangeEnd ?? (sourceInfo.Size - 1), destBucketName, destKey, uploadId);

                return uploadPartResult.Value;
            }
            finally
            {
                copyCancellation.Cancel();
                try { await pipe.Reader.CompleteAsync(); }
                finally { await writeTask; }
            }
        }
        catch (StorageOverloadedException) { throw; }
        catch (OperationCanceledException) { throw; }
        catch (Exception ex)
        {
            _logger.LogError(ex, "Error copying object part from {SourceBucket}/{SourceKey} to {DestBucket}/{DestKey} part {PartNumber}",
                sourceBucketName, sourceKey, destBucketName, destKey, partNumber);
            // Infrastructure failures must not be mistaken for a missing source or invalid range.
            throw;
        }
    }

    public Task<Dictionary<string, string>?> GetObjectTagsAsync(string bucketName, string key, CancellationToken cancellationToken = default)
    {
        return _metadataStorage.GetObjectTagsAsync(bucketName, key, cancellationToken);
    }

    public async Task<bool> SetObjectTagsAsync(string bucketName, string key, Dictionary<string, string> tags, CancellationToken cancellationToken = default)
    {
        await using var publication = await _coordinator.AcquireObjectPublicationAsync(bucketName, key, cancellationToken);
        return await _metadataStorage.SetObjectTagsAsync(bucketName, key, tags, cancellationToken);
    }

    public async Task<bool> DeleteObjectTagsAsync(string bucketName, string key, CancellationToken cancellationToken = default)
    {
        await using var publication = await _coordinator.AcquireObjectPublicationAsync(bucketName, key, cancellationToken);
        return await _metadataStorage.DeleteObjectTagsAsync(bucketName, key, cancellationToken);
    }
}
