using Lamina.Storage.Core.Coordination;
using System.Text.Json;
using Lamina.Core.Models;
using Lamina.Storage.Core.Abstract;
using Lamina.Storage.Core.Configuration;
using Lamina.Storage.Filesystem.Configuration;
using Lamina.Storage.Filesystem.Helpers;
using Microsoft.Extensions.Caching.Memory;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace Lamina.Storage.Filesystem;

public class FilesystemBucketMetadataStorage : IBucketMetadataStorage
{
    private readonly string _dataDirectory;
    private readonly string? _metadataDirectory;
    private readonly MetadataStorageMode _metadataMode;
    private readonly string _inlineMetadataDirectoryName;
    private readonly NetworkFileSystemHelper _networkHelper;
    private readonly IStorageCoordinator _coordinator;
    private readonly IBucketDataStorage _dataStorage;
    private readonly IMemoryCache? _cache;
    private readonly MetadataCacheSettings _cacheSettings;
    private readonly ILogger<FilesystemBucketMetadataStorage> _logger;

    public FilesystemBucketMetadataStorage(
        IOptions<FilesystemStorageSettings> settingsOptions,
        IOptions<MetadataCacheSettings> cacheSettingsOptions,
        NetworkFileSystemHelper networkHelper,
        IStorageCoordinator coordinator,
        IBucketDataStorage dataStorage,
        ILogger<FilesystemBucketMetadataStorage> logger,
        IMemoryCache? cache = null
    )
    {
        var settings = settingsOptions.Value;
        _dataDirectory = settings.DataDirectory;
        _metadataMode = settings.MetadataMode;
        _metadataDirectory = settings.MetadataDirectory;
        _inlineMetadataDirectoryName = settings.InlineMetadataDirectoryName;
        _networkHelper = networkHelper;
        _coordinator = coordinator;
        _dataStorage = dataStorage;
        _cacheSettings = cacheSettingsOptions.Value;
        _cache = _cacheSettings.Enabled ? cache : null;
        _logger = logger;

        _networkHelper.EnsureDirectoryExists(_dataDirectory);

        if (_metadataMode == MetadataStorageMode.SeparateDirectory)
        {
            if (string.IsNullOrWhiteSpace(_metadataDirectory))
            {
                throw new InvalidOperationException("MetadataDirectory is required when using SeparateDirectory metadata mode");
            }
            _networkHelper.EnsureDirectoryExists(_metadataDirectory);
            _networkHelper.EnsureDirectoryExists(Path.Combine(_metadataDirectory, "_buckets"));
        }
        else
        {
            // Create the bucket metadata directory for inline mode
            var inlineBucketMetadataDir = Path.Combine(_dataDirectory, _inlineMetadataDirectoryName, "_buckets");
            _networkHelper.EnsureDirectoryExists(inlineBucketMetadataDir);
        }
    }

    private class BucketMetadata
    {
        public BucketType Type { get; set; } = BucketType.GeneralPurpose;
        public string? StorageClass { get; set; }
        public Dictionary<string, string>? Tags { get; set; }
        public string? OwnerId { get; set; }
        public string? OwnerDisplayName { get; set; }
        public LifecycleConfiguration? Lifecycle { get; set; }
    }

    private class CachedBucketMetadata
    {
        public required Bucket Bucket { get; init; }
        public required DateTime MetadataFileLastModified { get; init; }

        public long EstimateSize()
        {
            long size = 200; // Base overhead

            // String fields
            size += (Bucket.Name?.Length ?? 0) * 2;
            size += (Bucket.StorageClass?.Length ?? 0) * 2;
            size += (Bucket.OwnerId?.Length ?? 0) * 2;
            size += (Bucket.OwnerDisplayName?.Length ?? 0) * 2;

            // Tags dictionary
            if (Bucket.Tags != null)
            {
                foreach (var kvp in Bucket.Tags)
                {
                    size += (kvp.Key.Length + kvp.Value.Length) * 2;
                    size += 32; // Dictionary entry overhead
                }
            }

            return size;
        }
    }

    public async Task<Bucket?> StoreBucketMetadataAsync(string bucketName, CreateBucketRequest request, CancellationToken cancellationToken = default)
    {
        // Invalidate cache before storing
        InvalidateCache(bucketName);

        if (!await _dataStorage.BucketExistsAsync(bucketName, cancellationToken))
        {
            return null;
        }

        var creationDate = await _dataStorage.GetBucketCreationTimeAsync(bucketName, cancellationToken)
            ?? DateTime.UtcNow;

        var bucket = new Bucket
        {
            Name = bucketName,
            CreationDate = creationDate,
            Type = request.Type ?? BucketType.GeneralPurpose,
            StorageClass = request.StorageClass,
            Tags = new Dictionary<string, string>(),
            OwnerId = request.OwnerId,
            OwnerDisplayName = request.OwnerDisplayName
        };

        await SaveBucketMetadataAsync(bucket, cancellationToken);

        // Cache the result
        await CacheBucketAsync(bucket, cancellationToken);

        return bucket;
    }

    public async Task<Bucket?> GetBucketMetadataAsync(string bucketName, CancellationToken cancellationToken = default)
    {
        var cacheKey = GetCacheKey(bucketName);

        // Try to get from cache
        if (_cache?.TryGetValue<CachedBucketMetadata>(cacheKey, out var cachedEntry) == true && cachedEntry != null)
        {
            // Validate staleness by checking if metadata JSON file has been modified
            var metadataPath = GetBucketMetadataPath(bucketName);
            if (File.Exists(metadataPath))
            {
                var currentMtime = File.GetLastWriteTimeUtc(metadataPath);
                if (currentMtime <= cachedEntry.MetadataFileLastModified)
                {
                    // Fresh cache entry
                    _logger.LogDebug("Cache hit for bucket {BucketName}", bucketName);
                    return cachedEntry.Bucket;
                }
                // Stale - file modified, fall through
                _logger.LogDebug("Stale cache entry detected for bucket {BucketName} (file mtime: {FileTime}, cache mtime: {CacheTime})",
                    bucketName, currentMtime, cachedEntry.MetadataFileLastModified);
                _cache.Remove(cacheKey);
            }
            else
            {
                // Metadata file no longer exists, remove from cache
                _logger.LogDebug("Metadata file no longer exists for cached bucket {BucketName}, removing from cache", bucketName);
                _cache.Remove(cacheKey);
            }
        }

        // Cache miss or stale entry
        _logger.LogDebug("Cache miss for bucket {BucketName}", bucketName);

        if (!await _dataStorage.BucketExistsAsync(bucketName, cancellationToken))
        {
            return null;
        }

        var creationDate = await _dataStorage.GetBucketCreationTimeAsync(bucketName, cancellationToken)
            ?? DateTime.UtcNow;

        var bucket = new Bucket
        {
            Name = bucketName,
            CreationDate = creationDate,
            Type = BucketType.GeneralPurpose,
            Tags = new Dictionary<string, string>()
        };

        // Try to load metadata if it exists
        var metadataFile = GetBucketMetadataPath(bucketName);
        if (File.Exists(metadataFile))
        {
            var metadata = await _coordinator.ReadFileAsync(metadataFile, content => Task.FromResult(JsonSerializer.Deserialize<BucketMetadata>(content)), cancellationToken);

            if (metadata != null)
            {
                bucket.Type = metadata.Type;
                bucket.StorageClass = metadata.StorageClass;
                bucket.Tags = metadata.Tags ?? new Dictionary<string, string>();
                bucket.OwnerId = metadata.OwnerId;
                bucket.OwnerDisplayName = metadata.OwnerDisplayName;
                bucket.Lifecycle = metadata.Lifecycle;
            }
        }

        // Cache the result
        await CacheBucketAsync(bucket, cancellationToken);

        return bucket;
    }

    public async Task<List<Bucket>> GetAllBucketsMetadataAsync(CancellationToken cancellationToken = default)
    {
        var bucketNames = await _dataStorage.ListBucketNamesAsync(cancellationToken);
        var buckets = new List<Bucket>();

        foreach (var bucketName in bucketNames)
        {
            var bucket = await GetBucketMetadataAsync(bucketName, cancellationToken);
            if (bucket != null)
            {
                buckets.Add(bucket);
            }
        }

        return buckets.OrderBy(b => b.Name).ToList();
    }

    public Task<bool> DeleteBucketMetadataAsync(string bucketName, CancellationToken cancellationToken = default)
    {
        // Invalidate cache
        InvalidateCache(bucketName);

        try
        {
            var metadataFile = GetBucketMetadataPath(bucketName);
            if (File.Exists(metadataFile))
            {
                return _coordinator.DeleteFileAsync(metadataFile, cancellationToken);
            }

            return Task.FromResult(true);
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "Failed to delete bucket metadata: {BucketName}", bucketName);
            return Task.FromResult(false);
        }
    }

    public async Task<Bucket?> UpdateBucketTagsAsync(string bucketName, Dictionary<string, string> tags, CancellationToken cancellationToken = default)
    {
        // Tags and lifecycle share one file: serialize the read-modify-write across replicas.
        await using var configuration = await AcquireConfigurationAsync(bucketName, cancellationToken);
        // Invalidate cache before updating
        InvalidateCache(bucketName);

        var bucket = await GetBucketMetadataAsync(bucketName, cancellationToken);
        if (bucket == null)
        {
            return null;
        }

        bucket.Tags = tags ?? new Dictionary<string, string>();
        await SaveBucketMetadataAsync(bucket, cancellationToken);

        // Cache the updated result
        await CacheBucketAsync(bucket, cancellationToken);

        return bucket;
    }

    private async Task SaveBucketMetadataAsync(Bucket bucket, CancellationToken cancellationToken = default)
    {
        try
        {
            var metadataFile = GetBucketMetadataPath(bucket.Name);
            var metadata = new BucketMetadata
            {
                Type = bucket.Type,
                StorageClass = bucket.StorageClass,
                Tags = bucket.Tags,
                OwnerId = bucket.OwnerId,
                OwnerDisplayName = bucket.OwnerDisplayName,
                Lifecycle = bucket.Lifecycle
            };

            var json = JsonSerializer.Serialize(metadata, new JsonSerializerOptions { WriteIndented = true });
            await _coordinator.WriteFileAsync(metadataFile, json, cancellationToken);
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "Failed to save metadata for bucket {BucketName}", bucket.Name);
        }
    }

    private string GetBucketMetadataPath(string bucketName)
    {
        if (_metadataMode == MetadataStorageMode.SeparateDirectory)
        {
            return Path.Combine(_metadataDirectory!, "_buckets", $"{bucketName}.json");
        }
        else
        {
            return Path.Combine(_dataDirectory, _inlineMetadataDirectoryName, "_buckets", $"{bucketName}.json");
        }
    }

    private async Task CacheBucketAsync(Bucket bucket, CancellationToken cancellationToken)
    {
        if (_cache == null)
        {
            return;
        }

        try
        {
            // Get current metadata file modification time for staleness tracking
            var metadataPath = GetBucketMetadataPath(bucket.Name);
            if (!File.Exists(metadataPath))
            {
                // Don't cache if metadata file doesn't exist
                return;
            }

            var metadataFileLastModified = File.GetLastWriteTimeUtc(metadataPath);

            var cachedEntry = new CachedBucketMetadata
            {
                Bucket = bucket,
                MetadataFileLastModified = metadataFileLastModified
            };

            var cacheKey = GetCacheKey(bucket.Name);
            var entrySize = cachedEntry.EstimateSize();

            var cacheEntryOptions = new MemoryCacheEntryOptions()
                .SetSize(entrySize);

            // Set absolute expiration if configured
            if (_cacheSettings.AbsoluteExpirationMinutes.HasValue)
            {
                cacheEntryOptions.SetAbsoluteExpiration(TimeSpan.FromMinutes(_cacheSettings.AbsoluteExpirationMinutes.Value));
            }

            // Set sliding expiration if configured
            if (_cacheSettings.SlidingExpirationMinutes.HasValue)
            {
                cacheEntryOptions.SetSlidingExpiration(TimeSpan.FromMinutes(_cacheSettings.SlidingExpirationMinutes.Value));
            }

            _cache.Set(cacheKey, cachedEntry, cacheEntryOptions);
            _logger.LogDebug("Cached bucket metadata for {BucketName} (size: {Size} bytes)", bucket.Name, entrySize);
        }
        catch (Exception ex)
        {
            // Don't fail the operation if caching fails
            _logger.LogWarning(ex, "Failed to cache bucket metadata for {BucketName}", bucket.Name);
        }

        await Task.CompletedTask;
    }

    private ValueTask<IAsyncDisposable> AcquireConfigurationAsync(string bucketName, CancellationToken cancellationToken) =>
        _coordinator.AcquireAsync(CoordinationLock.ForBucketConfiguration(bucketName), LockMode.Exclusive, cancellationToken);

    private void InvalidateCache(string bucketName)
    {
        if (_cache == null)
        {
            return;
        }

        var cacheKey = GetCacheKey(bucketName);
        _cache.Remove(cacheKey);
    }

    private static string GetCacheKey(string bucketName)
    {
        return $"bucket:{bucketName}";
    }

    public async Task<bool> UpdateBucketLifecycleAsync(string bucketName, LifecycleConfiguration? lifecycle, CancellationToken cancellationToken = default)
    {
        await using var configuration = await AcquireConfigurationAsync(bucketName, cancellationToken);
        InvalidateCache(bucketName);

        var bucket = await GetBucketMetadataAsync(bucketName, cancellationToken);
        if (bucket == null)
        {
            return false;
        }

        bucket.Lifecycle = lifecycle;
        await SaveBucketMetadataAsync(bucket, cancellationToken);
        await CacheBucketAsync(bucket, cancellationToken);
        return true;
    }
}