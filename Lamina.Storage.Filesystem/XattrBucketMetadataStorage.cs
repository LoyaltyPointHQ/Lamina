using Lamina.Storage.Core.Coordination;
using Lamina.Core.Models;
using Lamina.Storage.Core.Abstract;
using Lamina.Storage.Filesystem.Configuration;
using Lamina.Storage.Filesystem.Helpers;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace Lamina.Storage.Filesystem;

public class XattrBucketMetadataStorage : IBucketMetadataStorage
{
    private readonly string _dataDirectory;
    private readonly NetworkFileSystemHelper _networkHelper;
    private readonly IBucketDataStorage _dataStorage;
    private readonly XattrHelper _xattrHelper;
    private readonly ILogger<XattrBucketMetadataStorage> _logger;
    private readonly IStorageCoordinator _coordinator;

    private const string TypeAttributeName = "type";
    private const string StorageClassAttributeName = "storage-class";
    private const string TagPrefix = "tag";
    private const string OwnerIdAttributeName = "owner-id";
    private const string OwnerDisplayNameAttributeName = "owner-display-name";

    public XattrBucketMetadataStorage(
        IOptions<FilesystemStorageSettings> settingsOptions,
        NetworkFileSystemHelper networkHelper,
        IBucketDataStorage dataStorage,
        ILogger<XattrBucketMetadataStorage> logger,
        ILoggerFactory loggerFactory,
        IStorageCoordinator coordinator)
    {
        var settings = settingsOptions.Value;
        _dataDirectory = settings.DataDirectory;
        _networkHelper = networkHelper;
        _dataStorage = dataStorage;
        _logger = logger;
        _coordinator = coordinator;

        _xattrHelper = new XattrHelper(settings.XattrPrefix, loggerFactory.CreateLogger<XattrHelper>());

        if (!_xattrHelper.IsSupported)
        {
            throw new NotSupportedException("Extended attributes are not supported on this platform. Cannot use Xattr metadata storage mode.");
        }

        _networkHelper.EnsureDirectoryExists(_dataDirectory);
    }

    public async Task<Bucket?> StoreBucketMetadataAsync(string bucketName, CreateBucketRequest request, CancellationToken cancellationToken = default)
    {
        if (!await _dataStorage.BucketExistsAsync(bucketName, cancellationToken))
        {
            return null;
        }

        var bucketPath = Path.Combine(_dataDirectory, bucketName);
        if (!Directory.Exists(bucketPath))
        {
            _logger.LogError("Cannot store metadata for non-existent bucket directory: {BucketPath}", bucketPath);
            return null;
        }

        try
        {
            // Store bucket type
            var bucketType = request.Type ?? BucketType.GeneralPurpose;
            if (!_xattrHelper.SetAttribute(bucketPath, TypeAttributeName, bucketType.ToString()))
            {
                _logger.LogWarning("Failed to store type attribute for bucket {BucketName}", bucketName);
            }

            // Store storage class if provided
            if (!string.IsNullOrEmpty(request.StorageClass))
            {
                if (!_xattrHelper.SetAttribute(bucketPath, StorageClassAttributeName, request.StorageClass))
                {
                    _logger.LogWarning("Failed to store storage class attribute for bucket {BucketName}", bucketName);
                }
            }

            // Store owner information
            if (!string.IsNullOrEmpty(request.OwnerId))
            {
                if (!_xattrHelper.SetAttribute(bucketPath, OwnerIdAttributeName, request.OwnerId))
                {
                    _logger.LogWarning("Failed to store owner ID attribute for bucket {BucketName}", bucketName);
                }
            }
            if (!string.IsNullOrEmpty(request.OwnerDisplayName))
            {
                if (!_xattrHelper.SetAttribute(bucketPath, OwnerDisplayNameAttributeName, request.OwnerDisplayName))
                {
                    _logger.LogWarning("Failed to store owner display name attribute for bucket {BucketName}", bucketName);
                }
            }

            // Get directory creation time
            var dirInfo = new DirectoryInfo(bucketPath);

            return new Bucket
            {
                Name = bucketName,
                CreationDate = dirInfo.CreationTimeUtc,
                Type = bucketType,
                StorageClass = request.StorageClass,
                Tags = new Dictionary<string, string>(),
                OwnerId = request.OwnerId,
                OwnerDisplayName = request.OwnerDisplayName
            };
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "Failed to store metadata for bucket {BucketName}", bucketName);
            return null;
        }
    }

    public async Task<Bucket?> GetBucketMetadataAsync(string bucketName, CancellationToken cancellationToken = default)
    {
        if (!await _dataStorage.BucketExistsAsync(bucketName, cancellationToken))
        {
            return null;
        }

        var bucketPath = Path.Combine(_dataDirectory, bucketName);
        if (!Directory.Exists(bucketPath))
        {
            return null;
        }

        try
        {
            // Get directory creation time
            var dirInfo = new DirectoryInfo(bucketPath);

            // Get bucket type from xattr, default to GeneralPurpose
            var typeString = _xattrHelper.GetAttribute(bucketPath, TypeAttributeName);
            var bucketType = BucketType.GeneralPurpose;
            if (!string.IsNullOrEmpty(typeString) && Enum.TryParse<BucketType>(typeString, out var parsedType))
            {
                bucketType = parsedType;
            }

            // Get storage class from xattr
            var storageClass = _xattrHelper.GetAttribute(bucketPath, StorageClassAttributeName);

            // Get owner information from xattr
            var ownerId = _xattrHelper.GetAttribute(bucketPath, OwnerIdAttributeName);
            var ownerDisplayName = _xattrHelper.GetAttribute(bucketPath, OwnerDisplayNameAttributeName);

            // Get tags from xattr
            var tags = GetBucketTags(bucketPath);

            LifecycleConfiguration? lifecycle = null;
            var supplementPath = GetBucketSupplementPath(bucketName);
            if (File.Exists(supplementPath))
            {
                try
                {
                    var supplementJson = await File.ReadAllTextAsync(supplementPath, cancellationToken);
                    var supplement = System.Text.Json.JsonSerializer.Deserialize<BucketSupplement>(supplementJson);
                    lifecycle = supplement?.Lifecycle;
                }
                catch (Exception ex)
                {
                    _logger.LogWarning(ex, "Failed to read bucket supplement for {BucketName}", bucketName);
                }
            }

            return new Bucket
            {
                Name = bucketName,
                CreationDate = dirInfo.CreationTimeUtc,
                Type = bucketType,
                StorageClass = storageClass,
                Tags = tags,
                OwnerId = ownerId,
                OwnerDisplayName = ownerDisplayName,
                Lifecycle = lifecycle
            };
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "Failed to get metadata for bucket {BucketName}", bucketName);
            return null;
        }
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
        var bucketPath = Path.Combine(_dataDirectory, bucketName);
        if (!Directory.Exists(bucketPath))
        {
            return Task.FromResult(true); // Consider it success if directory doesn't exist
        }

        try
        {
            return Task.FromResult(_xattrHelper.RemoveAllAttributes(bucketPath));
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "Failed to delete metadata for bucket {BucketName}", bucketName);
            return Task.FromResult(false);
        }
    }

    public async Task<Bucket?> UpdateBucketTagsAsync(string bucketName, Dictionary<string, string> tags, CancellationToken cancellationToken = default)
    {
        // Replacing the tag set removes and re-adds attributes: serialize it across replicas.
        await using var configuration = await AcquireConfigurationAsync(bucketName, cancellationToken);
        var bucket = await GetBucketMetadataAsync(bucketName, cancellationToken);
        if (bucket == null)
        {
            return null;
        }

        var bucketPath = Path.Combine(_dataDirectory, bucketName);

        try
        {
            // Remove all existing tag attributes
            RemoveAllTagAttributes(bucketPath);

            // Store new tags
            if (tags != null)
            {
                StoreBucketTags(bucketPath, tags, bucketName);
            }

            bucket.Tags = tags ?? new Dictionary<string, string>();
            return bucket;
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "Failed to update tags for bucket {BucketName}", bucketName);
            return null;
        }
    }

    private Dictionary<string, string> GetBucketTags(string bucketPath)
    {
        var tags = new Dictionary<string, string>();

        try
        {
            var attributes = _xattrHelper.ListAttributes(bucketPath);
            var tagPrefixDot = $"{TagPrefix}.";

            foreach (var attr in attributes)
            {
                if (attr.StartsWith(tagPrefixDot))
                {
                    var tagKey = attr[tagPrefixDot.Length..];
                    var tagValue = _xattrHelper.GetAttribute(bucketPath, attr);
                    if (tagValue != null)
                    {
                        tags[tagKey] = tagValue;
                    }
                }
            }
        }
        catch (Exception ex)
        {
            _logger.LogWarning(ex, "Failed to retrieve bucket tags from {BucketPath}", bucketPath);
        }

        return tags;
    }

    private void StoreBucketTags(string bucketPath, Dictionary<string, string> tags, string bucketName)
    {
        foreach (var kvp in tags)
        {
            var attributeName = $"{TagPrefix}.{kvp.Key}";
            var success = _xattrHelper.SetAttribute(bucketPath, attributeName, kvp.Value);
            if (!success)
            {
                _logger.LogWarning("Failed to store tag attribute {AttributeName} for bucket {BucketName}",
                    attributeName, bucketName);
            }
        }
    }

    private void RemoveAllTagAttributes(string bucketPath)
    {
        try
        {
            var attributes = _xattrHelper.ListAttributes(bucketPath);
            var tagPrefixDot = $"{TagPrefix}.";

            foreach (var attr in attributes)
            {
                if (attr.StartsWith(tagPrefixDot))
                {
                    _xattrHelper.RemoveAttribute(bucketPath, attr);
                }
            }
        }
        catch (Exception ex)
        {
            _logger.LogWarning(ex, "Failed to remove tag attributes from {BucketPath}", bucketPath);
        }
    }

    public async Task<bool> UpdateBucketLifecycleAsync(string bucketName, LifecycleConfiguration? lifecycle, CancellationToken cancellationToken = default)
    {
        await using var configuration = await AcquireConfigurationAsync(bucketName, cancellationToken);
        if (!await _dataStorage.BucketExistsAsync(bucketName, cancellationToken))
        {
            return false;
        }

        var path = GetBucketSupplementPath(bucketName);
        if (lifecycle == null && !File.Exists(path)) return true;

        // Unlike the xattrs themselves, this existing sidecar is visible to the
        // scanner. Its creation and removal change the shared name index.
        var directory = Path.GetDirectoryName(path)!;
        var intent = lifecycle == null ? FilesystemMutationIntent.Ordinary : FilesystemMutationIntent.WriteMayCreateParent;
        await using var mutation = await _coordinator.BeginMutationAsync(new(bucketName, directory,
            Kind: FilesystemMutationKind.Other, Path: path, FollowsFileLink: lifecycle != null), cancellationToken, intent);
        if (!mutation.ShouldRun) return false;
        cancellationToken.ThrowIfCancellationRequested();
        if (lifecycle == null)
        {
            if (File.Exists(path))
            {
                File.Delete(path);
                mutation.MarkChanged();
            }
            return true;
        }

        if (mutation.CanCreateParent)
            await _networkHelper.EnsureDirectoryExistsAsync(directory, $"StoreLifecycle-{bucketName}", cancellationToken, mutation.MarkChanged);
        var json = System.Text.Json.JsonSerializer.Serialize(
            new BucketSupplement { Lifecycle = lifecycle },
            new System.Text.Json.JsonSerializerOptions { WriteIndented = true });
        // Atomic replacement, so a concurrent reader never sees a partially written configuration.
        // A sidecar symlink is preserved: its final target is the file that gets replaced.
        var sidecar = new FileInfo(path);
        var target = sidecar.LinkTarget != null ? sidecar.ResolveLinkTarget(returnFinalTarget: true)?.FullName ?? path : path;
        await _coordinator.WriteFileAsync(target, json, cancellationToken, createDirectory: false);
        mutation.MarkChanged();
        return true;
    }

    private ValueTask<IAsyncDisposable> AcquireConfigurationAsync(string bucketName, CancellationToken cancellationToken) =>
        _coordinator.AcquireAsync(CoordinationLock.ForBucketConfiguration(bucketName), LockMode.Exclusive, cancellationToken);

    private string GetBucketSupplementPath(string bucketName) =>
        Path.Combine(_dataDirectory, bucketName, ".lamina-bucket.json");

    private class BucketSupplement
    {
        public LifecycleConfiguration? Lifecycle { get; set; }
    }
}
