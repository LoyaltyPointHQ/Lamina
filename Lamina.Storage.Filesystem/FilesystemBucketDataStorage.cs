using Lamina.Storage.Core.Coordination;
using Lamina.Storage.Core;
using Lamina.Storage.Core.Abstract;
using Lamina.Storage.Core.Listing;
using Lamina.Storage.Filesystem.Configuration;
using Lamina.Storage.Filesystem.Helpers;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace Lamina.Storage.Filesystem;

public class FilesystemBucketDataStorage : IBucketDataStorage
{
    private readonly string _dataDirectory;
    private readonly IStorageCoordinator _coordinator;
    private readonly string _inlineMetadataDirectoryName;
    private readonly MetadataStorageMode _metadataMode;
    private readonly NetworkFileSystemHelper _networkHelper;
    private readonly ILogger<FilesystemBucketDataStorage> _logger;

    public FilesystemBucketDataStorage(
        IOptions<FilesystemStorageSettings> settingsOptions,
        NetworkFileSystemHelper networkHelper,
        ILogger<FilesystemBucketDataStorage> logger, IStorageCoordinator coordinator)
    {
        var settings = settingsOptions.Value;
        _coordinator = coordinator;
        _dataDirectory = settings.DataDirectory;
        _inlineMetadataDirectoryName = settings.InlineMetadataDirectoryName;
        _metadataMode = settings.MetadataMode;
        _networkHelper = networkHelper;
        _logger = logger;

        _networkHelper.EnsureDirectoryExists(_dataDirectory);
    }

    public async Task<bool> CreateBucketAsync(string bucketName, CancellationToken cancellationToken = default)
    {
        try
        {
            // Don't allow creating buckets with the metadata directory name
            if (_metadataMode == MetadataStorageMode.Inline && bucketName == _inlineMetadataDirectoryName)
            {
                return false;
            }

            var bucketPath = Path.Combine(_dataDirectory, bucketName);

            if (Directory.Exists(bucketPath))
            {
                return false;
            }

            await using var mutation = await _coordinator.BeginMutationAsync(new(bucketName, bucketPath, Kind: FilesystemMutationKind.BucketCreated,
                Path: bucketPath), cancellationToken);
            if (!mutation.ShouldRun) return false;
            await _networkHelper.EnsureDirectoryExistsAsync(bucketPath, $"CreateBucket-{bucketName}", cancellationToken);
            mutation.MarkChanged();
            return true;
        }
        catch (StorageOverloadedException) { throw; }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested) { throw; }
        catch (Exception ex)
        {
            _logger.LogError(ex, "Failed to create bucket directory: {BucketName}", bucketName);
            return false;
        }
    }

    public async Task<DeleteBucketResult> DeleteBucketAsync(string bucketName, bool force = false, CancellationToken cancellationToken = default)
    {
        try
        {
            var bucketPath = Path.Combine(_dataDirectory, bucketName);

            if (!Directory.Exists(bucketPath))
            {
                return DeleteBucketResult.NotFound;
            }

            await using var mutation = await _coordinator.BeginMutationAsync(new(bucketName, bucketPath, Kind: FilesystemMutationKind.BucketDeleted,
                Path: bucketPath), cancellationToken);
            if (!mutation.ShouldRun) throw new StorageOverloadedException("Bucket deletion was not admitted.");
            cancellationToken.ThrowIfCancellationRequested();
            if (force)
            {
                Directory.Delete(bucketPath, recursive: true);
            }
            else if (!await _networkHelper.DeleteDirectoryTreeIfEmptyAsync(bucketPath, cancellationToken))
            {
                return DeleteBucketResult.NotEmpty;
            }

            mutation.MarkChanged();
            return DeleteBucketResult.Success;
        }
        catch (OperationCanceledException)
        {
            throw;
        }
        catch (StorageOverloadedException) { throw; }
        catch (Exception ex)
        {
            _logger.LogError(ex, "Failed to delete bucket directory: {BucketName}", bucketName);
            return DeleteBucketResult.NotFound;
        }
    }

    public Task<bool> BucketExistsAsync(string bucketName, CancellationToken cancellationToken = default)
    {
        // Don't allow bucket names that match the metadata directory
        if (_metadataMode == MetadataStorageMode.Inline && bucketName == _inlineMetadataDirectoryName)
        {
            return Task.FromResult(false);
        }

        var bucketPath = Path.Combine(_dataDirectory, bucketName);
        return Task.FromResult(Directory.Exists(bucketPath));
    }

    public Task<DateTime?> GetBucketCreationTimeAsync(string bucketName, CancellationToken cancellationToken = default)
    {
        if (_metadataMode == MetadataStorageMode.Inline && bucketName == _inlineMetadataDirectoryName)
        {
            return Task.FromResult<DateTime?>(null);
        }

        var bucketPath = Path.Combine(_dataDirectory, bucketName);
        if (!Directory.Exists(bucketPath))
        {
            return Task.FromResult<DateTime?>(null);
        }

        return Task.FromResult<DateTime?>(new DirectoryInfo(bucketPath).CreationTimeUtc);
    }

    public Task<List<string>> ListBucketNamesAsync(CancellationToken cancellationToken = default)
    {
        try
        {
            if (!Directory.Exists(_dataDirectory))
            {
                return Task.FromResult(new List<string>());
            }

            var buckets = Directory.GetDirectories(_dataDirectory)
                .Select(Path.GetFileName)
                .Where(name => !string.IsNullOrEmpty(name))
                // Filter out metadata directory in inline mode
                .Where(name => _metadataMode != MetadataStorageMode.Inline || name != _inlineMetadataDirectoryName)
                // Background task leases live beside the buckets
                .Where(name => name != Coordination.StorageBackgroundLeadership.DirectoryName)
                .Select(name => name!)
                .OrderBy(name => name)
                .ToList();

            return Task.FromResult(buckets);
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "Failed to list bucket directories");
            return Task.FromResult(new List<string>());
        }
    }
}
