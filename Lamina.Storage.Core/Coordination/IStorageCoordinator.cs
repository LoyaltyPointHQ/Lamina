using Lamina.Storage.Core.Listing;

namespace Lamina.Storage.Core.Coordination;

/// <summary>Coordinates filesystem work and logical object publication without exposing a backend.</summary>
public interface IStorageCoordinator
{
    Task<T?> ReadFileAsync<T>(string filePath, Func<string, Task<T>> readOperation, CancellationToken cancellationToken = default);
    Task WriteFileAsync(string filePath, string content, CancellationToken cancellationToken = default, bool createDirectory = true);
    Task<bool> UpdateFileAsync(string filePath, Func<string?, Task<string?>> transform, CancellationToken cancellationToken = default,
        bool createDirectory = true);
    Task<bool> DeleteFileAsync(string filePath, CancellationToken cancellationToken = default);
    /// <summary>Exclusive lease on a logical object (see <see cref="CoordinationLock.ForObjectPublication"/>).</summary>
    ValueTask<IAsyncDisposable> AcquireObjectPublicationAsync(string bucketName, string key, CancellationToken cancellationToken = default);
    /// <summary>Lease on any named lock; see <see cref="IStorageCoordinationDriver.AcquireAsync"/>.</summary>
    ValueTask<IAsyncDisposable> AcquireAsync(CoordinationLock target, LockMode mode, CancellationToken cancellationToken = default);

    Task<ListingCandidates> ListAsync(string bucket, string bucketPath, ListingQuery query, FilesystemListingScan scan,
        Func<ListingEntry, bool> exists, CancellationToken cancellationToken = default, bool targetsInternalRoot = false);
    ValueTask<IFilesystemMutationScope> BeginMutationAsync(FilesystemMutation mutation, CancellationToken cancellationToken = default,
        FilesystemMutationIntent intent = FilesystemMutationIntent.Ordinary);

    bool IsScanSaturated { get; }
    ValueTask<IDisposable> AcquireScanAsync(CancellationToken cancellationToken = default, bool background = false);
    Task<Dictionary<string, T>> ReadBatchAsync<T>(IEnumerable<string> keys, Func<string, CancellationToken, Task<T>> read,
        CancellationToken cancellationToken = default);
}
