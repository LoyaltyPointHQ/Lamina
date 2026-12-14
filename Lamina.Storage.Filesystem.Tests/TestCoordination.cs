using Lamina.Storage.Core.Coordination;
using Lamina.Storage.Core.Listing;
using Lamina.Storage.Filesystem.Coordination;
using Lamina.Storage.Filesystem.Configuration;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using StackExchange.Redis;
using Lamina.Storage.Core.Configuration;

namespace Lamina.Storage.Filesystem.Tests;

internal static class TestCoordination
{
    internal static StorageCoordinator Local(FilesystemListingIndex? index = null, FilesystemScanCoordinator? scans = null) =>
        new(() => new InMemoryStorageCoordinationDriver(index),
            scans ?? new FilesystemScanCoordinator(Options.Create(new FilesystemScanSettings())), listingEnabled: index != null);

    internal static StorageCoordinator Redis(ConnectionMultiplexer redis, IOptions<RedisSettings> settings) =>
        new(() => new RedisStorageCoordinationDriver(redis, settings, NullLoggerFactory.Instance));

    internal static StorageCoordinator Shared(ISharedFilesystemListingIndex index) =>
        new(() => new IndexedDriver(index), new FilesystemScanCoordinator(Options.Create(new FilesystemScanSettings())), listingEnabled: true);

    private sealed class IndexedDriver(ISharedFilesystemListingIndex index) : IStorageCoordinationDriver
    {
        private readonly InMemoryStorageCoordinationDriver _inner = new();
        public IFilesystemListingStrategy ListingStrategy { get; } = new SharedListingStrategy(index);
        public ValueTask<IAsyncDisposable> AcquireFileAsync(string path, FileLockOperation operation, CancellationToken ct) =>
            _inner.AcquireFileAsync(path, operation, ct);
        public ValueTask<IAsyncDisposable> AcquireObjectPublicationAsync(string bucket, string key, CancellationToken ct) =>
            _inner.AcquireObjectPublicationAsync(bucket, key, ct);
    }
}

internal abstract class TestCoordinator(FilesystemScanCoordinator? scans = null) : IStorageCoordinator
{
    protected StorageCoordinator Inner { get; } = TestCoordination.Local(scans: scans);
    public bool IsScanSaturated => Inner.IsScanSaturated;
    public virtual ValueTask<IDisposable> AcquireScanAsync(CancellationToken ct = default, bool background = false) => Inner.AcquireScanAsync(ct, background);
    public ValueTask<IAsyncDisposable> AcquireObjectPublicationAsync(string bucket, string key, CancellationToken ct = default) =>
        Inner.AcquireObjectPublicationAsync(bucket, key, ct);
    public ValueTask<IFilesystemMutationScope> BeginMutationAsync(FilesystemMutation mutation, CancellationToken ct = default,
        FilesystemMutationIntent intent = FilesystemMutationIntent.Ordinary) => Inner.BeginMutationAsync(mutation, ct, intent);
    public Task<Dictionary<string, T>> ReadBatchAsync<T>(IEnumerable<string> keys, Func<string, CancellationToken, Task<T>> read,
        CancellationToken ct = default) => Inner.ReadBatchAsync(keys, read, ct);
    public Task<ListingCandidates> ListAsync(string bucket, string bucketPath, ListingQuery query,
        FilesystemListingScan scan, Func<ListingEntry, bool> exists, CancellationToken ct = default, bool targetsInternalRoot = false) =>
        Inner.ListAsync(bucket, bucketPath, query, scan, exists, ct, targetsInternalRoot);
    public virtual Task<T?> ReadFileAsync<T>(string path, Func<string, Task<T>> operation, CancellationToken ct = default) =>
        Inner.ReadFileAsync(path, operation, ct);
    public virtual Task WriteFileAsync(string path, string content, CancellationToken ct = default, bool createDirectory = true) =>
        Inner.WriteFileAsync(path, content, ct, createDirectory);
    public virtual Task<bool> UpdateFileAsync(string path, Func<string?, Task<string?>> transform, CancellationToken ct = default,
        bool createDirectory = true) => Inner.UpdateFileAsync(path, transform, ct, createDirectory);
    public virtual Task<bool> DeleteFileAsync(string path, CancellationToken ct = default) => Inner.DeleteFileAsync(path, ct);
}
