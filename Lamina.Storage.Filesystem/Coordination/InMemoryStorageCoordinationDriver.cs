using Lamina.Storage.Core.Coordination;
using Lamina.Storage.Core.Diagnostics;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Nito.AsyncEx;
using Lamina.Storage.Filesystem.Configuration;

namespace Lamina.Storage.Filesystem.Coordination;

public sealed class InMemoryStorageCoordinationDriver : IStorageCoordinationDriver, IAsyncDisposable
{
    private readonly Dictionary<(string Name, string? ObjectKey), Entry> _locks = new();
    private readonly FilesystemListingIndex? _index;

    public InMemoryStorageCoordinationDriver() : this(null) { }

    internal InMemoryStorageCoordinationDriver(FilesystemListingIndex? index, ILogger? listingLogger = null)
    {
        _index = index;
        ListingStrategy = index is { Enabled: true } ? new LocalListingStrategy(index, listingLogger) : null;
    }

    public IFilesystemListingStrategy? ListingStrategy { get; }

    public static InMemoryStorageCoordinationDriver CreateIndexed(IOptions<FilesystemListingIndexSettings> settings,
        FilesystemScanCoordinator scans, ILoggerFactory loggerFactory) =>
        new(new FilesystemListingIndex(settings, scans: scans), loggerFactory.CreateLogger<FilesystemObjectDataStorage>());

    public ValueTask<IAsyncDisposable> AcquireFileAsync(string filePath, FileLockOperation operation, CancellationToken cancellationToken) =>
        AcquireAsync((StorageCoordinator.NormalizePath(filePath), null), operation == FileLockOperation.Read,
            operation == FileLockOperation.Read ? "metadata_read" : "metadata_write", cancellationToken);

    public ValueTask<IAsyncDisposable> AcquireObjectPublicationAsync(string bucketName, string key, CancellationToken cancellationToken) =>
        AcquireAsync((bucketName, key), false, "publication", cancellationToken);

    private async ValueTask<IAsyncDisposable> AcquireAsync((string, string?) key, bool read, string metric, CancellationToken ct)
    {
        ct.ThrowIfCancellationRequested();
        Entry entry;
        lock (_locks)
        {
            if (!_locks.TryGetValue(key, out entry!)) _locks.Add(key, entry = new());
            entry.References++;
        }
        try
        {
            var handle = await StorageMetrics.ObserveLockAsync(metric, async () =>
                read ? await entry.Lock.ReaderLockAsync(ct) : await entry.Lock.WriterLockAsync(ct));
            if (ct.IsCancellationRequested)
            {
                handle.Dispose();
                ct.ThrowIfCancellationRequested();
            }
            return new Lease(this, key, entry, handle);
        }
        catch
        {
            Release(key, entry);
            throw;
        }
    }

    private void Release((string, string?) key, Entry entry)
    {
        lock (_locks)
            if (--entry.References == 0) _locks.Remove(key);
    }

    private sealed class Entry
    {
        internal readonly AsyncReaderWriterLock Lock = new();
        internal int References;
    }

    private sealed class Lease(InMemoryStorageCoordinationDriver owner, (string, string?) key, Entry entry, IDisposable handle)
        : IAsyncDisposable
    {
        private IDisposable? _handle = handle;
        public ValueTask DisposeAsync()
        {
            if (Interlocked.Exchange(ref _handle, null) is { } held)
            {
                held.Dispose();
                owner.Release(key, entry);
            }
            return ValueTask.CompletedTask;
        }
    }

    public ValueTask DisposeAsync() => _index?.DisposeAsync() ?? ValueTask.CompletedTask;
}
