using Lamina.Storage.Core.Coordination;
using Lamina.Storage.Core.Diagnostics;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Nito.AsyncEx;
using Lamina.Storage.Filesystem.Configuration;

namespace Lamina.Storage.Filesystem.Coordination;

public sealed class InMemoryStorageCoordinationDriver : IStorageCoordinationDriver, IAsyncDisposable
{
    private readonly Dictionary<CoordinationLock, Entry> _locks = new();
    private readonly FilesystemListingIndex? _index;

    public InMemoryStorageCoordinationDriver() : this(null) { }

    internal InMemoryStorageCoordinationDriver(FilesystemListingIndex? index, ILogger? listingLogger = null)
    {
        _index = index;
        ListingStrategy = index is { Enabled: true } ? new LocalListingStrategy(index, listingLogger) : null;
    }

    public IFilesystemListingStrategy? ListingStrategy { get; }

    public static InMemoryStorageCoordinationDriver CreateIndexed(IOptions<FilesystemListingIndexSettings> settings,
        FilesystemScanCoordinator scans, ILoggerFactory loggerFactory, FilesystemStorageSettings? storage = null) =>
        new(new FilesystemListingIndex(settings, scans: scans, storage: storage), loggerFactory.CreateLogger<FilesystemObjectDataStorage>());

    public async ValueTask<IAsyncDisposable> AcquireAsync(CoordinationLock key, LockMode mode, CancellationToken ct)
    {
        var read = mode == LockMode.Shared;
        var metric = key.MetricKind(mode);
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

    private void Release(CoordinationLock key, Entry entry)
    {
        lock (_locks)
            if (--entry.References == 0) _locks.Remove(key);
    }

    private sealed class Entry
    {
        internal readonly AsyncReaderWriterLock Lock = new();
        internal int References;
    }

    private sealed class Lease(InMemoryStorageCoordinationDriver owner, CoordinationLock key, Entry entry, IDisposable handle)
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
