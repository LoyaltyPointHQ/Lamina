using System.Diagnostics;
using System.Globalization;
using System.Security.Cryptography;
using System.Text;
using Lamina.Storage.Core;
using Lamina.Storage.Core.Configuration;
using Lamina.Storage.Core.Coordination;
using Lamina.Storage.Core.Diagnostics;
using Lamina.Storage.Filesystem.Configuration;
using Medallion.Threading.Redis;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using StackExchange.Redis;

namespace Lamina.Storage.Filesystem.Coordination;

public sealed class RedisStorageCoordinationDriver : IStorageCoordinationDriver, IAsyncDisposable
{
    private readonly ISharedFilesystemListingIndex? _index;
    private readonly IDatabase _database;
    private readonly RedisSettings _settings;
    private readonly string _keyRoot;
    private readonly ILogger _logger;
    private readonly ILogger _publicationLogger;
    public IFilesystemListingStrategy? ListingStrategy { get; }

    public RedisStorageCoordinationDriver(ConnectionMultiplexer redis, IOptions<RedisSettings> settings, ILoggerFactory loggerFactory)
        : this(redis, settings, loggerFactory, null) { }

    internal RedisStorageCoordinationDriver(ConnectionMultiplexer redis, IOptions<RedisSettings> settings,
        ILoggerFactory loggerFactory, ISharedFilesystemListingIndex? index)
    {
        _settings = settings.Value;
        _settings.Validate();
        _database = redis.GetDatabase(_settings.Database);
        _keyRoot = _settings.QualifyKey("lamina:lock");
        _logger = loggerFactory.CreateLogger("Lamina.Storage.Filesystem.Locking.RedisLockManager");
        _publicationLogger = loggerFactory.CreateLogger("Lamina.Storage.Filesystem.Locking.RedisObjectPublicationLock");
        _index = index;
        ListingStrategy = index == null ? null : new SharedListingStrategy(index);
    }

    /// <summary>Stops this replica's LIST builds; their leases are released, not left to expire.</summary>
    public ValueTask DisposeAsync() => _index is IAsyncDisposable index ? index.DisposeAsync() : ValueTask.CompletedTask;

    /// <param name="storage">Internal metadata directory and temporary-file names, which LIST never shows.</param>
    public static RedisStorageCoordinationDriver CreateIndexed(ConnectionMultiplexer redis, IOptions<RedisSettings> settings,
        ILoggerFactory loggerFactory, IOptions<FilesystemListingIndexSettings> listing, FilesystemScanCoordinator scans,
        FilesystemStorageSettings? storage = null) =>
        new(redis, settings, loggerFactory,
            new RedisFilesystemListingIndex(redis, settings, listing, scans, loggerFactory.CreateLogger<RedisFilesystemListingIndex>(), storage));

    public ValueTask<IAsyncDisposable> AcquireAsync(CoordinationLock target, LockMode mode, CancellationToken cancellationToken)
    {
        var read = mode == LockMode.Shared;
        // File and publication keys are unchanged, so replicas of earlier versions exclude these leases.
        return target.Kind switch
        {
            CoordinationLockKind.File => AcquireAsync(_keyRoot + ":" + target.Name, read, read ? "read" : "write", target.Name,
                target.MetricKind(mode), cancellationToken),
            CoordinationLockKind.ObjectPublication => AcquireAsync(GetObjectPublicationLockName(_keyRoot, target.Bucket!, target.Name), read,
                "object publication", null, target.MetricKind(mode), cancellationToken),
            _ => AcquireAsync(GetLockName(_keyRoot, target), read, target.MetricKind(mode).Replace('_', ' '), null,
                target.MetricKind(mode), cancellationToken)
        };
    }

    internal static string GetLockName(string prefix, CoordinationLock target) =>
        prefix + ":" + target.Kind.ToString().ToLowerInvariant() + ":" +
        Convert.ToHexString(SHA256.HashData(Encoding.UTF8.GetBytes(target.Identity)));

    internal static string GetObjectPublicationLockName(string prefix, string bucketName, string key)
    {
        var identity = bucketName.Length.ToString(CultureInfo.InvariantCulture) + ":" + bucketName + key;
        return prefix + ":object-publication:" + Convert.ToHexString(SHA256.HashData(Encoding.UTF8.GetBytes(identity)));
    }

    private async ValueTask<IAsyncDisposable> AcquireAsync(string name, bool read, string operation, string? path, string metric,
        CancellationToken ct)
    {
        ct.ThrowIfCancellationRequested();
        var distributed = new RedisDistributedReaderWriterLock(name, _database, options =>
        {
            options.Expiry(TimeSpan.FromSeconds(_settings.LockExpirySeconds));
            if (_settings.MinBusyWaitSleepTimeMs.HasValue || _settings.MaxBusyWaitSleepTimeMs.HasValue)
                options.BusyWaitSleepTime(TimeSpan.FromMilliseconds(_settings.MinBusyWaitSleepTimeMs ?? 10),
                    TimeSpan.FromMilliseconds(_settings.MaxBusyWaitSleepTimeMs ?? 800));
        });
        var started = Stopwatch.GetTimestamp();
        RedisDistributedReaderWriterLockHandle? handle;
        try
        {
            handle = await StorageMetrics.ObserveLockAsync(metric, async () => read
                ? await distributed.TryAcquireReadLockAsync(_settings.GetAcquisitionTimeout(), ct)
                : await distributed.TryAcquireWriteLockAsync(_settings.GetAcquisitionTimeout(), ct),
                error => error is RedisTimeoutException);
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested) { throw; }
        catch (Exception exception) when (path != null)
        {
            _logger.LogError(exception, "Metadata lock acquisition failed: {Operation}, {FilePath}, {LockKey}, wait {WaitMilliseconds} ms",
                operation, path, name, Stopwatch.GetElapsedTime(started).TotalMilliseconds);
            throw;
        }
        var wait = Stopwatch.GetElapsedTime(started).TotalMilliseconds;
        if (handle == null)
        {
            (path == null ? _publicationLogger : _logger).LogWarning(
                "Storage lock unavailable: {Operation}, {FilePath}, {LockKey}, wait {WaitMilliseconds} ms, configured timeout {TimeoutMilliseconds} ms",
                operation, path, name, wait, _settings.GetAcquisitionTimeout().TotalMilliseconds);
            throw new LockAcquisitionException(operation);
        }

        if (ct.IsCancellationRequested)
        {
            await handle.DisposeAsync();
            ct.ThrowIfCancellationRequested();
        }

        return path == null ? handle : new LoggedLease(handle, _logger, operation, path, name, wait);
    }

    private sealed class LoggedLease(IAsyncDisposable handle, ILogger logger, string operation, string path, string name, double wait)
        : IAsyncDisposable
    {
        private readonly long _acquired = Stopwatch.GetTimestamp();
        private IAsyncDisposable? _handle = handle;
        public async ValueTask DisposeAsync()
        {
            if (Interlocked.Exchange(ref _handle, null) is not { } held) return;
            try { await held.DisposeAsync(); }
            finally
            {
                logger.LogDebug("Metadata lock scope finished: {Operation}, {FilePath}, {LockKey}, wait {WaitMilliseconds} ms, hold/release {HoldMilliseconds} ms",
                    operation, path, name, wait, Stopwatch.GetElapsedTime(_acquired).TotalMilliseconds);
            }
        }
    }
}
