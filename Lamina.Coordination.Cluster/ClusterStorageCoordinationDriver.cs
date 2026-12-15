using System.Diagnostics;
using System.Diagnostics.Metrics;
using System.Security.Cryptography;
using System.Text;
using Akka.Actor;
using Lamina.Coordination.Cluster.Locks;
using Lamina.Storage.Core;
using Lamina.Storage.Core.Coordination;
using Lamina.Storage.Core.Diagnostics;
using Lamina.Storage.Core.Listing;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;

namespace Lamina.Coordination.Cluster;

/// <summary>Locks held by lock entities sharded across the replicas' cluster (no external store).</summary>
public sealed class ClusterStorageCoordinationDriver : IStorageCoordinationDriver
{
    private static readonly Meter Meter = new("Lamina.Coordination.Cluster");
    private static readonly Counter<long> LostLeases = Meter.CreateCounter<long>("coordination.lock.lost",
        description: "Leases that could not be renewed and may have been granted to another holder.");

    private readonly ClusterNode _node;
    private readonly ILogger _logger;
    private readonly TimeSpan _acquisitionTimeout;

    public ClusterStorageCoordinationDriver(ClusterNode node, ILogger<ClusterStorageCoordinationDriver>? logger = null,
        TimeSpan? acquisitionTimeout = null, IFilesystemListingStrategy? listingStrategy = null)
    {
        _node = node;
        _logger = (ILogger?)logger ?? NullLogger.Instance;
        _acquisitionTimeout = acquisitionTimeout ?? node.Settings.AcquisitionTimeout;
        ListingStrategy = listingStrategy;
    }

    public IFilesystemListingStrategy? ListingStrategy { get; }

    public ValueTask<IAsyncDisposable> AcquireAsync(CoordinationLock target, LockMode mode, CancellationToken cancellationToken) =>
        AcquireAsync(target, mode, _acquisitionTimeout, cancellationToken);

    /// <summary>A lease if it is available at once (no waiting), otherwise null.</summary>
    public async ValueTask<IAsyncDisposable?> TryAcquireAsync(CoordinationLock target, LockMode mode, CancellationToken cancellationToken)
    {
        try { return await AcquireAsync(target, mode, TimeSpan.Zero, cancellationToken); }
        catch (LockAcquisitionException) { return null; }
    }

    private async ValueTask<IAsyncDisposable> AcquireAsync(CoordinationLock target, LockMode mode, TimeSpan wait,
        CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        var entityId = EntityId(target);
        var token = Guid.NewGuid().ToString("N");
        var started = Stopwatch.GetTimestamp();
        var lease = await StorageMetrics.ObserveLockAsync(target.MetricKind(mode), async () =>
        {
            try
            {
                // The entity answers within the wait; the margin covers delivery to its node.
                var reply = await _node.LockRegion.Ask<object>(new AcquireLock(entityId, token, mode, (long)wait.TotalMilliseconds),
                    wait + TimeSpan.FromSeconds(5), cancellationToken);
                return reply is LockGranted ? new Lease(this, entityId, token, mode) : null;
            }
            catch (Exception ex) when (ex is AskTimeoutException or OperationCanceledException)
            {
                // A grant may still be on its way: make sure it does not outlive this request.
                _node.LockRegion.Tell(new ReleaseLock(entityId, token));
                if (ex is OperationCanceledException) throw;
                return null;
            }
        });
        if (lease != null) return lease;
        _logger.LogWarning("Cluster lock unavailable: {LockKind}, {Mode}, wait {WaitMilliseconds} ms",
            target.Kind, mode, Stopwatch.GetElapsedTime(started).TotalMilliseconds);
        throw new LockAcquisitionException(target.MetricKind(mode).Replace('_', ' '));
    }

    internal static string EntityId(CoordinationLock target) =>
        Convert.ToHexString(SHA256.HashData(Encoding.UTF8.GetBytes(target.Identity)));

    /// <summary>A cluster lease, which reports its loss.</summary>
    internal interface IClusterLease : IAsyncDisposable
    {
        CancellationToken Lost { get; }
    }

    private sealed class Lease : IClusterLease
    {
        private readonly ClusterStorageCoordinationDriver _owner;
        private readonly string _entityId;
        private readonly string _token;
        private readonly LockMode _mode;
        private readonly CancellationTokenSource _stop = new();
        private readonly CancellationTokenSource _lost = new();
        private readonly Task _renewal;
        private int _disposed;

        public Lease(ClusterStorageCoordinationDriver owner, string entityId, string token, LockMode mode)
        {
            _owner = owner;
            _entityId = entityId;
            _token = token;
            _mode = mode;
            _renewal = RenewAsync();
        }

        public CancellationToken Lost => _lost.Token;

        private async Task RenewAsync()
        {
            var settings = _owner._node.Settings;
            var lastConfirmed = Stopwatch.GetTimestamp();
            var reportedOverdue = false;
            try
            {
                while (true)
                {
                    await Task.Delay(settings.RenewInterval, _stop.Token);
                    try
                    {
                        var renewal = await _owner._node.LockRegion.Ask<LockRenewal>(new RenewLock(_entityId, _token, _mode),
                            settings.RenewInterval, _stop.Token);
                        if (!renewal.Held)
                        {
                            // The entity is reachable, past its grace period and does not know this lease.
                            LostLeases.Add(1);
                            _owner._logger.LogError("Cluster lock lease {Token} was lost; another replica may hold the lock", _token);
                            await _lost.CancelAsync();
                            return;
                        }
                        lastConfirmed = Stopwatch.GetTimestamp();
                        reportedOverdue = false;
                    }
                    catch (AskTimeoutException)
                    {
                        // The entity's node may be gone. Keep renewing: the shard's next incarnation
                        // accepts this lease back during its grace period.
                        if (!reportedOverdue && Stopwatch.GetElapsedTime(lastConfirmed) >= settings.Lease)
                        {
                            reportedOverdue = true;
                            _owner._logger.LogWarning("Cluster lock lease {Token} has not been confirmed for {Lease}", _token, settings.Lease);
                        }
                    }
                }
            }
            catch (OperationCanceledException) when (_stop.IsCancellationRequested) { }
        }

        public async ValueTask DisposeAsync()
        {
            if (Interlocked.Exchange(ref _disposed, 1) != 0) return;
            await _stop.CancelAsync();
            await _renewal;
            _stop.Dispose();
            _lost.Dispose();
            try
            {
                await _owner._node.LockRegion.Ask<LockReleased>(new ReleaseLock(_entityId, _token), TimeSpan.FromSeconds(5));
            }
            catch (AskTimeoutException)
            {
                _owner._logger.LogDebug("Cluster lock release {Token} was not confirmed; the lease will expire", _token);
            }
        }
    }
}
