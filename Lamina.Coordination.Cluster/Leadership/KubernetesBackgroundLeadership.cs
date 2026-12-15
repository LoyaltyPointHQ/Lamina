using System.Net;
using k8s.Autorest;
using k8s.LeaderElection;
using Lamina.Storage.Core.Coordination;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;

namespace Lamina.Coordination.Cluster.Leadership;

/// <summary>
/// One Kubernetes Lease per background task, held with the API server's optimistic concurrency:
/// created when absent, taken over once not renewed within its duration, renewed by its holder.
/// </summary>
public sealed class KubernetesBackgroundLeadership : IBackgroundLeadership
{
    private readonly Func<string, ILock> _lockFor;
    private readonly TimeSpan _duration;
    private readonly TimeSpan _renewInterval;
    private readonly TimeProvider _clock;
    private readonly ILogger _logger;

    public KubernetesBackgroundLeadership(Func<string, ILock> lockFor, TimeSpan leaseDuration, TimeSpan? renewInterval = null,
        TimeProvider? clock = null, ILogger<KubernetesBackgroundLeadership>? logger = null)
    {
        if (leaseDuration < TimeSpan.FromSeconds(1)) throw new ArgumentOutOfRangeException(nameof(leaseDuration));
        _lockFor = lockFor;
        _duration = leaseDuration;
        _renewInterval = renewInterval ?? leaseDuration / 3;
        _clock = clock ?? TimeProvider.System;
        _logger = (ILogger?)logger ?? NullLogger.Instance;
    }

    public async ValueTask<ILeadershipLease?> TryAcquireAsync(string task, CancellationToken cancellationToken)
    {
        var resource = _lockFor(task);
        var now = _clock.GetUtcNow().UtcDateTime;
        var current = await ReadAsync(resource, cancellationToken);
        var record = new LeaderElectionRecord
        {
            HolderIdentity = resource.Identity,
            LeaseDurationSeconds = (int)Math.Ceiling(_duration.TotalSeconds),
            AcquireTime = now,
            RenewTime = now,
            LeaderTransitions = current?.LeaderTransitions ?? 0
        };
        bool acquired;
        if (current == null) acquired = await resource.CreateAsync(record, cancellationToken);
        else if (current.HolderIdentity == resource.Identity)
            acquired = await resource.UpdateAsync(Copy(record, acquireTime: current.AcquireTime), cancellationToken);
        else if (string.IsNullOrEmpty(current.HolderIdentity) || Expired(current, now))
            acquired = await resource.UpdateAsync(Copy(record, transitions: current.LeaderTransitions + 1), cancellationToken);
        else return null;
        return acquired ? new Lease(this, resource, record) : null;
    }

    private static LeaderElectionRecord Copy(LeaderElectionRecord record, string? holder = null, DateTime? acquireTime = null,
        DateTime? renewTime = null, int? transitions = null) => new()
    {
        HolderIdentity = holder ?? record.HolderIdentity,
        LeaseDurationSeconds = record.LeaseDurationSeconds,
        AcquireTime = acquireTime ?? record.AcquireTime,
        RenewTime = renewTime ?? record.RenewTime,
        LeaderTransitions = transitions ?? record.LeaderTransitions
    };

    private static bool Expired(LeaderElectionRecord record, DateTime now) =>
        record.RenewTime is not { } renewed || renewed.AddSeconds(record.LeaseDurationSeconds) < now;

    private static async Task<LeaderElectionRecord?> ReadAsync(ILock resource, CancellationToken cancellationToken)
    {
        try { return await resource.GetAsync(cancellationToken); }
        catch (HttpOperationException ex) when (ex.Response?.StatusCode == HttpStatusCode.NotFound) { return null; }
    }

    private sealed class Lease : ILeadershipLease
    {
        private readonly KubernetesBackgroundLeadership _owner;
        private readonly ILock _resource;
        private readonly LeaderElectionRecord _record;
        private readonly CancellationTokenSource _lost = new();
        private readonly CancellationTokenSource _stop = new();
        private readonly Task _renewal;
        private int _disposed;

        public Lease(KubernetesBackgroundLeadership owner, ILock resource, LeaderElectionRecord record)
        {
            _owner = owner;
            _resource = resource;
            _record = record;
            _renewal = RenewAsync();
        }

        public CancellationToken Lost => _lost.Token;

        private async Task RenewAsync()
        {
            try
            {
                while (true)
                {
                    await Task.Delay(_owner._renewInterval, _owner._clock, _stop.Token);
                    try
                    {
                        var current = await ReadAsync(_resource, _stop.Token);
                        if (current?.HolderIdentity != _resource.Identity
                            || !await _resource.UpdateAsync(Copy(_record, renewTime: _owner._clock.GetUtcNow().UtcDateTime,
                                transitions: current.LeaderTransitions), _stop.Token))
                        {
                            _owner._logger.LogWarning("Kubernetes lease {Lease} is held by another replica now", _resource.Describe());
                            await _lost.CancelAsync();
                            return;
                        }
                    }
                    catch (HttpOperationException ex)
                    {
                        _owner._logger.LogWarning(ex, "Could not renew Kubernetes lease {Lease}", _resource.Describe());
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
            if (!_lost.IsCancellationRequested)
            {
                try
                {
                    var current = await ReadAsync(_resource, CancellationToken.None);
                    if (current?.HolderIdentity == _resource.Identity)
                        await _resource.UpdateAsync(Copy(current, holder: string.Empty), CancellationToken.None);
                }
                catch (HttpOperationException ex)
                {
                    _owner._logger.LogDebug(ex, "Could not release Kubernetes lease {Lease}; it will expire", _resource.Describe());
                }
            }
            _stop.Dispose();
            _lost.Dispose();
        }
    }
}
