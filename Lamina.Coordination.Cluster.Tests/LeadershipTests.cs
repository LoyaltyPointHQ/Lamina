using k8s.LeaderElection;
using Lamina.Coordination.Cluster.Leadership;
using Lamina.Storage.Core.Coordination;
using Microsoft.Extensions.Time.Testing;

namespace Lamina.Coordination.Cluster.Tests;

public sealed class KubernetesBackgroundLeadershipTests
{
    private readonly FakeTimeProvider _clock = new(DateTimeOffset.UtcNow);
    private readonly Dictionary<string, FakeLease> _leases = new();

    private KubernetesBackgroundLeadership Replica(string identity, TimeSpan? renewInterval = null) =>
        new(task => new FakeLock(_leases, task, identity), TimeSpan.FromSeconds(15), renewInterval, _clock);

    [Fact]
    public async Task OnlyOneReplicaLeadsATaskUntilItReleasesIt()
    {
        var lease = await Replica("pod-a").TryAcquireAsync("cleanup", CancellationToken.None);
        Assert.NotNull(lease);
        Assert.Null(await Replica("pod-b").TryAcquireAsync("cleanup", CancellationToken.None));
        await using (var other = await Replica("pod-b").TryAcquireAsync("lifecycle", CancellationToken.None)) Assert.NotNull(other);

        await lease.DisposeAsync();
        await using var taken = await Replica("pod-b").TryAcquireAsync("cleanup", CancellationToken.None);
        Assert.NotNull(taken);
    }

    [Fact]
    public async Task AnExpiredLeaseIsTakenOverAndItsHolderLearnsItLostLeadership()
    {
        // The holder stalls past its lease duration before renewing.
        await using var stalled = await Replica("pod-a", TimeSpan.FromSeconds(20)).TryAcquireAsync("task", CancellationToken.None);
        Assert.NotNull(stalled);
        _clock.Advance(TimeSpan.FromSeconds(16));

        await using var successor = await Replica("pod-b").TryAcquireAsync("task", CancellationToken.None);
        Assert.NotNull(successor);
        Assert.Equal("pod-b", _leases["task"].Record.HolderIdentity);
        // The stalled holder's renewal finds another holder.
        _clock.Advance(TimeSpan.FromSeconds(5));
        Assert.True(stalled.Lost.WaitHandle.WaitOne(TimeSpan.FromSeconds(5)));
    }

    private sealed class FakeLease(LeaderElectionRecord record)
    {
        public LeaderElectionRecord Record = record;
        public int Version;
    }

    /// <summary>Optimistic concurrency like the API server: an update based on a stale read fails.</summary>
    private sealed class FakeLock(Dictionary<string, FakeLease> leases, string name, string identity) : ILock
    {
        private int _readVersion = -1;

        public string Identity => identity;
        public string Describe() => name;

        public Task<LeaderElectionRecord> GetAsync(CancellationToken cancellationToken = default)
        {
            lock (leases)
            {
                if (!leases.TryGetValue(name, out var lease))
                    throw new k8s.Autorest.HttpOperationException { Response = new k8s.Autorest.HttpResponseMessageWrapper(
                        new HttpResponseMessage(System.Net.HttpStatusCode.NotFound), "") };
                _readVersion = lease.Version;
                return Task.FromResult(Copy(lease.Record));
            }
        }

        public Task<bool> CreateAsync(LeaderElectionRecord record, CancellationToken cancellationToken = default)
        {
            lock (leases)
            {
                if (!leases.TryAdd(name, new FakeLease(Copy(record)))) return Task.FromResult(false);
                _readVersion = 0;
                return Task.FromResult(true);
            }
        }

        public Task<bool> UpdateAsync(LeaderElectionRecord record, CancellationToken cancellationToken = default)
        {
            lock (leases)
            {
                if (!leases.TryGetValue(name, out var lease) || lease.Version != _readVersion) return Task.FromResult(false);
                lease.Record = Copy(record);
                _readVersion = ++lease.Version;
                return Task.FromResult(true);
            }
        }

        private static LeaderElectionRecord Copy(LeaderElectionRecord record) => new()
        {
            HolderIdentity = record.HolderIdentity, LeaseDurationSeconds = record.LeaseDurationSeconds,
            AcquireTime = record.AcquireTime, RenewTime = record.RenewTime, LeaderTransitions = record.LeaderTransitions
        };
    }
}

public sealed class ClusterBackgroundLeadershipTests
{
    [Fact]
    public async Task OnlyOneReplicaLeadsATaskAndAnotherTakesOverWhenItsNodeFails()
    {
        await using var cluster = await TestCluster.StartAsync(3);
        var first = new ClusterBackgroundLeadership(cluster.Driver(0));
        var second = new ClusterBackgroundLeadership(cluster.Driver(1));

        // A new shard grants nothing during its grace period: leadership is simply tried again later.
        await using var lease = await EventuallyAsync(first);
        Assert.Null(await second.TryAcquireAsync("cleanup", CancellationToken.None));

        await cluster.Nodes[0].System.Terminate();
        await (await EventuallyAsync(second)).DisposeAsync();
    }

    private static async Task<ILeadershipLease> EventuallyAsync(IBackgroundLeadership leadership)
    {
        var deadline = DateTime.UtcNow.AddSeconds(30);
        while (true)
        {
            if (await leadership.TryAcquireAsync("cleanup", CancellationToken.None) is { } lease) return lease;
            Assert.True(DateTime.UtcNow < deadline, "Leadership was never granted.");
            await Task.Delay(250);
        }
    }
}
