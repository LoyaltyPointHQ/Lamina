using Lamina.Storage.Core.Coordination;

namespace Lamina.Coordination.Cluster.Leadership;

/// <summary>
/// Leadership from the replicas' cluster: an exclusive lock per task, tried without waiting and renewed
/// like any lock; a new shard owner honours it through its grace period.
/// </summary>
public sealed class ClusterBackgroundLeadership : IBackgroundLeadership
{
    private readonly Lazy<ClusterStorageCoordinationDriver> _driver;

    public ClusterBackgroundLeadership(ClusterStorageCoordinationDriver driver) : this(() => driver) { }

    /// <param name="driver">Resolved on first use: the driver waits for the cluster node, which starts with the host.</param>
    public ClusterBackgroundLeadership(Func<ClusterStorageCoordinationDriver> driver) => _driver = new(driver);

    public async ValueTask<ILeadershipLease?> TryAcquireAsync(string task, CancellationToken cancellationToken)
    {
        var lease = await _driver.Value.TryAcquireAsync(CoordinationLock.ForBackgroundTask(task), LockMode.Exclusive, cancellationToken);
        return lease is ClusterStorageCoordinationDriver.IClusterLease clusterLease ? new Leadership(clusterLease) : null;
    }

    private sealed class Leadership(ClusterStorageCoordinationDriver.IClusterLease lease) : ILeadershipLease
    {
        public CancellationToken Lost => lease.Lost;
        public ValueTask DisposeAsync() => lease.DisposeAsync();
    }
}
