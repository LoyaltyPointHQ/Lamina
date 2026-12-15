using Lamina.Storage.Filesystem.Tests;

namespace Lamina.Coordination.Cluster.Tests;

public sealed class ClusterDriverContractTests(TestClusterFixture fixture) : IClassFixture<TestClusterFixture>
{
    private TestCluster Cluster => fixture.Cluster;

    [Fact] public Task ExclusiveExcludesExclusive() => DriverContract.ExclusiveExcludesExclusive(Cluster.Driver(0), Cluster.Driver(1));
    [Fact] public Task SharedCoexistsWithShared() => DriverContract.SharedCoexistsWithShared(Cluster.Driver(0), Cluster.Driver(1));
    [Fact] public Task SharedAndExclusiveExcludeEachOther() => DriverContract.SharedAndExclusiveExcludeEachOther(Cluster.Driver(0), Cluster.Driver(1));
    [Fact] public Task DistinctLocksAreIndependent() => DriverContract.DistinctLocksAreIndependent(Cluster.Driver(0), Cluster.Driver(1));
    [Fact] public Task CancellationStopsAWaitingAcquisition() => DriverContract.CancellationStopsAWaitingAcquisition(Cluster.Driver(0), Cluster.Driver(1));
    [Fact] public Task DisposingTwiceReleasesOnce() => DriverContract.DisposingTwiceReleasesOnce(Cluster.Driver(0), Cluster.Driver(1));

    [Fact]
    public Task TimeoutRaisesLockAcquisitionException() =>
        DriverContract.TimeoutRaisesLockAcquisitionException(Cluster.Driver(0), Cluster.Driver(1, TimeSpan.FromMilliseconds(300)));

    [Fact]
    public async Task ALeaseOutlivesItsTtlWhileItIsRenewed()
    {
        var target = Keys.Objects(1)[0] with { Name = "renewed" };
        await using var held = await Cluster.Driver(0).AcquireAsync(target, Storage.Core.Coordination.LockMode.Exclusive, CancellationToken.None);
        await Task.Delay(TimeSpan.FromSeconds(5)); // Longer than the 3 s lease.
        Assert.Null(await Cluster.Driver(1).TryAcquireAsync(target, Storage.Core.Coordination.LockMode.Exclusive, CancellationToken.None));
    }
}
