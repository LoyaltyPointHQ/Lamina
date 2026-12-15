using Lamina.Storage.Core.Coordination;

namespace Lamina.Coordination.Cluster.Tests;

/// <summary>A lock stays exclusive when the node hosting its entity leaves or fails.</summary>
public sealed class ClusterFailoverTests
{
    [Fact]
    public Task HoldersKeepTheirLocksWhenAShardOwnerLeaves() => RunAsync(async cluster => await cluster.Nodes[2].DisposeAsync());

    [Fact]
    public Task HoldersKeepTheirLocksWhenAShardOwnerFails() => RunAsync(async cluster => await cluster.Nodes[2].System.Terminate());

    private static async Task RunAsync(Func<TestCluster, Task> loseNode)
    {
        await using var cluster = await TestCluster.StartAsync(3);
        var holder = cluster.Driver(0);
        var contender = cluster.Driver(1);
        var keys = Keys.Objects(30);
        var leases = new List<IAsyncDisposable>();
        foreach (var key in keys) leases.Add(await holder.AcquireAsync(key, LockMode.Exclusive, CancellationToken.None));

        // Some of the 30 entities live on the third node; their shards move to the survivors.
        await loseNode(cluster);
        await Task.Delay(TimeSpan.FromSeconds(10));
        foreach (var key in keys)
            Assert.Null(await contender.TryAcquireAsync(key, LockMode.Exclusive, CancellationToken.None));

        foreach (var lease in leases) await lease.DisposeAsync();
        foreach (var key in keys)
            await (await contender.AcquireAsync(key, LockMode.Exclusive, CancellationToken.None)).DisposeAsync();
    }
}
