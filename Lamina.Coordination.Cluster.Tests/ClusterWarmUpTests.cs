using System.Diagnostics;
using Lamina.Storage.Core.Coordination;

namespace Lamina.Coordination.Cluster.Tests;

/// <summary>Shards start their grace periods together at startup, not one by one on first use.</summary>
public sealed class ClusterWarmUpTests
{
    [Fact]
    public async Task AReadyNodeGrantsTheFirstLocksOfEveryShardWithoutWaiting()
    {
        await using var cluster = await TestCluster.StartAsync(1);
        await cluster.Nodes[0].WhenReady.WaitAsync(TimeSpan.FromSeconds(30));
        Assert.True(cluster.Nodes[0].IsReady);

        var driver = cluster.Driver(0);
        var started = Stopwatch.GetTimestamp();
        foreach (var key in Keys.Objects(40))
            await (await driver.AcquireAsync(key, LockMode.Exclusive, CancellationToken.None)).DisposeAsync();

        // The grace period of a test shard is 1.7 s; 40 keys span every one of its 20 shards.
        Assert.True(Stopwatch.GetElapsedTime(started) < TimeSpan.FromSeconds(1.5),
            $"First locks took {Stopwatch.GetElapsedTime(started)}");
    }
}
