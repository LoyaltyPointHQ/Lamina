using Lamina.Storage.Core.Coordination;

namespace Lamina.Coordination.Cluster.Tests;

/// <summary>Replicas of one Lamina cluster inside this process (loopback, short timings).</summary>
internal sealed class TestCluster : IAsyncDisposable
{
    private TestCluster(List<ClusterNode> nodes) => Nodes = nodes;

    public List<ClusterNode> Nodes { get; }

    public static async Task<TestCluster> StartAsync(int count, Action<ClusterCoordinationSettings>? configure = null)
    {
        var name = $"lamina-test-{Guid.NewGuid():N}"[..24];
        var nodes = new List<ClusterNode>();
        try
        {
            for (var i = 0; i < count; i++)
            {
                var settings = Settings(name);
                // The first node forms the cluster; the others join it.
                if (nodes.Count > 0) settings.SeedNodes = [nodes[0].SelfAddress.ToString()];
                configure?.Invoke(settings);
                nodes.Add(await ClusterNode.StartAsync(settings));
            }
            await Task.WhenAll(nodes.Select(node => node.WhenUp)).WaitAsync(TimeSpan.FromSeconds(30));
            return new TestCluster(nodes);
        }
        catch
        {
            foreach (var node in nodes) await node.DisposeAsync();
            throw;
        }
    }

    public static ClusterCoordinationSettings Settings(string name) => new()
    {
        SystemName = name,
        Hostname = "127.0.0.1",
        BindHostname = "127.0.0.1",
        Port = 0,
        LockLeaseSeconds = 3,
        AcquisitionTimeoutMs = 10_000,
        SplitBrainStableAfterSeconds = 2,
        ShardCount = 20,
        ExtraConfig = """
            akka.cluster.failure-detector.heartbeat-interval = 200ms
            akka.cluster.failure-detector.acceptable-heartbeat-pause = 1500ms
            akka.cluster.failure-detector.expected-response-after = 500ms
            akka.cluster.sharding.retry-interval = 200ms
            akka.cluster.sharding.coordinator-state.write-majority-plus = 0
            akka.cluster.sharding.coordinator-state.read-majority-plus = 0
            akka.remote.dot-netty.tcp.batching.enabled = false
            """
    };

    public ClusterStorageCoordinationDriver Driver(int node, TimeSpan? acquisitionTimeout = null) =>
        new(Nodes[node], acquisitionTimeout: acquisitionTimeout);

    public async ValueTask DisposeAsync()
    {
        foreach (var node in Nodes) await node.DisposeAsync();
    }
}

public sealed class TestClusterFixture : IAsyncLifetime
{
    internal TestCluster Cluster { get; private set; } = null!;

    public async Task InitializeAsync() => Cluster = await TestCluster.StartAsync(2);

    public async Task DisposeAsync() => await Cluster.DisposeAsync();
}

public static class Keys
{
    public static CoordinationLock[] Objects(int count) =>
        Enumerable.Range(0, count).Select(i => CoordinationLock.ForObjectPublication("bucket", $"object-{i}")).ToArray();
}
