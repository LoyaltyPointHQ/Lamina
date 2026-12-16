using Lamina.Core.Models;
using Lamina.Coordination.Cluster.Listing;
using Lamina.Storage.Core;
using Lamina.Storage.Core.Coordination;
using Lamina.Storage.Core.Listing;
using Lamina.Storage.Filesystem;
using Lamina.Storage.Filesystem.Configuration;
using Lamina.Storage.Filesystem.Coordination;
using Lamina.Storage.Filesystem.Helpers;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;

namespace Lamina.Coordination.Cluster.Tests;

/// <summary>
/// Every replica lists through the bucket's owner: pages served from its index must equal a fresh scan
/// whichever replica wrote, and survive the loss of the owner.
/// </summary>
public sealed class ClusterListingTests
{
    private static readonly ListingQuery[] Queries =
    [
        new(BucketType.GeneralPurpose),
        new(BucketType.GeneralPurpose, delimiter: "/"),
        new(BucketType.GeneralPurpose, "a/", "/"),
        new(BucketType.GeneralPurpose, "a/b/"),
        new(BucketType.Directory, "a/", "/")
    ];

    [Fact]
    public async Task WritesAndDeletesFromAnyReplicaKeepEveryListingEqualToAFreshScan()
    {
        await using var env = await ListingCluster.StartAsync(3);
        var random = new Random(4321);
        string[] segments = ["a", "b", "c"];
        var existing = new List<string>();
        foreach (var query in Queries) await env.ListAsync(0, "bucket", query);

        for (var step = 0; step < 60; step++)
        {
            var writer = step % 3;
            if (existing.Count > 0 && random.Next(3) == 0)
            {
                var key = existing[random.Next(existing.Count)];
                Assert.True(await env.Storage(writer).DeleteDataAsync("bucket", key));
                existing.Remove(key);
            }
            else
            {
                var key = string.Join('/', Enumerable.Range(0, random.Next(1, 4)).Select(_ => segments[random.Next(segments.Length)]))
                          + "-" + random.Next(4);
                await env.PutAsync(writer, "bucket", key);
                if (!existing.Contains(key)) existing.Add(key);
            }

            foreach (var query in Queries)
            {
                var page = await env.ListAsync((step + 1) % 3, "bucket", query);
                Assert.Equal("hit", page.Statistics.IndexOutcome);
                Assert.Equal(env.Truth("bucket", query), page.Entries);
            }
        }
    }

    [Fact]
    public async Task AWriteWhoseWriterNeverFinishedIsListed()
    {
        await using var env = await ListingCluster.StartAsync(2);
        var query = new ListingQuery(BucketType.GeneralPurpose, delimiter: "/");
        Assert.Empty((await env.ListAsync(0, "bucket", query)).Entries);

        // The writer registered its change and wrote the file, then never completed the change.
        var scope = await env.Coordinator(1).BeginMutationAsync(new FilesystemMutation("bucket", env.BucketPath("bucket"), "pending/object"));
        Directory.CreateDirectory(Path.Combine(env.BucketPath("bucket"), "pending"));
        await File.WriteAllTextAsync(Path.Combine(env.BucketPath("bucket"), "pending", "object"), "payload");

        Assert.Equal([new ListingEntry("pending/", true)], (await env.ListAsync(0, "bucket", query)).Entries);
        scope.MarkChanged();
        await scope.DisposeAsync();
    }

    [Fact]
    public async Task TheLossOfAnOwnerRebuildsItsBucketsFromTheFilesystem()
    {
        await using var env = await ListingCluster.StartAsync(3);
        var buckets = Enumerable.Range(0, 12).Select(i => $"bucket{i}").ToArray();
        var query = new ListingQuery(BucketType.GeneralPurpose);
        foreach (var bucket in buckets)
        {
            await env.PutAsync(1, bucket, "first");
            await env.ListAsync(0, bucket, query);
        }

        await env.Nodes[2].System.Terminate();
        await Task.Delay(TimeSpan.FromSeconds(10));

        foreach (var bucket in buckets)
        {
            await env.PutAsync(1, bucket, "second");
            Assert.Equal(env.Truth(bucket, query), (await env.ListAsync(0, bucket, query)).Entries);
        }
    }

    [Fact]
    public async Task HiddenKeysAndAbandonedUploadDirectoriesKeepTheOwnersIndexCurrent()
    {
        // Hidden keys can be written only when metadata is kept in a separate directory.
        await using var env = await ListingCluster.StartAsync(2, MetadataStorageMode.SeparateDirectory);
        var query = new ListingQuery(BucketType.GeneralPurpose, delimiter: "/");
        await env.PutAsync(0, "bucket", "existing");
        Assert.Equal(env.Truth("bucket", query), (await env.ListAsync(0, "bucket", query)).Entries);

        // An upload that never commits leaves its staging directory visible as a common prefix.
        await using (var write = await env.Storage(1).BeginWriteAsync("bucket", "staged/file"))
            await write.Stream.WriteAsync("payload"u8.ToArray());
        // A hidden key creates its visible parent directory.
        await env.PutAsync(1, "bucket", "visible/.lamina-meta/file");

        foreach (var node in new[] { 0, 1 })
        {
            var page = await env.ListAsync(node, "bucket", query);
            Assert.Equal(env.Truth("bucket", query), page.Entries);
            Assert.Equal("hit", page.Statistics.IndexOutcome);
        }
        Assert.Contains(new ListingEntry("staged/", true), env.Truth("bucket", query));
        Assert.Contains(new ListingEntry("visible/", true), env.Truth("bucket", query));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ARequesterThatLeavesStopsTheOwnersBuildUnlessAbandonedBuildsContinue(bool continueAbandoned)
    {
        await using var env = await ListingCluster.StartAsync(1,
            index: new FilesystemListingIndexSettings { ContinueAbandonedBuilds = continueAbandoned },
            scans: new FilesystemScanSettings { MaxConcurrency = 1, MaxBackgroundConcurrency = 1 });
        var scans = env.Scans(0);
        var query = new ListingQuery(BucketType.GeneralPurpose);
        var held = await scans.AcquireAsync();
        using var cancellation = new CancellationTokenSource();
        var list = env.Storage(0).ListDataCandidatesAsync("bucket", query, cancellation.Token);
        // The owner's build waits for scan admission.
        await WaitUntilAsync(() => scans.WaitingScans == 1);
        cancellation.Cancel();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => list);
        if (continueAbandoned)
        {
            await Task.Delay(300);
            Assert.Equal(1, scans.WaitingScans);
            held.Dispose();
            await WaitUntilAsync(() => scans.WaitingScans == 0 && scans.ActiveScans == 0);
            Assert.Equal("hit", (await env.ListAsync(0, "bucket", query)).Statistics.IndexOutcome);
        }
        else
        {
            await WaitUntilAsync(() => scans.WaitingScans == 0);
            held.Dispose();
            Assert.Equal("build", (await env.ListAsync(0, "bucket", query)).Statistics.IndexOutcome);
        }
    }

    private static async Task WaitUntilAsync(Func<bool> condition)
    {
        for (var attempt = 0; attempt < 200 && !condition(); attempt++) await Task.Delay(25);
        Assert.True(condition());
    }

    [Fact]
    public async Task ListingWithoutAnOwnerIsRejectedInsteadOfScanned()
    {
        await using var cluster = await TestCluster.StartAsync(1); // No listing region on this node.
        var strategy = new ClusterListingStrategy(cluster.Nodes[0]);
        await Assert.ThrowsAsync<StorageOverloadedException>(() => strategy.ListAsync("bucket", "/nonexistent",
            new ListingQuery(BucketType.GeneralPurpose),
            (_, _, _, _) => throw new InvalidOperationException("A LIST must not be scanned without the index."),
            _ => true, CancellationToken.None));
    }

    private sealed class ListingCluster : IAsyncDisposable
    {
        private readonly string _root = Path.Combine(Path.GetTempPath(), $"lamina-cluster-list-{Guid.NewGuid():N}");
        private readonly List<FilesystemObjectDataStorage> _storages = [];
        private readonly List<StorageCoordinator> _coordinators = [];
        private readonly List<FilesystemScanCoordinator> _scans = [];

        public List<ClusterNode> Nodes { get; } = [];

        public static async Task<ListingCluster> StartAsync(int count, MetadataStorageMode mode = MetadataStorageMode.Inline,
            FilesystemListingIndexSettings? index = null, FilesystemScanSettings? scans = null)
        {
            var env = new ListingCluster();
            Directory.CreateDirectory(env.BucketPath("bucket"));
            var name = $"lamina-list-{Guid.NewGuid():N}"[..24];
            var filesystem = Options.Create(new FilesystemStorageSettings { DataDirectory = env._root, MetadataMode = mode });
            var network = new NetworkFileSystemHelper(filesystem, NullLogger<NetworkFileSystemHelper>.Instance);
            for (var i = 0; i < count; i++)
            {
                FilesystemObjectDataStorage? storage = null;
                var nodeScans = new FilesystemScanCoordinator(Options.Create(scans ?? new FilesystemScanSettings()));
                var engine = new ClusterListingEngine(Options.Create(index ?? new FilesystemListingIndexSettings()), nodeScans, () => storage!);
                env._scans.Add(nodeScans);
                var settings = TestCluster.Settings(name);
                if (env.Nodes.Count > 0) settings.SeedNodes = [env.Nodes[0].SelfAddress.ToString()];
                var node = await ClusterNode.StartAsync(settings, engine);
                env.Nodes.Add(node);
                var driver = new ClusterStorageCoordinationDriver(node, listingStrategy: new ClusterListingStrategy(node));
                var coordinator = new StorageCoordinator(() => driver, nodeScans, listingEnabled: true);
                storage = new FilesystemObjectDataStorage(filesystem, network, new LinuxZeroCopyHelper(NullLogger<LinuxZeroCopyHelper>.Instance),
                    NullLogger<FilesystemObjectDataStorage>.Instance, coordinator);
                env._coordinators.Add(coordinator);
                env._storages.Add(storage);
            }
            await Task.WhenAll(env.Nodes.Select(node => node.WhenUp)).WaitAsync(TimeSpan.FromSeconds(30));
            return env;
        }

        public string BucketPath(string bucket) => Path.Combine(_root, bucket);
        public FilesystemObjectDataStorage Storage(int node) => _storages[node];
        public StorageCoordinator Coordinator(int node) => _coordinators[node];
        public FilesystemScanCoordinator Scans(int node) => _scans[node];

        public Task<ListingCandidates> ListAsync(int node, string bucket, ListingQuery query) =>
            _storages[node].ListDataCandidatesAsync(bucket, query);

        public async Task PutAsync(int node, string bucket, string key)
        {
            Directory.CreateDirectory(BucketPath(bucket));
            await using var write = await _storages[node].BeginWriteAsync(bucket, key);
            await write.Stream.WriteAsync("payload"u8.ToArray());
            using var ready = await write.SealAsync();
            await _storages[node].CommitPreparedDataAsync(ready);
        }

        /// <summary>The page a fresh canonical scan returns.</summary>
        public IReadOnlyList<ListingEntry> Truth(string bucket, ListingQuery query)
        {
            var selector = new ListingPageSelector(query);
            using var walker = new FilesystemListingWalker(BucketPath(bucket), ".lamina-meta", ".lamina-tmp-", query, selector,
                CancellationToken.None);
            walker.Walk();
            return selector.Finish().Entries;
        }

        public async ValueTask DisposeAsync()
        {
            foreach (var node in Nodes) await node.DisposeAsync();
            if (Directory.Exists(_root)) Directory.Delete(_root, recursive: true);
        }
    }
}
