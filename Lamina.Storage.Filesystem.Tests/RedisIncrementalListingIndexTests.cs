using System.Security.Cryptography;
using System.Text;
using Lamina.Core.Models;
using Lamina.Storage.Core.Abstract;
using Lamina.Storage.Core.Configuration;
using Lamina.Storage.Core.Listing;
using Lamina.Storage.Filesystem.Configuration;
using Lamina.Storage.Filesystem.Coordination;
using Lamina.Storage.Filesystem.Helpers;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using Moq;
using StackExchange.Redis;

namespace Lamina.Storage.Filesystem.Tests;

/// <summary>
/// The shared index is maintained across writes instead of being invalidated: every page served
/// from it must equal a fresh canonical scan, without rebuilding.
/// </summary>
[Collection("Redis")]
public sealed class RedisIncrementalListingIndexTests
{
    private const string Bucket = "bucket";

    private static readonly ListingQuery[] Queries =
    [
        new(BucketType.GeneralPurpose),
        new(BucketType.GeneralPurpose, delimiter: "/"),
        new(BucketType.GeneralPurpose, "a/", "/"),
        new(BucketType.GeneralPurpose, "a/b/"),
        new(BucketType.Directory, "a/", "/")
    ];

    [RedisFact]
    public async Task RandomWritesAndDeletesKeepEveryScopeEqualToAFreshScanWithoutRebuilding()
    {
        await using var env = await Environment.CreateAsync();
        var random = new Random(1234);
        string[] segments = ["a", "b", "c"];
        var existing = new List<string>();
        foreach (var query in Queries) Assert.Equal("build", (await env.ListAsync(env.StorageA, query)).Statistics.IndexOutcome);

        for (var step = 0; step < 150; step++)
        {
            var writer = step % 2 == 0 ? env.StorageA : env.StorageB;
            if (existing.Count > 0 && random.Next(3) == 0)
            {
                var key = existing[random.Next(existing.Count)];
                Assert.True(await writer.DeleteDataAsync(Bucket, key));
                existing.Remove(key);
            }
            else
            {
                var depth = random.Next(1, 4);
                var key = string.Join('/', Enumerable.Range(0, depth).Select(_ => segments[random.Next(segments.Length)])) +
                          "-" + random.Next(4);
                await env.PutAsync(writer, key);
                if (!existing.Contains(key)) existing.Add(key);
            }

            foreach (var query in Queries)
            {
                var reader = step % 3 == 0 ? env.StorageB : env.StorageA;
                var page = await env.ListAsync(reader, query);
                Assert.Equal("hit", page.Statistics.IndexOutcome);
                Assert.Equal(env.Truth(query), page.Entries);
            }
        }
    }

    [RedisFact]
    public async Task ConcurrentWritersOfOneDirectoryConvergeOnTheFilesystemState()
    {
        await using var env = await Environment.CreateAsync();
        foreach (var query in Queries) await env.ListAsync(env.StorageA, query);

        for (var round = 0; round < 10; round++)
        {
            // Two writers remove the last siblings of a/b/ while others publish next to them:
            // the common prefix must follow the final state, whatever order probes complete in.
            await Task.WhenAll(env.PutAsync(env.StorageA, "a/b/one"), env.PutAsync(env.StorageB, "a/b/two"));
            await Task.WhenAll(
                env.StorageA.DeleteDataAsync(Bucket, "a/b/one"),
                env.StorageB.DeleteDataAsync(Bucket, "a/b/two"),
                env.PutAsync(env.StorageA, $"a/c/{round}"),
                env.PutAsync(env.StorageB, $"a/{round}"));
            foreach (var query in Queries)
            {
                var page = await env.ListAsync(env.StorageB, query);
                Assert.Equal("hit", page.Statistics.IndexOutcome);
                Assert.Equal(env.Truth(query), page.Entries);
            }
        }
    }

    [RedisFact]
    public async Task ChangesDuringTheScanAndWhileStagedArePublishedWithTheBuild()
    {
        await using var env = await Environment.CreateAsync();
        await env.PutAsync(env.StorageA, "a/old");
        await env.PutAsync(env.StorageA, "a/removed-during-scan");
        var query = new ListingQuery(BucketType.GeneralPurpose, delimiter: "/");
        var stagedWrite = 0;

        var built = await env.A.GetAsync(Bucket, query, query, Unexpected, (observe, _, token) =>
        {
            var page = env.Scan(query, observe);
            // After the canonical scan, before staging: reconciled from the journal.
            env.PutAsync(env.StorageB, "during-scan/object").GetAwaiter().GetResult();
            Assert.True(env.StorageB.DeleteDataAsync(Bucket, "a/removed-during-scan").GetAwaiter().GetResult());
            Assert.True(env.StorageB.DeleteDataAsync(Bucket, "a/old").GetAwaiter().GetResult());
            return (page, false);
        }, CancellationToken.None, entry =>
        {
            // Probes run while the payload is staged: writers apply directly to it.
            if (Interlocked.Exchange(ref stagedWrite, 1) == 0)
                env.PutAsync(env.StorageB, "while-staged").GetAwaiter().GetResult();
            return FilesystemStorageHelper.ProbeListingEntry(env.BucketPath, entry);
        });

        Assert.Equal("build", built.Statistics.IndexOutcome);
        Assert.Equal(1, stagedWrite);
        var hit = await env.ListAsync(env.StorageB, query);
        Assert.Equal("hit", hit.Statistics.IndexOutcome);
        Assert.Equal(
            [new ListingEntry("during-scan/", true), new ListingEntry("while-staged", false)],
            hit.Entries);
        Assert.Equal(env.Truth(query), hit.Entries);
    }

    [RedisFact]
    public async Task ServeStale_AnExpiredIndexIsMaintainedByWritesLikeAnActiveOne()
    {
        await using var env = await Environment.CreateAsync(new FilesystemListingIndexSettings
        {
            ServeStaleWhileRebuilding = true, AbsoluteExpirationSeconds = 2
        });
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(15));
        var query = new ListingQuery(BucketType.GeneralPurpose, delimiter: "/");
        await env.PutAsync(env.StorageA, "kept");
        await env.PutAsync(env.StorageA, "removed");
        Assert.Equal("build", (await env.ListAsync(env.StorageA, query)).Statistics.IndexOutcome);
        await Task.Delay(TimeSpan.FromSeconds(2.2), timeout.Token);

        // Writes from another replica to the expired index before any read (no refresh yet).
        await env.PutAsync(env.StorageB, "dir/added");
        Assert.True(await env.StorageB.DeleteDataAsync(Bucket, "removed"));
        var stale = await env.ListAsync(env.StorageB, query);
        Assert.Equal("stale", stale.Statistics.IndexOutcome);
        Assert.Equal([new ListingEntry("dir/", true), new ListingEntry("kept", false)], stale.Entries);
        Assert.Equal(env.Truth(query), stale.Entries);
    }

    [RedisFact]
    public async Task ServeStale_ChangesDuringARefreshReachTheExpiredIndexAndItsReplacement()
    {
        await using var env = await Environment.CreateAsync(new FilesystemListingIndexSettings
        {
            ServeStaleWhileRebuilding = true, AbsoluteExpirationSeconds = 2
        });
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(15));
        var query = new ListingQuery(BucketType.GeneralPurpose);
        await env.PutAsync(env.StorageA, "before");
        Assert.Equal("build", (await env.ListAsync(env.StorageA, query)).Statistics.IndexOutcome);
        await Task.Delay(TimeSpan.FromSeconds(2.2), timeout.Token);

        var scanned = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var gate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var stale = await env.A.GetAsync(Bucket, query, query, Unexpected, (observe, _, _) =>
        {
            var page = env.Scan(query, observe);
            scanned.SetResult();
            gate.Task.GetAwaiter().GetResult();
            return (page, false);
        }, timeout.Token, entry => FilesystemStorageHelper.ProbeListingEntry(env.BucketPath, entry));
        Assert.Equal("stale", stale.Statistics.IndexOutcome);

        // The refresh has scanned; this write is reconciled from the journal before it publishes.
        await scanned.Task.WaitAsync(timeout.Token);
        await env.PutAsync(env.StorageB, "during");
        var served = await env.ListAsync(env.StorageB, query);
        Assert.Equal("stale", served.Statistics.IndexOutcome);
        Assert.Equal(env.Truth(query), served.Entries);

        gate.SetResult();
        while (true)
        {
            var page = await env.ListAsync(env.StorageB, query);
            if (page.Statistics.IndexOutcome == "hit")
            {
                Assert.Equal(env.Truth(query), page.Entries);
                Assert.Contains(new ListingEntry("during", false), page.Entries);
                break;
            }
            await Task.Delay(25, timeout.Token);
        }
    }

    [RedisFact]
    public async Task ALostJournalPreventsPublicationInsteadOfMissingChanges()
    {
        await using var env = await Environment.CreateAsync();
        var query = new ListingQuery(BucketType.GeneralPurpose);

        var built = await env.A.GetAsync(Bucket, query, query, Unexpected, (observe, _, _) =>
        {
            var page = env.Scan(query, observe);
            env.PutAsync(env.StorageB, "after-scan").GetAwaiter().GetResult();
            foreach (var key in env.KeysAsync(":journal").GetAwaiter().GetResult())
                env.Database.KeyDelete(key);
            return (page, false);
        }, CancellationToken.None, entry => FilesystemStorageHelper.ProbeListingEntry(env.BucketPath, entry));

        Assert.Equal("fallback_redis_journal_overflow", built.Statistics.IndexOutcome);
        var rebuilt = await env.ListAsync(env.StorageB, query);
        Assert.Equal("build", rebuilt.Statistics.IndexOutcome);
        Assert.Equal(env.Truth(query), rebuilt.Entries);
    }

    [RedisFact]
    public async Task AChangeLeftUnfinishedByItsWriterIsCompletedByAReader()
    {
        await using var env = await Environment.CreateAsync();
        var query = new ListingQuery(BucketType.GeneralPurpose, delimiter: "/");
        Assert.Equal("build", (await env.ListAsync(env.StorageA, query)).Statistics.IndexOutcome);

        // The writer registers the change and changes the disk, then never completes.
        var unfinished = await env.B.BeginChangeAsync(new SharedListingChange(Bucket, env.BucketPath, "orphan/object", false),
            CancellationToken.None);
        Directory.CreateDirectory(Path.Combine(env.BucketPath, "orphan"));
        await File.WriteAllTextAsync(Path.Combine(env.BucketPath, "orphan", "object"), "data");
        Assert.Empty((await env.ListAsync(env.StorageA, query)).Entries);

        // Expire its registration; the next reader of the bucket on a replica completes it.
        var deadlines = Assert.Single(await env.KeysAsync(":inflight-deadlines"));
        foreach (var id in await env.Database.SortedSetRangeByRankAsync(deadlines))
            await env.Database.SortedSetAddAsync(deadlines, id, 0);
        await env.ListAsync(env.StorageB, query);

        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        while (true)
        {
            var page = await env.ListAsync(env.StorageA, query);
            Assert.Equal("hit", page.Statistics.IndexOutcome);
            if (page.Entries.Count == 1)
            {
                Assert.Equal(new ListingEntry("orphan/", true), page.Entries[0]);
                break;
            }
            await Task.Delay(50, timeout.Token);
        }
        // A late completion is harmless.
        await unfinished.DisposeAsync();
        Assert.Equal(env.Truth(query), (await env.ListAsync(env.StorageA, query)).Entries);
    }

    [RedisFact]
    public async Task AChangeUnderAScopeOnlyByAnotherSpellingDropsThatScope()
    {
        await using var env = await Environment.CreateAsync();
        Directory.CreateDirectory(Path.Combine(env.BucketPath, "Dir"));
        var query = new ListingQuery(BucketType.GeneralPurpose, "Dir/", "/");
        Assert.Equal("build", (await env.ListAsync(env.StorageA, query)).Statistics.IndexOutcome);
        Assert.Equal("hit", (await env.ListAsync(env.StorageA, query)).Statistics.IndexOutcome);

        await env.PutAsync(env.StorageB, "dir/object");

        Assert.Equal("build", (await env.ListAsync(env.StorageA, query)).Statistics.IndexOutcome);
    }

    [RedisFact]
    public async Task InlineSidecarsCreateAndPruneVisibleDirectoriesIncrementally()
    {
        await using var env = await Environment.CreateAsync();
        var query = new ListingQuery(BucketType.GeneralPurpose, delimiter: "/");
        Assert.Empty((await env.ListAsync(env.StorageA, query)).Entries);
        var buckets = new Mock<IBucketStorageFacade>();
        buckets.Setup(x => x.BucketExistsAsync(Bucket, It.IsAny<CancellationToken>())).ReturnsAsync(true);
        var metadata = new InlineObjectMetadataStorage(env.Settings, Options.Create(new MetadataCacheSettings()),
            buckets.Object, env.StorageB, TestCoordination.Shared(env.B), env.Network, NullLogger<InlineObjectMetadataStorage>.Instance);

        Assert.NotNull(await metadata.StoreMetadataAsync(Bucket, "sidecar-only/object", "etag", 1));
        var created = await env.ListAsync(env.StorageA, query);
        Assert.Equal("hit", created.Statistics.IndexOutcome);
        Assert.Equal([new ListingEntry("sidecar-only/", true)], created.Entries);
        Assert.Equal(env.Truth(query), created.Entries);

        Assert.True(await metadata.DeleteMetadataAsync(Bucket, "sidecar-only/object"));
        var pruned = await env.ListAsync(env.StorageA, query);
        Assert.Equal("hit", pruned.Statistics.IndexOutcome);
        Assert.Empty(pruned.Entries);
        Assert.Equal(env.Truth(query), pruned.Entries);
    }

    [RedisFact]
    public async Task AWriteNeverConsultsScopesOutsideItsAncestorDirectories()
    {
        await using var env = await Environment.CreateAsync();
        await env.PutAsync(env.StorageA, "unrelated/object");
        var unrelated = new ListingQuery(BucketType.GeneralPurpose, "unrelated/", "/");
        Assert.Equal("build", (await env.ListAsync(env.StorageA, unrelated)).Statistics.IndexOutcome);
        // A write must neither pay for nor depend on the live scopes of other directories:
        // corrupt one so that consulting it fails the change.
        var manifest = Assert.Single(await env.KeysAsync(":manifest"));
        await env.Database.KeyDeleteAsync(manifest);
        await env.Database.StringSetAsync(manifest, "corrupt");

        await env.PutAsync(env.StorageA, "a/first");
        var query = new ListingQuery(BucketType.GeneralPurpose, "a/", "/");
        Assert.Equal("build", (await env.ListAsync(env.StorageA, query)).Statistics.IndexOutcome);
        await env.PutAsync(env.StorageB, "a/second");

        var page = await env.ListAsync(env.StorageA, query);
        Assert.Equal("hit", page.Statistics.IndexOutcome);
        Assert.Equal(env.Truth(query), page.Entries);
    }

    [RedisFact]
    public async Task ALostChangeSequenceInvalidatesTheBucketInsteadOfSkippingNewerChanges()
    {
        await using var env = await Environment.CreateAsync();
        var query = new ListingQuery(BucketType.GeneralPurpose, delimiter: "/");
        Assert.Equal("build", (await env.ListAsync(env.StorageA, query)).Statistics.IndexOutcome);
        await env.PutAsync(env.StorageA, "object");
        await env.PutAsync(env.StorageA, "other");
        await env.PutAsync(env.StorageA, "object");
        Assert.Equal("hit", (await env.ListAsync(env.StorageA, query)).Statistics.IndexOutcome);

        // The sequence restarts below the ones already applied to the published payload.
        Assert.True(await env.Database.KeyDeleteAsync(env.SequenceKey()));
        Assert.True(await env.StorageB.DeleteDataAsync(Bucket, "object"));

        Assert.Equal(env.Truth(query), (await env.ListAsync(env.StorageA, query)).Entries);
    }

    [RedisFact]
    public async Task AnOlderProbeNeverOverwritesANewerOne()
    {
        await using var env = await Environment.CreateAsync();
        await env.PutAsync(env.StorageA, "a/b/object");
        var query = new ListingQuery(BucketType.GeneralPurpose, delimiter: "/");
        Assert.Equal([new ListingEntry("a/", true)], (await env.ListAsync(env.StorageA, query)).Entries);

        var manifest = Assert.Single(await env.KeysAsync(":manifest"));
        var scopeBase = manifest.ToString()[..^":manifest".Length];
        var id = (string)(await env.Database.HashGetAsync(manifest, "id"))!;
        var member = RedisListingEncoding.Member("a/", 1, ListingOrder.Lexicographical,
            RedisListingEncoding.MemberLength("a/", ListingOrder.Lexicographical));
        var keys = env.ChangeKeys();

        // The newer probe saw the prefix disappear; a delayed older probe must not restore it.
        await Apply(100, "0");
        await Apply(50, "1");
        var page = await env.ListAsync(env.StorageB, query);
        Assert.Equal("hit", page.Statistics.IndexOutcome);
        Assert.Empty(page.Entries);
        await Apply(101, "1");
        Assert.Equal([new ListingEntry("a/", true)], (await env.ListAsync(env.StorageB, query)).Entries);

        Task Apply(long sequence, string state) => env.Database.ScriptEvaluateAsync(RedisListingScripts.ApplyChange, keys,
            [string.Empty, long.MaxValue, sequence, scopeBase, id, member, state, "A/"]);
    }

    private static (ListingCandidates, bool) Unexpected(ListingEntryObserver? observer, Func<bool>? abandoned,
        CancellationToken token) => throw new InvalidOperationException("Only the canonical scope scan is expected.");

    private sealed class Environment : IAsyncDisposable
    {
        private readonly ConnectionMultiplexer _left;
        private readonly ConnectionMultiplexer _right;
        private readonly string _root = Path.Combine(Path.GetTempPath(), $"lamina-incremental-{Guid.NewGuid():N}");
        private readonly string _prefix;

        private Environment(ConnectionMultiplexer left, ConnectionMultiplexer right, FilesystemListingIndexSettings? indexSettings)
        {
            _left = left;
            _right = right;
            var redisSettings = new RedisSettings { KeyPrefix = $"test-{Guid.NewGuid():N}" };
            _prefix = redisSettings.KeyPrefix + ":lamina:list:v2";
            Directory.CreateDirectory(BucketPath);
            Settings = Options.Create(new FilesystemStorageSettings { DataDirectory = _root });
            Network = new NetworkFileSystemHelper(Settings, NullLogger<NetworkFileSystemHelper>.Instance);
            A = NewIndex(left);
            B = NewIndex(right);
            StorageA = NewStorage(A);
            StorageB = NewStorage(B);

            RedisFilesystemListingIndex NewIndex(ConnectionMultiplexer connection) => new(connection, Options.Create(redisSettings),
                Options.Create(indexSettings ?? new FilesystemListingIndexSettings()),
                new FilesystemScanCoordinator(Options.Create(new FilesystemScanSettings())),
                NullLogger<RedisFilesystemListingIndex>.Instance);
            FilesystemObjectDataStorage NewStorage(ISharedFilesystemListingIndex index) => new(Settings, Network,
                new LinuxZeroCopyHelper(NullLogger<LinuxZeroCopyHelper>.Instance),
                NullLogger<FilesystemObjectDataStorage>.Instance, TestCoordination.Shared(index));
        }

        public ISharedFilesystemListingIndex A { get; }
        public ISharedFilesystemListingIndex B { get; }
        public FilesystemObjectDataStorage StorageA { get; }
        public FilesystemObjectDataStorage StorageB { get; }
        public IOptions<FilesystemStorageSettings> Settings { get; }
        public NetworkFileSystemHelper Network { get; }
        public string BucketPath => Path.Combine(_root, Bucket);
        public IDatabase Database => _left.GetDatabase();

        public static async Task<Environment> CreateAsync(FilesystemListingIndexSettings? indexSettings = null)
        {
            var config = ConfigurationOptions.Parse(System.Environment.GetEnvironmentVariable("LAMINA_TEST_REDIS_CONNECTION_STRING")
                ?? throw new InvalidOperationException("An isolated test Redis must be explicitly configured."));
            var left = await ConnectionMultiplexer.ConnectAsync(config);
            return new Environment(left, await ConnectionMultiplexer.ConnectAsync(config), indexSettings);
        }

        public Task<ListingCandidates> ListAsync(FilesystemObjectDataStorage storage, ListingQuery query) =>
            storage.ListDataCandidatesAsync(Bucket, query);

        public async Task PutAsync(FilesystemObjectDataStorage storage, string key)
        {
            await using var write = await storage.BeginWriteAsync(Bucket, key);
            await write.Stream.WriteAsync("payload"u8.ToArray());
            using var ready = await write.SealAsync();
            await storage.CommitPreparedDataAsync(ready);
        }

        /// <summary>The page a fresh canonical scan returns.</summary>
        public IReadOnlyList<ListingEntry> Truth(ListingQuery query) => Scan(query, observer: null).Entries;

        public ListingCandidates Scan(ListingQuery query, ListingEntryObserver? observer)
        {
            var selector = new ListingPageSelector(query, observer: observer);
            using var walker = new FilesystemListingWalker(BucketPath, ".lamina-meta", ".lamina-tmp-", query, selector,
                CancellationToken.None);
            walker.Walk();
            return selector.Finish();
        }

        public RedisKey SequenceKey() => BucketRoot() + ":seq";

        private string BucketRoot() => _prefix + ":bucket:" + BucketDigest;

        private static string BucketDigest => Convert.ToHexString(SHA256.HashData(Encoding.UTF8.GetBytes(Bucket.ToUpperInvariant())));

        public RedisKey[] ChangeKeys()
        {
            var bucketRoot = BucketRoot();
            return [_prefix + ":active", _prefix + ":bucket-state:" + BucketDigest, bucketRoot + ":seq", bucketRoot + ":catchup",
                bucketRoot + ":catchup-deadlines", bucketRoot + ":journal", bucketRoot + ":inflight",
                bucketRoot + ":inflight-deadlines", _prefix + ":charges", _prefix + ":deadlines"];
        }

        public async Task<List<RedisKey>> KeysAsync(string suffix)
        {
            var keys = new List<RedisKey>();
            var server = _left.GetServer(Assert.Single(_left.GetEndPoints()));
            await foreach (var key in server.KeysAsync(Database.Database, $"{_prefix}:*{suffix}"))
                keys.Add(key);
            return keys;
        }

        public async ValueTask DisposeAsync()
        {
            try
            {
                await ((IAsyncDisposable)A).DisposeAsync();
                await ((IAsyncDisposable)B).DisposeAsync();
                var server = _left.GetServer(Assert.Single(_left.GetEndPoints()));
                await foreach (var key in server.KeysAsync(Database.Database, $"{_prefix}:*"))
                    await Database.KeyDeleteAsync(key);
            }
            finally
            {
                _right.Dispose();
                _left.Dispose();
                if (Directory.Exists(_root)) Directory.Delete(_root, recursive: true);
            }
        }
    }
}
