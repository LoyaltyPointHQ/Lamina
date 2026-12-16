using System.Net;
using System.Net.Sockets;
using Lamina.Core.Models;
using Lamina.Storage.Core;
using Lamina.Storage.Core.Configuration;
using Lamina.Storage.Core.Listing;
using Lamina.Storage.Filesystem.Configuration;
using Lamina.Storage.Filesystem.Helpers;
using Lamina.Storage.Filesystem.Coordination;
using Lamina.Storage.Core.Coordination;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using StackExchange.Redis;

namespace Lamina.Storage.Filesystem.Tests;

[Collection("Redis")]
public sealed class RedisFilesystemListingIndexTests
{
    private const string Bucket = "bucket";
    private static readonly TimeSpan TestTimeout = TimeSpan.FromSeconds(15);

    [Fact]
    public async Task UnavailableRedis_RejectsListAndVisibleMutation()
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        var options = new ConfigurationOptions
        {
            AbortOnConnectFail = false,
            ConnectRetry = 0,
            ConnectTimeout = 100,
            AsyncTimeout = 100,
            SyncTimeout = 100,
            BacklogPolicy = BacklogPolicy.FailFast
        };
        options.EndPoints.Add((IPEndPoint)listener.LocalEndpoint);
        using var redis = await ConnectionMultiplexer.ConnectAsync(options);
        var index = new RedisFilesystemListingIndex(redis,
            Options.Create(new RedisSettings()),
            Options.Create(new FilesystemListingIndexSettings()),
            new FilesystemScanCoordinator(Options.Create(new FilesystemScanSettings())),
            NullLogger<RedisFilesystemListingIndex>.Instance);

        var query = new ListingQuery(BucketType.GeneralPurpose);
        // A LIST is never served without the index: it is rejected rather than scanned.
        await Assert.ThrowsAsync<StorageOverloadedException>(() => GetWithoutScan(index, Bucket, query, query));
        await Assert.ThrowsAsync<StorageOverloadedException>(() => index.BeginMutationAsync(Bucket, volumeWide: false, CancellationToken.None).AsTask());
    }

    [RedisFact]
    public async Task KeyPrefixAndNonDefaultDatabase_AreSharedByBothLockKindsAndTheIndex()
    {
        await using var redis = await Replicas.ConnectAsync(database: 2);
        var query = new ListingQuery(BucketType.GeneralPurpose);
        Assert.False(await redis.Database.KeyExistsAsync(redis.ActiveKey));
        Assert.Equal("build", (await Get(redis.A, Bucket, query, query, ["report"])).Statistics.IndexOutcome);
        Assert.True(Guid.TryParseExact((string?)await redis.Database.StringGetAsync(redis.ActiveKey), "N", out _));
        Assert.Null(await redis.Database.KeyTimeToLiveAsync(redis.ActiveKey));
        Assert.Equal("report", Assert.Single((await GetWithoutScan(redis.B, Bucket, query, query)).Entries).Name);

        var settings = Options.Create(redis.Settings);
        var publications = TestCoordination.Redis(redis.Connection, settings);
        var metadata = TestCoordination.Redis(redis.Connection, settings);
        var path = Path.Combine(Path.GetTempPath(), $"lamina-{Guid.NewGuid():N}", "metadata.json");
        var prefix = redis.Settings.KeyPrefix;

        await using var publication = await publications.AcquireObjectPublicationAsync(Bucket, "report");
        Assert.False(await metadata.UpdateFileAsync(path, async _ =>
        {
            var keys = await redis.KeysAsync(redis.Settings.Database, $"{prefix}:lamina:*");
            Assert.Contains($"{prefix}:lamina:list:v2:active", keys);
            Assert.Contains(keys, key => key.StartsWith($"{prefix}:lamina:list:v2:index:", StringComparison.Ordinal));
            Assert.Contains(keys, key => key.StartsWith($"{prefix}:lamina:lock:object-publication:", StringComparison.Ordinal));
            Assert.Contains(keys, key => key.StartsWith($"{prefix}:lamina:lock:{Path.GetFullPath(path).ToLowerInvariant()}", StringComparison.Ordinal));
            Assert.Empty(await redis.KeysAsync(0, $"{prefix}:lamina:*"));
            return null;
        }));
    }

    [RedisFact]
    public async Task WarmDirectoryScope_ServesPartialPrefixAndUtf8PageOnAnotherReplicaWithoutScan()
    {
        await using var redis = await Replicas.ConnectAsync();
        string[] names = ["dir/earlier", "dir/log", "dir/logs", "dir/logs/daily/today", "dir/log\uE000", "dir/log\U00010000", "dir/upper"];
        var indexQuery = new ListingQuery(BucketType.GeneralPurpose, "dir/", "/");
        var query = new ListingQuery(BucketType.GeneralPurpose, "dir/log", "/", maxKeys: 2);

        var built = await Get(redis.A, Bucket, query, indexQuery, names);
        Assert.Equal(Scan(query, names).Entries, built.Entries);
        Assert.Equal(query.CandidateLimit, built.Entries.Count);

        var after = new ListingPosition(query.Order, built.Entries[1].Name);
        var next = new ListingQuery(BucketType.GeneralPurpose, "dir/log", "/", after, maxKeys: 2);
        var hit = await GetWithoutScan(redis.B, Bucket, next, indexQuery);
        Assert.Equal(Scan(next, names).Entries, hit.Entries);
        Assert.Equal("dir/log\U00010000", hit.Entries[^1].Name);
    }

    [RedisFact]
    public async Task DirectoryOrder_ServesExclusiveCursorAcrossHashCollisionOnAnotherReplica()
    {
        await using var redis = await Replicas.ConnectAsync();
        const string lower = "wanted/1r1y4ma";
        const string upper = "wanted/1v9c8f8";
        Assert.Equal(ListingNameComparer.DirectoryHash(lower), ListingNameComparer.DirectoryHash(upper));
        string[] names = [upper, "outside", lower, "wanted/z", "wanted/\U00010000"];
        var indexQuery = new ListingQuery(BucketType.Directory, "wanted/");
        await Get(redis.A, Bucket, indexQuery, indexQuery, names);

        var query = new ListingQuery(BucketType.Directory, "wanted/", after: new ListingPosition(indexQuery.Order, lower), maxKeys: 1);
        var hit = await GetWithoutScan(redis.B, Bucket, query, indexQuery);
        Assert.Equal(Scan(query, names).Entries, hit.Entries);
        Assert.Equal(upper, hit.Entries[0].Name);
    }

    [RedisFact]
    public Task StaleColdBuild_CannotPublishAfterAnotherReplicaCompletesMutation() =>
        AssertStaleBuildCannotPublish(loseEpoch: false);

    [RedisFact]
    public Task StaleColdBuild_CannotPublishAfterAnotherReplicaCompletesMutationFromLostEpoch() =>
        AssertStaleBuildCannotPublish(loseEpoch: true);

    private static async Task AssertStaleBuildCannotPublish(bool loseEpoch)
    {
        await using var redis = await Replicas.ConnectAsync();
        await using var previousEpochMutation = loseEpoch
            ? await redis.B.BeginMutationAsync(Bucket, volumeWide: false, CancellationToken.None)
            : null;
        if (loseEpoch)
            Assert.True(await redis.Database.KeyDeleteAsync(redis.ActiveKey));

        var query = new ListingQuery(BucketType.GeneralPurpose);
        var scanStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var finishScan = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        (ListingCandidates, bool) BuildScan(ListingEntryObserver? observe, Func<bool>? abandoned, CancellationToken token)
        {
            var previous = Scan(query, ["old"], observe);
            if (observe != null)
            {
                scanStarted.SetResult();
                finishScan.Task.WaitAsync(TestTimeout, token).GetAwaiter().GetResult();
            }
            return previous;
        }
        var oldBuild = Task.Run(() => redis.A.GetAsync(Bucket, query, query, BuildScan, BuildScan, CancellationToken.None));

        try
        {
            var beganOrCompleted = await Task.WhenAny(scanStarted.Task, oldBuild).WaitAsync(TestTimeout);
            if (beganOrCompleted == oldBuild) await oldBuild;
            Assert.True(scanStarted.Task.IsCompletedSuccessfully, "Expected a cold scan to be admitted to build the index.");
            if (previousEpochMutation != null)
                await previousEpochMutation.DisposeAsync();
            else
                await using (await redis.B.BeginMutationAsync(Bucket, volumeWide: false, CancellationToken.None)) { }
        }
        finally
        {
            finishScan.TrySetResult();
            await oldBuild.WaitAsync(TestTimeout);
        }

        // The rejected scan may serve its original request's fallback page, but it
        // must not become the index used by any subsequent request.
        var current = await Get(redis.B, Bucket, query, query, ["new"]);
        Assert.Equal("new", Assert.Single(current.Entries).Name);
        Assert.Equal(current.Entries, (await GetWithoutScan(redis.A, Bucket, query, query)).Entries);
    }

    [RedisFact]
    public async Task OutOfOrderCompletion_RemovesOnlyItsOwnMutationMarker()
    {
        await using var redis = await Replicas.ConnectAsync();
        var query = new ListingQuery(BucketType.GeneralPurpose);
        await Get(redis.A, Bucket, query, query, ["old"]);
        var first = await redis.A.BeginMutationAsync(Bucket, volumeWide: false, CancellationToken.None);
        Task<ListingCandidates> during;
        try
        {
            await using (await redis.B.BeginMutationAsync(Bucket, volumeWide: false, CancellationToken.None)) { }
            // The first writer's marker remains: the listing waits for it.
            during = Get(redis.B, Bucket, query, query, ["new"]);
            await Task.Delay(300);
            Assert.False(during.IsCompleted);
        }
        finally { await first.DisposeAsync(); }
        var built = await during.WaitAsync(TimeSpan.FromSeconds(10));
        Assert.Equal("new", Assert.Single(built.Entries).Name);
        Assert.Equal("build", built.Statistics.IndexOutcome);
        Assert.Equal("new", Assert.Single((await GetWithoutScan(redis.A, Bucket, query, query)).Entries).Name);
    }

    [RedisFact]
    public async Task VolumeWideMutation_InvalidatesOtherBucketScopes()
    {
        await using var redis = await Replicas.ConnectAsync();
        const string target = "target";
        var query = new ListingQuery(BucketType.GeneralPurpose);
        await Get(redis.A, target, query, query, ["old"]);

        Task<ListingCandidates> during;
        await using (await redis.B.BeginMutationAsync("alias", volumeWide: true, CancellationToken.None))
        {
            during = Get(redis.A, target, query, query, ["now"]);
            await Task.Delay(300);
            Assert.False(during.IsCompleted);
        }

        Assert.Equal("now", Assert.Single((await during.WaitAsync(TimeSpan.FromSeconds(10))).Entries).Name);
        Assert.Equal("now", Assert.Single((await GetWithoutScan(redis.B, target, query, query)).Entries).Name);
    }

    [RedisFact]
    public async Task LostEpoch_BuildsOnDemandAndLateCompletionInvalidatesTheRebuiltIndex()
    {
        await using var redis = await Replicas.ConnectAsync();
        var query = new ListingQuery(BucketType.GeneralPurpose);
        await Get(redis.A, Bucket, query, query, ["old"]);

        var oldEpoch = await redis.Database.StringGetAsync(redis.ActiveKey);
        await using (await redis.A.BeginMutationAsync(Bucket, volumeWide: false, CancellationToken.None))
        {
            // Leave all other keys intact, including old payloads and active markers.
            Assert.True(await redis.Database.KeyDeleteAsync(redis.ActiveKey));
            var rebuilt = await Get(redis.B, Bucket, query, query, ["read-before-publication"]);
            Assert.Equal("build", rebuilt.Statistics.IndexOutcome);
            Assert.NotEqual(oldEpoch, await redis.Database.StringGetAsync(redis.ActiveKey));
            Assert.Equal(rebuilt.Entries, (await GetWithoutScan(redis.A, Bucket, query, query)).Entries);
        }

        Assert.Equal("published", Assert.Single((await Get(redis.B, Bucket, query, query, ["published"])).Entries).Name);
        Assert.Equal("published", Assert.Single((await GetWithoutScan(redis.A, Bucket, query, query)).Entries).Name);
    }

    [RedisFact]
    public async Task LostEpoch_LateCompletionDoesNotRemoveAnotherWritersMarker()
    {
        await using var redis = await Replicas.ConnectAsync();
        var query = new ListingQuery(BucketType.GeneralPurpose);
        await using var oldMutation = await redis.A.BeginMutationAsync(Bucket, volumeWide: false, CancellationToken.None);
        Assert.True(await redis.Database.KeyDeleteAsync(redis.ActiveKey));
        Task<ListingCandidates> during;
        await using (await redis.B.BeginMutationAsync(Bucket, volumeWide: false, CancellationToken.None))
        {
            await oldMutation.DisposeAsync();
            // The other writer's marker remains: the listing waits for it instead of scanning.
            during = Get(redis.A, Bucket, query, query, ["finished"]);
            await Task.Delay(300);
            Assert.False(during.IsCompleted);
        }

        Assert.Equal("build", (await during.WaitAsync(TimeSpan.FromSeconds(10))).Statistics.IndexOutcome);
    }

    [RedisFact]
    public async Task LostEpoch_RebuildingIndexDoesNotReleaseObjectPublicationLock()
    {
        await using var redis = await Replicas.ConnectAsync();
        redis.Settings.AcquisitionTimeoutMs = 100;
        var settings = Options.Create(redis.Settings);
        var first = TestCoordination.Redis(redis.Connection, settings);
        var second = TestCoordination.Redis(redis.OtherConnection, settings);
        var query = new ListingQuery(BucketType.GeneralPurpose);
        await Get(redis.A, Bucket, query, query, ["report"]);
        await using var held = await first.AcquireObjectPublicationAsync(Bucket, "report");

        Assert.True(await redis.Database.KeyDeleteAsync(redis.ActiveKey));
        Assert.Equal("build", (await Get(redis.B, Bucket, query, query, ["report"])).Statistics.IndexOutcome);
        await Assert.ThrowsAsync<LockAcquisitionException>(() => second.AcquireObjectPublicationAsync(Bucket, "report").AsTask());
    }

    [RedisFact]
    public async Task SharedFilesystem_PublishAndDeleteInvalidateTheOtherReplicaIncludingEmptyIndex()
    {
        await using var redis = await Replicas.ConnectAsync();
        var root = Path.Combine(Path.GetTempPath(), $"lamina-shared-list-{Guid.NewGuid():N}");
        Directory.CreateDirectory(Path.Combine(root, Bucket));
        try
        {
            var a = CreateStorage(root, redis.A);
            var b = CreateStorage(root, redis.B);
            var query = new ListingQuery(BucketType.GeneralPurpose);
            // An empty committed index is a usable snapshot, not an absent Redis set.
            Assert.Empty((await b.ListDataCandidatesAsync(Bucket, query)).Entries);
            Assert.Empty((await GetWithoutScan(redis.A, Bucket, query, query)).Entries);
            await using (var write = await a.BeginWriteAsync(Bucket, "dir/report"))
            {
                await write.Stream.WriteAsync("payload"u8.ToArray());
                using var ready = await write.SealAsync();
                await a.CommitPreparedDataAsync(ready);
            }
            Assert.Equal("dir/report", Assert.Single((await b.ListDataCandidatesAsync(Bucket, query)).Entries).Name);

            Assert.True(await a.DeleteDataAsync(Bucket, "dir/report"));
            Assert.Empty((await b.ListDataCandidatesAsync(Bucket, query)).Entries);
            Assert.Empty((await GetWithoutScan(redis.A, Bucket, query, query)).Entries);
        }
        finally { Directory.Delete(root, recursive: true); }
    }

    [RedisFact]
    public async Task UnusualDelimiter_IsRolledUpFromSharedFullKeyIndexOnEveryReplica()
    {
        await using var redis = await Replicas.ConnectAsync();
        var root = Path.Combine(Path.GetTempPath(), $"lamina-shared-list-{Guid.NewGuid():N}");
        Directory.CreateDirectory(Path.Combine(root, Bucket));
        try
        {
            foreach (var key in new[] { "a-1", "a-2", "a--3", "b", "b-x", "dir/a-1", "dir/a-2/x", "dir/ab", "dir/a--b", "dir/sub/a-1", "z-" })
            {
                Directory.CreateDirectory(Path.GetDirectoryName(Path.Combine(root, Bucket, key))!);
                await File.WriteAllTextAsync(Path.Combine(root, Bucket, key), "x");
            }
            var a = CreateStorage(root, redis.A);
            var b = CreateStorage(root, redis.B);
            var settings = Options.Create(new FilesystemStorageSettings { DataDirectory = root });
            var scanner = new FilesystemObjectDataStorage(settings,
                new NetworkFileSystemHelper(settings, NullLogger<NetworkFileSystemHelper>.Instance),
                new LinuxZeroCopyHelper(NullLogger<LinuxZeroCopyHelper>.Instance), NullLogger<FilesystemObjectDataStorage>.Instance,
                TestCoordination.Local(new FilesystemListingIndex(Options.Create(new FilesystemListingIndexSettings { Enabled = false }))));

            async Task<(List<ListingEntry> Entries, List<string> Outcomes)> ListAll(FilesystemObjectDataStorage storage,
                string prefix, string delimiter, int maxKeys)
            {
                var entries = new List<ListingEntry>();
                var outcomes = new List<string>();
                ListingPosition? after = null;
                while (true)
                {
                    var page = await storage.ListDataCandidatesAsync(Bucket,
                        new ListingQuery(BucketType.GeneralPurpose, prefix, delimiter, after, maxKeys));
                    outcomes.Add(page.Statistics.IndexOutcome!);
                    entries.AddRange(page.Entries.Take(maxKeys));
                    if (page.Entries.Count <= maxKeys) return (entries, outcomes);
                    after = new ListingPosition(ListingOrder.Lexicographical, page.Entries[maxKeys - 1].Name);
                }
            }

            foreach (var (prefix, delimiter, maxKeys) in new[] { ("", "-", 1), ("", "-", 1000), ("dir/a", "-", 2), ("dir/", "--", 1), ("", "r/", 3) })
            {
                var expected = (await ListAll(scanner, prefix, delimiter, maxKeys)).Entries;
                var built = await ListAll(a, prefix, delimiter, maxKeys);
                Assert.Equal(expected, built.Entries);
                Assert.DoesNotContain(built.Outcomes, outcome => outcome.StartsWith("fallback_", StringComparison.Ordinal));
                var shared = await ListAll(b, prefix, delimiter, maxKeys);
                Assert.Equal(expected, shared.Entries);
                Assert.All(shared.Outcomes, outcome => Assert.Equal("hit", outcome));
            }

            await using (var write = await a.BeginWriteAsync(Bucket, "c-new"))
            {
                await write.Stream.WriteAsync("x"u8.ToArray());
                using var ready = await write.SealAsync();
                await a.CommitPreparedDataAsync(ready);
            }
            var afterWrite = await ListAll(b, "", "-", 2);
            Assert.Equal((await ListAll(scanner, "", "-", 2)).Entries, afterWrite.Entries);
            Assert.Contains(new ListingEntry("c-", true), afterWrite.Entries);
            Assert.All(afterWrite.Outcomes, outcome => Assert.Equal("hit", outcome));
        }
        finally { Directory.Delete(root, recursive: true); }
    }

    [RedisFact]
    public async Task PrefixOrCursorWithNul_IsAnsweredWithoutScanning()
    {
        await using var redis = await Replicas.ConnectAsync();
        // No filesystem name contains NUL: such a prefix matches nothing.
        var page = await GetWithoutScan(redis.A, Bucket, new ListingQuery(BucketType.GeneralPurpose, "a\0"),
            new ListingQuery(BucketType.GeneralPurpose));
        Assert.Empty(page.Entries);

        // A cursor containing NUL continues after its part before the NUL.
        var query = new ListingQuery(BucketType.GeneralPurpose);
        await Get(redis.A, Bucket, query, query, ["a", "a-b", "b"]);
        var after = new ListingQuery(BucketType.GeneralPurpose, after: new ListingPosition(ListingOrder.Lexicographical, "a\0x"));
        Assert.Equal(new[] { "a-b", "b" }, (await GetWithoutScan(redis.A, Bucket, after, query)).Entries.Select(x => x.Name));
    }

    [RedisFact]
    public async Task CommitPreparedData_WithoutPriorListCreatesEpochAndPublishesFile()
    {
        await using var redis = await Replicas.ConnectAsync();
        var root = Path.Combine(Path.GetTempPath(), $"lamina-shared-list-{Guid.NewGuid():N}");
        var bucketPath = Path.Combine(root, Bucket);
        Directory.CreateDirectory(bucketPath);
        try
        {
            var storage = CreateStorage(root, redis.A);
            var published = Path.Combine(bucketPath, "report");
            await File.WriteAllTextAsync(published, "old");
            await using var write = await storage.BeginWriteAsync(Bucket, "report");
            await write.Stream.WriteAsync("new"u8.ToArray());
            using var ready = await write.SealAsync();
            Assert.False(await redis.Database.KeyExistsAsync(redis.ActiveKey));

            await storage.CommitPreparedDataAsync(ready);
            Assert.True(Guid.TryParseExact((string?)await redis.Database.StringGetAsync(redis.ActiveKey), "N", out _));
            Assert.Null(await redis.Database.KeyTimeToLiveAsync(redis.ActiveKey));
            Assert.Equal("new", await File.ReadAllTextAsync(published));
        }
        finally { Directory.Delete(root, recursive: true); }
    }

    [RedisFact]
    public async Task NestedListUnderSymlinkedBucket_IsNotPublishedAndRejectedWhileMarkedUncacheable()
    {
        if (OperatingSystem.IsWindows()) return; // Windows test runs may lack symlink permission.
        await using var redis = await Replicas.ConnectAsync();
        var root = Path.Combine(Path.GetTempPath(), $"lamina-shared-list-{Guid.NewGuid():N}");
        var nested = Path.Combine(root, "actual", "nested");
        Directory.CreateDirectory(nested);
        try
        {
            Directory.CreateSymbolicLink(Path.Combine(root, Bucket), Path.Combine(root, "actual"));
            var oldPath = Path.Combine(nested, "old");
            await File.WriteAllTextAsync(oldPath, "data");
            var query = new ListingQuery(BucketType.GeneralPurpose, "nested/");
            var first = await CreateStorage(root, redis.A).ListDataCandidatesAsync(Bucket, query);
            Assert.Equal("nested/old", Assert.Single(first.Entries).Name);
            Assert.Equal("fallback_symlink", first.Statistics.IndexOutcome);

            File.Move(oldPath, Path.Combine(nested, "new"));
            // While the scope is marked uncacheable it is rejected, never scanned without building.
            await Assert.ThrowsAsync<StorageOverloadedException>(() => CreateStorage(root, redis.B).ListDataCandidatesAsync(Bucket, query));
            await Task.Delay(TimeSpan.FromSeconds(5.5));
            var second = await CreateStorage(root, redis.B).ListDataCandidatesAsync(Bucket, query);
            Assert.Equal("nested/new", Assert.Single(second.Entries).Name);
            Assert.Equal("fallback_symlink", second.Statistics.IndexOutcome);
        }
        finally { Directory.Delete(root, recursive: true); }
    }

    [RedisFact]
    public async Task ADanglingFileLinkDoesNotPreventIndexing()
    {
        if (OperatingSystem.IsWindows()) return;
        await using var redis = await Replicas.ConnectAsync();
        var root = Path.Combine(Path.GetTempPath(), $"lamina-shared-list-{Guid.NewGuid():N}");
        const string aliasBucket = "aliases";
        var aliasPath = Path.Combine(root, aliasBucket);
        Directory.CreateDirectory(aliasPath);
        Directory.CreateDirectory(Path.Combine(root, Bucket));
        try
        {
            File.CreateSymbolicLink(Path.Combine(aliasPath, "link"), Path.Combine(root, Bucket, "target"));
            var query = new ListingQuery(BucketType.GeneralPurpose, delimiter: "/");
            var reader = CreateStorage(root, redis.A);
            var page = await reader.ListDataCandidatesAsync(aliasBucket, query);
            Assert.Equal(new ListingEntry("link", IsCommonPrefix: false), Assert.Single(page.Entries));
            // Only directory links alias subtrees. Detecting file links would stat every scanned
            // file; the accepted trade-off is that creating or removing a link's target elsewhere
            // is observed only when the scope is rebuilt.
            Assert.Equal("build", page.Statistics.IndexOutcome);
            Assert.Equal("hit", (await reader.ListDataCandidatesAsync(aliasBucket, query)).Statistics.IndexOutcome);
        }
        finally { Directory.Delete(root, recursive: true); }
    }

    [RedisFact]
    public async Task RemoteBudgetIsSharedAcrossReplicasAndKeepsExistingIndex()
    {
        await using var redis = await Replicas.ConnectAsync(new FilesystemListingIndexSettings { SizeLimit = 4096 });
        var query = new ListingQuery(BucketType.GeneralPurpose);
        string[] names = [new string('a', 512)];
        await Get(redis.A, Bucket, query, query, names);
        await GetWithoutScan(redis.B, Bucket, query, query);

        // Either scope fits by itself. Retaining both would exceed this namespace's budget.
        await Get(redis.B, "other", query, query, names);
        var scans = 0;
        (ListingCandidates, bool) MeasuredScan(ListingEntryObserver? observe, Func<bool>? abandoned, CancellationToken token)
        {
            scans++;
            return Scan(query, names, observe);
        }

        // The scope that did not fit is marked uncacheable for every replica: it is rejected,
        // never scanned without building, and the existing index is kept.
        await Assert.ThrowsAsync<StorageOverloadedException>(() =>
            redis.A.GetAsync("other", query, query, MeasuredScan, MeasuredScan, CancellationToken.None));
        Assert.Equal(0, scans);
        await GetWithoutScan(redis.A, Bucket, query, query);
    }

    [RedisFact]
    public async Task Budget_ReclaimsChargeForANaturallyExpiredIndexFromAnotherScope()
    {
        await using var redis = await Replicas.ConnectAsync(new FilesystemListingIndexSettings
        {
            SizeLimit = 4096,
            SlidingExpirationSeconds = 1,
            AbsoluteExpirationSeconds = 30
        });
        var query = new ListingQuery(BucketType.GeneralPurpose);
        string[] names = [new string('b', 512)];
        Assert.Equal("build", (await Get(redis.A, Bucket, query, query, names)).Statistics.IndexOutcome);
        var manifest = await redis.GetSingleManifestAsync();
        Assert.InRange((await redis.Database.KeyTimeToLiveAsync(manifest))!.Value, TimeSpan.Zero, TimeSpan.FromSeconds(1));

        // Poll Redis key expiry without accessing the page (which would extend
        // its idle lifetime) or manually altering any budget/accounting keys.
        using var timeout = new CancellationTokenSource(TestTimeout);
        while (await redis.Database.KeyExistsAsync(manifest).WaitAsync(timeout.Token))
            await Task.Delay(TimeSpan.FromMilliseconds(20), timeout.Token);

        var replacement = await Get(redis.B, "replacement", query, query, names);
        Assert.Equal("build", replacement.Statistics.IndexOutcome);
        Assert.Equal(replacement.Entries, (await GetWithoutScan(redis.A, "replacement", query, query)).Entries);
    }

    [RedisFact]
    public async Task Hit_CannotExtendManifestPastExistingAbsoluteDeadline()
    {
        await using var redis = await Replicas.ConnectAsync(new FilesystemListingIndexSettings
        {
            AbsoluteExpirationSeconds = 30,
            SlidingExpirationSeconds = 60
        });
        var query = new ListingQuery(BucketType.GeneralPurpose);
        Assert.Equal("build", (await Get(redis.A, Bucket, query, query, ["name"])).Statistics.IndexOutcome);
        var manifest = await redis.GetSingleManifestAsync();
        var deadline = await ReadDeadlineAsync();

        // Advance the clock before the hit to distinguish a fixed absolute cap
        // from incorrectly assigning a new absolute lifetime on every lookup.
        await Task.Delay(TimeSpan.FromMilliseconds(50));
        await GetWithoutScan(redis.B, Bucket, query, query);
        Assert.InRange(await ReadDeadlineAsync() - deadline, -2, 2);

        async Task<long> ReadDeadlineAsync() => (long)await redis.Database.ScriptEvaluateAsync("""
            local now = redis.call('TIME')
            local ttl = redis.call('PTTL', KEYS[1])
            if ttl < 0 then return redis.error_reply('expected a live manifest with TTL') end
            return tonumber(now[1]) * 1000 + math.floor(tonumber(now[2]) / 1000) + ttl
            """, [manifest]);
    }

    private static FilesystemObjectDataStorage CreateStorage(string root, ISharedFilesystemListingIndex index)
    {
        var settings = Options.Create(new FilesystemStorageSettings { DataDirectory = root });
        return new FilesystemObjectDataStorage(settings,
            new NetworkFileSystemHelper(settings, NullLogger<NetworkFileSystemHelper>.Instance),
            new LinuxZeroCopyHelper(NullLogger<LinuxZeroCopyHelper>.Instance),
            NullLogger<FilesystemObjectDataStorage>.Instance, TestCoordination.Shared(index));
    }

    private static Task<ListingCandidates> Get(ISharedFilesystemListingIndex index, string bucket, ListingQuery query,
        ListingQuery indexQuery, string[] names) => index.GetAsync(bucket, query, indexQuery,
        (observe, _, _) => Scan(query, names, observe), (observe, _, _) =>
        {
            Scan(indexQuery, names, observe);
            return Scan(query, names, observer: null);
        }, CancellationToken.None);

    private static Task<ListingCandidates> GetWithoutScan(ISharedFilesystemListingIndex index, string bucket,
        ListingQuery query, ListingQuery indexQuery) => index.GetAsync(bucket, query, indexQuery, UnexpectedScan, UnexpectedScan, CancellationToken.None);

    private static Task<ListingCandidates> FallbackOnly(ISharedFilesystemListingIndex index, string bucket,
        ListingQuery query, string[] names) => index.GetAsync(bucket, query, query,
        (observe, _, _) => Scan(query, names, observe), UnexpectedScan, CancellationToken.None);

    private static (ListingCandidates, bool) UnexpectedScan(ListingEntryObserver? observer, Func<bool>? abandoned,
        CancellationToken token) => throw new InvalidOperationException("This page must not scan/build.");

    private static (ListingCandidates Page, bool HasSymlinks) Scan(ListingQuery query, string[] names, ListingEntryObserver? observer) =>
        (Scan(query, names, observer, new ListingStatistics { ScannedEntries = names.Length }), false);

    private static ListingCandidates Scan(ListingQuery query, string[] names) => Scan(query, names, observer: null, new());

    private static ListingCandidates Scan(ListingQuery query, string[] names, ListingEntryObserver? observer, ListingStatistics stats)
    {
        var selector = new ListingPageSelector(query, stats, observer);
        foreach (var name in names) selector.ConsiderKey(name);
        return selector.Finish();
    }

    private sealed class Replicas : IAsyncDisposable
    {
        private readonly ConnectionMultiplexer _left;
        private readonly ConnectionMultiplexer _right;
        private readonly string _prefix;
        public ISharedFilesystemListingIndex A { get; }
        public ISharedFilesystemListingIndex B { get; }
        public RedisSettings Settings { get; }
        public ConnectionMultiplexer Connection => _left;
        public ConnectionMultiplexer OtherConnection => _right;
        public IDatabase Database => _left.GetDatabase(Settings.Database);
        public RedisKey ActiveKey => $"{_prefix}:active";

        private Replicas(ConnectionMultiplexer left, ConnectionMultiplexer right, FilesystemListingIndexSettings indexSettings, int? database)
        {
            _left = left;
            _right = right;
            Settings = new RedisSettings { KeyPrefix = $"test-{Guid.NewGuid():N}", Database = database ?? left.GetDatabase().Database };
            _prefix = $"{Settings.KeyPrefix}:lamina:list:v2";
            var settings = Options.Create(Settings);
            A = NewIndex(_left);
            B = NewIndex(_right);
            RedisFilesystemListingIndex NewIndex(ConnectionMultiplexer connection) => new(connection, settings,
                Options.Create(indexSettings),
                new FilesystemScanCoordinator(Options.Create(new FilesystemScanSettings())),
                NullLogger<RedisFilesystemListingIndex>.Instance);
        }

        public static async Task<Replicas> ConnectAsync(FilesystemListingIndexSettings? indexSettings = null, int? database = null)
        {
            var config = ConfigurationOptions.Parse(Environment.GetEnvironmentVariable("LAMINA_TEST_REDIS_CONNECTION_STRING")
                ?? throw new InvalidOperationException("An isolated test Redis must be explicitly configured."));
            var left = await ConnectionMultiplexer.ConnectAsync(config);
            try
            {
                var right = await ConnectionMultiplexer.ConnectAsync(config);
                try
                {
                    return new Replicas(left, right, indexSettings ?? new(), database);
                }
                catch { right.Dispose(); throw; }
            }
            catch { left.Dispose(); throw; }
        }

        public async Task<IReadOnlyList<string>> KeysAsync(int database, string pattern)
        {
            var keys = new List<string>();
            var server = _left.GetServer(Assert.Single(_left.GetEndPoints()));
            await foreach (var key in server.KeysAsync(database, pattern))
                keys.Add(key.ToString());
            return keys;
        }

        public async Task<RedisKey> GetSingleManifestAsync()
        {
            var manifestKeys = new List<RedisKey>();
            var server = _left.GetServer(Assert.Single(_left.GetEndPoints()));
            await foreach (var key in server.KeysAsync(Database.Database, $"{_prefix}:index:*:manifest"))
                manifestKeys.Add(key);
            return Assert.Single(manifestKeys);
        }

        public async ValueTask DisposeAsync()
        {
            try
            {
                var server = _left.GetServer(Assert.Single(_left.GetEndPoints()));
                await foreach (var key in server.KeysAsync(Database.Database, $"{_prefix}:*"))
                    await Database.KeyDeleteAsync(key);
            }
            finally
            {
                _right.Dispose();
                _left.Dispose();
            }
        }
    }
}
