using System.Diagnostics;
using System.Security.Cryptography;
using System.Text;
using Lamina.Core.Models;
using Lamina.Storage.Core;
using Lamina.Storage.Core.Configuration;
using Lamina.Storage.Core.Listing;
using Lamina.Storage.Filesystem.Configuration;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using StackExchange.Redis;

namespace Lamina.Storage.Filesystem.Tests;

[Collection("Redis")]
public sealed class RedisFilesystemListingRegressionTests
{
    private const string Bucket = "bucket";
    private static readonly TimeSpan TestTimeout = TimeSpan.FromSeconds(15);
    private static readonly ListingQuery Scope = new(BucketType.GeneralPurpose, "dir/");

    [RedisFact]
    public async Task ConcurrentColdPagesOnAnotherReplicaReuseOneScanAndCancelIndependently()
    {
        await using var redis = await Replicas.ConnectAsync();
        using var testDeadline = new CancellationTokenSource(TestTimeout);
        using var canceled = CancellationTokenSource.CreateLinkedTokenSource(testDeadline.Token);
        // Initialize this connection's Redis capability check before the contested lookup.
        await redis.B.GetAsync("warmup", Scope, Scope, UnexpectedScan, ScanPage, testDeadline.Token);

        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var scans = 0;
        (ListingCandidates, bool) BuildScan(ListingEntryObserver? observe, Func<bool>? abandoned, CancellationToken token)
        {
            Interlocked.Increment(ref scans);
            entered.TrySetResult();
            release.Task.WaitAsync(token).GetAwaiter().GetResult();
            return ScanPage(observe, abandoned, token);
        }

        var owner = Task.Run(() => redis.A.GetAsync(Bucket, Scope, Scope, UnexpectedScan, BuildScan, testDeadline.Token));
        Task<ListingCandidates>[] followers = [];
        Task<ListingCandidates>? canceledFollower = null;
        try
        {
            await entered.Task.WaitAsync(testDeadline.Token);
            var nextPage = new ListingQuery(BucketType.GeneralPurpose, Scope.Prefix,
                after: new ListingPosition(Scope.Order, "dir/a"), maxKeys: 1);
            followers = [
                redis.B.GetAsync(Bucket, Scope, Scope, UnexpectedScan, UnexpectedScan, testDeadline.Token),
                redis.B.GetAsync(Bucket, nextPage, Scope, UnexpectedScan, UnexpectedScan, testDeadline.Token)
            ];
            var pendingCancellation = redis.B.GetAsync(Bucket, Scope, Scope, UnexpectedScan, UnexpectedScan, canceled.Token);
            canceledFollower = pendingCancellation;
            // Same connection/primary: the initial competing lookups were queued before the ping.
            await redis.OtherDatabase.PingAsync().WaitAsync(testDeadline.Token);
            await canceled.CancelAsync();
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => pendingCancellation.WaitAsync(TestTimeout));
            Assert.False(owner.IsCompleted);

            release.TrySetResult();
            var first = await owner.WaitAsync(testDeadline.Token);
            var pages = await Task.WhenAll(followers).WaitAsync(testDeadline.Token);
            Assert.Equal(first.Entries, pages[0].Entries);
            Assert.Equal(new[] { "dir/b", "dir/c" }, pages[1].Entries.Select(entry => entry.Name));
            Assert.Equal(1, scans);
        }
        finally
        {
            release.TrySetResult();
            await testDeadline.CancelAsync();
            var pending = followers.Append(owner);
            if (canceledFollower is not null) pending = pending.Append(canceledFollower);
            await DrainAsync(pending);
        }
    }

    [RedisFact]
    public async Task CancelingColdBuildOwnerDoesNotPreventWaitingReplicaFromGettingAnIndexedPage()
    {
        await using var redis = await Replicas.ConnectAsync();
        using var testDeadline = new CancellationTokenSource(TestTimeout);
        using var ownerCancellation = CancellationTokenSource.CreateLinkedTokenSource(testDeadline.Token);
        await redis.B.GetAsync("warmup", Scope, Scope, UnexpectedScan, ScanPage, testDeadline.Token);

        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var scans = 0;
        (ListingCandidates, bool) BuildScan(ListingEntryObserver? observe, Func<bool>? abandoned, CancellationToken token)
        {
            Interlocked.Increment(ref scans);
            entered.TrySetResult();
            release.Task.WaitAsync(token).GetAwaiter().GetResult();
            return ScanPage(observe, abandoned, token);
        }

        var owner = Task.Run(() => redis.A.GetAsync(Bucket, Scope, Scope, UnexpectedScan, BuildScan, ownerCancellation.Token));
        Task<ListingCandidates>? follower = null;
        try
        {
            await entered.Task.WaitAsync(testDeadline.Token);
            follower = redis.B.GetAsync(Bucket, Scope, Scope, UnexpectedScan, UnexpectedScan, testDeadline.Token);
            await redis.OtherDatabase.PingAsync().WaitAsync(testDeadline.Token);
            await ownerCancellation.CancelAsync();
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => owner.WaitAsync(TestTimeout));
            release.TrySetResult();
            var result = await follower.WaitAsync(testDeadline.Token);
            Assert.Equal("hit", result.Statistics.IndexOutcome);
            Assert.Equal(1, scans);
            Assert.Equal(new[] { "dir/a", "dir/b", "dir/c" }, result.Entries.Select(entry => entry.Name));
            var hit = await redis.B.GetAsync(Bucket, Scope, Scope, UnexpectedScan, UnexpectedScan, testDeadline.Token);
            Assert.Equal(result.Entries, hit.Entries);
        }
        finally
        {
            release.TrySetResult();
            await testDeadline.CancelAsync();
            await DrainAsync(follower is null ? [owner] : [owner, follower]);
        }
    }

    [RedisFact]
    public async Task ThirdColdScopeWaitsForGlobalBuildCapacityWithoutFallbackScan()
    {
        await using var redis = await Replicas.ConnectAsync(scanConcurrency: 2);
        using var testDeadline = new CancellationTokenSource(TestTimeout);

        var firstEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var secondEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var firstRelease = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var secondRelease = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var thirdEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var first = Task.Run(() => redis.A.GetAsync("first", Scope, Scope, UnexpectedScan,
            BlockedBuild(firstEntered, firstRelease), testDeadline.Token));
        var second = Task.Run(() => redis.B.GetAsync("second", Scope, Scope, UnexpectedScan,
            BlockedBuild(secondEntered, secondRelease), testDeadline.Token));
        Task<ListingCandidates>? third = null;
        try
        {
            await Task.WhenAll(firstEntered.Task, secondEntered.Task).WaitAsync(testDeadline.Token);
            // Replica B still has one local scan slot available, so only the
            // distributed build limit can keep the third scope from scanning.
            third = redis.B.GetAsync("third", Scope, Scope, UnexpectedScan,
                (observe, abandoned, token) =>
                {
                    thirdEntered.TrySetResult();
                    return ScanPage(observe, abandoned, token);
                }, testDeadline.Token);
            await redis.OtherDatabase.PingAsync().WaitAsync(testDeadline.Token);
            var observation = Task.Delay(TimeSpan.FromMilliseconds(500), testDeadline.Token);
            Assert.Same(observation, await Task.WhenAny(third, thirdEntered.Task, observation));

            firstRelease.TrySetResult();
            await first.WaitAsync(testDeadline.Token);
            Assert.Equal("build", (await third.WaitAsync(testDeadline.Token)).Statistics.IndexOutcome);
            Assert.True(thirdEntered.Task.IsCompletedSuccessfully);
            Assert.False(second.IsCompleted);
        }
        finally
        {
            firstRelease.TrySetResult();
            secondRelease.TrySetResult();
            await testDeadline.CancelAsync();
            await DrainAsync(third is null ? [first, second] : [first, second, third]);
        }

        static IndexedFilesystemScan BlockedBuild(TaskCompletionSource entered, TaskCompletionSource release) =>
            (observe, abandoned, token) =>
            {
                entered.TrySetResult();
                release.Task.WaitAsync(token).GetAwaiter().GetResult();
                return ScanPage(observe, abandoned, token);
            };
    }

    [RedisFact]
    public async Task GlobalBuildCapacityFollowsScanConcurrency()
    {
        await using var redis = await Replicas.ConnectAsync(scanConcurrency: 1);
        using var testDeadline = new CancellationTokenSource(TestTimeout);

        var firstEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var firstRelease = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var secondEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var first = Task.Run(() => redis.A.GetAsync("first", Scope, Scope, UnexpectedScan,
            (observe, abandoned, token) =>
            {
                firstEntered.TrySetResult();
                firstRelease.Task.WaitAsync(token).GetAwaiter().GetResult();
                return ScanPage(observe, abandoned, token);
            }, testDeadline.Token));
        Task<ListingCandidates>? second = null;
        try
        {
            await firstEntered.Task.WaitAsync(testDeadline.Token);
            // Replica B has a free local scan slot: only the cluster-wide build limit,
            // equal to StorageCoordinator:Scans:MaxConcurrency (1), keeps it from building.
            second = redis.B.GetAsync("second", Scope, Scope, UnexpectedScan,
                (observe, abandoned, token) =>
                {
                    secondEntered.TrySetResult();
                    return ScanPage(observe, abandoned, token);
                }, testDeadline.Token);
            var observation = Task.Delay(TimeSpan.FromMilliseconds(500), testDeadline.Token);
            Assert.Same(observation, await Task.WhenAny(second, secondEntered.Task, observation));

            firstRelease.TrySetResult();
            await first.WaitAsync(testDeadline.Token);
            Assert.Equal("build", (await second.WaitAsync(testDeadline.Token)).Statistics.IndexOutcome);
        }
        finally
        {
            firstRelease.TrySetResult();
            await testDeadline.CancelAsync();
            await DrainAsync(second is null ? [first] : [first, second]);
        }
    }

    [RedisFact]
    public async Task ActiveBuildRenewsItsLeaseAndPublishesAfterOriginalExpiry()
    {
        var leaseDuration = TimeSpan.FromSeconds(1.2);
        await using var redis = await Replicas.ConnectAsync(leaseDuration, TimeSpan.FromMilliseconds(200));
        using var testDeadline = new CancellationTokenSource(TestTimeout);

        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        (ListingCandidates, bool) BuildScan(ListingEntryObserver? observe, Func<bool>? abandoned, CancellationToken token)
        {
            entered.TrySetResult();
            release.Task.WaitAsync(token).GetAwaiter().GetResult();
            return ScanPage(observe, abandoned, token);
        }

        var owner = Task.Run(() => redis.A.GetAsync(Bucket, Scope, Scope, UnexpectedScan, BuildScan, testDeadline.Token));
        Task<ListingCandidates>? follower = null;
        try
        {
            await entered.Task.WaitAsync(testDeadline.Token);
            var started = Stopwatch.GetTimestamp();
            var key = Assert.Single(await redis.KeysAsync("index:*:lease"));
            var originalOwner = await redis.Database.StringGetAsync(key);
            Assert.False(originalOwner.IsNull);
            var previousTtl = await ReadLiveTtlAsync();
            var renewals = 0;
            // Observe actual TTL increases rather than waiting for predetermined
            // heartbeat times; keep the scan blocked past the original lifetime.
            while (renewals < 2 || Stopwatch.GetElapsedTime(started) < leaseDuration)
            {
                await Task.Delay(TimeSpan.FromMilliseconds(25), testDeadline.Token);
                var ttl = await ReadLiveTtlAsync();
                if (ttl - previousTtl > TimeSpan.FromMilliseconds(50)) renewals++;
                previousTtl = ttl;
            }
            Assert.Equal(originalOwner, await redis.Database.StringGetAsync(key));

            follower = redis.B.GetAsync(Bucket, Scope, Scope, UnexpectedScan, UnexpectedScan, testDeadline.Token);
            await redis.OtherDatabase.PingAsync().WaitAsync(testDeadline.Token);
            release.TrySetResult();
            var built = await owner.WaitAsync(testDeadline.Token);
            Assert.Equal("build", built.Statistics.IndexOutcome);
            var page = await follower.WaitAsync(testDeadline.Token);
            Assert.Equal(built.Entries, page.Entries);
            var hit = await redis.B.GetAsync(Bucket, Scope, Scope, UnexpectedScan, UnexpectedScan, testDeadline.Token);
            Assert.Equal("hit", hit.Statistics.IndexOutcome);
            Assert.Equal(built.Entries, hit.Entries);

            async Task<TimeSpan> ReadLiveTtlAsync()
            {
                var ttl = await redis.Database.KeyTimeToLiveAsync(key);
                Assert.True(ttl > TimeSpan.Zero, "A running build lost its Redis lease.");
                return ttl.GetValueOrDefault();
            }
        }
        finally
        {
            release.TrySetResult();
            await testDeadline.CancelAsync();
            await DrainAsync(follower is null ? [owner] : [owner, follower]);
        }
    }

    [RedisFact]
    public async Task RenewalBetweenAppendBatchesDoesNotAlterPublishedDeadlines()
    {
        await using var redis = await Replicas.ConnectAsync();
        var db = redis.Database;
        var id = Guid.NewGuid().ToString("N");
        var root = redis.KeyPrefix;
        var scopeId = FormattableString.Invariant($"{Bucket.Length}:{Bucket}:{(int)Scope.Order}:{Scope.Delimiter}:{Scope.Prefix}");
        var scope = root + ":index:" + Digest(scopeId);
        var namesPrefix = scope + ":names:";
        var bucketRoot = root + ":bucket:" + Digest(Bucket.ToUpperInvariant());
        RedisKey[] scopeKeys = [
            root + ":active", root + ":volume-state", root + ":bucket-state:" + Digest(Bucket.ToUpperInvariant()),
            scope + ":manifest", scope + ":lease", root + ":builds", root + ":charges", root + ":deadlines",
            bucketRoot + ":scopes:" + Digest(ListingPathProjection.Fold(ListingPathProjection.ScopeDirectory(Scope.Prefix))),
            bucketRoot + ":seq", bucketRoot + ":catchup", bucketRoot + ":catchup-deadlines",
            bucketRoot + ":journal", scope + ":staging"
        ];
        RedisKey[] keys = [.. scopeKeys, scope + ":uncacheable"];
        RedisKey[] uploadKeys = [.. scopeKeys, namesPrefix + id, scope + ":uncacheable"];
        var bounds = RedisListingEncoding.Bounds(Scope);
        var reply = (RedisResult[])(await db.ScriptEvaluateAsync(RedisListingScripts.ReadOrAcquire, keys,
            [namesPrefix, bounds.Lower, bounds.Upper, Scope.CandidateLimit, 30_000, id, 120_000, 30_000, 2, "1",
                scope, $"{Bucket}\0{(int)Scope.Order}\0\0{Scope.Prefix}"]))!;
        Assert.Equal("build", (string?)reply[0]);
        RedisValue[] owner = [(string?)reply[1], (string?)reply[2], (string?)reply[3], id];
        var hardDeadline = (long)reply[4];

        var names = Enumerable.Range(0, 300).Select(i => FormattableString.Invariant($"dir/item{i:D3}")).ToArray();
        var members = names.Select(name => (RedisValue)RedisListingEncoding.Member(name, 0,
            Scope.Order, RedisListingEncoding.MemberLength(name, Scope.Order))).ToArray();
        Assert.Equal("ok", (string?)await db.ScriptEvaluateAsync(RedisListingScripts.Reserve, uploadKeys,
            [.. owner, 100_000, 200_000, namesPrefix]));
        Assert.Equal(1L, (long)await db.ScriptEvaluateAsync(RedisListingScripts.Append, uploadKeys, [.. owner, 256, .. members[..256]]));
        var beforeRenewal = await ReadDeadlinesAsync();
        Assert.Equal(1L, (long)await db.ScriptEvaluateAsync(RedisListingScripts.Renew, uploadKeys, [.. owner, 60_000, hardDeadline]));
        var afterRenewal = await ReadDeadlinesAsync();
        Assert.True(afterRenewal[1] > beforeRenewal[1]);
        Assert.Equal(afterRenewal[1], afterRenewal[2]);
        Assert.Equal(1L, (long)await db.ScriptEvaluateAsync(RedisListingScripts.Append, uploadKeys,
            [.. owner, members.Length - 256, .. members[256..]]));

        Assert.False((await db.ScriptEvaluateAsync(RedisListingScripts.OpenStaging, uploadKeys, owner)).IsNull);
        Assert.Equal(1L, (long)await db.ScriptEvaluateAsync(RedisListingScripts.Publish, uploadKeys, [.. owner, 120_000, 30_000, hardDeadline]));
        Assert.False(await db.KeyExistsAsync(keys[4]));
        Assert.Null(await db.SortedSetScoreAsync(keys[5], id));
        var published = await ReadDeadlinesAsync();
        Assert.True(published[0] > 0);
        Assert.Equal(published[0], published[1]);
        Assert.Equal(published[0], published[2]);
        // A renewal timed to run after Publish must neither shorten nor extend
        // the committed index's TTL, and cannot recreate the build lease.
        Assert.Equal(0L, (long)await db.ScriptEvaluateAsync(RedisListingScripts.Renew, uploadKeys, [.. owner, 1_000, hardDeadline]));
        Assert.Equal(0L, (long)await db.ScriptEvaluateAsync(RedisListingScripts.Renew, uploadKeys, [.. owner, 90_000, hardDeadline]));
        Assert.Equal(published, await ReadDeadlinesAsync());
        Assert.False(await db.KeyExistsAsync(keys[4]));

        var hit = await redis.B.GetAsync(Bucket, Scope, Scope, UnexpectedScan, UnexpectedScan, CancellationToken.None);
        Assert.Equal("hit", hit.Statistics.IndexOutcome);
        Assert.Equal(names, hit.Entries.Select(entry => entry.Name));

        static string Digest(string value) => Convert.ToHexString(SHA256.HashData(Encoding.UTF8.GetBytes(value)));

        async Task<long[]> ReadDeadlinesAsync()
        {
            var raw = (RedisResult[])(await db.ScriptEvaluateAsync("""
                local t = redis.call('TIME')
                local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
                local function deadline(key)
                    local ttl = redis.call('PTTL', key)
                    if ttl < 0 then return ttl end
                    return now + ttl
                end
                return {deadline(KEYS[1]), deadline(KEYS[2]), tonumber(redis.call('ZSCORE', KEYS[3], ARGV[1]))}
                """, [keys[3], uploadKeys[14], keys[7]], [id]))!;
            return raw.Select(value => (long)value).ToArray();
        }
    }

    [RedisFact]
    public Task SymlinkScopeRejectsWaitingPagesWithoutScanningOrRebuilding() =>
        AssertUncacheableScopeRejectsWaitingPages(hasSymlinks: true);

    [RedisFact]
    public Task OverBudgetScopeRejectsWaitingPagesWithoutScanningOrRebuilding() =>
        AssertUncacheableScopeRejectsWaitingPages(hasSymlinks: false);

    private static async Task AssertUncacheableScopeRejectsWaitingPages(bool hasSymlinks)
    {
        await using var redis = await Replicas.ConnectAsync(indexSizeLimit: hasSymlinks ? 1_000_000 : 512);
        using var testDeadline = new CancellationTokenSource(TestTimeout);

        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var owner = Task.Run(() => redis.A.GetAsync(Bucket, Scope, Scope, UnexpectedScan, (observe, abandoned, token) =>
        {
            entered.TrySetResult();
            release.Task.WaitAsync(token).GetAwaiter().GetResult();
            return (ScanPage(observe, abandoned, token).Item1, hasSymlinks);
        }, testDeadline.Token));

        Task<ListingCandidates>[] followers = [];
        try
        {
            await entered.Task.WaitAsync(testDeadline.Token);
            var bounded = new ListingQuery(BucketType.GeneralPurpose, "dir/b", maxKeys: 1);
            followers = [
                redis.B.GetAsync(Bucket, bounded, Scope, UnexpectedScan, UnexpectedScan, testDeadline.Token),
                redis.B.GetAsync(Bucket, bounded, Scope, UnexpectedScan, UnexpectedScan, testDeadline.Token)
            ];
            await redis.OtherDatabase.PingAsync().WaitAsync(testDeadline.Token);
            Assert.All(followers, follower => Assert.False(follower.IsCompleted));
            release.TrySetResult();

            var built = await owner.WaitAsync(testDeadline.Token);
            Assert.Equal(hasSymlinks ? "fallback_symlink" : "fallback_budget_exhausted", built.Statistics.IndexOutcome);
            // The scope cannot be indexed: its waiters are rejected, never scanned without building.
            foreach (var follower in followers)
                await Assert.ThrowsAsync<StorageOverloadedException>(() => follower.WaitAsync(testDeadline.Token));
            Assert.Empty(await redis.KeysAsync("index:*:manifest"));
        }
        finally
        {
            release.TrySetResult();
            await testDeadline.CancelAsync();
            await DrainAsync(followers.Append(owner));
        }
    }

    [RedisFact]
    public async Task HardBuildDeadlineStopsRenewalDespiteLiveRedisGenerations()
    {
        await using var redis = await Replicas.ConnectAsync(TimeSpan.FromMilliseconds(650),
            TimeSpan.FromMilliseconds(100), absoluteExpirationSeconds: 2);
        using var testDeadline = new CancellationTokenSource(TestTimeout);

        var entered = new TaskCompletionSource<Func<bool>>(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var owner = Task.Run(() => redis.A.GetAsync(Bucket, Scope, Scope, UnexpectedScan, (observe, abandoned, token) =>
        {
            entered.TrySetResult(abandoned!);
            release.Task.WaitAsync(token).GetAwaiter().GetResult();
            return ScanPage(observe, abandoned, token);
        }, testDeadline.Token));

        try
        {
            var abandoned = await entered.Task.WaitAsync(testDeadline.Token);
            var scanStarted = Stopwatch.GetTimestamp();
            var lease = Assert.Single(await redis.KeysAsync("index:*:lease"));
            var bucket = Assert.Single(await redis.KeysAsync("bucket-state:*"));
            RedisKey volume = redis.KeyPrefix + ":volume-state";
            Assert.True(await redis.Database.KeyExpireAsync(bucket, TimeSpan.FromSeconds(30)));
            Assert.True(await redis.Database.KeyExpireAsync(volume, TimeSpan.FromSeconds(30)));
            Assert.False(abandoned());
            while (!abandoned())
                await Task.Delay(TimeSpan.FromMilliseconds(20), testDeadline.Token);

            Assert.True(Stopwatch.GetElapsedTime(scanStarted) >= TimeSpan.FromSeconds(1),
                "The lease expired before the hard deadline instead of being renewed.");
            Assert.False(await redis.Database.KeyExistsAsync(lease));
            Assert.True(await redis.Database.KeyExistsAsync(bucket));
            Assert.True(await redis.Database.KeyExistsAsync(volume));
            release.TrySetResult();

            var fallback = await owner.WaitAsync(testDeadline.Token);
            Assert.StartsWith("fallback_", fallback.Statistics.IndexOutcome);
            Assert.Equal(new[] { "dir/a", "dir/b", "dir/c" }, fallback.Entries.Select(entry => entry.Name));
            Assert.Empty(await redis.KeysAsync("index:*:manifest"));
        }
        finally
        {
            release.TrySetResult();
            await testDeadline.CancelAsync();
            await DrainAsync([owner]);
        }
    }

    [RedisFact]
    public async Task ReplacedBuildOwnerCannotPublishOrRemoveSuccessorsLease()
    {
        await using var redis = await Replicas.ConnectAsync(TimeSpan.FromSeconds(2), TimeSpan.FromMilliseconds(200));
        using var testDeadline = new CancellationTokenSource(TestTimeout);

        var oldEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var oldRelease = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var newEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var newRelease = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        Func<bool>? oldAbandoned = null;
        var oldBuild = BlockedBuild("dir/old", oldEntered, oldRelease);
        var oldOwner = Task.Run(() => redis.A.GetAsync(Bucket, Scope, Scope, UnexpectedScan,
            (observe, abandoned, token) =>
            {
                oldAbandoned = abandoned;
                return oldBuild(observe, abandoned, token);
            }, testDeadline.Token));
        Task<ListingCandidates>? successor = null;
        try
        {
            await oldEntered.Task.WaitAsync(testDeadline.Token);
            var lease = Assert.Single(await redis.KeysAsync("index:*:lease"));
            var oldToken = await redis.Database.StringGetAsync(lease);
            Assert.False(oldToken.IsNull);
            Assert.True(await redis.Database.KeyDeleteAsync(lease));
            // Wait until a real heartbeat observed the loss, with the old scan
            // still held open. That heartbeat must not reconstruct its lease.
            Assert.NotNull(oldAbandoned);
            while (!oldAbandoned())
                await Task.Delay(TimeSpan.FromMilliseconds(20), testDeadline.Token);
            Assert.False(await redis.Database.KeyExistsAsync(lease));

            successor = Task.Run(() => redis.B.GetAsync(Bucket, Scope, Scope, UnexpectedScan,
                BlockedBuild("dir/new", newEntered, newRelease), testDeadline.Token));
            await newEntered.Task.WaitAsync(testDeadline.Token);
            var newToken = await redis.Database.StringGetAsync(lease);
            Assert.False(newToken.IsNull);
            Assert.NotEqual(oldToken, newToken);

            oldRelease.TrySetResult();
            await oldOwner.WaitAsync(testDeadline.Token);
            Assert.Empty(await redis.KeysAsync("index:*:manifest"));
            Assert.Equal(newToken, await redis.Database.StringGetAsync(lease));

            newRelease.TrySetResult();
            Assert.Equal("build", (await successor.WaitAsync(testDeadline.Token)).Statistics.IndexOutcome);
            var hit = await redis.A.GetAsync(Bucket, Scope, Scope, UnexpectedScan, UnexpectedScan, testDeadline.Token);
            Assert.Equal("hit", hit.Statistics.IndexOutcome);
            Assert.Equal("dir/new", Assert.Single(hit.Entries).Name);
        }
        finally
        {
            oldRelease.TrySetResult();
            newRelease.TrySetResult();
            await testDeadline.CancelAsync();
            await DrainAsync(successor is null ? [oldOwner] : [oldOwner, successor]);
        }

        static IndexedFilesystemScan BlockedBuild(string name, TaskCompletionSource entered, TaskCompletionSource release) =>
            (observe, _, token) =>
            {
                entered.TrySetResult();
                release.Task.WaitAsync(token).GetAwaiter().GetResult();
                var selector = new ListingPageSelector(Scope, observer: observe);
                selector.ConsiderKey(name);
                return (selector.Finish(), false);
            };
    }

    [RedisFact]
    public async Task BusyReplicaRejectsExcessWaitersWithoutStartingFallbackScans()
    {
        await using var redis = await Replicas.ConnectAsync(scanQueueCapacity: 1);
        using var testDeadline = new CancellationTokenSource(TestTimeout);

        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        (ListingCandidates, bool) BuildScan(ListingEntryObserver? observe, Func<bool>? abandoned, CancellationToken token)
        {
            entered.TrySetResult();
            release.Task.WaitAsync(token).GetAwaiter().GetResult();
            return ScanPage(observe, abandoned, token);
        }

        var owner = Task.Run(() => redis.A.GetAsync(Bucket, Scope, Scope, UnexpectedScan, BuildScan, testDeadline.Token));
        Task<ListingCandidates>[] followers = [];
        try
        {
            await entered.Task.WaitAsync(testDeadline.Token);
            followers = [
                redis.B.GetAsync(Bucket, Scope, Scope, UnexpectedScan, UnexpectedScan, testDeadline.Token),
                redis.B.GetAsync(Bucket, Scope, Scope, UnexpectedScan, UnexpectedScan, testDeadline.Token)
            ];
            var rejected = await Task.WhenAny(followers).WaitAsync(testDeadline.Token);
            await Assert.ThrowsAsync<StorageOverloadedException>(() => rejected);
            var waiting = Assert.Single(followers, follower => follower != rejected);
            Assert.False(waiting.IsCompleted);

            release.TrySetResult();
            var built = await owner.WaitAsync(testDeadline.Token);
            Assert.Equal(built.Entries, (await waiting.WaitAsync(testDeadline.Token)).Entries);
        }
        finally
        {
            release.TrySetResult();
            await testDeadline.CancelAsync();
            await DrainAsync(followers.Append(owner));
        }
    }

    [RedisFact]
    public async Task DirtyScopeWaitsForTheMutationAndBuildsCurrentData()
    {
        await using var redis = await Replicas.ConnectAsync();
        using var testDeadline = new CancellationTokenSource(TestTimeout);

        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var stale = Task.Run(() => redis.A.GetAsync(Bucket, Scope, Scope, UnexpectedScan, (observe, _, token) =>
        {
            entered.TrySetResult();
            release.Task.WaitAsync(token).GetAwaiter().GetResult();
            var selector = new ListingPageSelector(Scope, observer: observe);
            selector.ConsiderKey("dir/stale");
            return (selector.Finish(), false);
        }, testDeadline.Token));

        try
        {
            await entered.Task.WaitAsync(testDeadline.Token);
            Task<ListingCandidates> current;
            await using (await redis.B.BeginMutationAsync(Bucket, volumeWide: false, testDeadline.Token))
            {
                // No scan without an index while the coarse mutation runs: the listing waits.
                current = redis.B.GetAsync(Bucket, Scope, Scope, UnexpectedScan, ScanPage, testDeadline.Token);
                await Task.Delay(300, testDeadline.Token);
                Assert.False(current.IsCompleted);
                Assert.False(stale.IsCompleted);
            }

            release.TrySetResult();
            await stale.WaitAsync(testDeadline.Token);
            var rebuilt = await current.WaitAsync(testDeadline.Token);
            Assert.Equal("build", rebuilt.Statistics.IndexOutcome);
            Assert.Equal(new[] { "dir/a", "dir/b", "dir/c" }, rebuilt.Entries.Select(entry => entry.Name));
        }
        finally
        {
            release.TrySetResult();
            await testDeadline.CancelAsync();
            await DrainAsync([stale]);
        }
    }

    [RedisFact]
    public async Task MutationFencesAndReleasesStaleBuildBeforeItsScanReturns()
    {
        await using var redis = await Replicas.ConnectAsync(TimeSpan.FromMinutes(2),
            TimeSpan.FromMilliseconds(100), scanConcurrency: 2);
        using var testDeadline = new CancellationTokenSource(TestTimeout);

        var staleEntered = new TaskCompletionSource<Func<bool>>(TaskCreationOptions.RunContinuationsAsynchronously);
        var staleRelease = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var unaffectedEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var unaffectedRelease = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var stale = Task.Run(() => redis.A.GetAsync(Bucket, Scope, Scope, UnexpectedScan, (observe, abandoned, token) =>
        {
            staleEntered.TrySetResult(abandoned!);
            staleRelease.Task.WaitAsync(token).GetAwaiter().GetResult();
            token.ThrowIfCancellationRequested();
            var selector = new ListingPageSelector(Scope, observer: observe);
            selector.ConsiderKey("dir/stale");
            return (selector.Finish(), false);
        }, testDeadline.Token));

        Task<ListingCandidates>? unaffected = null;
        try
        {
            var staleAbandoned = await staleEntered.Task.WaitAsync(testDeadline.Token);
            var staleKey = Assert.Single(await redis.KeysAsync("index:*:lease"));
            unaffected = Task.Run(() => redis.B.GetAsync("unaffected", Scope, Scope, UnexpectedScan, (observe, abandoned, token) =>
            {
                unaffectedEntered.TrySetResult();
                unaffectedRelease.Task.WaitAsync(token).GetAwaiter().GetResult();
                return ScanPage(observe, abandoned, token);
            }, testDeadline.Token));
            await unaffectedEntered.Task.WaitAsync(testDeadline.Token);
            var unaffectedKey = Assert.Single(await redis.KeysAsync("index:*:lease"), key => key != staleKey);
            var unaffectedOwner = await redis.Database.StringGetAsync(unaffectedKey);
            Assert.False(unaffectedOwner.IsNull);

            await using (await redis.B.BeginMutationAsync(Bucket, volumeWide: false, testDeadline.Token)) { }
            while (!staleAbandoned() || await redis.Database.KeyExistsAsync(staleKey))
                await Task.Delay(TimeSpan.FromMilliseconds(20), testDeadline.Token);
            Assert.Equal(unaffectedOwner, await redis.Database.StringGetAsync(unaffectedKey));

            var fresh = await redis.B.GetAsync(Bucket, Scope, Scope, UnexpectedScan, ScanPage, testDeadline.Token);
            Assert.Equal("build", fresh.Statistics.IndexOutcome);
            Assert.False(stale.IsCompleted);
            Assert.False(unaffected.IsCompleted);

            staleRelease.TrySetResult();
            Assert.Equal("fallback_write_race", (await stale.WaitAsync(testDeadline.Token)).Statistics.IndexOutcome);
            var hit = await redis.B.GetAsync(Bucket, Scope, Scope, UnexpectedScan, UnexpectedScan, testDeadline.Token);
            Assert.Equal(fresh.Entries, hit.Entries);
            unaffectedRelease.TrySetResult();
            Assert.Equal("build", (await unaffected.WaitAsync(testDeadline.Token)).Statistics.IndexOutcome);
        }
        finally
        {
            staleRelease.TrySetResult();
            unaffectedRelease.TrySetResult();
            await testDeadline.CancelAsync();
            await DrainAsync(unaffected is null ? [stale] : [stale, unaffected]);
        }
    }

    [RedisFact]
    public async Task QueuedColdBuildCanPublishAfterAFullLeaseInterval()
    {
        await using var redis = await Replicas.ConnectAsync();
        using var testDeadline = new CancellationTokenSource(TestTimeout);
        var activeScan = await redis.ScansA.AcquireAsync(testDeadline.Token);
        var owner = redis.A.GetAsync(Bucket, Scope, Scope, UnexpectedScan, ScanPage, testDeadline.Token);
        try
        {
            while (redis.ScansA.WaitingScans == 0)
            {
                if (owner.IsCompleted) await owner;
                await Task.Delay(TimeSpan.FromMilliseconds(10), testDeadline.Token);
            }

            // If ownership was granted while waiting, force expiry in the isolated
            // namespace instead of sleeping for the production two-minute lease.
            foreach (var lease in await redis.KeysAsync("index:*:lease"))
                await redis.Database.KeyExpireAsync(lease, TimeSpan.Zero);
            activeScan.Dispose();

            var first = await owner.WaitAsync(testDeadline.Token);
            Assert.Equal("build", first.Statistics.IndexOutcome);
            var hit = await redis.B.GetAsync(Bucket, Scope, Scope, UnexpectedScan, UnexpectedScan, testDeadline.Token);
            Assert.Equal(first.Entries, hit.Entries);
        }
        finally
        {
            activeScan.Dispose();
            await testDeadline.CancelAsync();
            await DrainAsync([owner]);
        }
    }

    [RedisTheory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task AnOwnerThatLeavesWithoutWaitersStopsItsBuildUnlessAbandonedBuildsContinue(bool continueAbandoned)
    {
        await using var redis = await Replicas.ConnectAsync(configure: settings => settings.ContinueAbandonedBuilds = continueAbandoned);
        using var testDeadline = new CancellationTokenSource(TestTimeout);
        using var ownerCancellation = CancellationTokenSource.CreateLinkedTokenSource(testDeadline.Token);
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var stopped = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        (ListingCandidates, bool) BuildScan(ListingEntryObserver? observe, Func<bool>? abandoned, CancellationToken token)
        {
            entered.TrySetResult();
            try { release.Task.WaitAsync(token).GetAwaiter().GetResult(); }
            catch (OperationCanceledException)
            {
                stopped.TrySetResult();
                throw;
            }
            return ScanPage(observe, abandoned, token);
        }

        var owner = Task.Run(() => redis.A.GetAsync(Bucket, Scope, Scope, UnexpectedScan, BuildScan, ownerCancellation.Token));
        try
        {
            await entered.Task.WaitAsync(testDeadline.Token);
            await ownerCancellation.CancelAsync();
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => owner.WaitAsync(TestTimeout));
            if (continueAbandoned)
            {
                await Task.Delay(300, testDeadline.Token);
                Assert.False(stopped.Task.IsCompleted);
                release.TrySetResult();
                var hit = await UntilAsync(() => redis.B.GetAsync(Bucket, Scope, Scope, UnexpectedScan, UnexpectedScan, testDeadline.Token),
                    "hit", testDeadline.Token);
                Assert.Equal(new[] { "dir/a", "dir/b", "dir/c" }, hit.Entries.Select(entry => entry.Name));
            }
            else
            {
                await stopped.Task.WaitAsync(testDeadline.Token);
                // The lease is released at once: another replica builds instead of waiting for it to expire.
                while ((await redis.KeysAsync("index:*:lease")).Count > 0) await Task.Delay(25, testDeadline.Token);
                var rebuilt = await redis.B.GetAsync(Bucket, Scope, Scope, UnexpectedScan, ScanPage, testDeadline.Token);
                Assert.Equal("build", rebuilt.Statistics.IndexOutcome);
            }
        }
        finally
        {
            release.TrySetResult();
            await testDeadline.CancelAsync();
            await DrainAsync([owner]);
        }
    }

    [RedisFact]
    public async Task ShutdownReleasesTheLeaseOfABuildInProgress()
    {
        await using var redis = await Replicas.ConnectAsync(configure: settings => settings.ContinueAbandonedBuilds = true);
        using var testDeadline = new CancellationTokenSource(TestTimeout);
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        (ListingCandidates, bool) BuildScan(ListingEntryObserver? observe, Func<bool>? abandoned, CancellationToken token)
        {
            entered.TrySetResult();
            token.WaitHandle.WaitOne();
            token.ThrowIfCancellationRequested();
            return ScanPage(observe, abandoned, token);
        }

        var owner = Task.Run(() => redis.A.GetAsync(Bucket, Scope, Scope, UnexpectedScan, BuildScan, testDeadline.Token));
        await entered.Task.WaitAsync(testDeadline.Token);
        Assert.NotEmpty(await redis.KeysAsync("index:*:lease"));
        await ((IAsyncDisposable)redis.A).DisposeAsync().AsTask().WaitAsync(testDeadline.Token);
        Assert.Empty(await redis.KeysAsync("index:*:lease"));
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => owner.WaitAsync(TestTimeout));
    }

    [RedisTheory]
    [InlineData(2, 1800)]
    [InlineData(1800, 2)]
    public async Task ServeStale_AnExpiredIndexServesWhileAnotherScanReplacesIt(int absoluteSeconds, int slidingSeconds)
    {
        await using var redis = await Replicas.ConnectAsync(absoluteExpirationSeconds: absoluteSeconds,
            configure: settings =>
            {
                settings.ServeStaleWhileRebuilding = true;
                settings.SlidingExpirationSeconds = slidingSeconds;
            });
        using var testDeadline = new CancellationTokenSource(TestTimeout);
        string[] names = ["dir/a", "dir/b"];
        var scans = 0;
        (ListingCandidates, bool) Scan(ListingEntryObserver? observe, Func<bool>? abandoned, CancellationToken token)
        {
            Interlocked.Increment(ref scans);
            var selector = new ListingPageSelector(Scope, observer: observe);
            foreach (var name in Volatile.Read(ref names)) selector.ConsiderKey(name);
            return (selector.Finish(), false);
        }

        Assert.Equal("build", (await redis.A.GetAsync(Bucket, Scope, Scope, UnexpectedScan, Scan, testDeadline.Token)).Statistics.IndexOutcome);
        var manifest = (await redis.KeysAsync("index:*:manifest")).Single();
        var first = (string?)await redis.Database.HashGetAsync(manifest, "id");
        Volatile.Write(ref names, ["dir/a", "dir/b", "dir/c"]);
        await Task.Delay(TimeSpan.FromSeconds(2.2), testDeadline.Token);

        var stale = await redis.B.GetAsync(Bucket, Scope, Scope, UnexpectedScan, Scan, testDeadline.Token);
        Assert.Equal("stale", stale.Statistics.IndexOutcome);
        Assert.Equal(new[] { "dir/a", "dir/b" }, stale.Entries.Select(entry => entry.Name));
        var fresh = await UntilAsync(() => redis.A.GetAsync(Bucket, Scope, Scope, UnexpectedScan, Scan, testDeadline.Token),
            "hit", testDeadline.Token);
        Assert.Equal(new[] { "dir/a", "dir/b", "dir/c" }, fresh.Entries.Select(entry => entry.Name));
        Assert.Equal(2, scans);
        // The replaced payload and its charge are gone.
        Assert.NotEqual(first, (string?)await redis.Database.HashGetAsync(manifest, "id"));
        Assert.Empty(await redis.KeysAsync($"index:*:names:{first}*"));
        Assert.False(await redis.Database.HashExistsAsync($"{redis.KeyPrefix}:charges", first));
    }

    [RedisFact]
    public async Task ServeStale_ARebuildEvictsTheLeastRecentlyReadIndexBeforeTheOneItReplaces()
    {
        // Two indexes of three names fit the budget, three do not.
        await using var redis = await Replicas.ConnectAsync(absoluteExpirationSeconds: 2, indexSizeLimit: 3200,
            configure: settings => settings.ServeStaleWhileRebuilding = true);
        using var testDeadline = new CancellationTokenSource(TestTimeout);
        var other = new ListingQuery(BucketType.GeneralPurpose, "other/");
        (ListingCandidates, bool) ScanOther(ListingEntryObserver? observe, Func<bool>? abandoned, CancellationToken token)
        {
            var selector = new ListingPageSelector(other, observer: observe);
            foreach (var name in new[] { "other/a", "other/b", "other/c" }) selector.ConsiderKey(name);
            return (selector.Finish(), false);
        }

        await redis.A.GetAsync(Bucket, other, other, UnexpectedScan, ScanOther, testDeadline.Token);
        await redis.A.GetAsync(Bucket, Scope, Scope, UnexpectedScan, ScanPage, testDeadline.Token);
        Assert.Equal(2, (await redis.KeysAsync("index:*:manifest")).Count);
        await Task.Delay(TimeSpan.FromSeconds(2.2), testDeadline.Token);

        Assert.Equal("stale", (await redis.B.GetAsync(Bucket, Scope, Scope, UnexpectedScan, ScanPage, testDeadline.Token))
            .Statistics.IndexOutcome);
        await UntilAsync(() => redis.B.GetAsync(Bucket, Scope, Scope, UnexpectedScan, ScanPage, testDeadline.Token),
            "hit", testDeadline.Token);
        // The other scope (read least recently) was evicted; no scope was marked unbuildable.
        Assert.Single(await redis.KeysAsync("index:*:manifest"));
        Assert.Empty(await redis.KeysAsync("index:*:uncacheable"));
    }

    private static async Task<ListingCandidates> UntilAsync(Func<Task<ListingCandidates>> read, string outcome,
        CancellationToken cancellationToken)
    {
        while (true)
        {
            var result = await read();
            if (result.Statistics.IndexOutcome == outcome) return result;
            await Task.Delay(25, cancellationToken);
        }
    }

    private static async Task DrainAsync(IEnumerable<Task<ListingCandidates>> tasks)
    {
        var drained = Task.WhenAll(tasks);
        try { await drained.WaitAsync(TestTimeout); }
        catch (Exception) when (drained.IsCompleted) { /* Test body observes results; cleanup must not mask its failure. */ }
    }

    private static (ListingCandidates, bool) UnexpectedScan(ListingEntryObserver? observer, Func<bool>? abandoned,
        CancellationToken token) => throw new InvalidOperationException("This page must not scan/build.");

    private static (ListingCandidates, bool) ScanPage(ListingEntryObserver? observer, Func<bool>? abandoned,
        CancellationToken token)
    {
        token.ThrowIfCancellationRequested();
        var selector = new ListingPageSelector(Scope, observer: observer);
        selector.ConsiderKey("dir/a");
        selector.ConsiderKey("dir/b");
        selector.ConsiderKey("dir/c");
        return (selector.Finish(), false);
    }

    private sealed class Replicas : IAsyncDisposable
    {
        private readonly ConnectionMultiplexer _a;
        private readonly ConnectionMultiplexer _b;
        private readonly RedisSettings _settings;
        private readonly string _prefix;
        public ISharedFilesystemListingIndex A { get; }
        public ISharedFilesystemListingIndex B { get; }
        public FilesystemScanCoordinator ScansA { get; }
        public string KeyPrefix => _prefix;
        public IDatabase Database => _a.GetDatabase(_settings.Database);
        public IDatabase OtherDatabase => _b.GetDatabase(_settings.Database);

        private Replicas(ConnectionMultiplexer a, ConnectionMultiplexer b, TimeSpan? leaseDuration, TimeSpan? renewInterval,
            int scanConcurrency, int scanQueueCapacity, int absoluteExpirationSeconds, long indexSizeLimit,
            Action<FilesystemListingIndexSettings>? configure)
        {
            _a = a;
            _b = b;
            _settings = new RedisSettings { KeyPrefix = $"test-{Guid.NewGuid():N}", Database = a.GetDatabase().Database };
            _prefix = $"{_settings.KeyPrefix}:lamina:list:v2";
            ScansA = NewScanCoordinator(scanConcurrency, scanQueueCapacity);
            var indexSettings = new FilesystemListingIndexSettings
            {
                AbsoluteExpirationSeconds = absoluteExpirationSeconds,
                SizeLimit = indexSizeLimit
            };
            configure?.Invoke(indexSettings);
            var settings = Options.Create(indexSettings);
            A = NewIndex(a, ScansA, leaseDuration, renewInterval, settings);
            B = NewIndex(b, NewScanCoordinator(scanConcurrency, scanQueueCapacity), leaseDuration, renewInterval, settings);
        }

        public static async Task<Replicas> ConnectAsync(TimeSpan? leaseDuration = null, TimeSpan? renewInterval = null,
            int scanConcurrency = 1, int scanQueueCapacity = 64, int absoluteExpirationSeconds = 1800,
            long indexSizeLimit = 128 * 1024 * 1024, Action<FilesystemListingIndexSettings>? configure = null)
        {
            var config = ConfigurationOptions.Parse(Environment.GetEnvironmentVariable("LAMINA_TEST_REDIS_CONNECTION_STRING")
                ?? throw new InvalidOperationException("An isolated test Redis must be explicitly configured."));
            var a = await ConnectionMultiplexer.ConnectAsync(config);
            try
            {
                var b = await ConnectionMultiplexer.ConnectAsync(config);
                try
                {
                    return new Replicas(a, b, leaseDuration, renewInterval, scanConcurrency, scanQueueCapacity, absoluteExpirationSeconds,
                        indexSizeLimit, configure);
                }
                catch { b.Dispose(); throw; }
            }
            catch { a.Dispose(); throw; }
        }

        private static FilesystemScanCoordinator NewScanCoordinator(int concurrency, int queueCapacity) =>
            new(Options.Create(new FilesystemScanSettings { MaxConcurrency = concurrency, QueueCapacity = queueCapacity }));

        private RedisFilesystemListingIndex NewIndex(ConnectionMultiplexer connection, FilesystemScanCoordinator scans,
            TimeSpan? leaseDuration, TimeSpan? renewInterval, IOptions<FilesystemListingIndexSettings> settings)
        {
            return leaseDuration is { } duration
                ? new(connection, Options.Create(_settings), settings, scans,
                    NullLogger<RedisFilesystemListingIndex>.Instance, duration, renewInterval!.Value, TimeSpan.FromMilliseconds(25))
                : new(connection, Options.Create(_settings), settings, scans, NullLogger<RedisFilesystemListingIndex>.Instance);
        }

        public async Task<List<RedisKey>> KeysAsync(string pattern)
        {
            var result = new List<RedisKey>();
            var server = _a.GetServer(Assert.Single(_a.GetEndPoints()));
            await foreach (var key in server.KeysAsync(Database.Database, $"{_prefix}:{pattern}"))
                result.Add(key);
            return result;
        }

        public async ValueTask DisposeAsync()
        {
            try
            {
                await ((IAsyncDisposable)A).DisposeAsync();
                await ((IAsyncDisposable)B).DisposeAsync();
                foreach (var key in await KeysAsync("*"))
                    await Database.KeyDeleteAsync(key);
            }
            finally
            {
                _b.Dispose();
                _a.Dispose();
            }
        }
    }
}
