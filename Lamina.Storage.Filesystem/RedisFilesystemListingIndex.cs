using System.Diagnostics;
using System.Security.Cryptography;
using System.Text;
using Lamina.Storage.Core;
using Lamina.Storage.Core.Configuration;
using Lamina.Storage.Core.Listing;
using Lamina.Storage.Filesystem.Configuration;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using StackExchange.Redis;

namespace Lamina.Storage.Filesystem;

/// <summary>Disposable, versioned Redis pages. No remote index is copied into a replica's steady-state RAM.</summary>
public sealed class RedisFilesystemListingIndex : ISharedFilesystemListingIndex
{
    private const int LeaseMilliseconds = 120_000;
    private const int UncacheableMilliseconds = 5_000;
    private const int UploadBatchSize = 256;
    private static readonly TimeSpan DefaultRenewInterval = TimeSpan.FromSeconds(30);
    private static readonly TimeSpan DefaultBusyPollInterval = TimeSpan.FromMilliseconds(250);
    private static readonly Version MinimumRedisVersion = new(6, 2);
    private readonly ConnectionMultiplexer _redis;
    private readonly IDatabase _database;
    private readonly FilesystemListingIndexSettings _settings;
    private readonly FilesystemScanCoordinator _scans;
    private readonly ILogger<RedisFilesystemListingIndex> _logger;
    private readonly string _root;
    private readonly string _epochKey;
    private readonly string _volume;
    private readonly long _absoluteMilliseconds;
    private readonly long _idleMilliseconds;
    private readonly int _leaseMilliseconds;
    private readonly TimeSpan _renewInterval;
    private readonly TimeSpan _busyPollInterval;
    private readonly SemaphoreSlim _waitingBuilds;
    private readonly SemaphoreSlim _checkGate = new(1);
    private long _workspaceBytes;
    private long _verifiedUntil;

    public RedisFilesystemListingIndex(ConnectionMultiplexer redis, IOptions<RedisSettings> redisSettings,
        IOptions<FilesystemListingIndexSettings> settings, FilesystemScanCoordinator scans, ILogger<RedisFilesystemListingIndex> logger)
        : this(redis, redisSettings, settings, scans, logger, TimeSpan.FromMilliseconds(LeaseMilliseconds),
            DefaultRenewInterval, DefaultBusyPollInterval)
    {
    }

    internal RedisFilesystemListingIndex(ConnectionMultiplexer redis, IOptions<RedisSettings> redisSettings,
        IOptions<FilesystemListingIndexSettings> settings, FilesystemScanCoordinator scans, ILogger<RedisFilesystemListingIndex> logger,
        TimeSpan leaseDuration, TimeSpan renewInterval, TimeSpan busyPollInterval)
    {
        _redis = redis;
        var options = redisSettings.Value;
        options.Validate();
        _settings = settings.Value;
        if (_settings.RedisSizeLimit is <= 0 or > FilesystemListingIndexSettings.MaxRedisSizeLimit ||
            _settings.SizeLimit <= 0 || _settings.MaxConcurrentBuilds <= 0 ||
            _settings.AbsoluteExpirationSeconds <= 0 || _settings.SlidingExpirationSeconds <= 0)
            throw new ArgumentException("Listing index expiration, size and concurrency limits must be valid.", nameof(settings));
        if (leaseDuration.TotalMilliseconds is < 3 or > int.MaxValue || renewInterval <= TimeSpan.Zero ||
            renewInterval >= leaseDuration || busyPollInterval <= TimeSpan.Zero)
            throw new ArgumentException("Listing index lease and polling intervals must be positive and renewal must precede expiry.");
        _database = redis.GetDatabase(options.Database);
        _root = options.QualifyKey("lamina:list:v1");
        _epochKey = _root + ":active";
        _volume = _root + ":volume-state";
        _absoluteMilliseconds = _settings.AbsoluteExpirationSeconds * 1000L;
        _idleMilliseconds = _settings.SlidingExpirationSeconds * 1000L;
        _leaseMilliseconds = (int)leaseDuration.TotalMilliseconds;
        _renewInterval = renewInterval;
        _busyPollInterval = busyPollInterval;
        _waitingBuilds = new SemaphoreSlim(scans.QueueCapacity, scans.QueueCapacity);
        _scans = scans;
        _logger = logger;
    }

    public async ValueTask<IAsyncDisposable> BeginMutationAsync(string bucket, bool volumeWide, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        RedisKey[] keys = [_epochKey, volumeWide ? _volume : BucketState(bucket)];
        var id = NewId();
        try
        {
            if (await HasSupportedServerAsync(cancellationToken))
            {
                cancellationToken.ThrowIfCancellationRequested();
                // Await the acknowledgement before starting disk work. Timing out is
                // not evidence that the command was never applied; an orphan is safe.
                var epoch = (string?)await EvaluateAsync(RedisListingScripts.BeginMutation, keys, [id]);
                if (epoch != null)
                {
                    var mutation = new Mutation(this, keys, epoch, id);
                    if (cancellationToken.IsCancellationRequested)
                    {
                        await mutation.DisposeAsync();
                        cancellationToken.ThrowIfCancellationRequested();
                    }
                    return mutation;
                }
            }
        }
        catch (Exception ex) when (IsRedisFailure(ex))
        {
            _logger.LogWarning(ex, "Could not confirm the Redis LIST mutation marker {MutationId}", id);
            FilesystemListingIndex.RecordUnconfirmedMutation("begin");
        }
        cancellationToken.ThrowIfCancellationRequested();
        throw new StorageOverloadedException("Shared LIST coordination is unavailable.");
    }

    public async Task<ListingCandidates> GetAsync(string bucket, ListingQuery query, ListingQuery indexQuery,
        FilesystemListingScan scan, FilesystemListingScan indexScan, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        if (query.CandidateLimit == 0) return WithOutcome(new ListingCandidates([], new()), "fallback_disabled");
        if (!_settings.Enabled || query.Delimiter is not null and not "/")
            return await ScanAsync(scan, _settings.Enabled ? "unusual_delimiter" : "disabled", cancellationToken);

        (RedisValue Lower, RedisValue Upper) bounds;
        try { bounds = RedisListingEncoding.Bounds(query); }
        catch (EncoderFallbackException) { return await ScanAsync(scan, "redis_unsupported_name", cancellationToken); }

        var id = NewId();
        var scope = Scope(bucket, indexQuery);
        var waiting = false;
        var pollDelay = _busyPollInterval;
        try
        {
            while (true)
            {
                cancellationToken.ThrowIfCancellationRequested();
                IDisposable? admission = null;
                string? fallback = null;
                try
                {
                    // Probe without consuming a scan slot or acquiring a build
                    // lease while another replica owns this scope.
                    var reply = await LookupAsync(scope, bounds, query.CandidateLimit, id, acquire: false, cancellationToken);
                    if ((string?)reply?[0] == "miss")
                    {
                        // Acquire locally first, then repeat the atomic lookup:
                        // another replica may have completed or started a build.
                        admission = await _scans.AcquireAsync(cancellationToken);
                        reply = await LookupAsync(scope, bounds, query.CandidateLimit, id, acquire: true, cancellationToken);
                    }

                    var status = (string?)reply?[0];
                    if (status == "build")
                    {
                        RedisValue[] owner = [(string?)reply![1], (string?)reply[2], (string?)reply[3], id];
                        RedisValue buildDeadline = (string?)reply[4];
                        var ownedAdmission = admission ?? throw new InvalidOperationException("A build requires scan admission.");
                        admission = null; // The independent build owns this slot until its scan really stops.
                        if (waiting)
                        {
                            _waitingBuilds.Release();
                            FilesystemListingIndex.RecordSharedWaiter(-1);
                            waiting = false;
                        }
                        return await StartBuildAsync(scope, owner, id, buildDeadline, scan, indexScan, ownedAdmission, cancellationToken);
                    }
                    cancellationToken.ThrowIfCancellationRequested();
                    if (status == "hit")
                    {
                        var rows = (RedisResult[])reply![1]!;
                        var entries = new ListingEntry[rows.Length];
                        try
                        {
                            for (var i = 0; i < entries.Length; i++)
                                entries[i] = RedisListingEncoding.Decode(((byte[]?)rows[i])!, query.Order);
                            FilesystemListingIndex.RecordIndexHit();
                            return new ListingCandidates(entries, new ListingStatistics { IndexOutcome = "hit", PeakCandidates = entries.Length });
                        }
                        catch (Exception ex) when (ex is FormatException or DecoderFallbackException)
                        {
                            _logger.LogWarning(ex, "Invalid name in Redis LIST index; using the filesystem scanner");
                            fallback = "redis_unavailable";
                        }
                    }
                    else if (status == "dirty") fallback = "redis_mutation_in_progress";
                    else if (status == "uncacheable")
                    {
                        var reason = (string?)reply![1];
                        fallback = reason is "symlink" or "budget_exhausted" or "redis_unsupported_name"
                            ? reason : "redis_unavailable";
                    }
                    else if (status != "busy") fallback = "redis_unavailable";
                }
                finally { admission?.Dispose(); }

                if (fallback != null) return await ScanAsync(scan, fallback, cancellationToken);
                if (!waiting)
                {
                    if (!_waitingBuilds.Wait(0))
                    {
                        FilesystemListingIndex.RecordSharedWaitRejected();
                        throw new StorageOverloadedException("Shared LIST build wait queue is full.");
                    }
                    waiting = true;
                    FilesystemListingIndex.RecordSharedWaiter(1);
                }
                // Polling is deliberately bounded and cancellable. Redis Pub/Sub
                // alone cannot be used for correctness because notifications can be lost.
                var jitter = 1 + Random.Shared.NextDouble() * 0.2;
                await Task.Delay(TimeSpan.FromTicks((long)(pollDelay.Ticks * jitter)), cancellationToken);
                var maximumPollTicks = Math.Max(_busyPollInterval.Ticks, TimeSpan.FromSeconds(1).Ticks);
                pollDelay = TimeSpan.FromTicks((long)Math.Min(maximumPollTicks, pollDelay.Ticks * 1.5));
            }
        }
        finally
        {
            if (waiting)
            {
                _waitingBuilds.Release();
                FilesystemListingIndex.RecordSharedWaiter(-1);
            }
        }
    }

    private async Task<RedisResult[]?> LookupAsync(IndexScope scope, (RedisValue Lower, RedisValue Upper) bounds,
        int limit, string id, bool acquire, CancellationToken cancellationToken)
    {
        try
        {
            if (!await HasSupportedServerAsync(cancellationToken)) return null;
            cancellationToken.ThrowIfCancellationRequested();
            var lookup = EvaluateAsync(RedisListingScripts.ReadOrAcquire, [.. scope.Keys, scope.UncacheableKey],
                [scope.PayloadPrefix, bounds.Lower, bounds.Upper, limit, _idleMilliseconds,
                    id, _absoluteMilliseconds, Math.Min(_absoluteMilliseconds, _leaseMilliseconds), _settings.MaxConcurrentBuilds,
                    acquire ? "1" : "0"]);
            // An acquiring script may still execute after a canceled await. Await
            // its reply so an acquired lease is always handed to a build/cleanup.
            return (RedisResult[])(acquire ? await lookup : await lookup.WaitAsync(cancellationToken))!;
        }
        catch (Exception ex) when (IsRedisFailure(ex))
        {
            _logger.LogDebug(ex, "Shared LIST index lookup failed; using the filesystem scanner");
            if (acquire)
            {
                // A Redis timeout does not tell us whether the acquisition script
                // ran. Close this attempt before allowing callers to wait on its
                // possibly granted lease.
                await ReleaseBuildAsync([.. scope.Keys, scope.PayloadPrefix + id, scope.UncacheableKey], id);
            }
            return null;
        }
    }

    private async Task<ListingCandidates> StartBuildAsync(IndexScope scope, RedisValue[] owner, string id, RedisValue buildDeadline,
        FilesystemListingScan scan, FilesystemListingScan indexScan, IDisposable admission, CancellationToken requestToken)
    {
        var workCancellation = new CancellationTokenSource();
        var registration = requestToken.Register(() =>
            workCancellation.CancelAfter(TimeSpan.FromMilliseconds(Math.Min(_absoluteMilliseconds, TimeSpan.FromMinutes(30).TotalMilliseconds))));
        Task<ListingCandidates> work;
        try
        {
            work = Task.Run(async () =>
            {
                try { return await BuildAsync(scope, owner, id, buildDeadline, scan, indexScan, admission, workCancellation.Token); }
                finally { registration.Dispose(); admission.Dispose(); workCancellation.Dispose(); }
            });
        }
        catch
        {
            registration.Dispose();
            admission.Dispose();
            workCancellation.Dispose();
            await ReleaseBuildAsync([.. scope.Keys, scope.PayloadPrefix + id, scope.UncacheableKey], id);
            throw;
        }

        // The build belongs to the shared index, not to the first HTTP request.
        // If that request disappears, another replica can still use the result.
        // Bound truly orphaned work; cancellation remains cooperative for filesystem I/O.
        _ = work.ContinueWith(static task => _ = task.Exception, CancellationToken.None,
            TaskContinuationOptions.OnlyOnFaulted | TaskContinuationOptions.ExecuteSynchronously, TaskScheduler.Default);
        return await work.WaitAsync(requestToken);
    }

    private async Task<ListingCandidates> BuildAsync(IndexScope scope, RedisValue[] owner, string id, RedisValue buildDeadline,
        FilesystemListingScan scan, FilesystemListingScan indexScan, IDisposable admission, CancellationToken cancellationToken)
    {
        RedisKey[] keys = [.. scope.Keys, scope.PayloadPrefix + id, scope.UncacheableKey];
        var members = new List<RedisValue>();
        long reserved = 0;
        string? rejection = null;
        var lostLease = 0;
        using var stopRenewal = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        var leaseMilliseconds = Math.Min(_absoluteMilliseconds, _leaseMilliseconds);
        var renewal = RenewLeaseAsync(keys, owner, id, leaseMilliseconds, buildDeadline,
            () => Interlocked.Exchange(ref lostLease, 1), stopRenewal.Token);
        try
        {
            cancellationToken.ThrowIfCancellationRequested();
            // The grant may have expired or a mutation may have occurred while
            // the build task was starting. Never perform a canonical scan for a
            // token that can no longer publish.
            string? invalid = null;
            try
            {
                var current = await EvaluateAsync(RedisListingScripts.Renew, keys, [.. owner, leaseMilliseconds, buildDeadline])
                    .WaitAsync(cancellationToken);
                if ((long)current != 1) invalid = "write_race";
            }
            catch (Exception ex) when (IsRedisFailure(ex))
            {
                _logger.LogDebug(ex, "Could not validate the shared LIST build lease; using the filesystem scanner");
                invalid = "redis_unavailable";
            }
            if (invalid != null)
            {
                stopRenewal.Cancel();
                await ReleaseBuildAsync(keys, id);
                ListingCandidates fallback;
                try { fallback = scan(null, null, cancellationToken).Page; }
                finally { admission.Dispose(); }
                return Fallback(fallback, invalid);
            }
            // The caller already owns local scan admission, including on fallback.
            if (!ReserveWorkspace(512, ref reserved))
            {
                ListingCandidates fallback;
                try { fallback = scan(null, null, cancellationToken).Page; }
                finally { admission.Dispose(); }
                await MarkUncacheableAsync(keys, owner, "budget_exhausted");
                return Fallback(fallback, "budget_exhausted");
            }
            FilesystemListingIndex.RecordIndexBuild();
            var started = Stopwatch.GetTimestamp();
            (ListingCandidates page, bool symlinks) result;
            try
            {
                // The scan is synchronous filesystem I/O; do not starve the
                // thread pool that must renew its distributed lease.
                result = await Task.Factory.StartNew(() => indexScan(Observe,
                    () => rejection != null || Volatile.Read(ref lostLease) != 0, cancellationToken),
                    CancellationToken.None, TaskCreationOptions.LongRunning, TaskScheduler.Default);
            }
            finally { admission.Dispose(); }
            var (page, symlinks) = result;
            if (symlinks)
            {
                await MarkUncacheableAsync(keys, owner, "symlink");
                return Fallback(page, "symlink");
            }
            if (rejection != null)
            {
                await MarkUncacheableAsync(keys, owner, rejection);
                return Fallback(page, rejection);
            }
            if (Volatile.Read(ref lostLease) != 0) return Fallback(page, "write_race");
            try
            {
                var reservation = (string?)await EvaluateAsync(RedisListingScripts.Reserve, keys,
                    [.. owner, reserved, _settings.RedisSizeLimit, scope.PayloadPrefix]);
                if (reservation != "ok")
                {
                    var reason = reservation == "budget" ? "budget_exhausted" : "write_race";
                    if (reason == "budget_exhausted") await MarkUncacheableAsync(keys, owner, reason);
                    return Fallback(page, reason);
                }

                for (var offset = 0; offset < members.Count; offset += UploadBatchSize)
                {
                    cancellationToken.ThrowIfCancellationRequested();
                    var count = Math.Min(UploadBatchSize, members.Count - offset);
                    var args = new RedisValue[owner.Length + count];
                    owner.CopyTo(args, 0);
                    members.CopyTo(offset, args, owner.Length, count);
                    if ((long)await EvaluateAsync(RedisListingScripts.Append, keys, args) != 1)
                        return Fallback(page, "write_race");
                }

                cancellationToken.ThrowIfCancellationRequested();
                var remaining = _absoluteMilliseconds - (long)Stopwatch.GetElapsedTime(started).TotalMilliseconds;
                return (long)await EvaluateAsync(RedisListingScripts.Publish, keys, [.. owner, remaining, _idleMilliseconds, buildDeadline]) == 1
                    ? WithOutcome(page, "build")
                    : Fallback(page, "write_race");
            }
            catch (Exception ex) when (IsRedisFailure(ex))
            {
                _logger.LogDebug(ex, "Shared LIST index publication failed; returning the scanned page");
                return Fallback(page, "redis_unavailable");
            }
        }
        finally
        {
            stopRenewal.Cancel();
            try { await renewal; }
            finally
            {
                members.Clear();
                Interlocked.Add(ref _workspaceBytes, -reserved);
                await ReleaseBuildAsync(keys, id);
            }
        }

        void Observe(ReadOnlySpan<char> name, bool prefix)
        {
            if (rejection != null || Volatile.Read(ref lostLease) != 0) return;
            try
            {
                var bytes = RedisListingEncoding.MemberLength(name, scope.Order);
                if (!ReserveWorkspace(256 + bytes * 4L, ref reserved))
                {
                    rejection = "budget_exhausted";
                    return;
                }
                members.Add(RedisListingEncoding.Member(name, prefix ? (byte)1 : (byte)0, scope.Order, bytes));
            }
            catch (EncoderFallbackException) { rejection = "redis_unsupported_name"; }
        }
    }

    private async Task RenewLeaseAsync(RedisKey[] keys, RedisValue[] owner, string id, long leaseMilliseconds, RedisValue buildDeadline,
        Action lostLease, CancellationToken cancellationToken)
    {
        var interval = TimeSpan.FromMilliseconds(Math.Min(_renewInterval.TotalMilliseconds, leaseMilliseconds / 3d));
        try
        {
            while (true)
            {
                await Task.Delay(interval, cancellationToken);
                var result = await EvaluateAsync(RedisListingScripts.Renew, keys, [.. owner, leaseMilliseconds, buildDeadline])
                    .WaitAsync(cancellationToken);
                if ((long)result == 1) continue;
                lostLease();
                await ReleaseBuildAsync(keys, id);
                return;
            }
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested) { }
        catch (Exception ex) when (IsRedisFailure(ex))
        {
            _logger.LogDebug(ex, "Could not renew the shared LIST build lease; the scan cannot publish");
            lostLease();
            await ReleaseBuildAsync(keys, id);
        }
    }

    private async Task ReleaseBuildAsync(RedisKey[] keys, string id)
    {
        try { await EvaluateAsync(RedisListingScripts.CloseBuild, keys, [id]); }
        catch (Exception ex) when (IsRedisFailure(ex))
        {
            _logger.LogDebug(ex, "Could not release a Redis LIST build lease; it will expire");
        }
    }

    private async Task MarkUncacheableAsync(RedisKey[] keys, RedisValue[] owner, string reason)
    {
        try
        {
            await EvaluateAsync(RedisListingScripts.MarkUncacheable, keys,
                [.. owner, reason, Math.Min(_idleMilliseconds, UncacheableMilliseconds)]);
        }
        catch (Exception ex) when (IsRedisFailure(ex))
        {
            _logger.LogDebug(ex, "Could not record an uncacheable LIST scope");
        }
    }

    private async Task<ListingCandidates> ScanAsync(FilesystemListingScan scan, string reason, CancellationToken cancellationToken)
    {
        using var admission = await _scans.AcquireAsync(cancellationToken);
        cancellationToken.ThrowIfCancellationRequested();
        return Fallback(scan(null, null, cancellationToken).Page, reason);
    }

    private async Task<bool> HasSupportedServerAsync(CancellationToken cancellationToken)
    {
        if (!_redis.IsConnected) return false;
        if (Volatile.Read(ref _verifiedUntil) > Stopwatch.GetTimestamp()) return true;
        await _checkGate.WaitAsync(cancellationToken);
        try
        {
            if (Volatile.Read(ref _verifiedUntil) > Stopwatch.GetTimestamp()) return true;
            var endpoints = _redis.GetEndPoints(configuredOnly: true);
            if (endpoints.Length != 1) return false;
            var server = _redis.GetServer(endpoints[0]);
            if (!server.IsConnected || server.IsReplica || server.ServerType != ServerType.Standalone || server.Version < MinimumRedisVersion)
                return false;
            // A read-only check, kept off the hot path. Changing topology or
            // eviction policy on a live namespace is unsupported.
            if ((long)await EvaluateAsync(RedisListingScripts.CheckPolicy, [], []).WaitAsync(cancellationToken) != 1) return false;
            Volatile.Write(ref _verifiedUntil, Stopwatch.GetTimestamp() + 5 * Stopwatch.Frequency);
            return true;
        }
        finally { _checkGate.Release(); }
    }

    private bool ReserveWorkspace(long bytes, ref long reserved)
    {
        while (true)
        {
            var used = Interlocked.Read(ref _workspaceBytes);
            if (used > _settings.SizeLimit - bytes) return false;
            if (Interlocked.CompareExchange(ref _workspaceBytes, used + bytes, used) != used) continue;
            reserved += bytes;
            return true;
        }
    }

    private IndexScope Scope(string bucket, ListingQuery indexQuery)
    {
        var identity = FormattableString.Invariant($"{bucket.Length}:{bucket}:{(int)indexQuery.Order}:{indexQuery.Delimiter}:{indexQuery.Prefix}");
        var scope = _root + ":index:" + Digest(identity);
        return new(indexQuery.Order, scope + ":names:", scope + ":uncacheable",
            [_epochKey, _volume, BucketState(bucket), scope + ":manifest", scope + ":lease",
                _root + ":builds", _root + ":charges", _root + ":deadlines"]);
    }

    // Conservative invalidation for alternate bucket spelling on a case-insensitive
    // filesystem. Scope identities and names themselves remain case-sensitive.
    private string BucketState(string bucket) => _root + ":bucket-state:" + Digest(bucket.ToUpperInvariant());
    private static string Digest(string input) => Convert.ToHexString(SHA256.HashData(Encoding.UTF8.GetBytes(input)));
    private static string NewId() => Guid.NewGuid().ToString("N");

    private Task<RedisResult> EvaluateAsync(string script, RedisKey[] keys, RedisValue[] args) =>
        _database.ScriptEvaluateAsync(script, keys, args, CommandFlags.DemandMaster);

    private static bool IsRedisFailure(Exception error) => error is RedisException or RedisCommandException or TimeoutException;

    private static ListingCandidates Fallback(ListingCandidates page, string reason)
    {
        FilesystemListingIndex.RecordIndexFallback(reason);
        return WithOutcome(page, "fallback_" + reason);
    }

    private static ListingCandidates WithOutcome(ListingCandidates page, string outcome)
    {
        page.Statistics.IndexOutcome = outcome;
        return page;
    }

    private readonly record struct IndexScope(ListingOrder Order, string PayloadPrefix, RedisKey UncacheableKey, RedisKey[] Keys);

    private sealed class Mutation(RedisFilesystemListingIndex index, RedisKey[] keys, string epoch, string id) : IAsyncDisposable
    {
        private int _ended;

        public async ValueTask DisposeAsync()
        {
            if (Interlocked.Exchange(ref _ended, 1) != 0) return;
            // Caller cancellation must not clear a marker early or prevent the final
            // acknowledgement after the disk operation has actually stopped.
            try
            {
                await index.EvaluateAsync(RedisListingScripts.EndMutation, keys,
                    [epoch, id, NewId(), index._absoluteMilliseconds]);
            }
            catch (Exception ex) when (IsRedisFailure(ex))
            {
                index._logger.LogWarning(ex, "Could not confirm the final Redis LIST invalidation for mutation {MutationId}; no filesystem rollback was attempted", id);
                FilesystemListingIndex.RecordUnconfirmedMutation("end");
            }
        }
    }
}
