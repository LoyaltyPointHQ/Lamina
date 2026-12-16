using Lamina.Storage.Filesystem.Coordination;
using System.Collections.Concurrent;
using System.Diagnostics;
using System.Globalization;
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

/// <summary>
/// Disposable, versioned Redis pages. No remote index is copied into a replica's steady-state RAM.
/// Lamina is assumed to be the only writer of the filesystem: each change it makes is applied to
/// the live scopes it affects, and a build reconciles the changes made during its scan before it
/// publishes. Only coarse events (bucket lifecycle, aliases) invalidate whole buckets.
/// </summary>
internal sealed class RedisFilesystemListingIndex : ISharedFilesystemListingIndex, IAsyncDisposable
{
    private const int LeaseMilliseconds = 120_000;
    private const int UncacheableMilliseconds = 5_000;
    private const int UploadBatchSize = 256;
    // A coarse marker outlives any ordinary bucket lifecycle or alias change. A crashed writer
    // stops fencing after this long; its completion, if any, still invalidates.
    private const long MarkerMilliseconds = 600_000;
    // A change not completed within this time is completed by readers of its bucket.
    private const long ChangeMilliseconds = 300_000;
    private const long JournalCapacity = 262_144;
    private const int CatchUpBatchSize = 1024;
    private const int ApplyBatchSize = 256;
    private const int RepairBatchSize = 32;
    private static readonly TimeSpan RepairInterval = TimeSpan.FromSeconds(15);
    private static readonly TimeSpan DefaultRenewInterval = TimeSpan.FromSeconds(30);
    private static readonly TimeSpan DefaultBusyPollInterval = TimeSpan.FromMilliseconds(250);
    private static readonly Version MinimumRedisVersion = new(6, 2);
    private readonly ConnectionMultiplexer _redis;
    private readonly IDatabase _database;
    private readonly FilesystemListingIndexSettings _settings;
    // Build lifetime (abandonment, refreshes, shutdown) is the policy shared by every driver.
    private readonly ListingBuildCoordinator _builds;
    private readonly ILogger<RedisFilesystemListingIndex> _logger;
    private readonly string _root;
    private readonly string _epochKey;
    private readonly string _volume;
    private readonly string _lru;
    private readonly string _lruScopes;
    private readonly long _waiterMilliseconds;
    private readonly long _absoluteMilliseconds;
    private readonly long _idleMilliseconds;
    private readonly int _leaseMilliseconds;
    private readonly TimeSpan _renewInterval;
    private readonly TimeSpan _busyPollInterval;
    private readonly SemaphoreSlim _waitingBuilds;
    private readonly SemaphoreSlim _checkGate = new(1);
    private readonly string _metadataDirectoryName;
    private readonly string _tempPrefix;
    private readonly ConcurrentDictionary<string, long> _nextRepair = new(StringComparer.Ordinal);
    private readonly int _maxConcurrentBuilds;
    private long _workspaceBytes;
    private long _verifiedUntil;

    public RedisFilesystemListingIndex(ConnectionMultiplexer redis, IOptions<RedisSettings> redisSettings,
        IOptions<FilesystemListingIndexSettings> settings, FilesystemScanCoordinator scans, ILogger<RedisFilesystemListingIndex> logger,
        FilesystemStorageSettings? storage = null)
        : this(redis, redisSettings, settings, scans, logger, TimeSpan.FromMilliseconds(LeaseMilliseconds),
            DefaultRenewInterval, DefaultBusyPollInterval, storage)
    {
    }

    internal RedisFilesystemListingIndex(ConnectionMultiplexer redis, IOptions<RedisSettings> redisSettings,
        IOptions<FilesystemListingIndexSettings> settings, FilesystemScanCoordinator scans, ILogger<RedisFilesystemListingIndex> logger,
        TimeSpan leaseDuration, TimeSpan renewInterval, TimeSpan busyPollInterval, FilesystemStorageSettings? storage = null)
    {
        _redis = redis;
        var options = redisSettings.Value;
        options.Validate();
        _settings = settings.Value;
        if (_settings.SizeLimit is <= 0 or > FilesystemListingIndexSettings.MaxSizeLimit ||
            _settings.AbsoluteExpirationSeconds <= 0 || _settings.SlidingExpirationSeconds <= 0)
            throw new ArgumentException("Listing index expiration and size limits must be valid.", nameof(settings));
        if (leaseDuration.TotalMilliseconds is < 3 or > int.MaxValue || renewInterval <= TimeSpan.Zero ||
            renewInterval >= leaseDuration || busyPollInterval <= TimeSpan.Zero)
            throw new ArgumentException("Listing index lease and polling intervals must be positive and renewal must precede expiry.");
        storage ??= new FilesystemStorageSettings();
        _metadataDirectoryName = storage.InlineMetadataDirectoryName;
        _tempPrefix = storage.TempFilePrefix;
        _database = redis.GetDatabase(options.Database);
        // v2: indexes are maintained incrementally. Replicas must not mix this schema with v1.
        _root = options.QualifyKey("lamina:list:v2");
        _epochKey = _root + ":active";
        _volume = _root + ":volume-state";
        _absoluteMilliseconds = _settings.AbsoluteExpirationSeconds * 1000L;
        _idleMilliseconds = _settings.SlidingExpirationSeconds * 1000L;
        _leaseMilliseconds = (int)leaseDuration.TotalMilliseconds;
        _renewInterval = renewInterval;
        _busyPollInterval = busyPollInterval;
        _waitingBuilds = new SemaphoreSlim(scans.QueueCapacity, scans.QueueCapacity);
        // Builds across all replicas are capped by this replica's scan concurrency.
        _maxConcurrentBuilds = scans.MaxConcurrency;
        _logger = logger;
        _builds = new ListingBuildCoordinator(_settings, scans, logger);
        _lru = _root + ":lru";
        _lruScopes = _root + ":lru-scopes";
        // A poller renews its registration at least once per maximum poll interval (with jitter).
        _waiterMilliseconds = (long)(4 * Math.Max(_busyPollInterval.TotalMilliseconds, 1000));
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
                var epoch = (string?)await EvaluateAsync(RedisListingScripts.BeginMutation, keys, [id, MarkerMilliseconds]);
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
            ListingMetrics.RecordUnconfirmedMutation("begin");
        }
        cancellationToken.ThrowIfCancellationRequested();
        throw new StorageOverloadedException("Shared LIST coordination is unavailable.");
    }

    public async ValueTask<ISharedListingChangeScope> BeginChangeAsync(SharedListingChange change, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        var keys = ChangeKeys(change.Bucket);
        var id = NewId();
        try
        {
            if (await HasSupportedServerAsync(cancellationToken))
            {
                cancellationToken.ThrowIfCancellationRequested();
                // Registered before the disk work, so that a writer that never completes the
                // change is completed by readers of the bucket instead of leaving a stale index.
                var epoch = (string?)await EvaluateAsync(RedisListingScripts.BeginChange, keys,
                    [id, EncodeChange(change.Bucket, change.RelativePath, change.IsDirectory), ChangeMilliseconds]);
                if (epoch != null)
                {
                    var scope = new Change(this, change, keys, id);
                    if (cancellationToken.IsCancellationRequested)
                    {
                        await scope.CancelAsync();
                        cancellationToken.ThrowIfCancellationRequested();
                    }
                    return scope;
                }
            }
        }
        catch (Exception ex) when (IsRedisFailure(ex))
        {
            _logger.LogWarning(ex, "Could not register the shared LIST change {ChangeId}", id);
            ListingMetrics.RecordUnconfirmedMutation("begin");
        }
        cancellationToken.ThrowIfCancellationRequested();
        throw new StorageOverloadedException("Shared LIST coordination is unavailable.");
    }

    public async Task<ListingCandidates> GetAsync(string bucket, ListingQuery query, ListingQuery indexQuery,
        IndexedFilesystemScan scan, IndexedFilesystemScan indexScan, CancellationToken cancellationToken,
        Func<ListingEntry, bool>? probe = null)
    {
        cancellationToken.ThrowIfCancellationRequested();
        if (query.CandidateLimit == 0) return WithOutcome(new ListingCandidates([], new()), "fallback_disabled");
        // The operator disabled the index: the only sanctioned scan without building.
        if (!_settings.Enabled) return await ScanIndexDisabledAsync(scan, cancellationToken);
        // No filesystem name contains NUL: such a prefix matches nothing.
        if (query.Prefix.Contains('\0')) return WithOutcome(new ListingCandidates([], new()), "not_used");

        (RedisValue Lower, RedisValue Upper) bounds;
        (RedisValue Delimiter, int PrefixBytes) rollUp;
        try
        {
            bounds = RedisListingEncoding.Bounds(query);
            rollUp = RedisListingEncoding.RollUp(query);
        }
        catch (EncoderFallbackException) { throw Reject("redis_unsupported_name"); }

        if (probe != null) ScheduleRepair(bucket, probe);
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
                    var reply = await LookupAsync(scope, bounds, rollUp, query.CandidateLimit, id, Probe, cancellationToken);
                    if ((string?)reply?[0] == "miss")
                    {
                        // Acquire locally first, then repeat the atomic lookup:
                        // another replica may have completed or started a build.
                        admission = await _builds.AdmitAsync(background: false, cancellationToken);
                        reply = await LookupAsync(scope, bounds, rollUp, query.CandidateLimit, id, Acquire, cancellationToken);
                    }

                    var status = (string?)reply?[0];
                    if (status == "build")
                    {
                        RedisValue[] owner = [(string?)reply![1], (string?)reply[2], (string?)reply[3], id];
                        RedisValue buildDeadline = (string?)reply[4];
                        var start = long.Parse((string)reply[5]!, CultureInfo.InvariantCulture);
                        var ownedAdmission = admission ?? throw new InvalidOperationException("A build requires scan admission.");
                        admission = null; // The independent build owns this slot until its scan really stops.
                        if (waiting)
                        {
                            _waitingBuilds.Release();
                            ListingMetrics.RecordSharedWaiter(-1);
                            waiting = false;
                        }
                        return await StartBuildAsync(scope, owner, id, buildDeadline, start, scan, indexScan, ownedAdmission, probe,
                            cancellationToken);
                    }
                    cancellationToken.ThrowIfCancellationRequested();
                    if (status is "hit" or "stale")
                    {
                        var rows = (RedisResult[])reply![1]!;
                        var entries = new ListingEntry[rows.Length];
                        try
                        {
                            for (var i = 0; i < entries.Length; i++)
                                entries[i] = RedisListingEncoding.Decode(((byte[]?)rows[i])!, query.Order);
                            if (status == "hit") ListingMetrics.RecordIndexHit();
                            else
                            {
                                // An expired index serves while one replica rebuilds it in the background.
                                ListingMetrics.RecordStaleHit();
                                if ((string?)reply[2] == "1")
                                    _builds.TryRefresh(scope.Base, token => RefreshAsync(scope, bounds, rollUp, indexScan, probe, token));
                            }
                            return new ListingCandidates(entries, new ListingStatistics { IndexOutcome = status, PeakCandidates = entries.Length });
                        }
                        catch (Exception ex) when (ex is FormatException or DecoderFallbackException)
                        {
                            _logger.LogWarning(ex, "Invalid name in Redis LIST index; using the filesystem scanner");
                            fallback = "redis_unavailable";
                        }
                    }
                    else if (status == "uncacheable")
                    {
                        var reason = (string?)reply![1];
                        fallback = reason is "symlink" or "budget_exhausted" or "redis_unsupported_name"
                            ? reason : "redis_unavailable";
                    }
                    // A coarse mutation in progress ("dirty") is waited for like a build of another
                    // replica ("busy"): the listing then builds or reads the current generation.
                    else if (status is not ("busy" or "dirty")) fallback = "redis_unavailable";
                }
                finally { admission?.Dispose(); }

                // The index cannot serve this request now (uncacheable scope, Redis failure):
                // reject it, never scan without building (see IFilesystemListingStrategy).
                if (fallback != null) throw Reject(fallback);
                if (!waiting)
                {
                    if (!_waitingBuilds.Wait(0))
                    {
                        ListingMetrics.RecordSharedWaitRejected();
                        throw new StorageOverloadedException("Shared LIST build wait queue is full.");
                    }
                    waiting = true;
                    ListingMetrics.RecordSharedWaiter(1);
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
                ListingMetrics.RecordSharedWaiter(-1);
            }
        }
    }

    // ReadOrAcquire modes: look up only, acquire a build on a miss, refresh an expired index.
    private const string Probe = "0";
    private const string Acquire = "1";
    private const string Refresh = "2";

    private async Task<RedisResult[]?> LookupAsync(IndexScope scope, (RedisValue Lower, RedisValue Upper) bounds,
        (RedisValue Delimiter, int PrefixBytes) rollUp, int limit, string id, string mode, CancellationToken cancellationToken)
    {
        var acquire = mode != Probe;
        try
        {
            if (!await HasSupportedServerAsync(cancellationToken)) return null;
            cancellationToken.ThrowIfCancellationRequested();
            var lookup = EvaluateAsync(RedisListingScripts.ReadOrAcquire, [.. scope.Keys, scope.UncacheableKey, _lru, _lruScopes],
                [scope.PayloadPrefix, bounds.Lower, bounds.Upper, limit, _idleMilliseconds,
                    id, _absoluteMilliseconds, Math.Min(_absoluteMilliseconds, _leaseMilliseconds), _maxConcurrentBuilds,
                    mode, scope.Base, scope.Record, rollUp.Delimiter, rollUp.PrefixBytes,
                    _builds.ServeStale ? "1" : "0", StaleRetentionMilliseconds, _waiterMilliseconds]);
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

    // An expired index (stale mode) is retained for one absolute lifetime after the later of its
    // freshness deadline and its last read.
    private long StaleRetentionMilliseconds => _absoluteMilliseconds;

    private async Task<ListingCandidates> StartBuildAsync(IndexScope scope, RedisValue[] owner, string id, RedisValue buildDeadline,
        long start, IndexedFilesystemScan scan, IndexedFilesystemScan indexScan, IDisposable admission,
        Func<ListingEntry, bool>? probe, CancellationToken requestToken)
    {
        // The build belongs to the shared index, not to the first HTTP request: when that request
        // leaves, the shared policy decides. Requests of other replicas wait by polling, not by
        // joining this task, so an abandoned build continues while any of them still polls.
        ListingBuild<ListingCandidates>? build = null;
        var sync = new object();
        try
        {
            build = _builds.Start(sync, token => RunBuildAsync(scope, owner, id, buildDeadline, start, scan, indexScan, admission, probe, token),
                () =>
                {
                    _ = CancelUnlessWaitedForAsync(scope, build!);
                    return false;
                });
        }
        catch
        {
            admission.Dispose();
            await ReleaseBuildAsync([.. scope.Keys, scope.PayloadPrefix + id, scope.UncacheableKey, _lru, _lruScopes], id);
            throw;
        }
        lock (sync) build.TryJoin();
        return await build.WaitAsync(requestToken);
    }

    private async Task<ListingCandidates> RunBuildAsync(IndexScope scope, RedisValue[] owner, string id, RedisValue buildDeadline,
        long start, IndexedFilesystemScan scan, IndexedFilesystemScan indexScan, IDisposable admission,
        Func<ListingEntry, bool>? probe, CancellationToken cancellationToken)
    {
        try { return await BuildAsync(scope, owner, id, buildDeadline, start, scan, indexScan, admission, probe, cancellationToken); }
        finally { admission.Dispose(); }
    }

    /// <summary>Cancels a build its owner abandoned once no request of any replica polls for it.</summary>
    private async Task CancelUnlessWaitedForAsync(IndexScope scope, ListingBuild<ListingCandidates> build)
    {
        var interval = TimeSpan.FromMilliseconds(Math.Min(_busyPollInterval.TotalMilliseconds, 1000));
        try
        {
            while (!build.Task.IsCompleted)
            {
                if ((long)await EvaluateAsync(RedisListingScripts.CountWaiters, [scope.Base + ":waiters"], []) == 0) break;
                await Task.Delay(interval, _builds.ShutdownToken);
            }
        }
        catch (OperationCanceledException) when (_builds.IsShuttingDown) { }
        catch (Exception ex) when (IsRedisFailure(ex))
        {
            // Without Redis this build cannot publish anyway.
            _logger.LogDebug(ex, "Could not count the waiters of an abandoned shared LIST build; cancelling it");
        }
        build.Cancel();
    }

    /// <summary>
    /// Rebuilds an expired index in the background (background scan priority); it keeps serving
    /// until the rebuild publishes. Returns whether a replacement was published.
    /// </summary>
    private async Task<bool> RefreshAsync(IndexScope scope, (RedisValue Lower, RedisValue Upper) bounds,
        (RedisValue Delimiter, int PrefixBytes) rollUp, IndexedFilesystemScan indexScan, Func<ListingEntry, bool>? probe,
        CancellationToken cancellationToken)
    {
        var id = NewId();
        var admission = await _builds.AdmitAsync(background: true, cancellationToken);
        RedisResult[]? reply;
        try { reply = await LookupAsync(scope, bounds, rollUp, 1, id, Refresh, cancellationToken); }
        catch
        {
            admission.Dispose();
            throw;
        }
        if ((string?)reply?[0] != "build")
        {
            admission.Dispose();
            return false;
        }
        RedisValue[] owner = [(string?)reply![1], (string?)reply[2], (string?)reply[3], id];
        var start = long.Parse((string)reply[5]!, CultureInfo.InvariantCulture);
        var build = _builds.Start(new object(), token => RunBuildAsync(scope, owner, id, (string?)reply[4], start, indexScan, indexScan,
            admission, probe, token), detached: true);
        return (await build.Task).Statistics.IndexOutcome == "build";
    }

    private async Task<ListingCandidates> BuildAsync(IndexScope scope, RedisValue[] owner, string id, RedisValue buildDeadline,
        long start, IndexedFilesystemScan scan, IndexedFilesystemScan indexScan, IDisposable admission,
        Func<ListingEntry, bool>? probe, CancellationToken cancellationToken)
    {
        RedisKey[] keys = [.. scope.Keys, scope.PayloadPrefix + id, scope.UncacheableKey, _lru, _lruScopes];
        var members = new List<RedisValue>();
        var folded = new List<RedisValue>();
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
            // Before scanning, a build that can no longer publish (or has no workspace) is
            // rejected: a scan that cannot build is never run to serve a LIST.
            if (invalid != null)
            {
                stopRenewal.Cancel();
                await ReleaseBuildAsync(keys, id);
                admission.Dispose();
                throw Reject(invalid);
            }
            if (!ReserveWorkspace(512, ref reserved))
            {
                admission.Dispose();
                await MarkUncacheableAsync(keys, owner, "budget_exhausted");
                throw Reject("budget_exhausted");
            }
            ListingMetrics.RecordIndexBuild();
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
                    [.. owner, reserved, _settings.SizeLimit, scope.PayloadPrefix, StaleFlag, StaleRetentionMilliseconds]);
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
                    if (!await AppendAsync(keys, owner, members, offset, count, isMembers: true))
                        return Fallback(page, "write_race");
                }
                for (var offset = 0; offset < folded.Count; offset += UploadBatchSize * 2)
                {
                    cancellationToken.ThrowIfCancellationRequested();
                    var count = Math.Min(UploadBatchSize * 2, folded.Count - offset);
                    if (!await AppendAsync(keys, owner, folded, offset, count, isMembers: false))
                        return Fallback(page, "write_race");
                }

                // From here writers apply their changes to the staged payload themselves; the
                // build reconciles only the changes journaled between its start and this point.
                var staging = await EvaluateAsync(RedisListingScripts.OpenStaging, keys, owner);
                if (staging.IsNull) return Fallback(page, "write_race");
                var watermark = long.Parse((string)staging!, CultureInfo.InvariantCulture);
                var catchUp = await CatchUpAsync(scope, id, start, watermark, probe, cancellationToken);
                if (catchUp != null) return Fallback(page, catchUp);
                if (Volatile.Read(ref lostLease) != 0) return Fallback(page, "write_race");

                cancellationToken.ThrowIfCancellationRequested();
                var remaining = _absoluteMilliseconds - (long)Stopwatch.GetElapsedTime(started).TotalMilliseconds;
                return (long)await EvaluateAsync(RedisListingScripts.Publish, keys,
                        [.. owner, remaining, _idleMilliseconds, buildDeadline, StaleFlag, StaleRetentionMilliseconds]) == 1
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
                folded.Clear();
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
                // A common prefix also retains its folded spelling for alias detection.
                if (!ReserveWorkspace(256 + bytes * (prefix ? 6L : 4L), ref reserved))
                {
                    rejection = "budget_exhausted";
                    return;
                }
                var member = RedisListingEncoding.Member(name, prefix ? (byte)1 : (byte)0, scope.Order, bytes);
                members.Add(member);
                if (prefix)
                {
                    folded.Add(ListingPathProjection.Fold(name.ToString()));
                    folded.Add(member);
                }
            }
            catch (EncoderFallbackException) { rejection = "redis_unsupported_name"; }
        }
    }

    private async Task<bool> AppendAsync(RedisKey[] keys, RedisValue[] owner, List<RedisValue> values, int offset, int count, bool isMembers)
    {
        var args = new RedisValue[owner.Length + 1 + count];
        owner.CopyTo(args, 0);
        args[owner.Length] = isMembers ? count : 0;
        values.CopyTo(offset, args, owner.Length + 1, count);
        return (long)await EvaluateAsync(RedisListingScripts.Append, keys, args) == 1;
    }

    /// <summary>
    /// Applies the changes journaled after the build started (up to the staging watermark) to the
    /// staged payload. Returns a fallback reason when the build cannot be published.
    /// </summary>
    private async Task<string?> CatchUpAsync(IndexScope scope, string id, long start, long watermark,
        Func<ListingEntry, bool>? probe, CancellationToken cancellationToken)
    {
        if (watermark <= start) return null;
        if (probe == null) return "write_race";
        var started = Stopwatch.GetTimestamp();
        var latest = new Dictionary<ListingEntry, long>();
        long seen = 0;
        var next = start + 1;
        while (next <= watermark)
        {
            cancellationToken.ThrowIfCancellationRequested();
            var batch = await _database.StreamRangeAsync(scope.Keys[12], $"{next}-0", $"{watermark}-0", CatchUpBatchSize,
                Order.Ascending, CommandFlags.DemandMaster);
            if (batch.Length == 0) break;
            foreach (var entry in batch)
            {
                var sequence = ParseSequence(entry.Id);
                if (sequence < next) continue;
                seen++;
                next = sequence + 1;
                var bucket = (string?)entry["b"] ?? string.Empty;
                var path = (string?)entry["r"] ?? string.Empty;
                if (bucket != scope.Bucket || ListingPathProjection.IsCaseAlias(scope.Prefix, path))
                {
                    // Another spelling of this scope may resolve to the same directory.
                    if (ListingPathProjection.IsUnderScope(scope.Prefix, path)) return ListingIndexRemovalReason.DirectoryAlias.Label;
                    continue;
                }
                if (ListingPathProjection.Project(scope.Prefix, scope.Delimiter, path, (string?)entry["d"] == "1",
                        _metadataDirectoryName, _tempPrefix) is { } projected)
                    latest[projected] = sequence;
            }
        }
        if (seen != watermark - start)
        {
            ListingMetrics.RecordJournalOverflow();
            return "redis_journal_overflow";
        }

        var operations = new List<RedisValue>(latest.Count * 6);
        foreach (var (entry, sequence) in latest)
        {
            cancellationToken.ThrowIfCancellationRequested();
            bool exists;
            try { exists = probe(entry); }
            catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
            {
                _logger.LogDebug(ex, "Could not probe a LIST entry changed during the build; not publishing");
                return ListingIndexRemovalReason.MutationProbeError.Label;
            }
            byte[] member;
            try { member = Member(entry, scope.Order); }
            catch (EncoderFallbackException) { return "redis_unsupported_name"; }
            operations.AddRange([sequence, scope.Base, id, member, exists ? "1" : "0",
                entry.IsCommonPrefix ? ListingPathProjection.Fold(entry.Name) : string.Empty]);
        }
        var (_, _, dropped) = await ApplyAsync(ChangeKeys(scope.Bucket), string.Empty, operations);
        ListingMetrics.RecordCatchUp(latest.Count, started);
        return dropped == 0 ? null : "write_race";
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

    /// <summary>
    /// Scans without building only because the operator disabled the index. Never use it to serve
    /// a LIST the index failed to serve: reject instead (see IFilesystemListingStrategy).
    /// </summary>
    private async Task<ListingCandidates> ScanIndexDisabledAsync(IndexedFilesystemScan scan, CancellationToken cancellationToken)
    {
        using var admission = await _builds.AdmitAsync(background: false, cancellationToken);
        cancellationToken.ThrowIfCancellationRequested();
        return WithOutcome(scan(null, null, cancellationToken).Page, "fallback_disabled");
    }

    private static StorageOverloadedException Reject(string reason)
    {
        ListingMetrics.RecordRejection(reason);
        return new StorageOverloadedException($"The shared LIST index cannot serve this request now ({reason}).");
    }

    /// <summary>
    /// Orders a change after its disk work, probes the entries it may have altered in every live
    /// scope of the bucket and applies them. Probing after the sequence is assigned guarantees that
    /// the probe of the highest sequence observed every change with a lower one.
    /// </summary>
    private async Task CompleteChangeAsync(SharedListingChange change, RedisKey[] keys, string id, Func<ListingEntry, bool> probe)
    {
        var foldedPath = ListingPathProjection.Fold(change.RelativePath);
        RedisKey[] commitKeys =
        [
            .. keys,
            .. ListingPathProjection.AncestorDirectories(foldedPath).Select(directory => ScopeRegistry(change.Bucket, directory))
        ];
        var reply = (RedisResult[])(await EvaluateAsync(RedisListingScripts.CommitChange, commitKeys,
            [id, change.Bucket, change.RelativePath, change.IsDirectory ? "1" : "0", foldedPath, JournalCapacity, NewId()]))!;
        var sequence = long.Parse((string)reply[0]!, CultureInfo.InvariantCulture);
        if (sequence == 0) return;
        var alias = (string?)reply[1] == "1";
        if ((string?)reply[2] == "1") ListingMetrics.RecordJournalOverflow();

        var operations = new List<RedisValue>();
        var probes = new Dictionary<ListingEntry, string>();
        var payloads = false;
        for (var i = 3; i + 3 < reply.Length; i += 4)
        {
            var scopeBase = (string)reply[i]!;
            var ready = (string?)reply[i + 2];
            var staged = (string?)reply[i + 3];
            if (string.IsNullOrEmpty(ready) && string.IsNullOrEmpty(staged)) continue;
            payloads = true;
            if (!TryParseRecord((string?)reply[i + 1], out var record)) continue;

            string state;
            byte[] member = [];
            var folded = string.Empty;
            if ((alias && ListingPathProjection.IsUnderScope(record.Prefix, change.RelativePath))
                || ListingPathProjection.IsCaseAlias(record.Prefix, change.RelativePath)
                || (record.Bucket != change.Bucket && ListingPathProjection.IsUnderScope(record.Prefix, change.RelativePath)))
            {
                // The change may resolve to an indexed name under another spelling.
                state = "x";
            }
            else if (ListingPathProjection.Project(record.Prefix, record.Delimiter, change.RelativePath, change.IsDirectory,
                         _metadataDirectoryName, _tempPrefix) is { } entry)
            {
                try
                {
                    member = Member(entry, record.Order);
                    if (probes.TryGetValue(entry, out var probed)) state = probed;
                    else
                    {
                        try { state = probe(entry) ? "1" : "0"; }
                        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
                        {
                            _logger.LogDebug(ex, "Could not probe a changed LIST entry; dropping the affected index");
                            state = "x";
                        }
                        probes[entry] = state;
                    }
                    if (entry.IsCommonPrefix) folded = ListingPathProjection.Fold(entry.Name);
                }
                catch (EncoderFallbackException) { state = "x"; }
            }
            else continue;

            foreach (var payload in new[] { ready, staged })
                if (!string.IsNullOrEmpty(payload))
                    operations.AddRange([sequence, scopeBase, payload, member, state, folded]);
        }
        // Without a payload the commit already released the change: an in-progress build
        // reconciles it from the journal.
        if (!payloads) return;
        var (added, removed, dropped) = await ApplyAsync(keys, id, operations);
        ListingMetrics.RecordIncrementalUpdates(added, removed, dropped);
    }

    private async Task<(long Added, long Removed, long Dropped)> ApplyAsync(RedisKey[] keys, string id, List<RedisValue> operations)
    {
        long added = 0, removed = 0, dropped = 0;
        if (operations.Count == 0 && id.Length == 0) return (added, removed, dropped);
        var batch = ApplyBatchSize * 6;
        var offset = 0;
        do
        {
            var count = Math.Min(batch, operations.Count - offset);
            var last = offset + count >= operations.Count;
            var args = new RedisValue[2 + count];
            // The change is released only with its final batch.
            args[0] = last ? id : string.Empty;
            args[1] = _settings.SizeLimit;
            operations.CopyTo(offset, args, 2, count);
            var result = (RedisResult[])(await EvaluateAsync(RedisListingScripts.ApplyChange, keys, args))!;
            added += (long)result[0];
            removed += (long)result[1];
            dropped += (long)result[2];
            offset += count;
        } while (offset < operations.Count);
        return (added, removed, dropped);
    }

    private async Task CompleteChangeSafelyAsync(SharedListingChange change, RedisKey[] keys, string id)
    {
        try
        {
            await CompleteChangeAsync(change, keys, id, entry => FilesystemStorageHelper.ProbeListingEntry(change.BucketPath, entry));
        }
        catch (Exception ex) when (IsRedisFailure(ex) || ex is FormatException or InvalidCastException)
        {
            // The registered change stays in Redis and is completed by a reader after it expires.
            // Until then, do not serve indexes of this bucket that may miss the change.
            _logger.LogWarning(ex, "Could not apply the shared LIST change {ChangeId}; invalidating the bucket index", id);
            ListingMetrics.RecordUnconfirmedMutation("end");
            await InvalidateBucketAsync(change.Bucket);
        }
    }

    private async Task InvalidateBucketAsync(string bucket)
    {
        RedisKey[] keys = [_epochKey, BucketState(bucket)];
        var id = NewId();
        try
        {
            if ((string?)await EvaluateAsync(RedisListingScripts.BeginMutation, keys, [id, MarkerMilliseconds]) is { } epoch)
                await EvaluateAsync(RedisListingScripts.EndMutation, keys, [epoch, id, NewId(), _absoluteMilliseconds]);
        }
        catch (Exception ex) when (IsRedisFailure(ex))
        {
            _logger.LogDebug(ex, "Could not invalidate the shared LIST indexes of a bucket");
        }
    }

    /// <summary>Completes, at most every few seconds per bucket, changes whose writers did not finish.</summary>
    private void ScheduleRepair(string bucket, Func<ListingEntry, bool> probe)
    {
        var now = Stopwatch.GetTimestamp();
        if (_nextRepair.TryGetValue(bucket, out var next) && next > now) return;
        _nextRepair[bucket] = now + (long)(RepairInterval.TotalSeconds * Stopwatch.Frequency);
        _ = Task.Run(async () =>
        {
            try { await RepairAsync(bucket, probe); }
            catch (Exception ex)
            {
                _logger.LogDebug(ex, "Could not complete unfinished shared LIST changes of a bucket");
            }
        });
    }

    private async Task RepairAsync(string bucket, Func<ListingEntry, bool> probe)
    {
        if (!_redis.IsConnected) return;
        var keys = ChangeKeys(bucket);
        var claimed = (RedisResult[])(await EvaluateAsync(RedisListingScripts.ClaimExpiredChanges, keys,
            [RepairBatchSize, ChangeMilliseconds]))!;
        var repaired = 0;
        for (var i = 0; i + 1 < claimed.Length; i += 2)
        {
            // Another spelling of the bucket probes its own path; leave its changes to its readers.
            if (!TryDecodeChange((string?)claimed[i + 1], out var changedBucket, out var path, out var directory)
                || changedBucket != bucket)
                continue;
            try
            {
                await CompleteChangeAsync(new SharedListingChange(bucket, string.Empty, path, directory), keys, (string)claimed[i]!, probe);
                repaired++;
            }
            catch (Exception ex) when (IsRedisFailure(ex) || ex is FormatException or InvalidCastException)
            {
                // The claimed changes stay registered for a later repair. Until then, do not
                // serve indexes of this bucket that may miss them.
                _logger.LogWarning(ex, "Could not repair unfinished shared LIST changes; invalidating the bucket index");
                await InvalidateBucketAsync(bucket);
                break;
            }
        }
        if (repaired > 0) ListingMetrics.RecordChangeRepairs(repaired);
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
        var bucketRoot = BucketRoot(bucket);
        return new(indexQuery.Order, scope, scope + ":names:", scope + ":uncacheable", bucket, indexQuery.Prefix, indexQuery.Delimiter,
            EncodeRecord(bucket, indexQuery),
            [_epochKey, _volume, BucketState(bucket), scope + ":manifest", scope + ":lease",
                _root + ":builds", _root + ":charges", _root + ":deadlines",
                ScopeRegistry(bucket, ListingPathProjection.Fold(ListingPathProjection.ScopeDirectory(indexQuery.Prefix))),
                bucketRoot + ":seq", bucketRoot + ":catchup", bucketRoot + ":catchup-deadlines",
                bucketRoot + ":journal", scope + ":staging"]);
    }

    private RedisKey[] ChangeKeys(string bucket)
    {
        var bucketRoot = BucketRoot(bucket);
        return [_epochKey, BucketState(bucket), bucketRoot + ":seq", bucketRoot + ":catchup", bucketRoot + ":catchup-deadlines",
            bucketRoot + ":journal", bucketRoot + ":inflight", bucketRoot + ":inflight-deadlines",
            _root + ":charges", _root + ":deadlines"];
    }

    // Live scopes are registered by their folded directory, so that a writer consults only the
    // registries of the changed path's ancestors (see ListingPathProjection.AncestorDirectories).
    private string ScopeRegistry(string bucket, string foldedDirectory) =>
        BucketRoot(bucket) + ":scopes:" + Digest(foldedDirectory);

    // Conservative invalidation for alternate bucket spelling on a case-insensitive
    // filesystem. Scope identities and names themselves remain case-sensitive.
    private string BucketState(string bucket) => _root + ":bucket-state:" + Digest(bucket.ToUpperInvariant());
    // Changes of every spelling of a bucket share one sequence, journal and scope registry.
    private string BucketRoot(string bucket) => _root + ":bucket:" + Digest(bucket.ToUpperInvariant());
    private static string Digest(string input) => Convert.ToHexString(SHA256.HashData(Encoding.UTF8.GetBytes(input)));
    private static string NewId() => Guid.NewGuid().ToString("N");

    private static byte[] Member(ListingEntry entry, ListingOrder order) =>
        RedisListingEncoding.Member(entry.Name, entry.IsCommonPrefix ? (byte)1 : (byte)0, order,
            RedisListingEncoding.MemberLength(entry.Name, order));

    private static long ParseSequence(RedisValue id)
    {
        var text = (string)id!;
        var dash = text.IndexOf('-');
        return long.Parse(dash < 0 ? text : text[..dash], CultureInfo.InvariantCulture);
    }

    // Names and bucket names cannot contain NUL (see RedisListingEncoding).
    private static string EncodeRecord(string bucket, ListingQuery query) =>
        string.Join('\0', bucket, ((int)query.Order).ToString(CultureInfo.InvariantCulture), query.Delimiter ?? string.Empty, query.Prefix);

    private static bool TryParseRecord(string? record, out ScopeRecord parsed)
    {
        parsed = default;
        var parts = record?.Split('\0', 4);
        if (parts is not { Length: 4 } || !int.TryParse(parts[1], NumberStyles.None, CultureInfo.InvariantCulture, out var order))
            return false;
        parsed = new(parts[0], (ListingOrder)order, parts[2].Length == 0 ? null : parts[2], parts[3]);
        return true;
    }

    private static string EncodeChange(string bucket, string path, bool directory) =>
        string.Join('\0', ListingPathProjection.Fold(path), bucket, path, directory ? "1" : "0");

    private static bool TryDecodeChange(string? change, out string bucket, out string path, out bool directory)
    {
        var parts = change?.Split('\0');
        bucket = path = string.Empty;
        directory = false;
        if (parts is not { Length: 4 }) return false;
        (bucket, path, directory) = (parts[1], parts[2], parts[3] == "1");
        return true;
    }

    private RedisValue StaleFlag => _builds.ServeStale ? "1" : "0";

    /// <summary>
    /// Shutdown cancels every build and refresh of this replica; each releases its scope lease at
    /// once, so another replica takes the scope over instead of waiting for the lease to expire.
    /// </summary>
    public ValueTask DisposeAsync() => _builds.DisposeAsync();

    private Task<RedisResult> EvaluateAsync(string script, RedisKey[] keys, RedisValue[] args) =>
        _database.ScriptEvaluateAsync(script, keys, args, CommandFlags.DemandMaster);

    private static bool IsRedisFailure(Exception error) => error is RedisException or RedisCommandException or TimeoutException;

    private static ListingCandidates Fallback(ListingCandidates page, string reason)
    {
        ListingMetrics.RecordIndexFallback(reason);
        return WithOutcome(page, "fallback_" + reason);
    }

    private static ListingCandidates WithOutcome(ListingCandidates page, string outcome)
    {
        page.Statistics.IndexOutcome = outcome;
        return page;
    }

    private readonly record struct IndexScope(ListingOrder Order, string Base, string PayloadPrefix, RedisKey UncacheableKey,
        string Bucket, string Prefix, string? Delimiter, string Record, RedisKey[] Keys);

    private readonly record struct ScopeRecord(string Bucket, ListingOrder Order, string? Delimiter, string Prefix);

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
                ListingMetrics.RecordUnconfirmedMutation("end");
            }
        }
    }

    private sealed class Change(RedisFilesystemListingIndex index, SharedListingChange change, RedisKey[] keys, string id)
        : ISharedListingChangeScope
    {
        private int _ended;

        // Every completed scope is probed, marked or not: a failed operation may still have
        // changed the filesystem (for example, created directories), and the probe tells.
        public void MarkChanged() { }

        public async ValueTask DisposeAsync()
        {
            if (Interlocked.Exchange(ref _ended, 1) != 0) return;
            // Caller cancellation must not prevent applying a change whose disk work stopped.
            await index.CompleteChangeSafelyAsync(change, keys, id);
        }

        internal async Task CancelAsync()
        {
            if (Interlocked.Exchange(ref _ended, 1) != 0) return;
            try { await index.EvaluateAsync(RedisListingScripts.CancelChange, keys, [id]); }
            catch (Exception ex) when (IsRedisFailure(ex))
            {
                index._logger.LogDebug(ex, "Could not release the shared LIST change {ChangeId}; it will be repaired", id);
            }
        }
    }
}
