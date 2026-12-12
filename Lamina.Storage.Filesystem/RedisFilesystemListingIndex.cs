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
    private const int UploadBatchSize = 256;
    private static readonly Version MinimumRedisVersion = new(6, 2);
    private readonly ConnectionMultiplexer _redis;
    private readonly IDatabase _database;
    private readonly FilesystemListingIndexSettings _settings;
    private readonly FilesystemScanCoordinator _scans;
    private readonly ILogger<RedisFilesystemListingIndex> _logger;
    private readonly string _root;
    private readonly string _activation;
    private readonly string _volume;
    private readonly long _absoluteMilliseconds;
    private readonly long _idleMilliseconds;
    private readonly SemaphoreSlim _checkGate = new(1);
    private long _workspaceBytes;
    private long _verifiedUntil;

    public RedisFilesystemListingIndex(ConnectionMultiplexer redis, IOptions<RedisSettings> redisSettings,
        IOptions<FilesystemListingIndexSettings> settings, FilesystemScanCoordinator scans, ILogger<RedisFilesystemListingIndex> logger)
    {
        _redis = redis;
        var options = redisSettings.Value;
        options.Validate();
        _settings = settings.Value;
        if (_settings.RedisSizeLimit is <= 0 or > FilesystemListingIndexSettings.MaxRedisSizeLimit ||
            _settings.SizeLimit <= 0 || _settings.MaxConcurrentBuilds <= 0 ||
            _settings.AbsoluteExpirationSeconds <= 0 || _settings.SlidingExpirationSeconds <= 0)
            throw new ArgumentException("Listing index expiration, size and concurrency limits must be valid.", nameof(settings));
        _database = redis.GetDatabase(options.Database);
        _root = options.QualifyKey("lamina:list:v1");
        _activation = _root + ":active";
        _volume = _root + ":volume-state";
        _absoluteMilliseconds = _settings.AbsoluteExpirationSeconds * 1000L;
        _idleMilliseconds = _settings.SlidingExpirationSeconds * 1000L;
        _scans = scans;
        _logger = logger;
    }

    public async ValueTask<IAsyncDisposable> BeginMutationAsync(string bucket, bool volumeWide, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        RedisKey[] keys = [_activation, volumeWide ? _volume : BucketState(bucket)];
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
        throw new StorageOverloadedException("Shared LIST coordination is unavailable or has not been activated.");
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
        RedisResult[]? reply = null;
        try
        {
            if (await HasSupportedServerAsync(cancellationToken))
            {
                cancellationToken.ThrowIfCancellationRequested();
                reply = (RedisResult[]) (await EvaluateAsync(RedisListingScripts.ReadOrAcquire, scope.Keys,
                    [scope.PayloadPrefix, bounds.Lower, bounds.Upper, query.CandidateLimit, _idleMilliseconds,
                        id, _absoluteMilliseconds, Math.Min(_absoluteMilliseconds, LeaseMilliseconds), _settings.MaxConcurrentBuilds]))!;
            }
        }
        catch (Exception ex) when (IsRedisFailure(ex))
        {
            _logger.LogDebug(ex, "Shared LIST index lookup failed; using the filesystem scanner");
        }

        if (reply == null) return await ScanAsync(scan, "redis_unavailable", cancellationToken);
        var status = (string?)reply[0];
        if (status == "build")
        {
            // Enter the finally even if the request cancelled just as Redis granted the lease.
            RedisValue[] owner = [(string?)reply[1], (string?)reply[2], (string?)reply[3], id];
            return await BuildAsync(scope, owner, id, scan, indexScan, cancellationToken);
        }
        cancellationToken.ThrowIfCancellationRequested();
        if (status == "hit")
        {
            var rows = (RedisResult[])reply[1]!;
            var entries = new ListingEntry[rows.Length];
            try
            {
                for (var i = 0; i < entries.Length; i++)
                    entries[i] = RedisListingEncoding.Decode(((byte[]?)rows[i])!, query.Order);
            }
            catch (Exception ex) when (ex is FormatException or DecoderFallbackException)
            {
                _logger.LogWarning(ex, "Invalid name in Redis LIST index; using the filesystem scanner");
                return await ScanAsync(scan, "redis_unavailable", cancellationToken);
            }
            FilesystemListingIndex.RecordIndexHit();
            return new ListingCandidates(entries, new ListingStatistics { IndexOutcome = "hit", PeakCandidates = entries.Length });
        }
        return await ScanAsync(scan, status switch
        {
            "inactive" => "redis_inactive",
            "dirty" => "redis_mutation_in_progress",
            "busy" => "build_saturation",
            _ => "redis_unavailable"
        }, cancellationToken);
    }

    private async Task<ListingCandidates> BuildAsync(IndexScope scope, RedisValue[] owner, string id,
        FilesystemListingScan scan, FilesystemListingScan indexScan, CancellationToken cancellationToken)
    {
        RedisKey[] keys = [.. scope.Keys, scope.PayloadPrefix + id];
        var members = new List<RedisValue>();
        long reserved = 0;
        string? rejection = null;
        try
        {
            cancellationToken.ThrowIfCancellationRequested();
            if (!ReserveWorkspace(512, ref reserved)) return await ScanAsync(scan, "budget_exhausted", cancellationToken);
            FilesystemListingIndex.RecordIndexBuild();
            var (page, symlinks, started) = await ScanIndexAsync();
            if (symlinks) return Fallback(page, "symlink");
            if (rejection != null) return Fallback(page, rejection);
            try
            {
                var result = (string?)await EvaluateAsync(RedisListingScripts.Reserve, keys,
                    [.. owner, reserved, _settings.RedisSizeLimit, scope.PayloadPrefix]);
                if (result != "ok") return Fallback(page, result == "budget" ? "budget_exhausted" : "write_race");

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
                return (long)await EvaluateAsync(RedisListingScripts.Publish, keys, [.. owner, remaining, _idleMilliseconds]) == 1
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
            members.Clear();
            Interlocked.Add(ref _workspaceBytes, -reserved);
            try { await EvaluateAsync(RedisListingScripts.CloseBuild, keys, [id]); }
            catch (Exception ex) when (IsRedisFailure(ex))
            {
                _logger.LogDebug(ex, "Could not release a Redis LIST build lease; it will expire");
            }
        }

        async Task<(ListingCandidates Page, bool HasSymlinks, long Started)> ScanIndexAsync()
        {
            using var admission = await _scans.AcquireAsync(cancellationToken);
            var started = Stopwatch.GetTimestamp();
            var result = indexScan(Observe, () => rejection != null, cancellationToken);
            return (result.Page, result.HasSymlinks, started);
        }

        void Observe(ReadOnlySpan<char> name, bool prefix)
        {
            if (rejection != null) return;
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
        return new(indexQuery.Order, scope + ":names:",
            [_activation, _volume, BucketState(bucket), scope + ":manifest", scope + ":lease",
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

    private readonly record struct IndexScope(ListingOrder Order, string PayloadPrefix, RedisKey[] Keys);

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
                if ((long)await index.EvaluateAsync(RedisListingScripts.EndMutation, keys,
                    [epoch, id, NewId(), index._absoluteMilliseconds]) == 1) return;
                index._logger.LogWarning("Redis LIST mutation {MutationId} no longer belongs to the active epoch", id);
            }
            catch (Exception ex) when (IsRedisFailure(ex))
            {
                index._logger.LogWarning(ex, "Could not close the Redis LIST mutation marker {MutationId}; no filesystem rollback was attempted", id);
            }
            FilesystemListingIndex.RecordUnconfirmedMutation("end");
        }
    }
}
