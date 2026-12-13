namespace Lamina.Storage.Filesystem;

/// <summary>Single-primary Redis transactions for the disposable LIST index.</summary>
internal static class RedisListingScripts
{
    // StackExchange.Redis gates the general-purpose IServer.Info API behind
    // AllowAdmin. This script runs only its read-only memory query.
    internal const string CheckPolicy = """
        local memory = redis.call('INFO', 'memory')
        return string.find(memory, '\nmaxmemory_policy:noeviction\r\n', 1, true) and 1 or 0
        """;

    private const string State = """
        local function current_epoch()
            local epoch = redis.call('GET', KEYS[1])
            if epoch and #epoch == 32 and string.match(epoch, '^[0-9a-fA-F]+$') and
                redis.call('PTTL', KEYS[1]) == -1 then return epoch end
        end
        local function ensure_epoch(candidate)
            local epoch = current_epoch()
            if epoch then return epoch end
            redis.call('SET', KEYS[1], candidate)
            return candidate
        end
        local function generation(key, epoch)
            if redis.call('HGET', key, 'epoch') == epoch then
                return redis.call('HGET', key, 'generation'), redis.call('HLEN', key) > 2
            end
            return false, false
        end
        local function initialize(key, epoch, token, lifetime)
            local gen = generation(key, epoch)
            if not gen then
                redis.call('DEL', key)
                redis.call('HSET', key, 'epoch', epoch, 'generation', token)
                gen = token
            end
            if redis.call('PTTL', key) < tonumber(lifetime) then redis.call('PEXPIRE', key, lifetime) end
            return gen
        end
        """ + "\n";

    // KEYS: epoch, mutation state. ARGV: mutation ID (also a fresh generation).
    internal const string BeginMutation = State + """
        local epoch = ensure_epoch(ARGV[1])
        if redis.call('HGET', KEYS[2], 'epoch') ~= epoch then redis.call('DEL', KEYS[2]) end
        -- A potentially paused writer must never become untracked just because time passes.
        redis.call('PERSIST', KEYS[2])
        redis.call('HSET', KEYS[2], 'epoch', epoch, 'generation', ARGV[1], ARGV[1], '1')
        return epoch
        """;

    // ARGV: owning epoch, mutation ID, new generation, clean state lifetime.
    internal const string EndMutation = State + """
        local epoch = current_epoch()
        -- With no current state, no ready or in-progress index can reference it.
        if not epoch or redis.call('HGET', KEYS[2], 'epoch') ~= epoch then return 1 end
        -- The disk change still invalidates the current generation after an epoch loss,
        -- but it never clears a marker owned by a different mutation or epoch.
        redis.call('HSET', KEYS[2], 'generation', ARGV[3])
        if epoch == ARGV[1] then redis.call('HDEL', KEYS[2], ARGV[2]) end
        if redis.call('HLEN', KEYS[2]) == 2 then redis.call('PEXPIRE', KEYS[2], ARGV[4]) end
        return 1
        """;

    // Scope KEYS: epoch, volume state, bucket state, manifest, scope lease,
    // volume lease deadlines, reservation charges, reservation deadlines.
    private const string Scope = State + """
        local function now_ms()
            local t = redis.call('TIME')
            return tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
        end
        local function expires_at(key, deadline)
            redis.call('PEXPIREAT', key, string.format('%.0f', deadline))
        end
        local function retain_charge_until(id, deadline)
            -- In case a later command fails, keep accounting for any payload that
            -- might still have its previous (longer) TTL.
            local previous = tonumber(redis.call('ZSCORE', KEYS[8], id)) or 0
            redis.call('ZADD', KEYS[8], math.max(previous, deadline), id)
        end
        local function uncharge(id)
            local bytes = redis.call('HGET', KEYS[7], id)
            if bytes then
                redis.call('HINCRBY', KEYS[7], 'used', -tonumber(bytes))
                redis.call('HDEL', KEYS[7], id)
            end
            redis.call('ZREM', KEYS[8], id)
        end
        """ + "\n";

    // ARGV: payload key prefix, lower/upper lex bounds, candidate limit, idle TTL,
    // build ID, absolute TTL, build lease TTL, concurrent build limit,
    // whether this call is allowed to acquire a build lease.
    // KEYS[9] is a short-lived, generation-fenced uncacheable marker.
    internal const string ReadOrAcquire = Scope + """
        local epoch = ensure_epoch(ARGV[6])
        local volume, volume_dirty = generation(KEYS[2], epoch)
        local bucket, bucket_dirty = generation(KEYS[3], epoch)
        if volume_dirty or bucket_dirty then return { 'dirty' } end

        local now = now_ms()
        local m = redis.call('HMGET', KEYS[4], 'epoch', 'volume', 'bucket', 'id', 'count', 'absolute')
        if volume and bucket and m[1] == epoch and m[2] == volume and m[3] == bucket and m[4] and m[5] and m[6] then
            local payload = ARGV[1] .. m[4]
            local expires = math.min(tonumber(m[6]), now + tonumber(ARGV[5]))
            local charge_expiry = tonumber(redis.call('ZSCORE', KEYS[8], m[4]))
            if expires > now and charge_expiry and charge_expiry > now and
                redis.call('ZCARD', payload) == tonumber(m[5]) then
                -- Extend the charge first: an error must not leave data alive beyond its charge.
                retain_charge_until(m[4], expires)
                expires_at(KEYS[4], expires)
                expires_at(payload, expires)
                redis.call('ZADD', KEYS[8], expires, m[4])
                return { 'hit', redis.call('ZRANGE', payload, ARGV[2], ARGV[3], 'BYLEX', 'LIMIT', 0, ARGV[4]) }
            end
        end

        local negative = redis.call('HMGET', KEYS[9], 'epoch', 'volume', 'bucket', 'reason')
        if volume and bucket and negative[1] == epoch and negative[2] == volume and negative[3] == bucket and negative[4] then
            return { 'uncacheable', negative[4] }
        end

        if redis.call('EXISTS', KEYS[5]) == 1 then return { 'busy' } end
        redis.call('ZREMRANGEBYSCORE', KEYS[6], '-inf', now)
        if redis.call('ZCARD', KEYS[6]) >= tonumber(ARGV[9]) then return { 'busy' } end
        if ARGV[10] ~= '1' then return { 'miss' } end
        volume = initialize(KEYS[2], epoch, ARGV[6], ARGV[7])
        bucket = initialize(KEYS[3], epoch, ARGV[6], ARGV[7])
        -- The slot and scope lease expire together; no process can publish merely by
        -- holding an old token in memory after a slow filesystem call.
        redis.call('ZADD', KEYS[6], now + tonumber(ARGV[8]), ARGV[6])
        redis.call('SET', KEYS[5], ARGV[6], 'PX', ARGV[8])
        return { 'build', epoch, volume, bucket, string.format('%.0f', now + tonumber(ARGV[7])) }
        """;

    // Upload/publish add KEYS[9] = staged payload. Shared ARGV: epoch, volume and
    // bucket generations, owning build ID. Upload scripts only work while the
    // build's reservation and its scope lease are both live.
    private const string Build = Scope + """
        local function is_current()
            local epoch = current_epoch()
            if epoch ~= ARGV[1] or redis.call('GET', KEYS[5]) ~= ARGV[4] then return false end
            local volume, volume_dirty = generation(KEYS[2], epoch)
            local bucket, bucket_dirty = generation(KEYS[3], epoch)
            return not volume_dirty and not bucket_dirty and volume == ARGV[2] and bucket == ARGV[3]
        end
        """ + "\n";

    // Additional ARGV: lease TTL and absolute build deadline (Redis time).
    // Renewal never creates an expired lease or
    // extends a published index, and preserves fencing across mutations.
    internal const string Renew = Build + """
        if not is_current() then return 0 end
        local now = now_ms()
        local lease_expiry = tonumber(redis.call('ZSCORE', KEYS[6], ARGV[4]))
        if not lease_expiry or lease_expiry <= now then return 0 end
        local deadline = math.min(now + tonumber(ARGV[5]), tonumber(ARGV[6]))
        if deadline <= now then return 0 end
        expires_at(KEYS[5], deadline)
        redis.call('ZADD', KEYS[6], deadline, ARGV[4])
        -- Reserve creates these only after the filesystem scan. Renew their
        -- lifetimes as one transaction if publication is still in progress.
        if redis.call('HGET', KEYS[7], ARGV[4]) then
            redis.call('ZADD', KEYS[8], deadline, ARGV[4])
            if redis.call('EXISTS', KEYS[9]) == 1 then expires_at(KEYS[9], deadline) end
        end
        return 1
        """;

    // KEYS[10] is the uncacheable marker. A stale owner or a concurrent
    // mutation cannot prevent a newer generation from being indexed.
    internal const string MarkUncacheable = Build + """
        if not is_current() then return 0 end
        local now = now_ms()
        local lease_expiry = tonumber(redis.call('ZSCORE', KEYS[6], ARGV[4]))
        if not lease_expiry or lease_expiry <= now then return 0 end
        redis.call('HSET', KEYS[10], 'epoch', ARGV[1], 'volume', ARGV[2], 'bucket', ARGV[3], 'reason', ARGV[5])
        redis.call('PEXPIRE', KEYS[10], ARGV[6])
        return 1
        """;

    // Additional ARGV: estimated bytes, namespace budget, payload key prefix.
    internal const string Reserve = Build + """
        if not is_current() then return 'superseded' end
        local now = now_ms()
        local lease_expiry = tonumber(redis.call('ZSCORE', KEYS[6], ARGV[4]))
        if not lease_expiry or lease_expiry <= now then return 'superseded' end

        -- The lease was acquired on a miss. Discard its predecessor before charging the
        -- replacement, including when a single scope exactly fills the budget.
        local old = redis.call('HGET', KEYS[4], 'id')
        if old then
            redis.call('DEL', KEYS[4])
            redis.call('UNLINK', ARGV[7] .. old)
            uncharge(old)
        end
        -- Bound Lua work. If the accounting has not caught up with expiries yet,
        -- reject rather than spending unbounded time in Redis or exceeding the budget.
        for _,id in ipairs(redis.call('ZRANGEBYSCORE', KEYS[8], '-inf', now, 'LIMIT', 0, 64)) do uncharge(id) end
        local used = tonumber(redis.call('HGET', KEYS[7], 'used')) or 0
        local bytes = tonumber(ARGV[5])
        if used + bytes > tonumber(ARGV[6]) then return 'budget' end
        redis.call('HSET', KEYS[7], ARGV[4], ARGV[5])
        redis.call('HINCRBY', KEYS[7], 'used', ARGV[5])
        redis.call('ZADD', KEYS[8], lease_expiry, ARGV[4])
        -- Seed the staged set with a sentinel so no large upload is ever made
        -- to a key that has not already been given an expiration.
        redis.call('ZADD', KEYS[9], 0, '')
        expires_at(KEYS[9], lease_expiry)
        return 'ok'
        """;

    internal const string Append = Build + """
        if not is_current() or not redis.call('ZSCORE', KEYS[9], '') then return 0 end
        local args = {}
        for i = 5, #ARGV do
            args[#args + 1] = 0
            args[#args + 1] = ARGV[i]
        end
        redis.call('ZADD', KEYS[9], unpack(args))
        return 1
        """;

    // Additional ARGV: remaining absolute lifetime, idle TTL, build deadline.
    internal const string Publish = Build + """
        if not is_current() or not redis.call('ZSCORE', KEYS[9], '') then return 0 end
        if tonumber(ARGV[5]) <= 0 then return 0 end
        local now = now_ms()
        local absolute = math.min(now + tonumber(ARGV[5]), tonumber(ARGV[7]))
        if absolute <= now then return 0 end
        local expires = math.min(absolute, now + tonumber(ARGV[6]))
        retain_charge_until(ARGV[4], expires)
        redis.call('ZREM', KEYS[9], '')
        expires_at(KEYS[9], expires)
        redis.call('HSET', KEYS[4], 'epoch', ARGV[1], 'volume', ARGV[2], 'bucket', ARGV[3],
            'id', ARGV[4], 'count', redis.call('ZCARD', KEYS[9]), 'absolute', string.format('%.0f', absolute))
        expires_at(KEYS[4], expires)
        redis.call('ZADD', KEYS[8], expires, ARGV[4])
        -- The absolute lifetime is measured from the beginning of the scan, not
        -- from admission to a queue. Retain the clean generations at least that long.
        if redis.call('PTTL', KEYS[2]) < absolute - now then expires_at(KEYS[2], absolute) end
        if redis.call('PTTL', KEYS[3]) < absolute - now then expires_at(KEYS[3], absolute) end
        -- End the build lease atomically with publication. A racing renewal
        -- cannot shorten or extend the published index's own lifetime.
        redis.call('DEL', KEYS[5])
        redis.call('ZREM', KEYS[6], ARGV[4])
        redis.call('DEL', KEYS[10])
        return 1
        """;

    // Checking the manifest makes cleanup safe even after a successful publish
    // whose Redis response did not reach the caller.
    internal const string CloseBuild = Scope + """
        if redis.call('GET', KEYS[5]) == ARGV[1] then redis.call('DEL', KEYS[5]) end
        redis.call('ZREM', KEYS[6], ARGV[1])
        if redis.call('HGET', KEYS[4], 'id') ~= ARGV[1] then
            redis.call('UNLINK', KEYS[9])
            uncharge(ARGV[1])
        end
        return 1
        """;
}
