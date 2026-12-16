namespace Lamina.Storage.Filesystem;

/// <summary>Single-primary Redis transactions for the disposable LIST index.</summary>
/// <remarks>
/// Scripts derive per-scope keys from a scope base name (payloads, their applied-sequence and
/// folded-name companions, manifests). This requires a standalone primary, which the index
/// already verifies before use.
/// </remarks>
internal static class RedisListingScripts
{
    // StackExchange.Redis gates the general-purpose IServer.Info API behind
    // AllowAdmin. This script runs only its read-only memory query.
    internal const string CheckPolicy = """
        local memory = redis.call('INFO', 'memory')
        return string.find(memory, '\nmaxmemory_policy:noeviction\r\n', 1, true) and 1 or 0
        """;

    private const string State = """
        local function now_ms()
            local t = redis.call('TIME')
            return tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
        end
        local function expires_at(key, deadline)
            redis.call('PEXPIREAT', key, string.format('%.0f', deadline))
        end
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
        -- Coarse mutation markers are fields other than epoch/generation; their value is the
        -- marker's deadline. An expired marker (a crashed writer) no longer fences anything.
        local function generation(key, epoch)
            if redis.call('HGET', key, 'epoch') ~= epoch then return false, false end
            local fields = redis.call('HGETALL', key)
            local now, gen, dirty = now_ms(), false, false
            for i = 1, #fields, 2 do
                local field = fields[i]
                if field == 'generation' then gen = fields[i + 1]
                elseif field ~= 'epoch' and (tonumber(fields[i + 1]) or 0) > now then dirty = true end
            end
            return gen, dirty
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
        local function uncharge_in(charges, deadlines, id)
            local bytes = redis.call('HGET', charges, id)
            if bytes then
                redis.call('HINCRBY', charges, 'used', -tonumber(bytes))
                redis.call('HDEL', charges, id)
            end
            redis.call('ZREM', deadlines, id)
        end
        -- A finished or abandoned build no longer needs journal entries it has not consumed.
        local function finish_catchup_in(catchup, catchup_deadlines, journal, id)
            redis.call('ZREM', catchup, id)
            redis.call('ZREM', catchup_deadlines, id)
            local first = redis.call('ZRANGE', catchup, 0, 0, 'WITHSCORES')
            if #first == 0 then
                redis.call('DEL', journal)
            else
                redis.call('XTRIM', journal, 'MINID', string.format('%.0f', tonumber(first[2]) + 1))
            end
        end
        local function expire_catchups_in(catchup, catchup_deadlines, journal, now)
            for _, id in ipairs(redis.call('ZRANGEBYSCORE', catchup_deadlines, '-inf', now, 'LIMIT', 0, 64)) do
                finish_catchup_in(catchup, catchup_deadlines, journal, id)
            end
        end
        -- A bucket's change sequence is created by its first build and never expires. Missing,
        -- it was lost: new sequences would restart below those already applied to payloads and
        -- journaled for builds. Retire the bucket generation (a stateless bucket has no index
        -- to retire) and the journal, then restart the sequence.
        local function ensure_sequence(seq, bucket_state, epoch, token, catchup, catchup_deadlines, journal)
            if redis.call('EXISTS', seq) == 1 then return end
            if redis.call('HGET', bucket_state, 'epoch') == epoch then
                redis.call('HSET', bucket_state, 'generation', token)
            end
            redis.call('DEL', catchup, catchup_deadlines, journal)
            redis.call('SET', seq, '0')
        end
        """ + "\n";

    // Coarse invalidation of a bucket or of every bucket.
    // KEYS: epoch, mutation state. ARGV: mutation ID (also a fresh generation), marker lifetime.
    internal const string BeginMutation = State + """
        local epoch = ensure_epoch(ARGV[1])
        if redis.call('HGET', KEYS[2], 'epoch') ~= epoch then redis.call('DEL', KEYS[2]) end
        local lifetime = tonumber(ARGV[2])
        redis.call('HSET', KEYS[2], 'epoch', epoch, 'generation', ARGV[1], ARGV[1], string.format('%.0f', now_ms() + lifetime))
        local ttl = redis.call('PTTL', KEYS[2])
        if ttl >= 0 and ttl < lifetime then redis.call('PEXPIRE', KEYS[2], lifetime) end
        return epoch
        """;

    // ARGV: owning epoch, mutation ID, new generation, clean state lifetime.
    internal const string EndMutation = State + """
        local epoch = current_epoch()
        -- With no current state, no ready or in-progress index can reference it.
        if not epoch or redis.call('HGET', KEYS[2], 'epoch') ~= epoch then return 1 end
        -- The disk change still invalidates the current generation after an epoch loss or
        -- after its marker expired, but it never clears a marker owned by another mutation.
        redis.call('HSET', KEYS[2], 'generation', ARGV[3])
        if epoch == ARGV[1] then redis.call('HDEL', KEYS[2], ARGV[2]) end
        local fields = redis.call('HGETALL', KEYS[2])
        local now, live = now_ms(), false
        for i = 1, #fields, 2 do
            local field = fields[i]
            if field ~= 'epoch' and field ~= 'generation' then
                if (tonumber(fields[i + 1]) or 0) > now then live = true else redis.call('HDEL', KEYS[2], field) end
            end
        end
        if not live then redis.call('PEXPIRE', KEYS[2], ARGV[4]) end
        return 1
        """;

    // Scope KEYS: epoch, volume state, bucket state, manifest, scope lease, volume build slots,
    // reservation charges, reservation deadlines, scope registry of the scope's (folded)
    // directory in its bucket, bucket change sequence, bucket catch-up builds (build ID ->
    // starting sequence), their deadlines, bucket change journal, scope staging state.
    private const string Scope = State + """
        -- Writers find the scopes they must keep up to date through the registries of their
        -- ancestor directories. A registry lives at least as long as its scopes.
        local function register(base, record, deadline)
            redis.call('HSET', KEYS[9], base, record)
            local ttl = redis.call('PTTL', KEYS[9])
            if ttl < 0 or ttl < deadline - now_ms() then expires_at(KEYS[9], deadline) end
        end
        local function retain_charge_until(id, deadline)
            -- In case a later command fails, keep accounting for any payload that
            -- might still have its previous (longer) TTL.
            local previous = tonumber(redis.call('ZSCORE', KEYS[8], id)) or 0
            redis.call('ZADD', KEYS[8], math.max(previous, deadline), id)
        end
        local function uncharge(id) uncharge_in(KEYS[7], KEYS[8], id) end
        local function finish_catchup(id) finish_catchup_in(KEYS[11], KEYS[12], KEYS[13], id) end
        local function unlink_payload(payload)
            redis.call('UNLINK', payload, payload .. ':applied', payload .. ':folded')
        end
        """ + "\n";

    // ARGV: payload key prefix, lower/upper lex bounds, candidate limit, idle TTL,
    // build ID, absolute TTL, build lease TTL, concurrent build limit,
    // acquisition mode ('0' probe, '1' acquire on a miss, '2' refresh an expired index),
    // scope base name, registry record, roll-up delimiter (UTF-8, empty for none), the byte
    // length of the query prefix, serve-stale flag, stale retention and waiter lifetime.
    // KEYS[15] is a short-lived, generation-fenced uncacheable marker; KEYS[16]/KEYS[17] are the
    // namespace's published payloads by last read and their scope base names (stale mode only).
    // Returns hit, stale (page, '1' when a refresh may acquire), miss, busy, dirty, uncacheable,
    // build or, for a refresh of an index that is no longer expired, superseded.
    internal const string ReadOrAcquire = Scope + """
        -- A delimiter the scope does not group by is applied to its full keys (lexicographical
        -- members: UTF-8 name, NUL, kind). The keys of one common prefix are contiguous; the
        -- range continues after them: the prefix with its last byte incremented.
        local function read_page(payload)
            local limit = tonumber(ARGV[4])
            local delimiter = ARGV[13]
            if delimiter == '' then
                return redis.call('ZRANGE', payload, ARGV[2], ARGV[3], 'BYLEX', 'LIMIT', 0, limit)
            end
            local skip = tonumber(ARGV[14])
            local lower = ARGV[2]
            local out = {}
            while #out < limit do
                local batch = redis.call('ZRANGE', payload, lower, ARGV[3], 'BYLEX', 'LIMIT', 0, limit - #out)
                local jumped = false
                for _, member in ipairs(batch) do
                    local at = string.find(member, delimiter, skip + 1, true)
                    if at and at + #delimiter - 1 <= #member - 2 then
                        local prefix = string.sub(member, 1, at + #delimiter - 1)
                        out[#out + 1] = prefix .. '\0\1'
                        lower = '[' .. string.sub(prefix, 1, -2) .. string.char(string.byte(prefix, -1) + 1)
                        jumped = true
                        break
                    end
                    out[#out + 1] = member
                end
                if not jumped then break end
            end
            return out
        end

        local epoch = ensure_epoch(ARGV[6])
        local volume, volume_dirty = generation(KEYS[2], epoch)
        local bucket, bucket_dirty = generation(KEYS[3], epoch)
        if volume_dirty or bucket_dirty then return { 'dirty' } end

        local now = now_ms()
        local mode = ARGV[10]
        local stale_mode = ARGV[15] == '1'
        local function retain(payload, id, expires)
            -- Extend the charge first: an error must not leave data alive beyond its charge.
            retain_charge_until(id, expires)
            expires_at(KEYS[4], expires)
            expires_at(payload, expires)
            expires_at(payload .. ':applied', expires)
            expires_at(payload .. ':folded', expires)
            redis.call('ZADD', KEYS[8], expires, id)
            register(ARGV[11], ARGV[12], expires)
        end
        local function slots_free()
            redis.call('ZREMRANGEBYSCORE', KEYS[6], '-inf', now)
            return redis.call('EXISTS', KEYS[5]) == 0 and redis.call('ZCARD', KEYS[6]) < tonumber(ARGV[9])
        end
        local stale = false
        local m = redis.call('HMGET', KEYS[4], 'epoch', 'volume', 'bucket', 'id', 'count', 'absolute', 'used', 'expired')
        if volume and bucket and m[1] == epoch and m[2] == volume and m[3] == bucket and m[4] and m[5] and m[6] then
            local payload = ARGV[1] .. m[4]
            local charge_expiry = tonumber(redis.call('ZSCORE', KEYS[8], m[4]))
            local intact = charge_expiry and charge_expiry > now and redis.call('ZCARD', payload) == tonumber(m[5])
            if intact and not stale_mode then
                local expires = math.min(tonumber(m[6]), now + tonumber(ARGV[5]))
                if expires > now then
                    retain(payload, m[4], expires)
                    return { 'hit', read_page(payload) }
                end
            elseif intact then
                -- An expired index stays expired: reads extend its retention, never its freshness.
                local fresh = m[8] ~= '1' and tonumber(m[6]) > now and (tonumber(m[7]) or 0) + tonumber(ARGV[5]) > now
                if mode == '2' then
                    if fresh then return { 'superseded' } end
                    stale = true
                else
                    -- Retained for one stale retention after the later of its freshness deadline and this read.
                    local expires = math.max(tonumber(m[6]), now) + tonumber(ARGV[16])
                    retain(payload, m[4], expires)
                    -- The generations fence the index: they live at least as long as it does.
                    if redis.call('PTTL', KEYS[2]) < expires - now then expires_at(KEYS[2], expires) end
                    if redis.call('PTTL', KEYS[3]) < expires - now then expires_at(KEYS[3], expires) end
                    redis.call('HSET', KEYS[4], 'used', string.format('%.0f', now))
                    redis.call('ZADD', KEYS[16], now, m[4])
                    redis.call('HSET', KEYS[17], m[4], ARGV[11])
                    if fresh then return { 'hit', read_page(payload) } end
                    redis.call('HSET', KEYS[4], 'expired', '1')
                    return { 'stale', read_page(payload), slots_free() and '1' or '0' }
                end
            end
        end
        -- A refresh only replaces an expired index that is still current.
        if mode == '2' and not stale then return { 'superseded' } end

        local negative = redis.call('HMGET', KEYS[15], 'epoch', 'volume', 'bucket', 'reason')
        if volume and bucket and negative[1] == epoch and negative[2] == volume and negative[3] == bucket and negative[4] then
            return { 'uncacheable', negative[4] }
        end

        -- A request waiting for another build registers itself as a waiter, renewed by every
        -- poll: a build abandoned by its owner continues while anyone still waits for it.
        local function busy()
            if mode ~= '2' then
                local waiters = ARGV[11] .. ':waiters'
                redis.call('ZADD', waiters, now + tonumber(ARGV[17]), ARGV[6])
                if redis.call('PTTL', waiters) < tonumber(ARGV[17]) then redis.call('PEXPIRE', waiters, ARGV[17]) end
            end
            return { 'busy' }
        end
        if not slots_free() then return busy() end
        if mode == '0' then return { 'miss' } end
        redis.call('ZREM', ARGV[11] .. ':waiters', ARGV[6])
        ensure_sequence(KEYS[10], KEYS[3], epoch, ARGV[6], KEYS[11], KEYS[12], KEYS[13])
        volume = initialize(KEYS[2], epoch, ARGV[6], ARGV[7])
        bucket = initialize(KEYS[3], epoch, ARGV[6], ARGV[7])
        -- The slot and scope lease expire together; no process can publish merely by
        -- holding an old token in memory after a slow filesystem call.
        redis.call('ZADD', KEYS[6], now + tonumber(ARGV[8]), ARGV[6])
        redis.call('SET', KEYS[5], ARGV[6], 'PX', ARGV[8])
        -- From this sequence on every change in the bucket is journaled until the build
        -- publishes; anything committed earlier happened on disk before its scan starts.
        expire_catchups_in(KEYS[11], KEYS[12], KEYS[13], now)
        -- Writers prune scopes that are no longer live; sample a few here as well so that
        -- the registry of a directory that is only read stays bounded.
        for _, base in ipairs(redis.call('HRANDFIELD', KEYS[9], 4)) do
            if redis.call('EXISTS', base .. ':manifest', base .. ':lease', base .. ':staging') == 0 then
                redis.call('HDEL', KEYS[9], base)
            end
        end
        local start = redis.call('GET', KEYS[10])
        redis.call('ZADD', KEYS[11], start, ARGV[6])
        redis.call('ZADD', KEYS[12], now + tonumber(ARGV[8]), ARGV[6])
        register(ARGV[11], ARGV[12], now + tonumber(ARGV[7]))
        return { 'build', epoch, volume, bucket, string.format('%.0f', now + tonumber(ARGV[7])), start }
        """;

    // Build scripts add KEYS[15] = staged payload, KEYS[16] = uncacheable marker. Shared ARGV:
    // epoch, volume and bucket generations, owning build ID. Upload scripts only work while the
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
        redis.call('ZADD', KEYS[12], 'XX', deadline, ARGV[4])
        if redis.call('HGET', KEYS[14], 'id') == ARGV[4] then expires_at(KEYS[14], deadline) end
        -- Reserve creates these only after the filesystem scan. Renew their
        -- lifetimes as one transaction if publication is still in progress.
        if redis.call('HGET', KEYS[7], ARGV[4]) then
            redis.call('ZADD', KEYS[8], deadline, ARGV[4])
            if redis.call('EXISTS', KEYS[15]) == 1 then
                expires_at(KEYS[15], deadline)
                expires_at(KEYS[15] .. ':applied', deadline)
                expires_at(KEYS[15] .. ':folded', deadline)
            end
        end
        return 1
        """;

    // KEYS: a scope's waiters. Returns how many requests polled for its build recently.
    internal const string CountWaiters = State + """
        redis.call('ZREMRANGEBYSCORE', KEYS[1], '-inf', now_ms())
        return redis.call('ZCARD', KEYS[1])
        """;

    // A stale owner or a concurrent mutation cannot prevent a newer generation from being indexed.
    internal const string MarkUncacheable = Build + """
        if not is_current() then return 0 end
        local now = now_ms()
        local lease_expiry = tonumber(redis.call('ZSCORE', KEYS[6], ARGV[4]))
        if not lease_expiry or lease_expiry <= now then return 0 end
        redis.call('HSET', KEYS[16], 'epoch', ARGV[1], 'volume', ARGV[2], 'bucket', ARGV[3], 'reason', ARGV[5])
        redis.call('PEXPIRE', KEYS[16], ARGV[6])
        return 1
        """;

    // Additional ARGV: estimated bytes, namespace budget, payload key prefix, serve-stale flag,
    // stale retention. Additional KEYS: published payloads by last read, their scope base names.
    internal const string Reserve = Build + """
        if not is_current() then return 'superseded' end
        local now = now_ms()
        local lease_expiry = tonumber(redis.call('ZSCORE', KEYS[6], ARGV[4]))
        if not lease_expiry or lease_expiry <= now then return 'superseded' end

        local stale_mode = ARGV[8] == '1'
        local old = redis.call('HGET', KEYS[4], 'id')
        local function evict(id)
            local base = redis.call('HGET', KEYS[18], id)
            redis.call('ZREM', KEYS[17], id)
            redis.call('HDEL', KEYS[18], id)
            if base and redis.call('HGET', base .. ':manifest', 'id') == id then
                redis.call('DEL', base .. ':manifest')
                unlink_payload(base .. ':names:' .. id)
                uncharge(id)
            end
        end
        -- The lease was acquired on a miss. Discard its predecessor before charging the
        -- replacement, including when a single scope exactly fills the budget. An expired
        -- index served while rebuilding (stale mode) is kept until the replacement publishes.
        if old and not stale_mode then
            redis.call('DEL', KEYS[4])
            unlink_payload(ARGV[7] .. old)
            uncharge(old)
        end
        -- Bound Lua work. If the accounting has not caught up with expiries yet,
        -- reject rather than spending unbounded time in Redis or exceeding the budget.
        for _,id in ipairs(redis.call('ZRANGEBYSCORE', KEYS[8], '-inf', now, 'LIMIT', 0, 64)) do uncharge(id) end
        local used = tonumber(redis.call('HGET', KEYS[7], 'used')) or 0
        local bytes = tonumber(ARGV[5])
        local budget = tonumber(ARGV[6])
        if stale_mode then
            -- Forget payloads not read for a whole retention (their keys have expired).
            for _, id in ipairs(redis.call('ZRANGEBYSCORE', KEYS[17], '-inf', now - tonumber(ARGV[9]), 'LIMIT', 0, 64)) do
                evict(id)
            end
            -- Evict the least recently read indexes of other scopes, the one this build replaces last.
            if used + bytes > budget then
                for _, id in ipairs(redis.call('ZRANGE', KEYS[17], 0, 63)) do
                    if id ~= old then
                        evict(id)
                        used = tonumber(redis.call('HGET', KEYS[7], 'used')) or 0
                        if used + bytes <= budget then break end
                    end
                end
            end
            if used + bytes > budget and old then
                evict(old)
                if redis.call('HGET', KEYS[4], 'id') == old then
                    redis.call('DEL', KEYS[4])
                    unlink_payload(ARGV[7] .. old)
                    uncharge(old)
                end
                used = tonumber(redis.call('HGET', KEYS[7], 'used')) or 0
            end
        end
        if used + bytes > budget then return 'budget' end
        redis.call('HSET', KEYS[7], ARGV[4], ARGV[5])
        redis.call('HINCRBY', KEYS[7], 'used', ARGV[5])
        redis.call('ZADD', KEYS[8], lease_expiry, ARGV[4])
        -- Seed the staged set with a sentinel so no large upload is ever made
        -- to a key that has not already been given an expiration.
        redis.call('ZADD', KEYS[15], 0, '')
        expires_at(KEYS[15], lease_expiry)
        return 'ok'
        """;

    // Additional ARGV: member count N, N members, then folded/exact pairs for common prefixes.
    internal const string Append = Build + """
        if not is_current() or not redis.call('ZSCORE', KEYS[15], '') then return 0 end
        local count = tonumber(ARGV[5])
        local members = {}
        for i = 6, 5 + count do
            members[#members + 1] = 0
            members[#members + 1] = ARGV[i]
        end
        if count > 0 then redis.call('ZADD', KEYS[15], unpack(members)) end
        local folded = {}
        for i = 6 + count, #ARGV do folded[#folded + 1] = ARGV[i] end
        if #folded > 0 then
            redis.call('HSET', KEYS[15] .. ':folded', unpack(folded))
            redis.call('PEXPIRE', KEYS[15] .. ':folded', redis.call('PTTL', KEYS[15]))
        end
        return 1
        """;

    // After the scan has been uploaded, writers apply their changes to the staged payload
    // directly. Returns the last sequence the builder itself must reconcile from the journal.
    internal const string OpenStaging = Build + """
        if not is_current() or not redis.call('ZSCORE', KEYS[15], '') then return false end
        local now = now_ms()
        local lease_expiry = tonumber(redis.call('ZSCORE', KEYS[6], ARGV[4]))
        if not lease_expiry or lease_expiry <= now then return false end
        local watermark = redis.call('GET', KEYS[10]) or '0'
        redis.call('HSET', KEYS[14], 'id', ARGV[4], 'watermark', watermark)
        expires_at(KEYS[14], lease_expiry)
        return watermark
        """;

    // Additional ARGV: remaining absolute lifetime, idle TTL, build deadline, serve-stale flag,
    // stale retention. Additional KEYS: published payloads by last read, their scope base names.
    internal const string Publish = Build + """
        if not is_current() or not redis.call('ZSCORE', KEYS[15], '') then return 0 end
        if redis.call('HGET', KEYS[14], 'id') ~= ARGV[4] then return 0 end
        if tonumber(ARGV[5]) <= 0 then return 0 end
        local now = now_ms()
        local stale_mode = ARGV[8] == '1'
        local absolute = math.min(now + tonumber(ARGV[5]), tonumber(ARGV[7]))
        -- In stale mode an index that expired while being built is still published: the next
        -- read serves it and refreshes it.
        if absolute <= now and not stale_mode then return 0 end
        local expires = stale_mode and (math.max(absolute, now) + tonumber(ARGV[9])) or math.min(absolute, now + tonumber(ARGV[6]))
        retain_charge_until(ARGV[4], expires)
        redis.call('ZREM', KEYS[15], '')
        expires_at(KEYS[15], expires)
        expires_at(KEYS[15] .. ':applied', expires)
        expires_at(KEYS[15] .. ':folded', expires)
        -- Swap: the expired index this build replaces (stale mode) is discarded atomically.
        local base = string.sub(KEYS[4], 1, -10)
        local old = redis.call('HGET', KEYS[4], 'id')
        if old and old ~= ARGV[4] then
            unlink_payload(base .. ':names:' .. old)
            uncharge(old)
            redis.call('ZREM', KEYS[17], old)
            redis.call('HDEL', KEYS[18], old)
        end
        redis.call('DEL', KEYS[4])
        redis.call('HSET', KEYS[4], 'epoch', ARGV[1], 'volume', ARGV[2], 'bucket', ARGV[3],
            'id', ARGV[4], 'count', redis.call('ZCARD', KEYS[15]), 'absolute', string.format('%.0f', absolute),
            'used', string.format('%.0f', now))
        expires_at(KEYS[4], expires)
        redis.call('ZADD', KEYS[8], expires, ARGV[4])
        if stale_mode then
            redis.call('ZADD', KEYS[17], now, ARGV[4])
            redis.call('HSET', KEYS[18], ARGV[4], base)
        end
        -- The absolute lifetime is measured from the beginning of the scan, not
        -- from admission to a queue. Retain the clean generations at least that long,
        -- and the scope's registration (writers find it there) as long as the index.
        local retained = math.max(absolute, expires)
        if redis.call('PTTL', KEYS[2]) < retained - now then expires_at(KEYS[2], retained) end
        if redis.call('PTTL', KEYS[3]) < retained - now then expires_at(KEYS[3], retained) end
        if redis.call('PTTL', KEYS[9]) < expires - now then expires_at(KEYS[9], expires) end
        -- End the build lease atomically with publication. A racing renewal
        -- cannot shorten or extend the published index's own lifetime. Writers now
        -- update the published payload, which is the staged one.
        redis.call('DEL', KEYS[5])
        redis.call('DEL', KEYS[14])
        redis.call('ZREM', KEYS[6], ARGV[4])
        redis.call('DEL', KEYS[16])
        finish_catchup(ARGV[4])
        return 1
        """;

    // Checking the manifest makes cleanup safe even after a successful publish
    // whose Redis response did not reach the caller. KEYS[15] is the build's payload.
    internal const string CloseBuild = Scope + """
        if redis.call('GET', KEYS[5]) == ARGV[1] then redis.call('DEL', KEYS[5]) end
        redis.call('ZREM', KEYS[6], ARGV[1])
        if redis.call('HGET', KEYS[14], 'id') == ARGV[1] then redis.call('DEL', KEYS[14]) end
        finish_catchup(ARGV[1])
        if redis.call('HGET', KEYS[4], 'id') ~= ARGV[1] then
            unlink_payload(KEYS[15])
            uncharge(ARGV[1])
        end
        return 1
        """;

    // Change KEYS: epoch, bucket state, bucket change sequence, bucket catch-up builds,
    // their deadlines, bucket change journal, in-flight changes, their deadlines,
    // reservation charges, reservation deadlines.

    // Registers a change before its disk work so that a crashed writer can be repaired.
    // ARGV: change ID (also an epoch candidate), encoded change, lifetime.
    internal const string BeginChange = State + """
        local epoch = ensure_epoch(ARGV[1])
        redis.call('HSET', KEYS[7], ARGV[1], ARGV[2])
        redis.call('ZADD', KEYS[8], now_ms() + tonumber(ARGV[3]), ARGV[1])
        return epoch
        """;

    // Releases a registered change whose disk work did not happen.
    internal const string CancelChange = State + """
        redis.call('HDEL', KEYS[7], ARGV[1])
        redis.call('ZREM', KEYS[8], ARGV[1])
        return 1
        """;

    // Orders a change after its disk work. Additional KEYS: the scope registries of the
    // change's ancestor directories; only their scopes can be affected, so the work does not
    // grow with the bucket's other live scopes. ARGV: change ID, exact bucket, relative path,
    // directory flag ('1'/'0'), folded relative path, journal capacity, fresh bucket generation.
    // Returns: sequence, concurrent-alias flag, journal overflow flag, then for each live scope
    // its base name, registry record, published payload ID and staged payload ID ('' if none).
    internal const string CommitChange = State + """
        local epoch = current_epoch()
        if not epoch then
            redis.call('HDEL', KEYS[7], ARGV[1])
            redis.call('ZREM', KEYS[8], ARGV[1])
            return { '0', '0', '0' }
        end
        local now = now_ms()
        ensure_sequence(KEYS[3], KEYS[2], epoch, ARGV[7], KEYS[4], KEYS[5], KEYS[6])
        local seq = redis.call('INCR', KEYS[3])
        expire_catchups_in(KEYS[4], KEYS[5], KEYS[6], now)
        local overflow = '0'
        if redis.call('ZCARD', KEYS[4]) > 0 then
            if redis.call('XLEN', KEYS[6]) >= tonumber(ARGV[6]) then
                -- Abandon every catch-up rather than retain an unbounded journal. Builders
                -- detect the missing entries and do not publish.
                redis.call('DEL', KEYS[4], KEYS[5], KEYS[6])
                overflow = '1'
            else
                redis.call('XADD', KEYS[6], string.format('%.0f', seq) .. '-0', 'b', ARGV[2], 'r', ARGV[3], 'd', ARGV[4])
            end
        end

        -- Two in-flight changes of one name under different spellings may resolve to the
        -- same file on a case-insensitive volume.
        local alias = '0'
        local same = ARGV[5] .. '\0'
        local mine = same .. ARGV[2] .. '\0' .. ARGV[3] .. '\0'
        local inflight = redis.call('HGETALL', KEYS[7])
        for i = 1, #inflight, 2 do
            local other = inflight[i + 1]
            if inflight[i] ~= ARGV[1] and string.sub(other, 1, #same) == same and string.sub(other, 1, #mine) ~= mine then
                alias = '1'
            end
        end

        local result = { string.format('%.0f', seq), alias, overflow }
        local payloads = false
        for k = 11, #KEYS do
            local registry = redis.call('HGETALL', KEYS[k])
            for i = 1, #registry, 2 do
                local base = registry[i]
                local ready = redis.call('HGET', base .. ':manifest', 'id')
                local staged = redis.call('HGET', base .. ':staging', 'id')
                if ready or staged or redis.call('EXISTS', base .. ':lease') == 1 then
                    payloads = payloads or ready or staged
                    result[#result + 1] = base
                    result[#result + 1] = registry[i + 1]
                    result[#result + 1] = ready or ''
                    result[#result + 1] = staged or ''
                else
                    redis.call('HDEL', KEYS[k], base)
                end
            end
        end
        -- A build that has not staged its payload yet reconciles this change from the journal.
        if not payloads then
            redis.call('HDEL', KEYS[7], ARGV[1])
            redis.call('ZREM', KEYS[8], ARGV[1])
        end
        return result
        """;

    // Applies probed entries to published or staged payloads. ARGV: change ID ('' for a
    // builder), namespace budget, then six values per entry: sequence, scope base, payload ID,
    // member, state ('1' exists, '0' absent, 'x' drop the payload), folded name ('' for objects).
    // A stale sequence never overwrites a newer probe of the same member.
    // Returns: added, removed, dropped payloads.
    internal const string ApplyChange = State + """
        local added, removed, dropped = 0, 0, 0
        local gone = {}
        local budget = tonumber(ARGV[2])
        local function drop(base, id, payload)
            if redis.call('HGET', base .. ':manifest', 'id') == id then redis.call('DEL', base .. ':manifest') end
            if redis.call('HGET', base .. ':staging', 'id') == id then redis.call('DEL', base .. ':staging') end
            redis.call('UNLINK', payload, payload .. ':applied', payload .. ':folded')
            uncharge_in(KEYS[9], KEYS[10], id)
            gone[payload] = true
            dropped = dropped + 1
        end
        for i = 3, #ARGV, 6 do
            local seq, base, id, member, state, folded =
                tonumber(ARGV[i]), ARGV[i + 1], ARGV[i + 2], ARGV[i + 3], ARGV[i + 4], ARGV[i + 5]
            local payload = base .. ':names:' .. id
            if not gone[payload] then
                -- An empty published payload has no Redis key; its manifest carries the lifetime.
                local ready = redis.call('HGET', base .. ':manifest', 'id') == id
                local staged = redis.call('HGET', base .. ':staging', 'id') == id
                if ready or staged then
                    if state == 'x' then
                        drop(base, id, payload)
                    else
                        local applied = payload .. ':applied'
                        local previous = tonumber(redis.call('HGET', applied, member)) or -1
                        if seq > previous then
                            local ttl = redis.call('PTTL', ready and (base .. ':manifest') or payload)
                            redis.call('HSET', applied, member, string.format('%.0f', seq))
                            if ttl > 0 then redis.call('PEXPIRE', applied, ttl) end
                            local present = redis.call('ZSCORE', payload, member)
                            local cost = 256 + 4 * #member
                            if state == '1' and not present then
                                local existing = folded ~= '' and redis.call('HGET', payload .. ':folded', folded)
                                local used = tonumber(redis.call('HGET', KEYS[9], 'used')) or 0
                                if (existing and existing ~= member) or used + cost > budget then
                                    drop(base, id, payload)
                                else
                                    redis.call('HINCRBY', KEYS[9], id, cost)
                                    redis.call('HINCRBY', KEYS[9], 'used', cost)
                                    redis.call('ZADD', payload, 0, member)
                                    if ttl > 0 and redis.call('PTTL', payload) < 0 then redis.call('PEXPIRE', payload, ttl) end
                                    if folded ~= '' then
                                        redis.call('HSET', payload .. ':folded', folded, member)
                                        if ttl > 0 then redis.call('PEXPIRE', payload .. ':folded', ttl) end
                                    end
                                    if ready then redis.call('HINCRBY', base .. ':manifest', 'count', 1) end
                                    added = added + 1
                                end
                            elseif state == '0' and present then
                                redis.call('ZREM', payload, member)
                                if redis.call('HGET', KEYS[9], id) then
                                    redis.call('HINCRBY', KEYS[9], id, -cost)
                                    redis.call('HINCRBY', KEYS[9], 'used', -cost)
                                end
                                if folded ~= '' and redis.call('HGET', payload .. ':folded', folded) == member then
                                    redis.call('HDEL', payload .. ':folded', folded)
                                end
                                if ready then redis.call('HINCRBY', base .. ':manifest', 'count', -1) end
                                removed = removed + 1
                            end
                        end
                    end
                end
            end
        end
        if ARGV[1] ~= '' then
            redis.call('HDEL', KEYS[7], ARGV[1])
            redis.call('ZREM', KEYS[8], ARGV[1])
        end
        return { added, removed, dropped }
        """;

    // Claims changes whose writers did not finish in time, postponing them for the claimant.
    // ARGV: limit, claim duration. Returns change ID / encoded change pairs.
    internal const string ClaimExpiredChanges = State + """
        local now = now_ms()
        local result = {}
        for _, id in ipairs(redis.call('ZRANGEBYSCORE', KEYS[8], '-inf', now, 'LIMIT', 0, tonumber(ARGV[1]))) do
            local change = redis.call('HGET', KEYS[7], id)
            if change then
                redis.call('ZADD', KEYS[8], now + tonumber(ARGV[2]), id)
                result[#result + 1] = id
                result[#result + 1] = change
            else
                redis.call('ZREM', KEYS[8], id)
            end
        end
        return result
        """;
}
