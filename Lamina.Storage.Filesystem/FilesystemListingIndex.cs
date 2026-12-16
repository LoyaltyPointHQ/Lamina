using System.Runtime.ExceptionServices;
using Lamina.Storage.Core;
using Lamina.Storage.Core.Listing;
using Lamina.Storage.Filesystem.Configuration;
using Microsoft.Extensions.Options;
using static Lamina.Storage.Filesystem.Coordination.ListingMetrics;

namespace Lamina.Storage.Filesystem;

/// <summary>
/// Bounded, disposable acceleration of name selection, never a source of object metadata.
/// All retained state (including in-flight scans and mutation journals) shares one budget.
/// </summary>
/// <remarks>
/// INVARIANT: a LIST always goes through the name index. It is served by a ready index, by a
/// build it joins, or by a build of its own (queued for scan admission). A scan that does not
/// build an index is forbidden as a way to serve a LIST: it repeats a full enumeration of the
/// scope for every page and every concurrent client, and under load that is the shortest way to
/// take the storage (and the server) down. When the index cannot serve a request, reject it
/// (StorageOverloadedException, i.e. 503 SlowDown); never "fall back" to scanning.
/// </remarks>
internal sealed class FilesystemListingIndex : IAsyncDisposable, IDisposable
{
    internal delegate (ListingCandidates Page, bool HasSymlinks) CandidateScan(
        ListingEntryObserver? observer, Func<bool>? isAbandoned, CancellationToken cancellationToken);


    private readonly FilesystemListingIndexSettings _settings;
    private readonly TimeProvider _clock;
    private readonly FilesystemScanCoordinator _scans;
    private readonly string _metadataDirectoryName;
    private readonly string _tempPrefix;
    private readonly object _sync = new();
    private readonly Dictionary<QueryKey, State> _states = new();
    // Scopes whose index did not fit the budget: scanned without building for an index lifetime.
    private readonly Dictionary<QueryKey, (long Started, long Used)> _unbuildable = new();
    // One record per active mutation key, shared across all its ready scopes. This
    // catches aliases even when a write has not yet started probing a later scope.
    private readonly SortedDictionary<(string Bucket, string Key), (string Name, int Pending)> _readyMutations =
        new(System.Collections.Generic.Comparer<(string Bucket, string Key)>.Create((left, right) =>
        {
            var buckets = string.CompareOrdinal(left.Bucket, right.Bucket);
            return buckets != 0 ? buckets : StringComparer.OrdinalIgnoreCase.Compare(left.Key, right.Key);
        }));
    private long _bytes;
    private readonly CancellationTokenSource _shutdown = new();
    private readonly HashSet<Task<BuildResult>> _pending = new();
    private readonly record struct QueryKey(string Bucket, string Prefix, string? Delimiter, ListingOrder Order);

    private sealed class State
    {
        public required QueryKey Key;
        public required ListingQuery OwnerQuery;
        public required Func<ListingEntry, bool> Exists;
        public required long Started;
        public long Used;
        public long Bytes;
        public volatile ListingIndexRemovalReason? RemovedFor;
        public bool Abandoned => RemovedFor != null;
        // Request-scoped coordination, not cached names: one node per active projected
        // name. Removing a tree node also releases its storage after a concurrency spike.
        public SortedDictionary<string, ReadyUpdates>? ReadyProbes;
        public Dictionary<string, ListingEntry>? Building = new(StringComparer.Ordinal);
        // Journal of paths changed while the scan runs; replayed as ready probes after it.
        public HashSet<(string Path, bool IsDirectory)> Changes = new();
        // False while the journal is replayed: the names are not served before every
        // change completed during the scan has been applied.
        public bool Servable;
        // A complete scan that may not be retained (symlinks, lifetime reached) serves the
        // requests that waited for it once.
        public List<ListingEntry>? Snapshot;
        public List<ListingEntry>? Entries;
        public Task<BuildResult>? Task;
        public required CancellationTokenSource Cancellation;
        public int Waiters;
    }

    private sealed record BuildResult(ListingCandidates Fallback);

    private sealed class ReadyUpdates(string name)
    {
        public string Name { get; } = name;
        public long LastIssued;
        public long LastApplied;
        public int Pending;
    }

    private readonly record struct ReadyProbe(State State, ListingEntry Entry, ReadyUpdates Updates, long Token);

    public FilesystemListingIndex(IOptions<FilesystemListingIndexSettings> settings, TimeProvider? clock = null, FilesystemScanCoordinator? scans = null,
        FilesystemStorageSettings? storage = null)
    {
        storage ??= new FilesystemStorageSettings();
        _metadataDirectoryName = storage.InlineMetadataDirectoryName;
        _tempPrefix = storage.TempFilePrefix;
        _settings = settings.Value;
        if (_settings.AbsoluteExpirationSeconds <= 0 || _settings.SlidingExpirationSeconds <= 0
            || _settings.SizeLimit <= 0 || _settings.MaxConcurrentBuilds <= 0)
            throw new ArgumentException("Listing index expiration, size and concurrency limits must be positive.", nameof(settings));
        _clock = clock ?? TimeProvider.System;
        _scans = scans ?? new FilesystemScanCoordinator(Options.Create(new FilesystemScanSettings()));
    }

    public bool Enabled => _settings.Enabled;

    /// <summary>The estimated bytes currently charged to the index budget.</summary>
    internal long EstimatedBytes { get { lock (_sync) return _bytes; } }

    /// <summary>
    /// An optional canonical scan observes names for indexQuery while returning the
    /// original query's bounded fallback page, avoiding a second scan on cache rejection.
    /// </summary>
    public Task<ListingCandidates> GetAsync(string bucket, ListingQuery query,
        Func<ListingEntryObserver?, CancellationToken, (ListingCandidates Page, bool HasSymlinks)> scan,
        Func<ListingEntry, bool> exists, CancellationToken cancellationToken, ListingQuery? indexQuery = null,
        Func<ListingEntryObserver?, CancellationToken, (ListingCandidates Page, bool HasSymlinks)>? indexScan = null) =>
        GetAsync(bucket, query, (observer, _, token) => scan(observer, token), exists, cancellationToken, indexQuery,
            indexScan == null ? null : (observer, _, token) => indexScan(observer, token));

    internal async Task<ListingCandidates> GetAsync(string bucket, ListingQuery query, CandidateScan scan,
        Func<ListingEntry, bool> exists, CancellationToken cancellationToken, ListingQuery? indexQuery, CandidateScan? indexScan)
    {
        cancellationToken.ThrowIfCancellationRequested();
        _shutdown.Token.ThrowIfCancellationRequested();
        if (!Enabled || query.CandidateLimit == 0)
            return WithOutcome(await ScanFallbackAsync(scan, cancellationToken), "fallback_disabled");
        var cachedQuery = indexQuery ?? query;
        var key = new QueryKey(bucket, cachedQuery.Prefix, cachedQuery.Delimiter, cachedQuery.Order);
        // Every request is served by an index, a build it joined or a build of its own; a LIST is
        // never served by a scan that does not build. Builds queue for scan admission (bounded by
        // the scan coordinator, which rejects with SlowDown when its queue is full). A scope known
        // not to fit the budget is rejected until its marker expires.
        State state;
        bool owner = false, unbuildable = false;
        lock (_sync)
        {
            if (_states.TryGetValue(key, out var cached))
            {
                if (GetExpirationReason(cached) is { } expiration) Remove(cached, expiration);
                else if (cached.Entries != null && cached.Servable)
                {
                    Hits.Add(1);
                    cached.Used = _clock.GetTimestamp();
                    return Page(cached.Entries, query, cached.Key.Delimiter, new ListingStatistics { IndexOutcome = "hit" });
                }
            }
            if (_states.TryGetValue(key, out state!)) { }
            else if (IsUnbuildable(key)) unbuildable = true;
            else
            {
                state = new State { Key = key, OwnerQuery = query, Exists = exists, Started = _clock.GetTimestamp(), Used = _clock.GetTimestamp(), Cancellation = CancellationTokenSource.CreateLinkedTokenSource(_shutdown.Token) };
                _states.Add(key, state);
                if (!Reserve(state, 512 + bucket.Length * 2L + query.Prefix.Length * 2L + (query.Delimiter?.Length ?? 0) * 2L + (query.After?.Name.Length ?? 0) * 2L))
                    Remove(state, ListingIndexRemovalReason.BudgetExhausted);
                owner = true;
                var build = state;
                build.Task = Task.Run(() => BuildAsync(build, indexScan ?? scan));
                _pending.Add(build.Task);
                _ = build.Task.ContinueWith(task =>
                {
                    lock (_sync)
                    {
                        _pending.Remove(task);
                        build.Cancellation.Dispose();
                    }
                    _ = task.Exception; // Observe faults even if every waiter disconnected.
                }, CancellationToken.None, TaskContinuationOptions.ExecuteSynchronously, TaskScheduler.Default);
            }
            if (!unbuildable) state.Waiters++;
        }
        if (unbuildable) throw Reject(ListingIndexRemovalReason.BudgetExhausted);
        BuildResult result;
        try { result = await state.Task!.WaitAsync(cancellationToken); }
        finally
        {
            lock (_sync)
            {
                state.Waiters--;
                if (state.Waiters == 0 && !state.Task!.IsCompleted)
                {
                    Remove(state, _shutdown.IsCancellationRequested ? ListingIndexRemovalReason.Shutdown : ListingIndexRemovalReason.NoWaiters);
                    state.Cancellation.Cancel();
                }
            }
        }
        ListingIndexRemovalReason cause;
        lock (_sync)
        {
            if (state.RemovedFor is { } removed) cause = removed;
            else if (GetExpirationReason(state) is { } expired)
            {
                // A build can expire between publication and the waiter reacquiring the lock;
                // its names are complete and current.
                state.Snapshot = state.Entries;
                Remove(state, expired);
                cause = expired;
            }
            else
            {
                state.Used = _clock.GetTimestamp();
                return WithOutcome(Page(state.Entries!, query, state.Key.Delimiter, owner ? DetachStatistics(result.Fallback.Statistics) : new ListingStatistics()), owner ? "build" : "shared_build");
            }
        }
        // The owner's scan computed its own bounded page; identical waiters reuse it.
        if (owner || SamePage(state.OwnerQuery, query))
        {
            Fallbacks.Add(1, new KeyValuePair<string, object?>("reason", cause.Label));
            return WithOutcome(Detach(result.Fallback, owner), cause.FallbackPath);
        }
        if (state.Snapshot is { } snapshot)
            return Page(snapshot, query, state.Key.Delimiter, new ListingStatistics { IndexOutcome = "snapshot" });
        // The names the request waited for are incomplete or may be stale; a retry is the
        // caller's (SlowDown), not another scan here.
        throw Reject(cause);
    }

    private static StorageOverloadedException Reject(ListingIndexRemovalReason cause)
    {
        Rejections.Add(1, new KeyValuePair<string, object?>("reason", cause.Label));
        return new StorageOverloadedException(cause == ListingIndexRemovalReason.BudgetExhausted
            ? "The listing index of this scope does not fit its memory budget."
            : $"The listing index was discarded while the request waited for it ({cause.Label}).");
    }

    // Rejected requests do not extend the marker: clients that keep retrying must not keep
    // the scope unbuildable. It expires an idle lifetime after the failed build.
    private bool IsUnbuildable(QueryKey key)
    {
        if (!_unbuildable.TryGetValue(key, out var marker)) return false;
        if (IsExpired(marker.Started, marker.Used))
        {
            _unbuildable.Remove(key);
            return false;
        }
        return true;
    }

    private void MarkUnbuildable(QueryKey key)
    {
        foreach (var (expired, _) in _unbuildable.Where(pair => IsExpired(pair.Value.Started, pair.Value.Used)).ToArray())
            _unbuildable.Remove(expired);
        var now = _clock.GetTimestamp();
        _unbuildable[key] = (now, now);
    }

    private bool IsExpired(long started, long used) =>
        _clock.GetElapsedTime(started).TotalSeconds >= _settings.AbsoluteExpirationSeconds
        || _clock.GetElapsedTime(used).TotalSeconds >= _settings.SlidingExpirationSeconds;

    private static bool SamePage(ListingQuery left, ListingQuery right) =>
        left.Prefix == right.Prefix && left.Delimiter == right.Delimiter && left.Order == right.Order
        && left.After == right.After && left.MaxKeys == right.MaxKeys;

    private static ListingCandidates Detach(ListingCandidates candidates, bool ownsScan) =>
        new(candidates.Entries.ToArray(), ownsScan ? DetachStatistics(candidates.Statistics) : new ListingStatistics());

    private static ListingStatistics DetachStatistics(ListingStatistics statistics) => new()
    {
        IndexOutcome = statistics.IndexOutcome,
        ScannedEntries = statistics.ScannedEntries,
        ExcludedEntries = statistics.ExcludedEntries,
        ExcludedSubtrees = statistics.ExcludedSubtrees,
        MultipartUploads = statistics.MultipartUploads,
        PeakCandidates = statistics.PeakCandidates
    };

    private static ListingCandidates WithOutcome(ListingCandidates candidates, string outcome)
    {
        candidates.Statistics.IndexOutcome = outcome;
        return candidates;
    }

    /// <summary>
    /// Scans without building, only when the operator disabled the index (or for an empty page).
    /// Never call it to serve a LIST the index failed to serve: reject instead (see the class remarks).
    /// </summary>
    private async Task<ListingCandidates> ScanFallbackAsync(CandidateScan scan, CancellationToken cancellationToken)
    {
        using var admission = await _scans.AcquireAsync(cancellationToken);
        cancellationToken.ThrowIfCancellationRequested();
        return scan(null, null, cancellationToken).Page;
    }

    private async Task<BuildResult> BuildAsync(State state, CandidateScan scan)
    {
        var admitted = false;
        try
        {
            using var admission = await _scans.AcquireAsync(state.Cancellation.Token);
            admitted = true;
            state.Cancellation.Token.ThrowIfCancellationRequested();
            Builds.Add(1);
            lock (_sync) state.Started = _clock.GetTimestamp();
            var result = scan((name, prefix) =>
            {
                if (state.Abandoned) return;
                lock (_sync)
                {
                    if (state.Abandoned || state.Building!.GetAlternateLookup<ReadOnlySpan<char>>().ContainsKey(name)) return;
                    // Includes dictionary/node overhead, string, final array and sorting workspace.
                    if (!Reserve(state, Estimate(name.Length))) { Remove(state, ListingIndexRemovalReason.BudgetExhausted); return; }
                    var value = name.ToString();
                    state.Building.Add(value, new ListingEntry(value, prefix));
                }
            }, () => state.Abandoned, state.Cancellation.Token);
            // Publish the names to writers, then replay the journal of changes made during the
            // scan as ready probes. Writers arriving from now on probe the published names
            // themselves; tokens keep a later write's result from being undone by the replay.
            List<ReadyProbe> replay = [];
            ListingIndexRemovalReason? unretainable;
            lock (_sync)
            {
                if (state.Abandoned) return new BuildResult(result.Page);
                // A complete scan that may not be kept still serves its waiters once, current
                // with the journal (Snapshot).
                unretainable = result.HasSymlinks ? ListingIndexRemovalReason.Symlink : GetExpirationReason(state);
                state.Entries = state.Building!.Values.ToList();
                state.Entries.Sort(Comparer(state.Key.Order));
                state.Building = null;
                foreach (var (path, isDirectory) in state.Changes)
                {
                    if (StartReadyProbe(state, path, isDirectory) is { } probe) replay.Add(probe);
                    if (state.Abandoned) return new BuildResult(result.Page);
                }
                // The journal is applied by the probes now registered: release its budget.
                Release(state, state.Changes.Sum(change => Estimate(change.Path.Length)));
                state.Changes.Clear();
            }
            // A failed probe discards this index (mutation_probe_error); the owner still has its page.
            foreach (var probe in replay) ApplyReadyProbe(probe);
            lock (_sync)
            {
                if (!state.Abandoned)
                {
                    state.Used = _clock.GetTimestamp();
                    if (unretainable is { } reason)
                    {
                        state.Snapshot = state.Entries;
                        Remove(state, reason);
                    }
                    else state.Servable = true;
                }
            }
            return new BuildResult(result.Page);
        }
        catch (Exception ex)
        {
            lock (_sync)
            {
                var cause = ex switch
                {
                    OperationCanceledException when _shutdown.IsCancellationRequested => ListingIndexRemovalReason.Shutdown,
                    StorageOverloadedException when !admitted => ListingIndexRemovalReason.ScanAdmissionRejected,
                    _ => ListingIndexRemovalReason.ScanError
                };
                Remove(state, cause);
            }
            throw;
        }
    }

    /// <summary>Called after publication/removal of an object key.</summary>
    public void Changed(string bucket, string key) => Changed(bucket, key, key.EndsWith('/'));

    /// <summary>
    /// Called after a change of a bucket-relative path (object, directory created or pruned,
    /// hidden file whose visible parent may have changed). Scopes being built journal it;
    /// published scopes probe the name the path projects to in them.
    /// </summary>
    public void Changed(string bucket, string relativePath, bool isDirectory)
    {
        var mutation = (bucket, relativePath);
        State[] affected;
        var readyCount = 0;
        lock (_sync)
        {
            var aliasesPendingKey = _readyMutations.TryGetValue(mutation, out var inFlight)
                && !relativePath.Equals(inFlight.Name, StringComparison.Ordinal);
            affected = _states.Values.Where(x => x.Key.Bucket == bucket).ToArray();
            foreach (var state in affected)
            {
                if (state.Abandoned) continue;
                if (state.Key.Delimiter is not null and not "/") { Remove(state, ListingIndexRemovalReason.UnusualDelimiter); continue; }
                if (aliasesPendingKey || !relativePath.StartsWith(state.Key.Prefix, StringComparison.Ordinal))
                {
                    // This write may resolve to an active mutation or an indexed directory
                    // under another spelling on a case-insensitive volume.
                    if (relativePath.StartsWith(state.Key.Prefix, StringComparison.OrdinalIgnoreCase))
                        Remove(state, ListingIndexRemovalReason.DirectoryAlias);
                    continue;
                }
                if (state.Building != null)
                {
                    var change = (relativePath, isDirectory);
                    if (!state.Changes.Contains(change))
                    {
                        if (!Reserve(state, Estimate(relativePath.Length))) { Remove(state, ListingIndexRemovalReason.BudgetExhausted); continue; }
                        state.Changes.Add(change);
                    }
                }
                else
                {
                    affected[readyCount++] = state;
                }
            }
            if (readyCount == 0) return;
            _readyMutations[mutation] = (relativePath, inFlight.Pending + 1);
        }
        try
        {
            Array.Clear(affected, readyCount, affected.Length - readyCount);
            ReconcileReadyStates(affected.AsSpan(0, readyCount), relativePath, isDirectory);
        }
        finally
        {
            lock (_sync)
            {
                var inFlight = _readyMutations[mutation];
                if (inFlight.Pending == 1) _readyMutations.Remove(mutation);
                else _readyMutations[mutation] = (relativePath, inFlight.Pending - 1);
            }
        }
    }

    private void ReconcileReadyStates(ReadOnlySpan<State> affected, string path, bool isDirectory)
    {
        ExceptionDispatchInfo? firstError = null;
        foreach (var state in affected)
        {
            // Snapshot only state references. Allocate the projected name and register its
            // token immediately before probing, so slow I/O retains just one probe per write.
            ReadyProbe? probe;
            lock (_sync) probe = StartReadyProbe(state, path, isDirectory);
            if (probe is { } pending && ApplyReadyProbe(pending) is { } error)
                firstError ??= ExceptionDispatchInfo.Capture(error);
        }
        // Propagate probe failures only after the other affected indexes have been updated.
        firstError?.Throw();
    }

    private ReadyProbe? StartReadyProbe(State state, string path, bool isDirectory)
    {
        if (state.Abandoned || Project(state, path, isDirectory) is not { } entry) return null;
        var active = state.ReadyProbes ??= new(StringComparer.OrdinalIgnoreCase);
        if (!active.TryGetValue(entry.Name, out var updates))
            active.Add(entry.Name, updates = new(entry.Name));
        else if (!entry.Name.Equals(updates.Name, StringComparison.Ordinal))
        {
            // The same lookup can succeed for both spellings. Only a scan determines
            // which names to return; case folding is for conflict detection, not LIST.
            Remove(state, ListingIndexRemovalReason.DirectoryAlias);
            return null;
        }
        updates.Pending++;
        return new(state, entry, updates, ++updates.LastIssued);
    }

    private Exception? ApplyReadyProbe(ReadyProbe probe)
    {
        var state = probe.State;
        var updates = probe.Updates;
        bool exists = false;
        Exception? error = null;
        try { exists = state.Exists(probe.Entry); }
        catch (Exception ex) { error = ex; }
        lock (_sync)
        {
            if (state.Abandoned) return error;
            if (--updates.Pending == 0)
            {
                state.ReadyProbes!.Remove(probe.Entry.Name);
                if (state.ReadyProbes.Count == 0) state.ReadyProbes = null;
            }
            if (error != null)
            {
                if (probe.Token == updates.LastIssued) Remove(state, ListingIndexRemovalReason.MutationProbeError);
            }
            else if (probe.Token > updates.LastApplied)
            {
                // A later notification can be in flight, but never undo its committed result.
                Reconcile(state, probe.Entry, exists);
                updates.LastApplied = probe.Token;
            }
        }
        return error;
    }

    /// <summary>Explicitly reset all entries. Storage events use their specific cause instead.</summary>
    public void InvalidateAll() => InvalidateAll(ListingIndexRemovalReason.ExplicitGlobalReset);

    internal void InvalidateAll(ListingIndexRemovalReason reason)
    {
        lock (_sync)
        {
            foreach (var state in _states.Values.ToArray()) Remove(state, reason);
            _unbuildable.Clear();
        }
    }

    /// <summary>Removes every scope of the buckets whose path matches.</summary>
    internal void InvalidateBuckets(Func<string, bool> matches, ListingIndexRemovalReason reason)
    {
        lock (_sync)
        {
            foreach (var state in _states.Values.Where(x => matches(x.Key.Bucket)).ToArray()) Remove(state, reason);
            foreach (var key in _unbuildable.Keys.Where(x => matches(x.Bucket)).ToArray()) _unbuildable.Remove(key);
        }
    }

    /// <summary>Explicitly reset one bucket, independent of its lifecycle.</summary>
    public void InvalidateBucket(string bucket) => InvalidateBucket(bucket, ListingIndexRemovalReason.ExplicitBucketReset);

    internal void InvalidateBucket(string bucket, ListingIndexRemovalReason reason) =>
        InvalidateBuckets(candidate => candidate == bucket, reason);

    private ListingEntry? Project(State state, string path, bool isDirectory) =>
        ListingPathProjection.Project(state.Key.Prefix, state.Key.Delimiter, path, isDirectory, _metadataDirectoryName, _tempPrefix);

    private void Reconcile(State state, ListingEntry projected, bool exists)
    {
        if (state.Building != null)
        {
            if (!exists) state.Building.Remove(projected.Name);
            else if (!state.Building.ContainsKey(projected.Name))
            {
                if (HasCommonPrefixAlias(state.Building.Values, projected))
                {
                    Remove(state, ListingIndexRemovalReason.DirectoryAlias);
                    return;
                }
                if (!Reserve(state, Estimate(projected.Name.Length))) { Remove(state, ListingIndexRemovalReason.BudgetExhausted); return; }
                state.Building.Add(projected.Name, projected);
            }
            return;
        }
        var entries = state.Entries!;
        var position = entries.BinarySearch(projected, Comparer(state.Key.Order));
        if (!exists && position >= 0) entries.RemoveAt(position);
        else if (exists && position < 0)
        {
            if (HasCommonPrefixAlias(entries, projected))
            {
                Remove(state, ListingIndexRemovalReason.DirectoryAlias);
                return;
            }
            if (!Reserve(state, Estimate(projected.Name.Length))) { Remove(state, ListingIndexRemovalReason.BudgetExhausted); return; }
            entries.Insert(~position, projected);
        }
    }

    private static bool HasCommonPrefixAlias(IEnumerable<ListingEntry> entries, ListingEntry projected)
    {
        // A directory may have been recreated before the delete probe, even if the
        // publication notification did not overlap it. Look for an existing alternate
        // spelling before adding a new common prefix (the exact spelling was not found).
        if (!projected.IsCommonPrefix) return false;
        foreach (var entry in entries)
            if (entry.IsCommonPrefix && entry.Name.Equals(projected.Name, StringComparison.OrdinalIgnoreCase))
                return true;
        return false;
    }

    public void Dispose()
    {
        _shutdown.Cancel();
        InvalidateAll(ListingIndexRemovalReason.Shutdown);
    }

    public async ValueTask DisposeAsync()
    {
        Dispose();
        Task[] pending;
        lock (_sync) pending = _pending.ToArray();
        try { await Task.WhenAll(pending); }
        catch (OperationCanceledException) { }
        // Faulted scans are already observed and delivered to their waiting callers.
        catch (Exception) { }
    }

    private bool Reserve(State state, long bytes)
    {
        while (_bytes > _settings.SizeLimit - bytes)
        {
            var victim = _states.Values.Where(x => x != state && x.Entries != null).MinBy(x => x.Used);
            if (victim == null) return false;
            Remove(victim, ListingIndexRemovalReason.BudgetEviction);
        }
        _bytes += bytes;
        RetainedBytes.Add(bytes);
        state.Bytes += bytes;
        return true;
    }

    private void Release(State state, long bytes)
    {
        _bytes -= bytes;
        RetainedBytes.Add(-bytes);
        state.Bytes -= bytes;
    }

    private void Remove(State state, ListingIndexRemovalReason reason)
    {
        if (state.Abandoned) return;
        var stage = state.Servable ? "ready" : "building";
        if (reason == ListingIndexRemovalReason.BudgetExhausted) MarkUnbuildable(state.Key);
        if (_states.TryGetValue(state.Key, out var current) && current == state) _states.Remove(state.Key);
        _bytes -= state.Bytes;
        RetainedBytes.Add(-state.Bytes);
        state.Bytes = 0;
        state.RemovedFor = reason;
        state.ReadyProbes = null;
        state.Building = null;
        state.Entries = null;
        state.Changes.Clear();
        Removals.Add(1, new KeyValuePair<string, object?>("reason", reason.Label),
            new KeyValuePair<string, object?>("state", stage));
    }

    private ListingIndexRemovalReason? GetExpirationReason(State state)
    {
        if (_clock.GetElapsedTime(state.Started).TotalSeconds >= _settings.AbsoluteExpirationSeconds)
            return ListingIndexRemovalReason.AbsoluteTtl;
        if (state.Entries != null && _clock.GetElapsedTime(state.Used).TotalSeconds >= _settings.SlidingExpirationSeconds)
            return ListingIndexRemovalReason.IdleTtl;
        return null;
    }

    private static long Estimate(int length) => 256 + length * 4L;

    private static IComparer<ListingEntry> Comparer(ListingOrder order) =>
        System.Collections.Generic.Comparer<ListingEntry>.Create((a, b) =>
        {
            var compared = order == ListingOrder.DirectoryHashV1
                ? ListingNameComparer.DirectoryHash(a.Name).CompareTo(ListingNameComparer.DirectoryHash(b.Name)) : 0;
            return compared != 0 ? compared : ListingNameComparer.Compare(a.Name, b.Name);
        });

    private static ListingCandidates Page(List<ListingEntry> entries, ListingQuery query, string? scopeDelimiter, ListingStatistics statistics)
    {
        var comparer = Comparer(query.Order);
        var start = 0;
        if (query.After != null)
        {
            var found = entries.BinarySearch(new ListingEntry(query.After.Name, false), comparer);
            start = found < 0 ? ~found : found + 1;
        }
        // Lexicographical prefixes form a contiguous range. Directory hash ordering
        // requires filtering the sorted sequence without changing its order.
        if (query.Order == ListingOrder.Lexicographical && query.Prefix.Length > 0)
        {
            var found = entries.BinarySearch(new ListingEntry(query.Prefix, false), comparer);
            start = Math.Max(start, found < 0 ? ~found : found);
        }
        // A delimiter the scope does not group by is applied here to the full keys. Such
        // scopes are lexicographical, where the keys of one common prefix are contiguous.
        var rollUp = query.Delimiter != null && query.Delimiter != scopeDelimiter
            ? query.Delimiter : null;
        var selected = new List<ListingEntry>();
        for (var i = start; i < entries.Count && selected.Count < query.CandidateLimit; i++)
        {
            var name = entries[i].Name;
            if (!name.StartsWith(query.Prefix, StringComparison.Ordinal))
            {
                if (query.Order == ListingOrder.Lexicographical && query.Prefix.Length > 0) break;
                continue;
            }
            var offset = rollUp == null ? -1 : name.AsSpan(query.Prefix.Length).IndexOf(rollUp, StringComparison.Ordinal);
            if (offset < 0)
            {
                selected.Add(entries[i]);
                continue;
            }
            var commonPrefix = name[..(query.Prefix.Length + offset + rollUp!.Length)];
            i = EndOfPrefixRange(entries, i, commonPrefix) - 1;
            // The cursor may be this common prefix itself: its keys follow it.
            if (query.After == null || ListingNameComparer.Compare(commonPrefix, query.After.Name) > 0)
                selected.Add(new ListingEntry(commonPrefix, true));
        }
        statistics.PeakCandidates = selected.Count;
        return new ListingCandidates(selected, statistics);
    }

    /// <summary>The first index at or after <paramref name="from"/> whose name does not start with the prefix.</summary>
    private static int EndOfPrefixRange(List<ListingEntry> entries, int from, string prefix)
    {
        int low = from, high = entries.Count;
        while (low < high)
        {
            var middle = low + (high - low) / 2;
            if (entries[middle].Name.StartsWith(prefix, StringComparison.Ordinal)) low = middle + 1;
            else high = middle;
        }
        return low;
    }
}
