using System.Collections.Concurrent;
using Lamina.Storage.Filesystem.Configuration;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;

namespace Lamina.Storage.Filesystem.Coordination;

/// <summary>
/// Lifetime policy of LIST index builds shared by every index driver (local, Redis and, through the
/// local index, Cluster). A driver keeps only what is specific to where its index lives.
/// </summary>
/// <remarks>
/// <list type="bullet">
/// <item>A build runs detached from the requests that wait for it and is admitted by the scan coordinator.</item>
/// <item>When its last waiter leaves, the build is cancelled, unless <see cref="FilesystemListingIndexSettings.ContinueAbandonedBuilds"/>;
/// then it completes within one absolute index lifetime and its index is retained.</item>
/// <item>With <see cref="FilesystemListingIndexSettings.ServeStaleWhileRebuilding"/> an expired index keeps serving while one
/// background refresh per scope rebuilds it.</item>
/// <item>Shutdown cancels every build and refresh; disposal waits for them to stop.</item>
/// </list>
/// </remarks>
internal sealed class ListingBuildCoordinator : IAsyncDisposable, IDisposable
{
    private readonly FilesystemListingIndexSettings _settings;
    private readonly FilesystemScanCoordinator _scans;
    private readonly ILogger _logger;
    private readonly CancellationTokenSource _shutdown = new();
    private readonly ConcurrentDictionary<string, Task> _refreshes = new(StringComparer.Ordinal);
    private readonly ConcurrentDictionary<Task, byte> _pending = new();

    public ListingBuildCoordinator(FilesystemListingIndexSettings settings, FilesystemScanCoordinator scans, ILogger? logger = null)
    {
        _settings = settings;
        _scans = scans;
        _logger = logger ?? NullLogger.Instance;
    }

    public bool ServeStale => _settings.ServeStaleWhileRebuilding;
    public bool ContinueAbandonedBuilds => _settings.ContinueAbandonedBuilds;
    public FilesystemScanCoordinator Scans => _scans;
    public CancellationToken ShutdownToken => _shutdown.Token;
    public bool IsShuttingDown => _shutdown.IsCancellationRequested;
    /// <summary>An abandoned build that continues never outlives one absolute index lifetime.</summary>
    internal TimeSpan MaxBuildDuration => TimeSpan.FromSeconds(_settings.AbsoluteExpirationSeconds);

    /// <summary>Admission of one filesystem scan: foreground for requests, background for refreshes.</summary>
    public ValueTask<IDisposable> AdmitAsync(bool background, CancellationToken cancellationToken) =>
        _scans.AcquireAsync(cancellationToken, background);

    /// <summary>
    /// Starts a build detached from any request. Waiters join it with <see cref="ListingBuild{T}.TryJoin"/>
    /// (holding <paramref name="sync"/>) and wait with <see cref="ListingBuild{T}.WaitAsync"/>.
    /// </summary>
    /// <param name="sync">The driver's lock guarding the build's waiters, also held while <paramref name="onAbandoned"/> runs.</param>
    /// <param name="onAbandoned">
    /// Runs when the last waiter leaves a build that must not continue; returns whether to cancel it now.
    /// A driver whose build has waiters elsewhere (other replicas) returns false and cancels it later itself.
    /// </param>
    /// <param name="detached">A build nobody started for a request (a refresh): never abandoned.</param>
    public ListingBuild<T> Start<T>(object sync, Func<CancellationToken, Task<T>> work, Func<bool>? onAbandoned = null,
        bool detached = false)
    {
        var cancellation = CancellationTokenSource.CreateLinkedTokenSource(_shutdown.Token);
        var build = new ListingBuild<T>(this, sync, cancellation, onAbandoned, detached);
        build.Task = Task.Run(() => work(cancellation.Token), CancellationToken.None);
        Track(build.Task, build.Release);
        return build;
    }

    /// <summary>
    /// Starts the background refresh of an expired scope unless one is already running for it.
    /// <paramref name="refresh"/> returns whether it published a replacement.
    /// </summary>
    public bool TryRefresh(string scope, Func<CancellationToken, Task<bool>> refresh)
    {
        if (!ServeStale || _shutdown.IsCancellationRequested) return false;
        var started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        if (!_refreshes.TryAdd(scope, started.Task)) return false;
        ListingMetrics.RecordRefresh("started");
        var task = Task.Run(async () =>
        {
            try
            {
                var published = await refresh(_shutdown.Token);
                ListingMetrics.RecordRefresh(published ? "published" : "superseded");
            }
            catch (OperationCanceledException) when (_shutdown.IsCancellationRequested)
            {
                ListingMetrics.RecordRefresh("superseded");
            }
            catch (Exception ex)
            {
                // The expired index keeps serving; the next read that finds it starts another refresh.
                ListingMetrics.RecordRefresh("failed");
                _logger.LogWarning(ex, "Background refresh of an expired LIST index failed");
            }
            finally
            {
                _refreshes.TryRemove(new KeyValuePair<string, Task>(scope, started.Task));
                started.SetResult();
            }
        }, CancellationToken.None);
        Track(task, null);
        return true;
    }

    private void Track(Task task, Action? completed)
    {
        _pending.TryAdd(task, 0);
        _ = task.ContinueWith(finished =>
        {
            _pending.TryRemove(finished, out _);
            completed?.Invoke();
            _ = finished.Exception; // Observe faults even if every waiter disconnected.
        }, CancellationToken.None, TaskContinuationOptions.ExecuteSynchronously, TaskScheduler.Default);
    }

    public void Dispose()
    {
        try { _shutdown.Cancel(); }
        catch (ObjectDisposedException) { }
    }

    public async ValueTask DisposeAsync()
    {
        Dispose();
        try { await Task.WhenAll(_pending.Keys.ToArray()); }
        catch (OperationCanceledException) { }
        // Faulted builds are already observed and delivered to their waiting callers.
        catch (Exception) { }
    }
}

/// <summary>One index build and the requests waiting for it. Waiter state is guarded by the driver's lock.</summary>
internal sealed class ListingBuild<T>
{
    private readonly ListingBuildCoordinator _coordinator;
    private readonly object _sync;
    private readonly CancellationTokenSource _cancellation;
    private readonly Func<bool>? _onAbandoned;
    private readonly bool _detached;
    private bool _released;

    internal ListingBuild(ListingBuildCoordinator coordinator, object sync, CancellationTokenSource cancellation,
        Func<bool>? onAbandoned, bool detached)
    {
        _coordinator = coordinator;
        _sync = sync;
        _cancellation = cancellation;
        _onAbandoned = onAbandoned;
        _detached = detached;
    }

    public Task<T> Task { get; internal set; } = null!;
    public CancellationToken Token => _cancellation.Token;
    /// <summary>Requests currently waiting. Read under the driver's lock.</summary>
    public int Waiters { get; private set; }
    /// <summary>The last waiter left a build that must not continue.</summary>
    public bool IsAbandoned { get; private set; }
    public bool IsDetached => _detached;

    /// <summary>Call holding the driver's lock. False when the build was abandoned and must not be joined.</summary>
    public bool TryJoin()
    {
        if (IsAbandoned) return false;
        Waiters++;
        return true;
    }

    /// <summary>Waits for a joined build. Leaving it (also by cancellation) applies the abandonment policy.</summary>
    public async Task<T> WaitAsync(CancellationToken cancellationToken)
    {
        try { return await Task.WaitAsync(cancellationToken).ConfigureAwait(false); }
        finally
        {
            lock (_sync) Leave();
        }
    }

    private void Leave()
    {
        if (--Waiters > 0 || Task.IsCompleted || _detached) return;
        if (_coordinator.ContinueAbandonedBuilds && !_coordinator.IsShuttingDown)
        {
            CancelAfter(_coordinator.MaxBuildDuration);
            return;
        }
        IsAbandoned = true;
        if (_onAbandoned?.Invoke() ?? true) Cancel();
    }

    public void Cancel()
    {
        lock (_cancellation)
        {
            if (!_released) _cancellation.Cancel();
        }
    }

    internal void CancelAfter(TimeSpan delay)
    {
        lock (_cancellation)
        {
            if (!_released) _cancellation.CancelAfter(delay);
        }
    }

    internal void Release()
    {
        lock (_cancellation)
        {
            if (_released) return;
            _released = true;
            _cancellation.Dispose();
        }
    }
}
