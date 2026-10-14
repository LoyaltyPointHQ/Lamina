using System.Diagnostics;
using System.Diagnostics.Metrics;

namespace Lamina.Storage.Core.Integrity;

/// <summary>
/// Bounds active and queued hashes, sharing only concurrent observations of the same storage/version.
/// The owner joins the operation even on cancellation so its scoped storage is never used after disposal.
/// </summary>
public sealed class IntegrityHashCoordinator
{
    private static readonly Meter Meter = new("Lamina.Integrity.Hashing");
    private static readonly UpDownCounter<long> Active = Meter.CreateUpDownCounter<long>("integrity.hash.active");
    private static readonly UpDownCounter<long> Waiting = Meter.CreateUpDownCounter<long>("integrity.hash.waiting");
    private static readonly Histogram<double> Wait = Meter.CreateHistogram<double>("integrity.hash.wait", "ms");
    private static readonly Counter<long> Rejected = Meter.CreateCounter<long>("integrity.hash.rejected");
    private static readonly Counter<long> HashedBytes = Meter.CreateCounter<long>("integrity.hash.bytes", "By");
    private static readonly Histogram<double> HashDuration = Meter.CreateHistogram<double>("integrity.hash.duration", "ms");
    private static readonly Counter<long> Shared = Meter.CreateCounter<long>("integrity.hash.shared");
    internal static readonly IntegrityHashCoordinator Default = new(new());
    private readonly object _sync = new();
    private readonly SemaphoreSlim _slots;
    private readonly int _capacity;
    private readonly Dictionary<HashKey, Job> _jobs = new();

    public IntegrityHashCoordinator(IntegrityHashingSettings settings)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(settings.MaxConcurrency, 1);
        ArgumentOutOfRangeException.ThrowIfLessThan(settings.QueueCapacity, 1);
        _slots = new(settings.MaxConcurrency);
        _capacity = checked(settings.MaxConcurrency + settings.QueueCapacity);
    }

    public bool IsSaturated { get { lock (_sync) return _jobs.Count >= _capacity; } }

    public async Task<(string ETag, Dictionary<string, string> Checksums)?> RunAsync(
        object storage, string bucket, string key, long size, DateTime modified, string algorithms,
        Func<CancellationToken, Task<(string ETag, Dictionary<string, string> Checksums)?>> hash,
        CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        var identity = new HashKey(storage, bucket, key, size, modified, algorithms);
        Job job;
        bool owner;
        bool abandoned;
        lock (_sync)
        {
            owner = !_jobs.TryGetValue(identity, out job!);
            if (owner)
            {
                if (_jobs.Count >= _capacity)
                {
                    Rejected.Add(1);
                    throw new StorageOverloadedException("Integrity hashing capacity is exhausted.");
                }
                job = new();
                _jobs.Add(identity, job);
            }
            abandoned = !owner && job.Cancellation.IsCancellationRequested;
            if (!abandoned)
            {
                if (!owner) Shared.Add(1);
                job.Waiters++;
            }
        }
        if (abandoned)
        {
            // Do not resurrect a cancelled job or inherit a previous request's cancellation.
            // It still holds admission until its resources have been released.
            await job.Finished.Task.WaitAsync(cancellationToken);
            return await RunAsync(storage, bucket, key, size, modified, algorithms, hash, cancellationToken);
        }
        var left = 0;
        void Leave()
        {
            if (Interlocked.Exchange(ref left, 1) != 0) return;
            lock (_sync)
            {
                if (--job.Waiters == 0 && !job.Completed)
                    job.Cancellation.Cancel();
            }
        }
        using var registration = cancellationToken.Register(Leave);
        try
        {
            if (owner)
                await ExecuteAsync(identity, job, token => hash(cancellationToken.CanBeCanceled ? token : CancellationToken.None));
            var result = owner ? await job.Result.Task : await job.Result.Task.WaitAsync(cancellationToken);
            cancellationToken.ThrowIfCancellationRequested();
            return result is { } value ? (value.ETag, new Dictionary<string, string>(value.Checksums)) : null;
        }
        finally { Leave(); }
    }

    private async Task ExecuteAsync(HashKey identity, Job job,
        Func<CancellationToken, Task<(string ETag, Dictionary<string, string> Checksums)?>> hash)
    {
        var entered = false;
        var waiting = true;
        var started = Stopwatch.GetTimestamp();
        Waiting.Add(1);
        try
        {
            await _slots.WaitAsync(job.Cancellation.Token);
            entered = true;
            Waiting.Add(-1);
            waiting = false;
            Active.Add(1);
            Wait.Record(Stopwatch.GetElapsedTime(started).TotalMilliseconds);
            var hashStarted = Stopwatch.GetTimestamp();
            try
            {
                var result = await hash(job.Cancellation.Token);
                if (result != null) HashedBytes.Add(identity.Size);
                job.Result.TrySetResult(result);
            }
            finally { HashDuration.Record(Stopwatch.GetElapsedTime(hashStarted).TotalMilliseconds); }
        }
        catch (OperationCanceledException ex) { job.Result.TrySetCanceled(ex.CancellationToken); }
        catch (Exception ex) { job.Result.TrySetException(ex); }
        finally
        {
            if (waiting) Waiting.Add(-1);
            if (entered) { Active.Add(-1); _slots.Release(); }
            lock (_sync)
            {
                job.Completed = true;
                _jobs.Remove(identity);
                job.Cancellation.Dispose();
                job.Finished.TrySetResult();
            }
        }
    }

    private sealed record HashKey(object Storage, string Bucket, string Key, long Size, DateTime Modified, string Algorithms);
    private sealed class Job
    {
        public int Waiters;
        public bool Completed;
        public CancellationTokenSource Cancellation { get; } = new();
        public TaskCompletionSource Finished { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public TaskCompletionSource<(string ETag, Dictionary<string, string> Checksums)?> Result { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
    }
}
