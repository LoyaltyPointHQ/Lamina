using System.Diagnostics;
using System.Diagnostics.Metrics;

namespace Lamina.Storage.Core.Diagnostics;

/// <summary>Application-observed storage work; not physical disk or NAS telemetry.</summary>
public static class StorageMetrics
{
    private static readonly Meter Meter = new("Lamina.Storage.Operations");
    private static readonly Histogram<double> IoDuration = Meter.CreateHistogram<double>("storage.io.duration", "s");
    private static readonly UpDownCounter<long> IoActive = Meter.CreateUpDownCounter<long>("storage.io.active");
    private static readonly Counter<long> IoBytes = Meter.CreateCounter<long>("storage.io.bytes", "By");
    private static readonly Counter<long> IoErrors = Meter.CreateCounter<long>("storage.io.errors");
    private static readonly Counter<long> IoRetries = Meter.CreateCounter<long>("storage.io.retries");
    private static readonly Counter<long> MetadataCache = Meter.CreateCounter<long>("storage.metadata.cache");
    private static readonly Histogram<double> LockWait = Meter.CreateHistogram<double>("storage.lock.wait", "s");
    private static readonly UpDownCounter<long> LockWaiting = Meter.CreateUpDownCounter<long>("storage.lock.waiting");
    private static readonly Counter<long> LockResults = Meter.CreateCounter<long>("storage.lock.results");
    private static readonly Counter<long> ListReturned = Meter.CreateCounter<long>("storage.list.returned");
    private static Measurement<long>[] _admissionLimits = [];
    private static readonly ObservableGauge<long> AdmissionLimit =
        Meter.CreateObservableGauge<long>("storage.admission.limit", () => (IEnumerable<Measurement<long>>)Volatile.Read(ref _admissionLimits));

    public static void SetAdmissionLimits(int scanWorkers, int scanQueue, int backgroundScanWorkers, int hashWorkers, int hashQueue) =>
        Volatile.Write(ref _admissionLimits,
        [
            Limit(scanWorkers, "scan", "concurrency"),
            Limit(scanQueue, "scan", "queue"),
            Limit(backgroundScanWorkers, "scan", "background_concurrency"),
            Limit(hashWorkers, "hash", "concurrency"),
            Limit(hashQueue, "hash", "queue")
        ]);

    private static Measurement<long> Limit(long value, string resource, string kind) =>
        new(value, new TagList { Tag("resource", resource), Tag("kind", kind) });

    public static void CountCache(string outcome) => MetadataCache.Add(1, Tag("outcome", outcome));
    public static void CountRetry(Exception? exception) => IoRetries.Add(1, Tag("reason", ErrorReason(exception)));
    public static void CountIoError(string operation, Exception exception) =>
        CountIoError(Tag("operation", operation), exception);

    private static void CountIoError(KeyValuePair<string, object?> operation, Exception exception) =>
        IoErrors.Add(1, operation, Tag("reason", ErrorReason(exception)));
    public static void CountListing(long objects, long prefixes)
    {
        ListReturned.Add(objects, Tag("kind", "object"));
        ListReturned.Add(prefixes, Tag("kind", "prefix"));
    }

    public static void CountBytes(string direction, long count)
    {
        if (count > 0) IoBytes.Add(count, Tag("direction", direction));
    }

    public static string ErrorReason(Exception? exception)
    {
        if (exception is OperationCanceledException) return "cancelled";
        if (exception is TimeoutException) return "timeout";
        if (exception is UnauthorizedAccessException) return "permission";
        // Mapped Win32/Unix file errors may be surfaced as HRESULT_FROM_WIN32 or native errno.
        if (exception is IOException io)
        {
            if (io.HResult is unchecked((int)0x80070070) or unchecked((int)0x80070027) or 28) return "no_space";
            if (io.HResult is unchecked((int)0x800705B4) or 110 || (OperatingSystem.IsMacOS() && io.HResult == 60)) return "timeout";
            if (io.HResult is unchecked((int)0x80070005) or 13 or 1) return "permission";
            return "io";
        }
        return "other";
    }

    public static bool ObserveStreams => IoActive.Enabled || IoDuration.Enabled || IoBytes.Enabled || IoErrors.Enabled;

    public static IoMeasurement StartIo(string operation) => new(operation);

    public static T ObserveIo<T>(string operation, Func<T> action, Func<Exception, bool>? expected = null)
    {
        using var sample = StartIo(operation);
        try { return action(); }
        catch (Exception exception)
        {
            if (expected?.Invoke(exception) != true) sample.Fail(exception);
            throw;
        }
    }

    public static async Task<T> ObserveIoAsync<T>(string operation, Func<Task<T>> action)
    {
        using var sample = StartIo(operation);
        try { return await action(); }
        catch (Exception exception) { sample.Fail(exception); throw; }
    }

    public static async Task ObserveIoAsync(string operation, Func<Task> action) =>
        await ObserveIoAsync(operation, async () => { await action(); return true; });

    public static async Task<T> ObserveLockAsync<T>(string kind, Func<Task<T>> acquire, Func<Exception, bool>? isTimeout = null)
    {
        using var sample = new LockMeasurement(kind);
        try
        {
            var handle = await acquire();
            sample.Finish(handle is null ? "timeout" : "acquired");
            return handle;
        }
        catch (OperationCanceledException) { sample.Finish("cancelled"); throw; }
        catch (Exception exception) when (exception is TimeoutException || isTimeout?.Invoke(exception) == true)
        {
            sample.Finish("timeout");
            throw;
        }
    }

    public readonly struct IoMeasurement : IDisposable
    {
        private readonly KeyValuePair<string, object?> _operation;
        private readonly long _started;

        internal IoMeasurement(string operation)
        {
            _operation = Tag("operation", operation);
            _started = Stopwatch.GetTimestamp();
            IoActive.Add(1, _operation);
        }

        public void Fail(Exception exception) => CountIoError(_operation, exception);

        public void Dispose() => Complete(Stopwatch.GetElapsedTime(_started).TotalSeconds);

        public void Complete(double seconds)
        {
            IoActive.Add(-1, _operation);
            IoDuration.Record(seconds, _operation);
        }
    }

    private sealed class LockMeasurement : IDisposable
    {
        private readonly KeyValuePair<string, object?> _kind;
        private readonly long _started;
        private string _outcome;

        internal LockMeasurement(string kind)
        {
            _kind = Tag("kind", kind);
            _started = Stopwatch.GetTimestamp();
            _outcome = "error";
            LockWaiting.Add(1, _kind);
        }

        public void Finish(string outcome) => _outcome = outcome;

        public void Dispose()
        {
            LockWaiting.Add(-1, _kind);
            LockWait.Record(Stopwatch.GetElapsedTime(_started).TotalSeconds, _kind);
            LockResults.Add(1, _kind, Tag("outcome", _outcome));
        }
    }

    private static KeyValuePair<string, object?> Tag(string key, string value) => new(key, value);
}
