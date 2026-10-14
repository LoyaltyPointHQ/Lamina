using System.Diagnostics;
using System.Diagnostics.Metrics;

namespace Lamina.WebApi.Services;

internal sealed class CleanupMetrics(string kind) : IDisposable
{
    private static readonly Meter Meter = new("Lamina.Storage.Cleanup");
    private static readonly Histogram<double> Duration = Meter.CreateHistogram<double>("cleanup.duration", "ms");
    private static readonly Counter<long> Scans = Meter.CreateCounter<long>("cleanup.scans");
    private static readonly Counter<long> Items = Meter.CreateCounter<long>("cleanup.items");
    private readonly long _started = Stopwatch.GetTimestamp();
    public string Outcome { get; set; } = "success";
    public void Scan() => RecordScan(kind);
    public static void RecordScan(string kind) => Scans.Add(1, new KeyValuePair<string, object?>("cleanup", kind));
    public void Item(string outcome, long count = 1) => Items.Add(count,
        new KeyValuePair<string, object?>("cleanup", kind), new KeyValuePair<string, object?>("outcome", outcome));
    public void Dispose() => Duration.Record(Stopwatch.GetElapsedTime(_started).TotalMilliseconds,
        new KeyValuePair<string, object?>("cleanup", kind), new KeyValuePair<string, object?>("outcome", Outcome));
}
