using System.Diagnostics;
using System.Diagnostics.Metrics;
using Lamina.Storage.Core.Listing;

namespace Lamina.Storage.Filesystem.Coordination;

internal static class ListingMetrics
{
    private static readonly Meter Meter = new("Lamina.Storage.Listing");
    internal static readonly Counter<long> Hits = Meter.CreateCounter<long>("listing.index.hits");
    internal static readonly Counter<long> Builds = Meter.CreateCounter<long>("listing.index.builds");
    internal static readonly Counter<long> Fallbacks = Meter.CreateCounter<long>("listing.index.fallbacks");
    private static readonly UpDownCounter<long> SharedWaiters = Meter.CreateUpDownCounter<long>("listing.index.shared_waiters");
    private static readonly Counter<long> SharedWaitRejected = Meter.CreateCounter<long>("listing.index.shared_wait_rejected");
    internal static readonly Counter<long> Removals = Meter.CreateCounter<long>("listing.index.removals");
    private static readonly Counter<long> UnconfirmedMutations = Meter.CreateCounter<long>("listing.index.redis_mutation_unconfirmed");
    internal static readonly UpDownCounter<long> RetainedBytes = Meter.CreateUpDownCounter<long>("listing.index.estimated_bytes", "By");
    private static readonly Histogram<double> ScanDuration = Meter.CreateHistogram<double>("listing.scan.duration", "ms");
    private static readonly Counter<long> ScannedEntries = Meter.CreateCounter<long>("listing.scan.entries");

    internal static void RecordScan(ListingStatistics statistics, long started)
    {
        ScannedEntries.Add(statistics.ScannedEntries);
        ScanDuration.Record(Stopwatch.GetElapsedTime(started).TotalMilliseconds);
    }

    internal static void RecordIndexHit() => Hits.Add(1);
    internal static void RecordIndexBuild() => Builds.Add(1);
    internal static void RecordIndexFallback(string reason) => Fallbacks.Add(1, new KeyValuePair<string, object?>("reason", reason));
    internal static void RecordSharedWaiter(long change) => SharedWaiters.Add(change);
    internal static void RecordSharedWaitRejected() => SharedWaitRejected.Add(1);
    internal static void RecordUnconfirmedMutation(string phase) => UnconfirmedMutations.Add(1, new KeyValuePair<string, object?>("phase", phase));
}
