using System.Diagnostics;
using System.Diagnostics.Metrics;
using Lamina.Storage.Core.Listing;

namespace Lamina.Storage.Filesystem.Coordination;

internal static class ListingMetrics
{
    private static readonly Meter Meter = new("Lamina.Storage.Listing");
    internal static readonly Counter<long> Hits = Meter.CreateCounter<long>("listing.index.hits");
    internal static readonly Counter<long> StaleHits = Meter.CreateCounter<long>("listing.index.stale_hits");
    internal static readonly Counter<long> Refreshes = Meter.CreateCounter<long>("listing.index.refreshes");
    internal static readonly Counter<long> Builds = Meter.CreateCounter<long>("listing.index.builds");
    internal static readonly Counter<long> Fallbacks = Meter.CreateCounter<long>("listing.index.fallbacks");
    internal static readonly Counter<long> Rejections = Meter.CreateCounter<long>("listing.index.rejections");
    private static readonly UpDownCounter<long> SharedWaiters = Meter.CreateUpDownCounter<long>("listing.index.shared_waiters");
    private static readonly Counter<long> SharedWaitRejected = Meter.CreateCounter<long>("listing.index.shared_wait_rejected");
    internal static readonly Counter<long> Removals = Meter.CreateCounter<long>("listing.index.removals");
    private static readonly Counter<long> UnconfirmedMutations = Meter.CreateCounter<long>("listing.index.redis_mutation_unconfirmed");
    internal static readonly UpDownCounter<long> RetainedBytes = Meter.CreateUpDownCounter<long>("listing.index.estimated_bytes", "By");
    private static readonly Histogram<double> ScanDuration = Meter.CreateHistogram<double>("listing.scan.duration", "ms");
    private static readonly Counter<long> ScannedEntries = Meter.CreateCounter<long>("listing.scan.entries");
    private static readonly Counter<long> IncrementalUpdates = Meter.CreateCounter<long>("listing.index.incremental_updates");
    private static readonly Counter<long> CatchUpEntries = Meter.CreateCounter<long>("listing.index.catchup_entries");
    private static readonly Histogram<double> CatchUpDuration = Meter.CreateHistogram<double>("listing.index.catchup.duration", "ms");
    private static readonly Counter<long> ChangeRepairs = Meter.CreateCounter<long>("listing.index.change_repairs");
    private static readonly Counter<long> JournalOverflows = Meter.CreateCounter<long>("listing.index.journal_overflow");

    internal static void RecordScan(ListingStatistics statistics, long started)
    {
        ScannedEntries.Add(statistics.ScannedEntries);
        ScanDuration.Record(Stopwatch.GetElapsedTime(started).TotalMilliseconds);
    }

    internal static void RecordIndexHit() => Hits.Add(1);
    internal static void RecordIndexBuild() => Builds.Add(1);
    internal static void RecordStaleHit() => StaleHits.Add(1);
    /// <summary>Background rebuild of an expired index: started, published, failed or superseded.</summary>
    internal static void RecordRefresh(string outcome) => Refreshes.Add(1, new KeyValuePair<string, object?>("outcome", outcome));
    internal static void RecordIndexFallback(string reason) => Fallbacks.Add(1, new KeyValuePair<string, object?>("reason", reason));
    internal static void RecordRejection(string reason) => Rejections.Add(1, new KeyValuePair<string, object?>("reason", reason));
    internal static void RecordSharedWaiter(long change) => SharedWaiters.Add(change);
    internal static void RecordSharedWaitRejected() => SharedWaitRejected.Add(1);
    internal static void RecordUnconfirmedMutation(string phase) => UnconfirmedMutations.Add(1, new KeyValuePair<string, object?>("phase", phase));

    /// <summary>Entries added to, removed from, or payloads dropped from a live shared index by changes.</summary>
    internal static void RecordIncrementalUpdates(long added, long removed, long dropped)
    {
        if (added != 0) IncrementalUpdates.Add(added, new KeyValuePair<string, object?>("op", "add"));
        if (removed != 0) IncrementalUpdates.Add(removed, new KeyValuePair<string, object?>("op", "remove"));
        if (dropped != 0) IncrementalUpdates.Add(dropped, new KeyValuePair<string, object?>("op", "drop"));
    }

    internal static void RecordCatchUp(long entries, long started)
    {
        CatchUpEntries.Add(entries);
        CatchUpDuration.Record(Stopwatch.GetElapsedTime(started).TotalMilliseconds);
    }

    internal static void RecordChangeRepairs(long count) => ChangeRepairs.Add(count);
    internal static void RecordJournalOverflow() => JournalOverflows.Add(1);
}
