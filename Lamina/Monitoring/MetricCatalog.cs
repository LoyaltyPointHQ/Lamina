using System.Collections.Frozen;

namespace Lamina.Monitoring;

// The export boundary: only named instruments and dimensions are public. Dimension
// values come from bounded enums/constants at the measurement site, never S3 keys.
internal sealed record MetricSpec(string Help, string[] Labels, double[]? Buckets = null);

internal static class MetricCatalog
{
    internal static readonly double[] SecondsBuckets =
        [0.001, 0.005, 0.01, 0.05, 0.1, 0.5, 1, 2.5, 5, 15, 30, 60, 300, 900, 3600, 14400, 43200];
    internal static readonly FrozenDictionary<(string Meter, string Name), MetricSpec> Instruments = Build();

    private static FrozenDictionary<(string, string), MetricSpec> Build()
    {
        Dictionary<(string, string), MetricSpec> catalog = new();
        string meter = "Lamina.S3";
        void Add(string name, string help, params string[] labels) => catalog.Add((meter, name), new(help, labels));

        Add("s3.requests.started", "S3 operations admitted to the HTTP pipeline.", "operation");
        Add("s3.requests.completed", "S3 operations that ended, including interrupted responses.", "operation", "outcome", "status_class");
        Add("s3.requests.active", "S3 operations in progress at scrape time.", "operation", "phase");
        Add("s3.requests.oldest", "Age of the oldest active S3 request in this phase.", "operation", "phase");
        Add("s3.response.start", "Time until the server starts the response headers (not client TTFB).", "operation");
        Add("s3.request.duration", "Time spent handling the whole S3 request, including streaming.", "operation");
        Add("s3.request.body_read", "Time spent reading the request body as observed by the server.", "operation");
        Add("s3.request.body_read.active", "Pending asynchronous reads of a client request body.", "operation");
        Add("s3.transfer.bytes", "HTTP payload bytes accepted by the application or its response pipeline.", "operation", "direction");
        Add("s3.stream.aborts", "Responses interrupted after their headers were committed.", "operation", "reason");

        meter = "Lamina.Storage.Operations";
        Add("storage.io.duration", "Wall time observed by the application in the storage operation.", "operation");
        Add("storage.io.active", "Active application storage operations or open instrumented streams.", "operation");
        Add("storage.io.bytes", "Bytes handled by the storage backend, not physical NAS traffic.", "direction");
        Add("storage.io.errors", "Storage failures classified at the instrumentation boundary.", "operation", "reason");
        Add("storage.io.retries", "Retry attempts following storage failures.", "reason");
        Add("storage.metadata.cache", "Results of metadata cache lookups.", "outcome");
        Add("storage.lock.wait", "Time spent acquiring storage locks.", "kind");
        Add("storage.lock.waiting", "Current outstanding storage lock acquisitions.", "kind");
        Add("storage.lock.results", "Results of storage lock acquisitions.", "kind", "outcome");
        Add("storage.list.returned", "Entries returned in object-listing pages.", "kind");
        Add("storage.admission.limit", "Configured capacity of a storage admission control.", "resource", "kind");

        meter = "Lamina.Storage.Listing";
        Add("listing.scan.active", "Scans holding an admission slot.");
        Add("listing.scan.waiting", "Scans waiting for admission.");
        Add("listing.scan.rejected", "Scans rejected by the admission queue.");
        Add("listing.scan.wait", "Time spent queued for scan admission.");
        Add("listing.scan.duration", "Duration of the directory scan after admission.");
        Add("listing.scan.entries", "Entries inspected by directory scans.");
        catalog.Add((meter, "listing.page.duration"), new("Wall time to prepare a LIST page in storage, excluding HTTP serialization and delivery.",
            ["path", "outcome", "operation"], [0.001, 0.005, 0.01, 0.05, 0.1, 0.5, 1, 2.5, 5, 15, 30, 60, 90, 120, 180, 300, 450, 600, 900, 1200, 1800, 2700, 3600, 14400, 43200]));
        catalog.Add((meter, "listing.page.entries_scanned"), new("Filesystem entries inspected for a completed LIST page; shared scans are not charged to each waiter.",
            ["path", "operation"], [0, 1, 10, 100, 1000, 10000, 100000, 250000, 500000, 1000000, 2500000, 5000000, 10000000]));
        Add("listing.index.hits", "Listing queries served by the filesystem name index.");
        Add("listing.index.builds", "Index builds admitted.");
        Add("listing.index.shared_waiters", "Requests waiting for a shared Redis LIST index build.");
        Add("listing.index.shared_wait_rejected", "Requests rejected because the shared Redis LIST wait queue is full.");
        Add("listing.index.fallbacks", "Requests served without an index after their build was discarded or bypassed, by cause.", "reason");
        Add("listing.index.rejections", "Listing requests rejected (SlowDown) because their index was discarded while they waited or their scope is marked unbuildable, by cause.", "reason");
        Add("listing.index.removals", "In-memory listing index generations discarded, counted once regardless of the number of waiting requests.", "reason", "state");
        Add("listing.index.redis_mutation_unconfirmed", "Shared LIST mutation markers whose creation or completion was not confirmed.", "phase");
        Add("listing.index.estimated_bytes", "Estimated memory retained by the listing index.");
        Add("listing.index.incremental_updates", "Entries a change added to or removed from a live shared LIST index, or payloads it had to drop.", "op");
        Add("listing.index.catchup_entries", "Journaled changes a shared LIST index build reconciled before publication.");
        Add("listing.index.catchup.duration", "Time a shared LIST index build spent reconciling changes made during its scan.");
        Add("listing.index.change_repairs", "Shared LIST changes completed on behalf of writers that did not finish them.");
        Add("listing.index.journal_overflow", "Shared LIST change journal overflows that abandoned in-progress builds.");
        Add("listing.phase.duration", "Duration of each LIST processing phase; phases are not additive.", "phase", "outcome");

        meter = "Lamina.Integrity.Hashing";
        Add("integrity.hash.active", "Integrity hashing operations currently executing.");
        Add("integrity.hash.waiting", "Integrity hashing operations waiting for admission.");
        Add("integrity.hash.wait", "Time waiting to begin hashing.");
        Add("integrity.hash.rejected", "Integrity hashing operations rejected by admission.");
        Add("integrity.hash.bytes", "Object bytes successfully processed for integrity.");
        Add("integrity.hash.duration", "Time spent hashing an observed object version.");
        Add("integrity.hash.shared", "Hash requests coalesced with an existing operation.");

        meter = "Lamina.Integrity";
        Add("integrity.refresh", "Integrity metadata regenerations.", "reason");
        Add("integrity.queue.pending", "Pending integrity persistence work.");
        Add("integrity.queue.wait", "Time waiting to enqueue integrity metadata.");
        Add("integrity.queue.coalesced", "Duplicate integrity metadata writes coalesced.");
        meter = "Lamina.Integrity.Persistence";
        Add("integrity.persistence.results", "Results of background integrity writes.", "outcome");
        meter = "Lamina.Storage.Cleanup";
        Add("cleanup.duration", "Elapsed time of a background cleanup run.", "cleanup", "outcome");
        Add("cleanup.scans", "Background cleanup scans.", "cleanup");
        Add("cleanup.items", "Items handled by cleanup.", "cleanup", "outcome");

        return catalog.ToFrozenDictionary();
    }
}
