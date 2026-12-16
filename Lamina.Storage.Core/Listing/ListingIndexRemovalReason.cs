namespace Lamina.Storage.Core.Listing;

/// <summary>A bounded cause shared by index removals, request fallbacks and LIST page metrics.</summary>
public sealed class ListingIndexRemovalReason
{
    private static readonly HashSet<string> FallbackPaths = new(StringComparer.Ordinal);

    public static readonly ListingIndexRemovalReason WriteRace = new("write_race");
    public static readonly ListingIndexRemovalReason IdleTtl = new("idle_ttl");
    public static readonly ListingIndexRemovalReason AbsoluteTtl = new("absolute_ttl");
    public static readonly ListingIndexRemovalReason BudgetEviction = new("budget_eviction");
    public static readonly ListingIndexRemovalReason BudgetExhausted = new("budget_exhausted");
    public static readonly ListingIndexRemovalReason NoWaiters = new("no_waiters");
    public static readonly ListingIndexRemovalReason ScanAdmissionRejected = new("scan_admission_rejected");
    public static readonly ListingIndexRemovalReason ScanError = new("scan_error");
    public static readonly ListingIndexRemovalReason MutationProbeError = new("mutation_probe_error");
    public static readonly ListingIndexRemovalReason Symlink = new("symlink");
    public static readonly ListingIndexRemovalReason UnusualDelimiter = new("unusual_delimiter");
    public static readonly ListingIndexRemovalReason HiddenKey = new("hidden_key");
    public static readonly ListingIndexRemovalReason UnprojectableKey = new("unprojectable_key");
    public static readonly ListingIndexRemovalReason DirectoryAlias = new("directory_alias");
    public static readonly ListingIndexRemovalReason BucketCreated = new("bucket_created");
    public static readonly ListingIndexRemovalReason BucketDeleted = new("bucket_deleted");
    public static readonly ListingIndexRemovalReason ExplicitBucketReset = new("explicit_bucket_reset");
    public static readonly ListingIndexRemovalReason ExplicitGlobalReset = new("explicit_global_reset");
    public static readonly ListingIndexRemovalReason Shutdown = new("shutdown");
    /// <summary>An expired index served while rebuilding was replaced by the published rebuild.</summary>
    public static readonly ListingIndexRemovalReason Refreshed = new("refreshed");

    public string Label { get; }
    public string FallbackPath { get; }

    private ListingIndexRemovalReason(string label)
    {
        Label = label;
        FallbackPath = "fallback_" + label;
        FallbackPaths.Add(FallbackPath);
    }

    // Redis can bypass acceleration without a generation to remove.
    internal static bool IsFallbackPath(string path) => FallbackPaths.Contains(path) || path is
        "fallback_redis_unavailable" or "fallback_redis_unsupported_name"
        or "fallback_redis_journal_overflow";
}
