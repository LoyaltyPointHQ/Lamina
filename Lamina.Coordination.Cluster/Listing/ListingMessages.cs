using Lamina.Core.Models;
using Lamina.Storage.Core.Listing;

namespace Lamina.Coordination.Cluster.Listing;

/// <summary>Messages routed to the listing entity of one bucket (every spelling of its name).</summary>
internal interface IBucketEnvelope
{
    string EntityId { get; }
}

internal sealed record ListBucket(string EntityId, string Bucket, ListingRequest Request, string RequestId) : IBucketEnvelope;

/// <summary>The requester of a listing left: the owner stops waiting for it (the index decides whether its build continues).</summary>
internal sealed record CancelListing(string EntityId, string RequestId) : IBucketEnvelope;

/// <summary>Registers a change before its filesystem work: until it ends, listings probe the key.</summary>
internal sealed record BeginBucketChange(string EntityId, string Bucket, string ChangeId, string Key) : IBucketEnvelope;

internal sealed record EndBucketChange(string EntityId, string Bucket, string ChangeId, string Key) : IBucketEnvelope;

internal sealed record InvalidateBucketListing(string EntityId, string Bucket) : IBucketEnvelope;

internal sealed record BucketChangeAck(string ChangeId);

internal sealed record ListingFailed(string Reason, bool Overloaded);

/// <summary>Published to every replica: forget every indexed scope.</summary>
internal sealed record InvalidateAllListings
{
    public static readonly InvalidateAllListings Instance = new();
}

/// <summary>Sent to listing entities when their shard leaves this node.</summary>
internal sealed record BucketHandOff
{
    public static readonly BucketHandOff Instance = new();
}

internal sealed record ListingRequest(BucketType BucketType, string Prefix, string? Delimiter, string? After, int MaxKeys)
{
    public static ListingRequest From(ListingQuery query) => new(
        query.Order == ListingOrder.DirectoryHashV1 ? BucketType.Directory : BucketType.GeneralPurpose,
        query.Prefix, query.Delimiter, query.After?.Name, query.MaxKeys);

    public ListingQuery ToQuery()
    {
        var order = BucketType == BucketType.Directory ? ListingOrder.DirectoryHashV1 : ListingOrder.Lexicographical;
        return new ListingQuery(BucketType, Prefix, Delimiter, After == null ? null : new ListingPosition(order, After), MaxKeys);
    }
}

internal sealed record ListingEntryDto(string Name, bool IsCommonPrefix);

internal sealed record ListingReply(List<ListingEntryDto> Entries, string Outcome, long ScannedEntries, long ExcludedEntries,
    long ExcludedSubtrees, long MultipartUploads, int PeakCandidates)
{
    public static ListingReply From(ListingCandidates candidates) => new(
        candidates.Entries.Select(entry => new ListingEntryDto(entry.Name, entry.IsCommonPrefix)).ToList(),
        candidates.Statistics.IndexOutcome, candidates.Statistics.ScannedEntries, candidates.Statistics.ExcludedEntries,
        candidates.Statistics.ExcludedSubtrees, candidates.Statistics.MultipartUploads, candidates.Statistics.PeakCandidates);

    public ListingCandidates ToCandidates() => new(
        Entries.Select(entry => new ListingEntry(entry.Name, entry.IsCommonPrefix)).ToList(),
        new ListingStatistics
        {
            IndexOutcome = Outcome, ScannedEntries = ScannedEntries, ExcludedEntries = ExcludedEntries,
            ExcludedSubtrees = ExcludedSubtrees, MultipartUploads = MultipartUploads, PeakCandidates = PeakCandidates
        });
}
