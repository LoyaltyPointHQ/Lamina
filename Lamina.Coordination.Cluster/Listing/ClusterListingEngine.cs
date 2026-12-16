using Lamina.Storage.Core;
using Lamina.Storage.Core.Listing;
using Lamina.Storage.Filesystem;
using Lamina.Storage.Filesystem.Configuration;
using Lamina.Storage.Filesystem.Coordination;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;

namespace Lamina.Coordination.Cluster.Listing;

/// <summary>
/// This replica's share of the cluster's name index: the buckets whose listing entities it hosts are
/// listed and kept up to date here, in a local index. Only the bucket's owner serves its listings.
/// </summary>
public sealed class ClusterListingEngine : IAsyncDisposable
{
    private readonly FilesystemListingIndex _index;
    private readonly LocalListingStrategy _local;
    private readonly Func<FilesystemObjectDataStorage> _storage;
    private readonly ILogger _logger;

    public ClusterListingEngine(IOptions<FilesystemListingIndexSettings> settings, FilesystemScanCoordinator scans,
        Func<FilesystemObjectDataStorage> storage, ILogger<ClusterListingEngine>? logger = null,
        FilesystemStorageSettings? storageSettings = null)
    {
        _index = new FilesystemListingIndex(settings, scans: scans, storage: storageSettings);
        _logger = (ILogger?)logger ?? NullLogger.Instance;
        _local = new LocalListingStrategy(_index, _logger);
        _storage = storage;
    }

    internal Task<ListingCandidates> ListAsync(string bucket, ListingQuery query, CancellationToken cancellationToken)
    {
        var listing = _storage().PrepareListing(bucket, query);
        return _local.ListAsync(bucket, listing.BucketPath, query, listing.Scan, listing.Exists, cancellationToken);
    }

    /// <summary>Re-probes the entries a change of <paramref name="key"/> may have altered.</summary>
    internal void Changed(string bucket, string key)
    {
        try { _index.Changed(_storage().BucketPath(bucket), key); }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException or OperationCanceledException)
        {
            // Changed discards the scopes it could not update.
            _logger.LogWarning(ex, "Listing index probe failed after changing {Bucket}/{Key}", bucket, key);
        }
    }

    internal void InvalidateBucket(string bucket, ListingIndexRemovalReason reason) =>
        _index.InvalidateBucket(_storage().BucketPath(bucket), reason);

    /// <summary>Forgets every spelling of a bucket, e.g. when this replica gains or loses its ownership.</summary>
    internal void InvalidateEverySpelling(string bucket)
    {
        var path = _storage().BucketPath(bucket);
        _index.InvalidateBuckets(candidate => candidate.Equals(path, StringComparison.OrdinalIgnoreCase),
            ListingIndexRemovalReason.ExplicitBucketReset);
    }

    internal void InvalidateAll(ListingIndexRemovalReason reason) => _index.InvalidateAll(reason);

    public ValueTask DisposeAsync() => _index.DisposeAsync();

    internal static bool IsOverload(Exception error) => error is StorageOverloadedException;
}
