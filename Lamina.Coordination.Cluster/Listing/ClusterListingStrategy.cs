using Akka.Actor;
using Lamina.Storage.Core;
using Lamina.Storage.Core.Coordination;
using Lamina.Storage.Core.Listing;
using Lamina.Storage.Filesystem;
using Lamina.Storage.Filesystem.Coordination;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;

namespace Lamina.Coordination.Cluster.Listing;

/// <summary>
/// Routes a bucket's listings and changes to the replica that owns the bucket's index. Object changes
/// are registered with the owner before their filesystem work, so a listing anywhere reflects every
/// completed write (read-after-write), also when its writer failed before completing the change.
/// </summary>
public sealed class ClusterListingStrategy(ClusterNode node, FilesystemScanCoordinator scans, ILogger? logger = null)
    : IFilesystemListingStrategy
{
    private static readonly TimeSpan ChangeTimeout = TimeSpan.FromSeconds(10);
    private readonly ILogger _logger = logger ?? NullLogger.Instance;

    // Local semantics: object changes are applied by probing, coarse changes invalidate.
    public bool RequiresMutationFence => false;

    public async Task<ListingCandidates> ListAsync(string bucket, string bucketPath, ListingQuery query, FilesystemListingScan scan,
        Func<ListingEntry, bool> exists, CancellationToken cancellationToken)
    {
        if (node.ListingRegion is { } region)
        {
            try
            {
                var reply = await region.Ask<object>(new ListBucket(BucketMessageExtractor.For(bucket), bucket, ListingRequest.From(query)),
                    node.Settings.ListingTimeout, cancellationToken);
                switch (reply)
                {
                    case ListingReply page:
                        return page.ToCandidates();
                    case ListingFailed { Overloaded: true }:
                        throw new StorageOverloadedException("The bucket's listing owner is overloaded.");
                    case ListingFailed failed:
                        _logger.LogWarning("The bucket's listing owner failed ({Reason}); scanning locally", failed.Reason);
                        break;
                }
            }
            catch (AskTimeoutException)
            {
                _logger.LogWarning("The bucket's listing owner did not answer; scanning locally");
            }
        }
        // TODO(list-invariant): scanning locally when the owner cannot answer violates the invariant
        // documented on IFilesystemListingStrategy; it should reject (SlowDown) instead.
        using var admission = await scans.AcquireAsync(cancellationToken);
        var fallback = scan(query, null, null, cancellationToken).Page;
        fallback.Statistics.IndexOutcome = "fallback_cluster_unavailable";
        return fallback;
    }

    public async ValueTask<IFilesystemMutationScope> BeginMutationAsync(FilesystemMutation mutation, CancellationToken cancellationToken)
    {
        if (node.ListingRegion is not { } region) return NoChange.Instance;
        if (mutation.InvalidateAllLocal) return new VolumeChange(node);
        var entity = BucketMessageExtractor.For(mutation.Bucket);
        switch (mutation.Kind)
        {
            // Hidden keys and internal paths (staging and metadata directories) are registered like
            // objects: the owner probes the visible names they project to. A directory is sent with
            // a trailing '/', which the projection reads as a directory.
            case FilesystemMutationKind.Object or FilesystemMutationKind.HiddenObject or FilesystemMutationKind.Other
                when (mutation.Key != null || mutation.Kind == FilesystemMutationKind.Other)
                    && SharedListingStrategy.ChangedPath(mutation) is { RelativePath.Length: > 0 } change:
                var key = change.IsDirectory && !change.RelativePath.EndsWith('/') ? change.RelativePath + "/" : change.RelativePath;
                var id = Guid.NewGuid().ToString("N");
                try
                {
                    await region.Ask<BucketChangeAck>(new BeginBucketChange(entity, mutation.Bucket, id, key), ChangeTimeout, cancellationToken);
                }
                catch (AskTimeoutException)
                {
                    // Without the owner knowing about this change a listing could miss it.
                    throw new StorageOverloadedException("Cluster LIST coordination is unavailable.");
                }
                return new ObjectChange(region, _logger, new EndBucketChange(entity, mutation.Bucket, id, key));
            case FilesystemMutationKind.Object or FilesystemMutationKind.HiddenObject when mutation.Key != null:
            case FilesystemMutationKind.BucketCreated or FilesystemMutationKind.BucketDeleted:
                return new BucketChange(region, _logger, new InvalidateBucketListing(entity, mutation.Bucket));
            default:
                return NoChange.Instance;
        }
    }

    private sealed class ObjectChange(IActorRef region, ILogger logger, EndBucketChange end) : IFilesystemMutationScope
    {
        private int _ended;

        public void MarkChanged() { }

        public async ValueTask DisposeAsync()
        {
            if (Interlocked.Exchange(ref _ended, 1) != 0) return;
            // Probing tells whether the work changed anything; ending also releases the registration.
            for (var attempt = 1; attempt <= 3; attempt++)
            {
                try
                {
                    await region.Ask<BucketChangeAck>(end, ChangeTimeout);
                    return;
                }
                catch (AskTimeoutException) when (attempt < 3) { }
                catch (AskTimeoutException)
                {
                    // The owner keeps probing the key in listings until its registration expires.
                    logger.LogWarning("Could not complete the cluster LIST change {ChangeId}", end.ChangeId);
                }
            }
        }
    }

    private sealed class BucketChange(IActorRef region, ILogger logger, InvalidateBucketListing invalidate) : IFilesystemMutationScope
    {
        private bool _changed;

        public void MarkChanged() => _changed = true;

        public async ValueTask DisposeAsync()
        {
            if (!_changed) return;
            _changed = false;
            try { await region.Ask<BucketChangeAck>(invalidate, ChangeTimeout); }
            catch (AskTimeoutException)
            {
                logger.LogWarning("Could not invalidate the cluster LIST index of bucket {Bucket}", invalidate.Bucket);
            }
        }
    }

    private sealed class VolumeChange(ClusterNode node) : IFilesystemMutationScope
    {
        private bool _changed;

        public void MarkChanged() => _changed = true;

        public ValueTask DisposeAsync()
        {
            if (_changed)
            {
                _changed = false;
                node.PublishInvalidateAllListings();
            }
            return ValueTask.CompletedTask;
        }
    }

    private sealed class NoChange : IFilesystemMutationScope
    {
        public static readonly NoChange Instance = new();
        public void MarkChanged() { }
        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }
}
