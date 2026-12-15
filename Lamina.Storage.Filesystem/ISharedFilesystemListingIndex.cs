using Lamina.Storage.Core.Listing;

namespace Lamina.Storage.Filesystem;

internal delegate (ListingCandidates Page, bool HasSymlinks) IndexedFilesystemScan(
    ListingEntryObserver? observer, Func<bool>? isAbandoned, CancellationToken cancellationToken);

/// <summary>
/// A change of one bucket-relative path (an object key, a sidecar or a directory) that the
/// shared index applies to its live scopes instead of invalidating them.
/// </summary>
internal readonly record struct SharedListingChange(string Bucket, string BucketPath, string RelativePath, bool IsDirectory);

/// <summary>Enter before visible filesystem work; mark and dispose only after that work has stopped.</summary>
internal interface ISharedListingChangeScope : IAsyncDisposable
{
    void MarkChanged();
}

/// <summary>Coordinates a disposable shared index of names, not object data or metadata.</summary>
internal interface ISharedFilesystemListingIndex
{
    /// <param name="probe">
    /// Checks whether an entry still exists on the filesystem; required to reconcile changes made
    /// while a scope is being built. Without it such a build is not published.
    /// </param>
    Task<ListingCandidates> GetAsync(string bucket, ListingQuery query, ListingQuery indexQuery,
        IndexedFilesystemScan scan, IndexedFilesystemScan indexScan, CancellationToken cancellationToken,
        Func<ListingEntry, bool>? probe = null);

    /// <summary>
    /// Coarse invalidation of a bucket (or every bucket) for changes that cannot be reported as a
    /// path: bucket lifecycle, aliases and paths outside the bucket. Enter before visible
    /// filesystem work; dispose only after that work has stopped.
    /// </summary>
    ValueTask<IAsyncDisposable> BeginMutationAsync(string bucket, bool volumeWide, CancellationToken cancellationToken);

    /// <summary>Incremental change of one path; indexed scopes are updated, not invalidated.</summary>
    ValueTask<ISharedListingChangeScope> BeginChangeAsync(SharedListingChange change, CancellationToken cancellationToken);
}
