using Lamina.Storage.Core.Listing;

namespace Lamina.Storage.Core.Coordination;

/// <summary>Provides synchronization primitives; filesystem I/O belongs to the coordinator.</summary>
public interface IStorageCoordinationDriver
{
    /// <summary>An instance owned by the driver or its container; null disables listing acceleration.</summary>
    IFilesystemListingStrategy? ListingStrategy => null;

    /// <summary>
    /// Acquires a lease on a named lock: shared leases coexist, an exclusive lease excludes every other one.
    /// Throws <c>LockAcquisitionException</c> when the lease is not obtained within the driver's acquisition timeout.
    /// </summary>
    ValueTask<IAsyncDisposable> AcquireAsync(CoordinationLock target, LockMode mode, CancellationToken cancellationToken);
}

public delegate (ListingCandidates Page, bool HasSymlinks) FilesystemListingScan(ListingQuery query,
    ListingEntryObserver? observer, Func<bool>? isAbandoned, CancellationToken cancellationToken);

public enum FilesystemMutationKind
{
    Object,
    HiddenObject,
    BucketCreated,
    BucketDeleted,
    Other
}

public enum FilesystemMutationIntent
{
    Ordinary,
    /// <summary>Path identifies the directory to create if missing.</summary>
    EnsureDirectory,
    /// <summary>Path identifies a file whose parent may need creation.</summary>
    WriteMayCreateParent,
    /// <summary>Path identifies a hidden file that is visible elsewhere only through a directory alias.</summary>
    DeleteAlias,
    /// <summary>Path identifies a file whose parent might be pruned.</summary>
    PruneExistingDirectory
}

/// <param name="PathIsDirectory">True when <paramref name="Path"/> names a directory rather than a file.</param>
public readonly record struct FilesystemMutation(string Bucket, string BucketPath, string? Key = null,
    FilesystemMutationKind Kind = FilesystemMutationKind.Object, bool VolumeWide = false, bool InvalidateAllLocal = false,
    string? Path = null, bool FollowsFileLink = false, bool PathIsDirectory = false);

public interface IFilesystemMutationScope : IAsyncDisposable
{
    /// <summary>False when the requested filesystem work should be skipped.</summary>
    bool ShouldRun => true;
    /// <summary>False when writing must not recreate a parent that disappeared after admission.</summary>
    bool CanCreateParent => true;
    /// <summary>True when the scope also protects directory cleanup following the operation.</summary>
    bool CoversCleanup => false;

    /// <summary>
    /// Records that the filesystem change took place. Still dispose the scope after visible work stops,
    /// including when subsequent work fails.
    /// </summary>
    void MarkChanged();
}

/// <summary>
/// Optional disposable name index. A driver without this capability uses bounded scans.
/// </summary>
/// <remarks>
/// INVARIANT: a LIST always goes through the name index. It is served by a ready index, by a
/// build it joins, or by a build of its own (queued for scan admission). A scan that does not
/// build an index is forbidden as a way to serve a LIST: it repeats a full enumeration of the
/// scope for every page and every concurrent client, and under load that is the shortest way to
/// take the storage (and the server) down. When the index cannot serve a request, reject it
/// (StorageOverloadedException, i.e. 503 SlowDown); never "fall back" to scanning.
/// </remarks>
public interface IFilesystemListingStrategy
{
    bool RequiresMutationFence { get; }

    /// <summary>Uses the shared scan budget once per actual filesystem scan, never on a cache hit.</summary>
    Task<ListingCandidates> ListAsync(string bucket, string bucketPath, ListingQuery query, FilesystemListingScan scan,
        Func<ListingEntry, bool> exists, CancellationToken cancellationToken);

    /// <summary>Enters before visible work; the returned scope is disposed even if the operation fails.</summary>
    ValueTask<IFilesystemMutationScope> BeginMutationAsync(FilesystemMutation mutation, CancellationToken cancellationToken);
}
