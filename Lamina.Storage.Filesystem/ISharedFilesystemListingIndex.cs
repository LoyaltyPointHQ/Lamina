using Lamina.Storage.Core.Listing;

namespace Lamina.Storage.Filesystem;

internal delegate (ListingCandidates Page, bool HasSymlinks) IndexedFilesystemScan(
    ListingEntryObserver? observer, Func<bool>? isAbandoned, CancellationToken cancellationToken);

/// <summary>Coordinates a disposable shared index of names, not object data or metadata.</summary>
internal interface ISharedFilesystemListingIndex
{
    Task<ListingCandidates> GetAsync(string bucket, ListingQuery query, ListingQuery indexQuery,
        IndexedFilesystemScan scan, IndexedFilesystemScan indexScan, CancellationToken cancellationToken);

    /// <summary>Enter before visible filesystem work; dispose only after that work has stopped.</summary>
    ValueTask<IAsyncDisposable> BeginMutationAsync(string bucket, bool volumeWide, CancellationToken cancellationToken);
}
