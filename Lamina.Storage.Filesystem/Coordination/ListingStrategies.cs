using Lamina.Core.Models;
using Lamina.Storage.Core.Coordination;
using Lamina.Storage.Core.Listing;
using Microsoft.Extensions.Logging;

namespace Lamina.Storage.Filesystem.Coordination;

internal sealed class LocalListingStrategy(FilesystemListingIndex index, ILogger? logger) : IFilesystemListingStrategy
{
    public bool RequiresMutationFence => false;

    public Task<ListingCandidates> ListAsync(string bucket, string bucketPath, ListingQuery query,
        FilesystemListingScan scan, Func<ListingEntry, bool> exists, CancellationToken cancellationToken)
    {
        var scope = ListingScope.Create(query, exactDirectoryPrefix: false);
        return index.GetAsync(bucketPath, query, (observer, abandon, token) => scan(query, observer, abandon, token),
            exists, cancellationToken, scope,
            scope.Prefix == query.Prefix && scope.Delimiter == query.Delimiter ? null
                : (observer, abandon, token) => scan(scope, observer, abandon, token));
    }

    public ValueTask<IFilesystemMutationScope> BeginMutationAsync(FilesystemMutation mutation, CancellationToken cancellationToken) =>
        ValueTask.FromResult<IFilesystemMutationScope>(new LocalMutation(index, mutation, logger));

    private sealed class LocalMutation(FilesystemListingIndex index, FilesystemMutation mutation, ILogger? logger) : IFilesystemMutationScope
    {
        private bool _changed;

        public void MarkChanged() => _changed = true;

        public ValueTask DisposeAsync()
        {
            if (!_changed) return ValueTask.CompletedTask;
            _changed = false;
            if (mutation.InvalidateAllLocal)
                index.InvalidateAll(ListingIndexRemovalReason.DirectoryAlias);
            else
                switch (mutation.Kind)
                {
                    case FilesystemMutationKind.Object or FilesystemMutationKind.HiddenObject or FilesystemMutationKind.Other:
                        // A hidden file or internal directory projects to its visible parent, if any.
                        if (SharedListingStrategy.ChangedPath(mutation) is not { } change)
                        {
                            // A key the filesystem resolves to another path cannot be projected by name.
                            if (mutation.Kind != FilesystemMutationKind.Other)
                                index.InvalidateBucket(mutation.BucketPath, ListingIndexRemovalReason.UnprojectableKey);
                            break;
                        }
                        try { index.Changed(mutation.BucketPath, change.RelativePath, change.IsDirectory); }
                        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException or OperationCanceledException)
                        {
                            // Publication already happened; Changed discards the failed cache scope.
                            logger?.LogWarning(ex, "Listing index probe failed after changing {Bucket}/{Path}", mutation.Bucket, change.RelativePath);
                        }
                        break;
                    case FilesystemMutationKind.BucketCreated:
                        index.InvalidateBucket(mutation.BucketPath, ListingIndexRemovalReason.BucketCreated);
                        break;
                    case FilesystemMutationKind.BucketDeleted:
                        index.InvalidateBucket(mutation.BucketPath, ListingIndexRemovalReason.BucketDeleted);
                        break;
                }
            return ValueTask.CompletedTask;
        }
    }
}

internal sealed class SharedListingStrategy(ISharedFilesystemListingIndex index) : IFilesystemListingStrategy
{
    public bool RequiresMutationFence => true;

    public Task<ListingCandidates> ListAsync(string bucket, string bucketPath, ListingQuery query,
        FilesystemListingScan scan, Func<ListingEntry, bool> exists, CancellationToken cancellationToken)
    {
        var scope = ListingScope.Create(query, exactDirectoryPrefix: true);
        return index.GetAsync(bucket, query, scope, (observer, abandon, token) => scan(query, observer, abandon, token),
            (observer, abandon, token) => scan(scope, observer, abandon, token), cancellationToken, exists);
    }

    public async ValueTask<IFilesystemMutationScope> BeginMutationAsync(FilesystemMutation mutation, CancellationToken cancellationToken)
    {
        if (!mutation.VolumeWide && mutation.Kind is not (FilesystemMutationKind.BucketCreated or FilesystemMutationKind.BucketDeleted)
            && ChangedPath(mutation) is { } change)
            return new SharedChange(await index.BeginChangeAsync(change, cancellationToken));
        return new SharedMutation(await index.BeginMutationAsync(mutation.Bucket, mutation.VolumeWide, cancellationToken));
    }

    /// <summary>The bucket-relative path whose names the mutation can change, or null when it has none.</summary>
    internal static SharedListingChange? ChangedPath(FilesystemMutation mutation)
    {
        // A key the filesystem resolves to another path ('//', '.' or '..' segments) cannot be
        // projected by name, so it invalidates the bucket instead.
        if (mutation.Kind is FilesystemMutationKind.Object or FilesystemMutationKind.HiddenObject && mutation.Key is { } key)
            return IsCanonicalKey(key) ? new(mutation.Bucket, mutation.BucketPath, key, key.EndsWith('/')) : null;
        if (mutation.Path is not { } path || FilesystemStorageHelper.IsOutsideBucket(mutation.BucketPath, path))
            return null;
        var relative = Path.GetRelativePath(mutation.BucketPath, path);
        relative = relative == "." ? string.Empty : relative.Replace(Path.DirectorySeparatorChar, '/');
        return new(mutation.Bucket, mutation.BucketPath, relative, mutation.PathIsDirectory);
    }

    private static bool IsCanonicalKey(string key)
    {
        var segments = key.Split('/');
        for (var i = 0; i < segments.Length; i++)
        {
            // Only a trailing '/' (a directory key) may leave an empty segment.
            if (segments[i] is "." or ".." || (segments[i].Length == 0 && i != segments.Length - 1))
                return false;
        }
        return true;
    }

    private sealed class SharedMutation(IAsyncDisposable lease) : IFilesystemMutationScope
    {
        public void MarkChanged() { }
        public ValueTask DisposeAsync() => lease.DisposeAsync();
    }

    private sealed class SharedChange(ISharedListingChangeScope change) : IFilesystemMutationScope
    {
        public void MarkChanged() => change.MarkChanged();
        public ValueTask DisposeAsync() => change.DisposeAsync();
    }
}

internal static class ListingScope
{
    /// <summary>
    /// The canonical scope whose index serves <paramref name="query"/>. A delimiter other than '/'
    /// (general purpose buckets only) is served from the full-key index of the prefix directory
    /// and rolled up when a page is read, so that writes update it like any other scope.
    /// </summary>
    internal static ListingQuery Create(ListingQuery query, bool exactDirectoryPrefix)
    {
        var directory = query.Order == ListingOrder.DirectoryHashV1;
        if (!directory && query.Delimiter is not (null or "/"))
            return new ListingQuery(BucketType.GeneralPurpose, query.Prefix[..(query.Prefix.LastIndexOf('/') + 1)]);
        var prefix = query.Delimiter is null or "/" && !(directory && exactDirectoryPrefix)
            ? query.Prefix[..(query.Prefix.LastIndexOf('/') + 1)]
            : query.Prefix;
        return new ListingQuery(directory ? BucketType.Directory : BucketType.GeneralPurpose, prefix, query.Delimiter);
    }
}
