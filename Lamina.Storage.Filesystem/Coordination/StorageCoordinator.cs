using Lamina.Storage.Core.Coordination;
using Lamina.Storage.Core.Diagnostics;
using Lamina.Storage.Core.Listing;
using Lamina.Storage.Filesystem.Configuration;
using Microsoft.Extensions.Options;

namespace Lamina.Storage.Filesystem.Coordination;

/// <summary>Single coordination facade; the container owns the lazily resolved driver.</summary>
public sealed class StorageCoordinator(
    Func<IStorageCoordinationDriver> driver,
    FilesystemScanCoordinator? scans = null,
    FilesystemListingReadLimiter? listingReads = null,
    bool listingEnabled = false) : IStorageCoordinator
{
    private readonly object _driverGate = new();
    private readonly FilesystemScanCoordinator _scans = scans ?? new(Options.Create(new FilesystemScanSettings()));
    private IStorageCoordinationDriver? _driver;
    // With the index enabled the driver must provide it: a LIST is never served without the index
    // (see IFilesystemListingStrategy), so a missing strategy is an error rather than a scan.
    private IFilesystemListingStrategy? Listing => listingEnabled
        ? GetDriver().ListingStrategy ?? throw new InvalidOperationException(
            "The storage coordination driver does not provide a LIST index while StorageCoordinator:ListingIndex:Enabled is true.")
        : null;

    private IStorageCoordinationDriver GetDriver()
    {
        if (Volatile.Read(ref _driver) is { } resolved) return resolved;
        lock (_driverGate)
        {
            if (_driver is { } existing) return existing;
            // A failed Redis connection must not poison future attempts.
            resolved = driver();
            Volatile.Write(ref _driver, resolved);
            return resolved;
        }
    }

    public bool IsScanSaturated => _scans.IsSaturated;

    public ValueTask<IDisposable> AcquireScanAsync(CancellationToken cancellationToken = default, bool background = false) =>
        _scans.AcquireAsync(cancellationToken, background);

    public Task<Dictionary<string, T>> ReadBatchAsync<T>(IEnumerable<string> keys,
        Func<string, CancellationToken, Task<T>> read, CancellationToken cancellationToken = default) =>
        (listingReads ?? FilesystemListingReadLimiter.Shared).ReadBatchAsync(keys, read, cancellationToken);

    public ValueTask<IAsyncDisposable> AcquireObjectPublicationAsync(string bucketName, string key,
        CancellationToken cancellationToken = default) =>
        AcquireAsync(CoordinationLock.ForObjectPublication(bucketName, key), LockMode.Exclusive, cancellationToken);

    public ValueTask<IAsyncDisposable> AcquireAsync(CoordinationLock target, LockMode mode, CancellationToken cancellationToken = default) =>
        GetDriver().AcquireAsync(target, mode, cancellationToken);

    private ValueTask<IAsyncDisposable> AcquireFileAsync(string filePath, LockMode mode, CancellationToken cancellationToken) =>
        AcquireAsync(CoordinationLock.ForFile(NormalizePath(filePath)), mode, cancellationToken);

    public async Task<ListingCandidates> ListAsync(string bucket, string bucketPath, ListingQuery query,
        FilesystemListingScan scan, Func<ListingEntry, bool> exists,
        CancellationToken cancellationToken = default, bool targetsInternalRoot = false)
    {
        cancellationToken.ThrowIfCancellationRequested();
        if (query.CandidateLimit == 0) return new ListingCandidates([], new ListingStatistics { IndexOutcome = "fallback_disabled" });
        // See IFilesystemListingStrategy: every LIST goes through the name index. The scan below
        // runs only when the operator disabled the index; it must never become a fallback for an
        // index failure.
        var listing = Listing;
        if (listing != null)
        {
            // The shared index never caches the internal metadata root (not object data, renamed
            // by multipart and bucket metadata outside mutation fences): it is not listable.
            if (targetsInternalRoot && listing.RequiresMutationFence)
                throw new InvalidOperationException("The internal metadata directory cannot be listed.");
            return await listing.ListAsync(bucket, bucketPath, query, scan, exists, cancellationToken);
        }

        using var admission = await AcquireScanAsync(cancellationToken);
        var page = scan(query, null, null, cancellationToken).Page;
        page.Statistics.IndexOutcome = "fallback_disabled";
        return page;
    }

    public async ValueTask<IFilesystemMutationScope> BeginMutationAsync(FilesystemMutation mutation,
        CancellationToken cancellationToken = default, FilesystemMutationIntent intent = FilesystemMutationIntent.Ordinary)
    {
        cancellationToken.ThrowIfCancellationRequested();
        if (Listing is not { } listing) return NoMutation.Instance;
        var objectMutation = mutation.Kind is FilesystemMutationKind.Object or FilesystemMutationKind.HiddenObject;
        var shared = listing.RequiresMutationFence;
        var canCreateParent = true;
        var coversCleanup = false;
        if (shared && intent != FilesystemMutationIntent.Ordinary)
        {
            ArgumentException.ThrowIfNullOrEmpty(mutation.Path);
            var parent = Path.GetDirectoryName(mutation.Path);
            switch (intent)
            {
                case FilesystemMutationIntent.EnsureDirectory:
                    // Skip mkdir entirely: checking first and then invoking a helper that
                    // can recreate the directory would race outside the fence. The new
                    // directories are reported as a change of this path: each indexed scope
                    // above it re-probes the common prefix it projects to.
                    if (Directory.Exists(mutation.Path)) return NoMutation.Skipped;
                    mutation = mutation with { PathIsDirectory = true };
                    break;
                case FilesystemMutationIntent.WriteMayCreateParent:
                    canCreateParent = !Directory.Exists(parent);
                    mutation = mutation with
                    {
                        VolumeWide = mutation.VolumeWide ||
                            (mutation.FollowsFileLink && new FileInfo(mutation.Path).LinkTarget != null)
                    };
                    break;
                case FilesystemMutationIntent.DeleteAlias:
                    if (!FilesystemStorageHelper.HasDirectoryAlias(parent!)) return NoMutation.Instance;
                    mutation = mutation with { VolumeWide = true };
                    coversCleanup = true;
                    break;
                case FilesystemMutationIntent.PruneExistingDirectory:
                    if (!Directory.Exists(parent)) return NoMutation.Skipped;
                    break;
            }
        }
        // Local and cluster strategies project the path too: a directory to create must project as one.
        if (!shared && intent == FilesystemMutationIntent.EnsureDirectory)
            mutation = mutation with { PathIsDirectory = true };
        if (mutation.Path is { } path && (shared ? !mutation.VolumeWide : objectMutation && !mutation.InvalidateAllLocal))
        {
            var alias = FilesystemStorageHelper.HasDirectoryAlias(
                mutation.Kind is FilesystemMutationKind.BucketCreated or FilesystemMutationKind.BucketDeleted
                    ? path : Path.GetDirectoryName(path)!);
            mutation = mutation with
            {
                VolumeWide = mutation.VolumeWide || shared && (alias || FilesystemStorageHelper.IsOutsideBucket(mutation.BucketPath, path)),
                InvalidateAllLocal = mutation.InvalidateAllLocal || !shared && objectMutation && alias
            };
        }
        var scope = await listing.BeginMutationAsync(mutation, cancellationToken);
        return canCreateParent && !coversCleanup ? scope : new MutationPermission(scope, canCreateParent, coversCleanup);
    }

    private sealed class NoMutation(bool shouldRun) : IFilesystemMutationScope
    {
        internal static readonly NoMutation Instance = new(true);
        internal static readonly NoMutation Skipped = new(false);
        public bool ShouldRun => shouldRun;
        public bool CanCreateParent => shouldRun;
        public void MarkChanged() { }
        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }

    private sealed class MutationPermission(IFilesystemMutationScope scope, bool canCreateParent, bool coversCleanup) : IFilesystemMutationScope
    {
        public bool ShouldRun => scope.ShouldRun;
        public bool CanCreateParent => canCreateParent && scope.CanCreateParent;
        public bool CoversCleanup => coversCleanup || scope.CoversCleanup;
        public void MarkChanged() => scope.MarkChanged();
        public ValueTask DisposeAsync() => scope.DisposeAsync();
    }

    public async Task<T?> ReadFileAsync<T>(string filePath, Func<string, Task<T>> readOperation, CancellationToken cancellationToken = default)
    {
        await using var lease = await AcquireFileAsync(filePath, LockMode.Shared, cancellationToken);
        cancellationToken.ThrowIfCancellationRequested();
        var content = await StorageMetrics.ObserveIoAsync<string?>("metadata_read", async () =>
        {
            try { return await File.ReadAllTextAsync(filePath, cancellationToken); }
            catch (FileNotFoundException) { return null; }
            catch (DirectoryNotFoundException) { return null; }
        });
        return string.IsNullOrWhiteSpace(content) ? default : await readOperation(content);
    }

    public async Task WriteFileAsync(string filePath, string content, CancellationToken cancellationToken = default, bool createDirectory = true)
    {
        await using var lease = await AcquireFileAsync(filePath, LockMode.Exclusive, cancellationToken);
        cancellationToken.ThrowIfCancellationRequested();
        await WriteAtomicAsync(filePath, content, createDirectory, cancellationToken);
    }

    public async Task<bool> UpdateFileAsync(string filePath, Func<string?, Task<string?>> transform,
        CancellationToken cancellationToken = default, bool createDirectory = true)
    {
        await using var lease = await AcquireFileAsync(filePath, LockMode.Exclusive, cancellationToken);
        cancellationToken.ThrowIfCancellationRequested();
        var current = File.Exists(filePath)
            ? await StorageMetrics.ObserveIoAsync("metadata_read", () => File.ReadAllTextAsync(filePath, cancellationToken))
            : null;
        var updated = await transform(current);
        if (updated == null) return false;
        await WriteAtomicAsync(filePath, updated, createDirectory, cancellationToken);
        return true;
    }

    public async Task<bool> DeleteFileAsync(string filePath, CancellationToken cancellationToken = default)
    {
        await using var lease = await AcquireFileAsync(filePath, LockMode.Exclusive, cancellationToken);
        cancellationToken.ThrowIfCancellationRequested();
        if (!File.Exists(filePath)) return false;
        File.Delete(filePath);
        return true;
    }

    private static Task WriteAtomicAsync(string filePath, string content, bool createDirectory, CancellationToken ct) =>
        StorageMetrics.ObserveIoAsync("metadata_commit", async () =>
        {
            var directory = Path.GetDirectoryName(filePath);
            if (createDirectory && !string.IsNullOrEmpty(directory)) Directory.CreateDirectory(directory);
            var temp = Path.Combine(directory ?? ".", $".lamina-tmp-{Guid.NewGuid():N}");
            try
            {
                await File.WriteAllTextAsync(temp, content, ct);
                ct.ThrowIfCancellationRequested();
                File.Move(temp, filePath, overwrite: true);
            }
            catch
            {
                try { File.Delete(temp); } catch { /* Preserve original failure. */ }
                throw;
            }
        });

    internal static string NormalizePath(string path)
    {
        try { return Path.GetFullPath(path).ToLowerInvariant(); }
        catch { return path.ToLowerInvariant(); }
    }
}
