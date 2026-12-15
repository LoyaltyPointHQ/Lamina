using System.Globalization;

namespace Lamina.Storage.Core.Coordination;

public enum CoordinationLockKind
{
    /// <summary>A metadata or configuration file, identified by its normalized absolute path.</summary>
    File,
    /// <summary>A case-sensitive logical object, independent of mount paths.</summary>
    ObjectPublication,
    /// <summary>The mutable state of one multipart upload.</summary>
    Upload,
    /// <summary>The read-modify-write of a bucket's configuration (tags, lifecycle).</summary>
    BucketConfiguration,
    /// <summary>Leadership of a named background task.</summary>
    BackgroundTask
}

public enum LockMode
{
    Shared,
    Exclusive
}

/// <summary>A named lock. Drivers derive their own keys from <see cref="Identity"/> or from the parts.</summary>
public readonly record struct CoordinationLock(CoordinationLockKind Kind, string? Bucket, string Name)
{
    /// <param name="normalizedPath">The path as normalized by the coordinator (see StorageCoordinator.NormalizePath).</param>
    public static CoordinationLock ForFile(string normalizedPath) => new(CoordinationLockKind.File, null, normalizedPath);

    public static CoordinationLock ForObjectPublication(string bucket, string key) => new(CoordinationLockKind.ObjectPublication, bucket, key);

    public static CoordinationLock ForUpload(string bucket, string uploadId) => new(CoordinationLockKind.Upload, bucket, uploadId);

    public static CoordinationLock ForBucketConfiguration(string bucket) => new(CoordinationLockKind.BucketConfiguration, bucket, string.Empty);

    public static CoordinationLock ForBackgroundTask(string task) => new(CoordinationLockKind.BackgroundTask, null, task);

    /// <summary>An unambiguous identity: the bucket is length-prefixed, so no two locks share it.</summary>
    public string Identity => string.Create(CultureInfo.InvariantCulture,
        $"{(int)Kind}:{(Bucket == null ? "-" : Bucket.Length.ToString(CultureInfo.InvariantCulture))}:{Bucket}{Name}");

    /// <summary>Low-cardinality metric label.</summary>
    public string MetricKind(LockMode mode) => Kind switch
    {
        CoordinationLockKind.File => mode == LockMode.Shared ? "metadata_read" : "metadata_write",
        CoordinationLockKind.ObjectPublication => "publication",
        CoordinationLockKind.Upload => "upload",
        CoordinationLockKind.BucketConfiguration => "bucket_configuration",
        _ => "background_task"
    };
}
