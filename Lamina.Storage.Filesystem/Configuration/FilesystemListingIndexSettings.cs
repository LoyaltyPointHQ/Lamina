namespace Lamina.Storage.Filesystem.Configuration;

/// <summary>Enabled-by-default cache of projected filesystem listing names.</summary>
public sealed class FilesystemListingIndexSettings
{
    public const long MaxSizeLimit = 1024L * 1024 * 1024 * 1024;
    public bool Enabled { get; set; } = true;
    public int AbsoluteExpirationSeconds { get; set; } = 1800;
    public int SlidingExpirationSeconds { get; set; } = 30;
    /// <summary>
    /// Estimated byte budget of the LIST index: per process for the in-memory index,
    /// per storage namespace (aggregated across replicas) for the Redis index.
    /// </summary>
    public long SizeLimit { get; set; } = 128 * 1024 * 1024;
    /// <summary>
    /// Concurrent Redis index builds across scopes and replicas. In-memory index builds are
    /// bounded by filesystem scan admission (StorageCoordinator:Scans) instead.
    /// </summary>
    public int MaxConcurrentBuilds { get; set; } = 2;
}
