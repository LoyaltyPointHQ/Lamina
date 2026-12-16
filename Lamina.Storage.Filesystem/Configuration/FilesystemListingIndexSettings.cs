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
    /// <summary>
    /// When true, a started build is completed (and its index retained) even after every request
    /// waiting for it has left. When false (default), every driver cancels a build nobody waits for.
    /// </summary>
    public bool ContinueAbandonedBuilds { get; set; }
    /// <summary>
    /// When true, an expired index (absolute or idle lifetime) is kept: the next LIST it can serve
    /// is answered from it and starts a background rebuild, which replaces it when published. Writes
    /// through Lamina keep updating the expired index. When false (default), expired indexes are
    /// removed and rebuilt before serving.
    /// </summary>
    public bool ServeStaleWhileRebuilding { get; set; }
}
