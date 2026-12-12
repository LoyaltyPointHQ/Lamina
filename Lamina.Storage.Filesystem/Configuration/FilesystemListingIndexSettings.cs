namespace Lamina.Storage.Filesystem.Configuration;

/// <summary>Enabled-by-default cache of projected filesystem listing names.</summary>
public sealed class FilesystemListingIndexSettings
{
    public const long MaxRedisSizeLimit = 1024L * 1024 * 1024 * 1024;
    public bool Enabled { get; set; } = true;
    public int AbsoluteExpirationSeconds { get; set; } = 1800;
    public int SlidingExpirationSeconds { get; set; } = 30;
    public long SizeLimit { get; set; } = 128 * 1024 * 1024;
    public long RedisSizeLimit { get; set; } = 128 * 1024 * 1024;
    public int MaxConcurrentBuilds { get; set; } = 2;
}
