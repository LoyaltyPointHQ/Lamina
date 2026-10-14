namespace Lamina.Storage.Filesystem.Configuration;

public sealed class FilesystemScanSettings
{
    public int MaxConcurrency { get; set; } = 2;
    public int QueueCapacity { get; set; } = 64;
    public int MaxBackgroundConcurrency { get; set; } = 1;

    public void Validate()
    {
        if (MaxConcurrency <= 0 || QueueCapacity <= 0 || MaxBackgroundConcurrency <= 0
            || MaxBackgroundConcurrency > MaxConcurrency)
            throw new ArgumentException("Filesystem scan limits must be positive; background concurrency cannot exceed total concurrency.");
    }
}
