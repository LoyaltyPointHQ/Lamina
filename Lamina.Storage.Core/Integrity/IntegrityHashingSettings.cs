namespace Lamina.Storage.Core.Integrity;

public sealed class IntegrityHashingSettings
{
    public int MaxConcurrency { get; set; } = 4;
    public int QueueCapacity { get; set; } = 64;
}
