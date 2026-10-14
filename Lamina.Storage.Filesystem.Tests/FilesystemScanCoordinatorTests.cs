using Lamina.Storage.Core;
using Lamina.Storage.Filesystem.Configuration;
using Microsoft.Extensions.Options;

namespace Lamina.Storage.Filesystem.Tests;

public sealed class FilesystemScanCoordinatorTests
{
    [Fact]
    public async Task QueueIsBoundedAndCancelledWaiterReleasesCapacity()
    {
        var gate = new FilesystemScanCoordinator(Options.Create(new FilesystemScanSettings { MaxConcurrency = 1, QueueCapacity = 1 }));
        using var active = await gate.AcquireAsync();
        using var cancellation = new CancellationTokenSource();
        var waiting = gate.AcquireAsync(cancellation.Token).AsTask();
        Assert.True(gate.IsSaturated);
        await Assert.ThrowsAsync<StorageOverloadedException>(async () => await gate.AcquireAsync());
        cancellation.Cancel();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => waiting);
        Assert.Equal(0, gate.WaitingScans);
        Assert.Equal(1, gate.ActiveScans);
        active.Dispose();
        using var next = await gate.AcquireAsync();
        Assert.Equal(1, gate.ActiveScans);
    }

    [Fact]
    public async Task ForegroundHasPriorityOverQueuedMaintenance()
    {
        var gate = new FilesystemScanCoordinator(Options.Create(new FilesystemScanSettings { MaxConcurrency = 1 }));
        var active = await gate.AcquireAsync();
        var background = gate.AcquireBackgroundAsync().AsTask();
        var foreground = gate.AcquireAsync().AsTask();
        active.Dispose();
        using var request = await foreground.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.False(background.IsCompleted);
        request.Dispose();
        using var maintenance = await background.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.Equal(1, gate.ActiveScans);
    }
}
