using Lamina.Storage.Core.Integrity;

namespace Lamina.Storage.Core.Tests;

public class IntegrityHashCoordinatorTests
{
    [Fact]
    public async Task SameVersionSharesWork_AndReturnsDetachedChecksums()
    {
        var coordinator = new IntegrityHashCoordinator(new() { MaxConcurrency = 1, QueueCapacity = 1 });
        var started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var storage = new object();
        var calls = 0;
        async Task<(string, Dictionary<string, string>)?> Hash(CancellationToken ct)
        {
            Interlocked.Increment(ref calls);
            started.SetResult();
            await release.Task.WaitAsync(ct);
            return ("etag", new() { ["SHA1"] = "value" });
        }
        var first = coordinator.RunAsync(storage, "b", "k", 1, DateTime.UnixEpoch, "SHA1", Hash, default);
        await started.Task;
        var second = coordinator.RunAsync(storage, "b", "k", 1, DateTime.UnixEpoch, "SHA1", Hash, default);
        release.SetResult();
        var results = await Task.WhenAll(first, second);
        Assert.Equal(1, calls);
        results[0]!.Value.Checksums.Clear();
        Assert.Single(results[1]!.Value.Checksums);
    }

    [Fact]
    public async Task BoundsDistinctWork_AndCancelledWaiterDoesNotCancelOwner()
    {
        var coordinator = new IntegrityHashCoordinator(new() { MaxConcurrency = 1, QueueCapacity = 1 });
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var storage = new object();
        async Task<(string, Dictionary<string, string>)?> Hash(CancellationToken ct)
        {
            await release.Task.WaitAsync(ct);
            return ("etag", new());
        }
        var owner = coordinator.RunAsync(storage, "b", "a", 1, DateTime.UnixEpoch, "", Hash, default);
        using var cancellation = new CancellationTokenSource();
        var waiter = coordinator.RunAsync(storage, "b", "a", 1, DateTime.UnixEpoch, "", Hash, cancellation.Token);
        cancellation.Cancel();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => waiter);
        var queued = coordinator.RunAsync(storage, "b", "b", 1, DateTime.UnixEpoch, "", Hash, default);
        Assert.True(coordinator.IsSaturated);
        await Assert.ThrowsAsync<StorageOverloadedException>(() => coordinator.RunAsync(storage, "b", "c", 1, DateTime.UnixEpoch, "", Hash, default));
        release.SetResult();
        await Task.WhenAll(owner, queued);
        Assert.False(coordinator.IsSaturated);
    }

    [Fact]
    public async Task CancelledOwnerJoinsSharedWorkBeforeReturning()
    {
        var coordinator = new IntegrityHashCoordinator(new());
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var storage = new object();
        async Task<(string, Dictionary<string, string>)?> Hash(CancellationToken ct)
        {
            await release.Task.WaitAsync(ct);
            return ("etag", new());
        }
        using var cancellation = new CancellationTokenSource();
        var owner = coordinator.RunAsync(storage, "b", "a", 1, DateTime.UnixEpoch, "", Hash, cancellation.Token);
        var waiter = coordinator.RunAsync(storage, "b", "a", 1, DateTime.UnixEpoch, "", Hash, default);
        cancellation.Cancel();
        Assert.False(owner.IsCompleted);
        release.SetResult();
        Assert.NotNull(await waiter);
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => owner);
    }
    [Fact]
    public async Task LastCallerCancellationStopsOperationAndFreesCapacity()
    {
        var coordinator = new IntegrityHashCoordinator(new() { MaxConcurrency = 1, QueueCapacity = 1 });
        var stopped = false;
        using var cancellation = new CancellationTokenSource();
        async Task<(string, Dictionary<string, string>)?> Hash(CancellationToken ct)
        {
            try { await Task.Delay(Timeout.Infinite, ct); }
            finally { stopped = true; }
            return null;
        }
        var work = coordinator.RunAsync(new object(), "b", "a", 1, DateTime.UnixEpoch, "", Hash, cancellation.Token);
        cancellation.Cancel();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => work);
        Assert.True(stopped);
        Assert.False(coordinator.IsSaturated);
    }

    [Theory]
    [InlineData(0, 1)]
    [InlineData(1, 0)]
    public void InvalidCapacityIsRejected(int active, int queued) =>
        Assert.Throws<ArgumentOutOfRangeException>(() => new IntegrityHashCoordinator(new() { MaxConcurrency = active, QueueCapacity = queued }));
    [Fact]
    public async Task NewCallerDoesNotInheritAbandonedOperationsCancellation()
    {
        var coordinator = new IntegrityHashCoordinator(new());
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var storage = new object();
        using var cancellation = new CancellationTokenSource();
        async Task<(string, Dictionary<string, string>)?> Abandoned(CancellationToken ct)
        {
            await release.Task;
            ct.ThrowIfCancellationRequested();
            return null;
        }
        var owner = coordinator.RunAsync(storage, "b", "a", 1, DateTime.UnixEpoch, "", Abandoned, cancellation.Token);
        cancellation.Cancel();
        var fresh = coordinator.RunAsync(storage, "b", "a", 1, DateTime.UnixEpoch, "",
            _ => Task.FromResult<(string, Dictionary<string, string>)?>(("fresh", new())), default);
        release.SetResult();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => owner);
        Assert.Equal("fresh", (await fresh)!.Value.ETag);
    }
}
