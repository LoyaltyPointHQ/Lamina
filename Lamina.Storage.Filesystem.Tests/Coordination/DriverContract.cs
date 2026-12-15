using Lamina.Storage.Core;
using Lamina.Storage.Core.Coordination;

namespace Lamina.Storage.Filesystem.Tests;

/// <summary>
/// Behaviour every <see cref="IStorageCoordinationDriver"/> must provide. <c>first</c> and <c>second</c>
/// stand for two replicas: they must coordinate (a single-process driver may pass the same instance).
/// </summary>
public static class DriverContract
{
    private static readonly TimeSpan Pending = TimeSpan.FromMilliseconds(300);
    private static readonly CoordinationLock Target = CoordinationLock.ForObjectPublication("bucket", "key");

    public static async Task ExclusiveExcludesExclusive(IStorageCoordinationDriver first, IStorageCoordinationDriver second)
    {
        var held = await first.AcquireAsync(Target, LockMode.Exclusive, CancellationToken.None);
        var waiting = second.AcquireAsync(Target, LockMode.Exclusive, CancellationToken.None).AsTask();
        await AssertPendingAsync(waiting);
        await held.DisposeAsync();
        await (await waiting.WaitAsync(TimeSpan.FromSeconds(10))).DisposeAsync();
    }

    public static async Task SharedCoexistsWithShared(IStorageCoordinationDriver first, IStorageCoordinationDriver second)
    {
        await using var one = await first.AcquireAsync(Target, LockMode.Shared, CancellationToken.None);
        await using var two = await second.AcquireAsync(Target, LockMode.Shared, CancellationToken.None).AsTask().WaitAsync(TimeSpan.FromSeconds(10));
    }

    public static async Task SharedAndExclusiveExcludeEachOther(IStorageCoordinationDriver first, IStorageCoordinationDriver second)
    {
        var reader = await first.AcquireAsync(Target, LockMode.Shared, CancellationToken.None);
        var writer = second.AcquireAsync(Target, LockMode.Exclusive, CancellationToken.None).AsTask();
        await AssertPendingAsync(writer);
        await reader.DisposeAsync();
        var held = await writer.WaitAsync(TimeSpan.FromSeconds(10));

        var nextReader = first.AcquireAsync(Target, LockMode.Shared, CancellationToken.None).AsTask();
        await AssertPendingAsync(nextReader);
        await held.DisposeAsync();
        await (await nextReader.WaitAsync(TimeSpan.FromSeconds(10))).DisposeAsync();
    }

    public static async Task DistinctLocksAreIndependent(IStorageCoordinationDriver first, IStorageCoordinationDriver second)
    {
        await using var held = await first.AcquireAsync(Target, LockMode.Exclusive, CancellationToken.None);
        CoordinationLock[] others =
        [
            CoordinationLock.ForObjectPublication("bucket", "Key"),
            CoordinationLock.ForObjectPublication("bucketk", "ey"),
            CoordinationLock.ForUpload("bucket", "key"),
            CoordinationLock.ForBucketConfiguration("bucket"),
            CoordinationLock.ForBackgroundTask("key"),
            CoordinationLock.ForFile("/bucket/key")
        ];
        foreach (var other in others)
            await (await second.AcquireAsync(other, LockMode.Exclusive, CancellationToken.None).AsTask()
                .WaitAsync(TimeSpan.FromSeconds(10))).DisposeAsync();
    }

    public static async Task CancellationStopsAWaitingAcquisition(IStorageCoordinationDriver first, IStorageCoordinationDriver second)
    {
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
            second.AcquireAsync(Target, LockMode.Exclusive, new CancellationToken(true)).AsTask());

        await using var held = await first.AcquireAsync(Target, LockMode.Exclusive, CancellationToken.None);
        using var cancellation = new CancellationTokenSource();
        var waiting = second.AcquireAsync(Target, LockMode.Exclusive, cancellation.Token).AsTask();
        await AssertPendingAsync(waiting);
        await cancellation.CancelAsync();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => waiting.WaitAsync(TimeSpan.FromSeconds(10)));
    }

    /// <summary>For drivers configured with a short acquisition timeout.</summary>
    public static async Task TimeoutRaisesLockAcquisitionException(IStorageCoordinationDriver first, IStorageCoordinationDriver second)
    {
        await using var held = await first.AcquireAsync(Target, LockMode.Exclusive, CancellationToken.None);
        await Assert.ThrowsAsync<LockAcquisitionException>(() =>
            second.AcquireAsync(Target, LockMode.Exclusive, CancellationToken.None).AsTask().WaitAsync(TimeSpan.FromSeconds(30)));
    }

    public static async Task DisposingTwiceReleasesOnce(IStorageCoordinationDriver first, IStorageCoordinationDriver second)
    {
        var lease = await first.AcquireAsync(Target, LockMode.Shared, CancellationToken.None);
        await using var other = await second.AcquireAsync(Target, LockMode.Shared, CancellationToken.None);
        await lease.DisposeAsync();
        await lease.DisposeAsync();
        // The remaining shared lease must still exclude a writer.
        var writer = first.AcquireAsync(Target, LockMode.Exclusive, CancellationToken.None).AsTask();
        await AssertPendingAsync(writer);
        await other.DisposeAsync();
        await (await writer.WaitAsync(TimeSpan.FromSeconds(10))).DisposeAsync();
    }

    private static async Task AssertPendingAsync(Task task)
    {
        await Task.Delay(Pending);
        Assert.False(task.IsCompleted, "The acquisition must wait for the conflicting lease.");
    }
}
