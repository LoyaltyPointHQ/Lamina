using Lamina.Storage.Core;
using Lamina.Storage.Core.Configuration;
using Lamina.Storage.Filesystem.Coordination;
using Lamina.Storage.Core.Coordination;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using StackExchange.Redis;

namespace Lamina.Storage.Filesystem.Tests;

[Collection("Redis")]
public class RedisObjectPublicationLockTests
{
    [Fact]
    public void LogicalKeysPreserveCaseAndComponentBoundaries()
    {
        Assert.NotEqual(RedisStorageCoordinationDriver.GetObjectPublicationLockName("ns", "ab", "c"), RedisStorageCoordinationDriver.GetObjectPublicationLockName("ns", "a", "bc"));
        Assert.NotEqual(RedisStorageCoordinationDriver.GetObjectPublicationLockName("ns", "b", "Key"), RedisStorageCoordinationDriver.GetObjectPublicationLockName("ns", "b", "key"));
        Assert.NotEqual(RedisStorageCoordinationDriver.GetObjectPublicationLockName("ns", "b", "key"), RedisStorageCoordinationDriver.GetObjectPublicationLockName("other", "b", "key"));
    }

    [RedisFact]
    public async Task LeaseRenewsAndReleaseAllowsAnotherReplica()
    {
        using var redis = await ConnectionMultiplexer.ConnectAsync(Environment.GetEnvironmentVariable("LAMINA_TEST_REDIS_CONNECTION_STRING")!);
        var settings = Options.Create(new RedisSettings { LockExpirySeconds = 1, AcquisitionTimeoutMs = 50, KeyPrefix = $"lamina-test:{Guid.NewGuid():N}" });
        var first = TestCoordination.Redis(redis, settings);
        var second = TestCoordination.Redis(redis, settings);
        var held = await first.AcquireObjectPublicationAsync("bucket", "key");
        try
        {
            await Task.Delay(TimeSpan.FromMilliseconds(1800));
            await Assert.ThrowsAsync<LockAcquisitionException>(() => second.AcquireObjectPublicationAsync("bucket", "key").AsTask());
        }
        finally { await held.DisposeAsync(); }
        await using var acquired = await second.AcquireObjectPublicationAsync("bucket", "key");
    }

    [RedisFact]
    public async Task ReplicasSerializeSameLogicalObjectAndRespectCancellation()
    {
        using var redis = await ConnectionMultiplexer.ConnectAsync(Environment.GetEnvironmentVariable("LAMINA_TEST_REDIS_CONNECTION_STRING")!);
        var settings = Options.Create(new RedisSettings { AcquisitionTimeoutMs = 100, KeyPrefix = $"lamina-test:{Guid.NewGuid():N}" });
        var first = TestCoordination.Redis(redis, settings);
        var second = TestCoordination.Redis(redis, settings);
        await using var held = await first.AcquireObjectPublicationAsync("bucket", "key");
        await Assert.ThrowsAsync<LockAcquisitionException>(() => second.AcquireObjectPublicationAsync("bucket", "key").AsTask());
        await using var other = await second.AcquireObjectPublicationAsync("bucket", "Key");
        using var cancelled = new CancellationTokenSource();
        cancelled.Cancel();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => second.AcquireObjectPublicationAsync("bucket", "key", cancelled.Token).AsTask());
    }
}
