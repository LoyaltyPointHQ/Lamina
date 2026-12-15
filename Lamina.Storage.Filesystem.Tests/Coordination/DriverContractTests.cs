using Lamina.Storage.Core.Configuration;
using Lamina.Storage.Core.Coordination;
using Lamina.Storage.Filesystem.Coordination;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using StackExchange.Redis;

namespace Lamina.Storage.Filesystem.Tests;

public sealed class InMemoryDriverContractTests
{
    private readonly InMemoryStorageCoordinationDriver _driver = new();

    [Fact] public Task ExclusiveExcludesExclusive() => DriverContract.ExclusiveExcludesExclusive(_driver, _driver);
    [Fact] public Task SharedCoexistsWithShared() => DriverContract.SharedCoexistsWithShared(_driver, _driver);
    [Fact] public Task SharedAndExclusiveExcludeEachOther() => DriverContract.SharedAndExclusiveExcludeEachOther(_driver, _driver);
    [Fact] public Task DistinctLocksAreIndependent() => DriverContract.DistinctLocksAreIndependent(_driver, _driver);
    [Fact] public Task CancellationStopsAWaitingAcquisition() => DriverContract.CancellationStopsAWaitingAcquisition(_driver, _driver);
    [Fact] public Task DisposingTwiceReleasesOnce() => DriverContract.DisposingTwiceReleasesOnce(_driver, _driver);
}

[Collection("Redis")]
public sealed class RedisDriverContractTests
{
    [RedisFact] public Task ExclusiveExcludesExclusive() => RunAsync(DriverContract.ExclusiveExcludesExclusive);
    [RedisFact] public Task SharedCoexistsWithShared() => RunAsync(DriverContract.SharedCoexistsWithShared);
    [RedisFact] public Task SharedAndExclusiveExcludeEachOther() => RunAsync(DriverContract.SharedAndExclusiveExcludeEachOther);
    [RedisFact] public Task DistinctLocksAreIndependent() => RunAsync(DriverContract.DistinctLocksAreIndependent);
    [RedisFact] public Task CancellationStopsAWaitingAcquisition() => RunAsync(DriverContract.CancellationStopsAWaitingAcquisition);
    [RedisFact] public Task DisposingTwiceReleasesOnce() => RunAsync(DriverContract.DisposingTwiceReleasesOnce);
    [RedisFact] public Task TimeoutRaisesLockAcquisitionException() => RunAsync(DriverContract.TimeoutRaisesLockAcquisitionException, 100);

    private static async Task RunAsync(Func<IStorageCoordinationDriver, IStorageCoordinationDriver, Task> contract, int timeoutMs = 10_000)
    {
        var connection = Environment.GetEnvironmentVariable("LAMINA_TEST_REDIS_CONNECTION_STRING")!;
        using var left = await ConnectionMultiplexer.ConnectAsync(connection);
        using var right = await ConnectionMultiplexer.ConnectAsync(connection);
        var settings = Options.Create(new RedisSettings
        {
            AcquisitionTimeoutMs = timeoutMs, MinBusyWaitSleepTimeMs = 10, MaxBusyWaitSleepTimeMs = 50,
            KeyPrefix = $"lamina-test:{Guid.NewGuid():N}"
        });
        await contract(new RedisStorageCoordinationDriver(left, settings, NullLoggerFactory.Instance),
            new RedisStorageCoordinationDriver(right, settings, NullLoggerFactory.Instance));
    }
}
