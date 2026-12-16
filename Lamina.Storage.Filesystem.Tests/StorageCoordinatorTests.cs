using Lamina.Core.Models;
using Lamina.Storage.Core.Configuration;
using Lamina.Storage.Core.Coordination;
using Lamina.Storage.Core.Listing;
using Lamina.Storage.Filesystem.Configuration;
using Lamina.Storage.Filesystem.Coordination;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;
using StackExchange.Redis;

namespace Lamina.Storage.Filesystem.Tests;

[Collection("Redis")]
public sealed class StorageCoordinatorTests
{
    [Fact]
    public Task LocalCoordinatorObeysTheCommonContract() => VerifyContractAsync(TestCoordination.Local());

    [RedisFact]
    public async Task RedisCoordinatorObeysTheCommonContract()
    {
        using var redis = await ConnectionMultiplexer.ConnectAsync(
            Environment.GetEnvironmentVariable("LAMINA_TEST_REDIS_CONNECTION_STRING")!);
        var settings = Options.Create(new RedisSettings { KeyPrefix = "contract-" + Guid.NewGuid().ToString("N") });
        await VerifyContractAsync(TestCoordination.Redis(redis, settings));
    }

    [Fact]
    public async Task DriverWithoutIndexRejectsListWhileTheIndexIsEnabled()
    {
        var services = new ServiceCollection().AddStorageCoordinatorDriver<RecordingDriver>("Testing");
        await using var container = services.BuildServiceProvider();
        var key = services.ResolveStorageCoordinatorDriver("testing").Key;
        Assert.False(services.ResolveStorageCoordinatorDriver("testing").ProvidesListingIndex);
        var coordinator = new StorageCoordinator(() => container.GetRequiredKeyedService<IStorageCoordinationDriver>(key),
            new FilesystemScanCoordinator(Options.Create(new FilesystemScanSettings())), listingEnabled: true);
        await Assert.ThrowsAsync<InvalidOperationException>(() => coordinator.ListAsync("bucket", "bucket",
            new ListingQuery(BucketType.GeneralPurpose),
            (_, _, _, _) =>
            {
                Assert.Fail("A LIST must not be scanned without the index.");
                return default;
            },
            _ => true));
    }

    [Fact]
    public async Task DisabledIndexScansWithOnlyOneScanSlot()
    {
        var services = new ServiceCollection().AddStorageCoordinatorDriver<RecordingDriver>("Testing");
        Assert.Throws<InvalidOperationException>(() => services.AddStorageCoordinatorDriver<RecordingDriver>("TESTING"));
        Assert.Throws<InvalidOperationException>(() => services.ResolveStorageCoordinatorDriver("missing"));
        await using var container = services.BuildServiceProvider();
        var key = services.ResolveStorageCoordinatorDriver("testing").Key;
        var resolves = 0;
        var scans = new FilesystemScanCoordinator(Options.Create(new FilesystemScanSettings { MaxConcurrency = 1 }));
        var coordinator = new StorageCoordinator(() =>
        {
            resolves++;
            return container.GetRequiredKeyedService<IStorageCoordinationDriver>(key);
        }, scans, listingEnabled: false);

        Assert.False(coordinator.IsScanSaturated);
        Assert.Equal(0, resolves);
        var result = await coordinator.ListAsync("bucket", "bucket", new ListingQuery(BucketType.GeneralPurpose),
            (_, observer, _, _) =>
            {
                Assert.Null(observer);
                Assert.Equal(1, scans.ActiveScans);
                return (new ListingCandidates([new ListingEntry("key", false)], new ListingStatistics()), false);
            }, _ => throw new InvalidOperationException("Fallback should not probe cached entries."));
        Assert.Equal("key", Assert.Single(result.Entries).Name);
        Assert.Equal("fallback_disabled", result.Statistics.IndexOutcome);
        Assert.Equal(0, scans.ActiveScans);
        Assert.Equal(0, resolves); // The disabled index never needs the driver for LIST.
    }

    [Fact]
    public void RegistrationCannotBeShadowedByAnotherKeyedService()
    {
        var services = new ServiceCollection().AddStorageCoordinatorDriver<RecordingDriver>("Testing");
        services.AddKeyedSingleton<IStorageCoordinationDriver, RecordingDriver>("TESTING");
        Assert.Throws<InvalidOperationException>(() => services.ResolveStorageCoordinatorDriver("testing"));
    }

    [Fact]
    public async Task DefaultFallbackSharesTheCoordinatorsBoundedScanGate()
    {
        var coordinator = new StorageCoordinator(() => new RecordingDriver());
        var first = await coordinator.AcquireScanAsync();
        var second = await coordinator.AcquireScanAsync();
        var scanned = false;
        var list = coordinator.ListAsync("bucket", "bucket", new ListingQuery(BucketType.GeneralPurpose),
            (_, _, _, _) =>
            {
                scanned = true;
                return (new ListingCandidates([], new ListingStatistics()), false);
            }, _ => false);
        try
        {
            Assert.False(list.IsCompleted);
            Assert.False(scanned);
        }
        finally
        {
            second.Dispose();
            first.Dispose();
        }
        await list.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.True(scanned);
    }

    [Fact]
    public async Task FailedDriverCreationCanRetryAndReadinessDoesNotTriggerIt()
    {
        var attempts = 0;
        await using var driver = new InMemoryStorageCoordinationDriver();
        var coordinator = new StorageCoordinator(() => ++attempts == 1
            ? throw new IOException("temporarily unavailable")
            : driver);

        Assert.False(coordinator.IsScanSaturated);
        Assert.Equal(0, attempts);
        await Assert.ThrowsAsync<IOException>(() => coordinator.AcquireObjectPublicationAsync("bucket", "key").AsTask());
        await using (await coordinator.AcquireObjectPublicationAsync("bucket", "key")) { }
        await using (await coordinator.AcquireObjectPublicationAsync("bucket", "key")) { }
        Assert.Equal(2, attempts);
    }

    [Fact]
    public async Task PreCancelledLocalPublicationDoesNotTakeAnAvailableLease()
    {
        var coordinator = TestCoordination.Local();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
            coordinator.AcquireObjectPublicationAsync("bucket", "key", new CancellationToken(true)).AsTask());
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        await using var lease = await coordinator.AcquireObjectPublicationAsync("bucket", "key", timeout.Token);
    }

    [Fact]
    public async Task PublicationLockSerializesSameObjectButNotOtherObjects()
    {
        var coordinator = TestCoordination.Local();
        var first = await coordinator.AcquireObjectPublicationAsync("b", "k");
        var waiting = coordinator.AcquireObjectPublicationAsync("b", "k").AsTask();
        Assert.False(waiting.IsCompleted);
        await using var other = await coordinator.AcquireObjectPublicationAsync("b", "other");
        await first.DisposeAsync();
        await using var second = await waiting.WaitAsync(TimeSpan.FromSeconds(5));
    }

    private static async Task VerifyContractAsync(IStorageCoordinator coordinator)
    {
        var directory = Path.Combine(Path.GetTempPath(), "lamina-coordination-" + Guid.NewGuid().ToString("N"));
        var file = Path.Combine(directory, "metadata.json");
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        try
        {
            Assert.Null(await coordinator.ReadFileAsync(file, Task.FromResult));
            await coordinator.WriteFileAsync(file, "initial");
            var read = coordinator.ReadFileAsync(file, async content =>
            {
                entered.SetResult();
                await release.Task;
                return content;
            });
            await entered.Task.WaitAsync(TimeSpan.FromSeconds(5));
            try
            {
                using var cancelled = new CancellationTokenSource();
                var write = coordinator.UpdateFileAsync(file, _ => throw new InvalidOperationException("Callback must not run."),
                    cancelled.Token);
                await cancelled.CancelAsync();
                await Assert.ThrowsAnyAsync<OperationCanceledException>(() => write);
            }
            finally { release.TrySetResult(); }

            Assert.Equal("initial", await read);
            Assert.True(await coordinator.UpdateFileAsync(file, current => Task.FromResult<string?>(current + " updated")));
            Assert.Equal("initial updated", await coordinator.ReadFileAsync(file, Task.FromResult));
            Assert.True(await coordinator.DeleteFileAsync(file));
            Assert.False(await coordinator.DeleteFileAsync(file));
        }
        finally
        {
            if (Directory.Exists(directory)) Directory.Delete(directory, recursive: true);
        }
    }

    private sealed class RecordingDriver : IStorageCoordinationDriver
    {
        public ValueTask<IAsyncDisposable> AcquireAsync(CoordinationLock target, LockMode mode, CancellationToken ct) =>
            throw new InvalidOperationException("Listing should not acquire a lock.");
    }
}
