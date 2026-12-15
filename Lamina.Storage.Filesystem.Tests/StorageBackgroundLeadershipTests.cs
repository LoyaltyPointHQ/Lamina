using Lamina.Storage.Core.Coordination;
using Lamina.Storage.Filesystem.Coordination;

namespace Lamina.Storage.Filesystem.Tests;

public sealed class StorageBackgroundLeadershipTests : IDisposable
{
    private readonly string _directory = Path.Combine(Path.GetTempPath(), $"lamina-leadership-{Guid.NewGuid():N}");

    private StorageBackgroundLeadership Replica(TimeSpan ttl, TimeSpan? renew = null) => new(_directory, ttl, renew);

    [Fact]
    public async Task OnlyOneReplicaLeadsATaskUntilItReleasesIt()
    {
        var first = Replica(TimeSpan.FromSeconds(30));
        var second = Replica(TimeSpan.FromSeconds(30));
        var lease = await first.TryAcquireAsync("cleanup", CancellationToken.None);
        Assert.NotNull(lease);
        Assert.Null(await second.TryAcquireAsync("cleanup", CancellationToken.None));
        await using (var other = await second.TryAcquireAsync("lifecycle", CancellationToken.None)) Assert.NotNull(other);

        await lease.DisposeAsync();
        await using var taken = await second.TryAcquireAsync("cleanup", CancellationToken.None);
        Assert.NotNull(taken);
    }

    [Fact]
    public async Task RenewalKeepsLeadershipBeyondTheTtl()
    {
        await using var lease = await Replica(TimeSpan.FromSeconds(1), TimeSpan.FromMilliseconds(200)).TryAcquireAsync("task", CancellationToken.None);
        Assert.NotNull(lease);
        await Task.Delay(TimeSpan.FromSeconds(2.5));
        Assert.Null(await Replica(TimeSpan.FromSeconds(1)).TryAcquireAsync("task", CancellationToken.None));
        Assert.False(lease.Lost.IsCancellationRequested);
    }

    [Fact]
    public async Task AnExpiredLeaseIsTakenOverAndItsHolderLearnsItLostLeadership()
    {
        // The holder stalls past its TTL before renewing.
        await using var stalled = await Replica(TimeSpan.FromSeconds(1), TimeSpan.FromSeconds(3)).TryAcquireAsync("task", CancellationToken.None);
        Assert.NotNull(stalled);
        await Task.Delay(TimeSpan.FromSeconds(1.5));

        await using var successor = await Replica(TimeSpan.FromSeconds(30)).TryAcquireAsync("task", CancellationToken.None);
        Assert.NotNull(successor);
        Assert.True(stalled.Lost.WaitHandle.WaitOne(TimeSpan.FromSeconds(5)));
        Assert.Empty(Directory.GetFiles(_directory, "*.stale-*"));
    }

    public void Dispose()
    {
        if (Directory.Exists(_directory)) Directory.Delete(_directory, recursive: true);
    }
}
