using Lamina.Storage.Core.Coordination;
using Microsoft.Extensions.Logging.Abstractions;
using Moq;

namespace Lamina.Storage.Core.Tests;

public sealed class BackgroundLeadershipTests
{
    [Fact]
    public async Task WithoutCoordinationEveryReplicaRunsTheCycle()
    {
        var ran = false;
        Assert.True(await ((IBackgroundLeadership?)null).RunIfLeaderAsync("task", _ => { ran = true; return Task.CompletedTask; },
            NullLogger.Instance, CancellationToken.None));
        Assert.True(ran);
    }

    [Fact]
    public async Task AReplicaWithoutLeadershipSkipsTheCycle()
    {
        var leadership = new Mock<IBackgroundLeadership>();
        leadership.Setup(x => x.TryAcquireAsync("task", It.IsAny<CancellationToken>())).ReturnsAsync((ILeadershipLease?)null);
        var ran = false;
        Assert.False(await leadership.Object.RunIfLeaderAsync("task", _ => { ran = true; return Task.CompletedTask; },
            NullLogger.Instance, CancellationToken.None));
        Assert.False(ran);
    }

    [Fact]
    public async Task LosingLeadershipCancelsTheCycleAndReleasesTheLease()
    {
        using var lost = new CancellationTokenSource();
        var lease = new Mock<ILeadershipLease>();
        lease.SetupGet(x => x.Lost).Returns(lost.Token);
        var leadership = new Mock<IBackgroundLeadership>();
        leadership.Setup(x => x.TryAcquireAsync("task", It.IsAny<CancellationToken>())).ReturnsAsync(lease.Object);

        var cycleToken = CancellationToken.None;
        var cycle = leadership.Object.RunIfLeaderAsync("task", async token =>
        {
            cycleToken = token;
            await Task.Delay(Timeout.Infinite, token);
        }, NullLogger.Instance, CancellationToken.None);
        await Task.Delay(100);
        await lost.CancelAsync();

        Assert.True(await cycle.WaitAsync(TimeSpan.FromSeconds(5)));
        Assert.True(cycleToken.IsCancellationRequested);
        lease.Verify(x => x.DisposeAsync(), Times.Once);
    }
}
