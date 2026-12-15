using Microsoft.Extensions.Logging;

namespace Lamina.Storage.Core.Coordination;

/// <summary>Decides which replica runs a background task; at most one at a time when coordinated.</summary>
public interface IBackgroundLeadership
{
    /// <summary>Leadership of <paramref name="task"/> if it is available now, otherwise null. Never waits for it.</summary>
    ValueTask<ILeadershipLease?> TryAcquireAsync(string task, CancellationToken cancellationToken);
}

/// <summary>Renewed until disposed.</summary>
public interface ILeadershipLease : IAsyncDisposable
{
    /// <summary>Cancelled when the leadership is lost before the lease is disposed.</summary>
    CancellationToken Lost { get; }
}

/// <summary>Every replica runs every task (a single replica, or tasks that need no coordination).</summary>
public sealed class UncoordinatedLeadership : IBackgroundLeadership
{
    public static readonly UncoordinatedLeadership Instance = new();

    public ValueTask<ILeadershipLease?> TryAcquireAsync(string task, CancellationToken cancellationToken) =>
        ValueTask.FromResult<ILeadershipLease?>(Lease.Instance);

    private sealed class Lease : ILeadershipLease
    {
        public static readonly Lease Instance = new();
        public CancellationToken Lost => CancellationToken.None;
        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }
}

public static class BackgroundLeadershipExtensions
{
    /// <summary>
    /// Runs one cycle of <paramref name="task"/> if this replica leads it; the cycle is cancelled when the
    /// leadership is lost. Returns whether the cycle ran.
    /// </summary>
    public static async Task<bool> RunIfLeaderAsync(this IBackgroundLeadership? leadership, string task,
        Func<CancellationToken, Task> cycle, ILogger logger, CancellationToken cancellationToken)
    {
        await using var lease = await (leadership ?? UncoordinatedLeadership.Instance).TryAcquireAsync(task, cancellationToken);
        if (lease == null)
        {
            logger.LogDebug("Another replica leads background task {Task}; skipping this cycle", task);
            return false;
        }
        using var linked = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, lease.Lost);
        try
        {
            await cycle(linked.Token);
        }
        catch (OperationCanceledException) when (lease.Lost.IsCancellationRequested && !cancellationToken.IsCancellationRequested)
        {
            logger.LogWarning("Leadership of background task {Task} was lost; its cycle was stopped", task);
        }
        return true;
    }
}
