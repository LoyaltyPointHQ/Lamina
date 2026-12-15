using Lamina.Storage.Core.Coordination;

namespace Lamina.Coordination.Cluster.Locks;

/// <summary>Messages routed to the lock entity named by <see cref="EntityId"/>.</summary>
internal interface ILockEnvelope
{
    string EntityId { get; }
}

/// <summary>Waits at most <paramref name="WaitMs"/> in the entity's FIFO queue; 0 means try once.</summary>
internal sealed record AcquireLock(string EntityId, string Token, LockMode Mode, long WaitMs) : ILockEnvelope;

/// <summary>Extends a lease; during a shard's grace period it also reclaims one the entity does not know.</summary>
internal sealed record RenewLock(string EntityId, string Token, LockMode Mode) : ILockEnvelope;

/// <summary>Releases a lease or abandons a waiting request.</summary>
internal sealed record ReleaseLock(string EntityId, string Token) : ILockEnvelope;

/// <summary>Starts the entity (and so its shard's grace period) without affecting any lease.</summary>
internal sealed record TouchLock(string EntityId) : ILockEnvelope;

internal sealed record LockTouched(string EntityId);

internal sealed record LockGranted(string Token);

internal sealed record LockRejected(string Token);

internal sealed record LockRenewal(string Token, bool Held);

internal sealed record LockReleased(string Token);

/// <summary>Sent to entities when their shard leaves this node.</summary>
internal sealed record LockHandOff
{
    public static readonly LockHandOff Instance = new();
}
