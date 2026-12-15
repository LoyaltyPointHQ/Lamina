using System.Collections.Concurrent;
using System.Diagnostics;
using Akka.Actor;
using Akka.Cluster.Sharding;
using Lamina.Storage.Core.Coordination;

namespace Lamina.Coordination.Cluster.Locks;

/// <summary>
/// One named reader/writer lock: leases with a TTL renewed by their holders, granted in FIFO order.
/// Its state lives only in memory. When a shard starts on a node (first use, rebalance or after the
/// loss of its previous node) the shard's entities grant nothing for a grace period, during which
/// holders of the previous incarnation reclaim their leases by renewing them.
/// </summary>
internal sealed class LockEntity : ReceiveActor, IWithTimers
{
    private const string SweepTimer = "sweep";
    // Shard actors are the entities' parents; a new shard incarnation is a new actor (new UID).
    private static readonly ConcurrentDictionary<IActorRef, long> ShardIncarnations = new();

    private readonly TimeSpan _lease;
    private readonly TimeSpan _idle;
    private readonly long _graceUntil;
    private readonly Dictionary<string, Holder> _holders = new(StringComparer.Ordinal);
    private readonly LinkedList<Waiter> _queue = new();
    private long _lastActivity;

    public ITimerScheduler Timers { get; set; } = null!;

    public static Props Props(ClusterCoordinationSettings settings) =>
        Akka.Actor.Props.Create(() => new LockEntity(settings.Lease, settings.Grace, settings.Lease * 2));

    public LockEntity(TimeSpan lease, TimeSpan grace, TimeSpan idle)
    {
        _lease = lease;
        _idle = idle;
        var started = ShardIncarnations.GetOrAdd(Context.Parent, _ => Now);
        _graceUntil = started + Ticks(grace);
        _lastActivity = Now;

        Receive<AcquireLock>(Acquire);
        Receive<RenewLock>(Renew);
        Receive<ReleaseLock>(Release);
        Receive<Sweep>(_ => SweepExpired());
        Receive<TouchLock>(touch => Sender.Tell(new LockTouched(touch.EntityId)));
        Receive<LockHandOff>(_ =>
        {
            // The shard leaves this node: its next incarnation here must start a new grace period.
            ShardIncarnations.TryRemove(Context.Parent, out var _);
            Context.Stop(Self);
        });
    }

    protected override void PreStart() =>
        Timers.StartPeriodicTimer(SweepTimer, Sweep.Instance, TimeSpan.FromTicks(Math.Max(Ticks(_lease) / 10, TimeSpan.TicksPerMillisecond * 100)));

    private void Acquire(AcquireLock request)
    {
        Touch();
        if (_holders.ContainsKey(request.Token))
        {
            Sender.Tell(new LockGranted(request.Token));
            return;
        }
        for (var node = _queue.First; node != null; node = node.Next)
            if (node.Value.Token == request.Token)
            {
                node.Value = node.Value with { ReplyTo = Sender };
                return;
            }

        _queue.AddLast(new Waiter(request.Token, request.Mode, Sender, Now + request.WaitMs * TimeSpan.TicksPerMillisecond));
        Grant();
        // A try-once request is answered at once.
        if (request.WaitMs <= 0 && !_holders.ContainsKey(request.Token)) Reject(request.Token);
    }

    private void Renew(RenewLock request)
    {
        Touch();
        if (_holders.TryGetValue(request.Token, out var holder))
            _holders[request.Token] = holder with { Deadline = Now + Ticks(_lease) };
        else if (InGrace)
            _holders[request.Token] = new Holder(request.Mode, Now + Ticks(_lease));
        else
        {
            Sender.Tell(new LockRenewal(request.Token, false));
            return;
        }
        Sender.Tell(new LockRenewal(request.Token, true));
    }

    private void Release(ReleaseLock request)
    {
        Touch();
        if (!_holders.Remove(request.Token))
            for (var node = _queue.First; node != null; node = node.Next)
                if (node.Value.Token == request.Token)
                {
                    _queue.Remove(node);
                    break;
                }
        Sender.Tell(new LockReleased(request.Token));
        Grant();
    }

    private void SweepExpired()
    {
        var now = Now;
        foreach (var expired in _holders.Where(pair => pair.Value.Deadline <= now).Select(pair => pair.Key).ToList())
            _holders.Remove(expired);
        for (var node = _queue.First; node != null;)
        {
            var next = node.Next;
            if (node.Value.Deadline <= now)
            {
                _queue.Remove(node);
                node.Value.ReplyTo.Tell(new LockRejected(node.Value.Token));
            }
            node = next;
        }
        Grant();
        if (_holders.Count == 0 && _queue.Count == 0 && !InGrace && now - _lastActivity >= Ticks(_idle))
            Context.Parent.Tell(new Passivate(PoisonPill.Instance));
    }

    private void Grant()
    {
        if (InGrace) return;
        while (_queue.First is { } head)
        {
            var exclusiveHeld = _holders.Values.Any(holder => holder.Mode == LockMode.Exclusive);
            var grantable = head.Value.Mode == LockMode.Exclusive ? _holders.Count == 0 : !exclusiveHeld;
            if (!grantable) return;
            _queue.RemoveFirst();
            _holders[head.Value.Token] = new Holder(head.Value.Mode, Now + Ticks(_lease));
            head.Value.ReplyTo.Tell(new LockGranted(head.Value.Token));
        }
    }

    private void Reject(string token)
    {
        for (var node = _queue.First; node != null; node = node.Next)
            if (node.Value.Token == token)
            {
                _queue.Remove(node);
                node.Value.ReplyTo.Tell(new LockRejected(token));
                return;
            }
    }

    private bool InGrace => Now < _graceUntil;
    private void Touch() => _lastActivity = Now;
    private static long Now => Stopwatch.GetElapsedTime(0).Ticks;
    private static long Ticks(TimeSpan value) => value.Ticks;

    private sealed record Holder(LockMode Mode, long Deadline);

    private sealed record Waiter(string Token, LockMode Mode, IActorRef ReplyTo, long Deadline);

    private sealed class Sweep
    {
        public static readonly Sweep Instance = new();
    }
}
