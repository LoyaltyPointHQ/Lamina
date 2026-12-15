using Akka.Actor;
using Lamina.Storage.Core.Listing;

namespace Lamina.Coordination.Cluster.Listing;

/// <summary>
/// Owner of one bucket's listings in the cluster. Its index lives in this node's <see cref="ClusterListingEngine"/>;
/// the entity serializes the bucket's changes and keeps the ones in progress, which listings probe.
/// </summary>
internal sealed class BucketListingEntity : ReceiveActor, IWithTimers
{
    private static readonly TimeSpan PendingLifetime = TimeSpan.FromMinutes(5);
    private readonly ClusterListingEngine _engine;
    private readonly Dictionary<string, (string Bucket, string Key, DateTime Deadline)> _pending = new(StringComparer.Ordinal);

    public ITimerScheduler Timers { get; set; } = null!;

    public static Props Props(ClusterListingEngine engine) => Akka.Actor.Props.Create(() => new BucketListingEntity(engine));

    public BucketListingEntity(ClusterListingEngine engine)
    {
        _engine = engine;
        Receive<ListBucket>(List);
        Receive<BeginBucketChange>(change =>
        {
            _pending[change.ChangeId] = (change.Bucket, change.Key, DateTime.UtcNow + PendingLifetime);
            Sender.Tell(new BucketChangeAck(change.ChangeId));
        });
        Receive<EndBucketChange>(change =>
        {
            _pending.Remove(change.ChangeId);
            _engine.Changed(change.Bucket, change.Key);
            Sender.Tell(new BucketChangeAck(change.ChangeId));
        });
        Receive<InvalidateBucketListing>(request =>
        {
            _engine.InvalidateBucket(request.Bucket, ListingIndexRemovalReason.ExplicitBucketReset);
            Sender.Tell(new BucketChangeAck(request.EntityId));
        });
        Receive<ExpirePending>(_ =>
        {
            var now = DateTime.UtcNow;
            foreach (var (id, change) in _pending.Where(pair => pair.Value.Deadline <= now).ToList())
            {
                // The writer never completed its change: apply what the filesystem shows now.
                _pending.Remove(id);
                _engine.Changed(change.Bucket, change.Key);
            }
        });
        Receive<BucketHandOff>(_ => Context.Stop(Self));
    }

    protected override void PreStart()
    {
        // A previous ownership of this bucket on this node may have left scopes that missed changes
        // applied by other owners since: start from the filesystem.
        _engine.InvalidateEverySpelling(Self.Path.Name);
        Timers.StartPeriodicTimer("expire", ExpirePending.Instance, TimeSpan.FromSeconds(30));
    }

    protected override void PostStop() => _engine.InvalidateEverySpelling(Self.Path.Name);

    private void List(ListBucket request)
    {
        var pending = _pending.Values.Select(change => (change.Bucket, change.Key)).ToList();
        var engine = _engine;
        Task.Run(async () =>
        {
            // Changes in progress may already be visible on the filesystem.
            foreach (var (bucket, key) in pending) engine.Changed(bucket, key);
            return (object)ListingReply.From(await engine.ListAsync(request.Bucket, request.Request.ToQuery(), CancellationToken.None));
        }).PipeTo(Sender, failure: error => new ListingFailed(error.Message, ClusterListingEngine.IsOverload(error)));
    }

    private sealed class ExpirePending
    {
        public static readonly ExpirePending Instance = new();
    }
}
