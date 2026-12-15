using Akka.Cluster.Sharding;

namespace Lamina.Coordination.Cluster.Locks;

internal sealed class LockMessageExtractor(int shards) : HashCodeMessageExtractor(shards)
{
    public override string EntityId(object message) => message is ILockEnvelope envelope ? envelope.EntityId : null!;
}
