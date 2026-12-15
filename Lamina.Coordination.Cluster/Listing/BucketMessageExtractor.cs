using Akka.Cluster.Sharding;

namespace Lamina.Coordination.Cluster.Listing;

internal sealed class BucketMessageExtractor(int shards) : HashCodeMessageExtractor(shards)
{
    public override string EntityId(object message) => message is IBucketEnvelope envelope ? envelope.EntityId : null!;

    /// <summary>Every spelling of a bucket shares one entity: on a case-insensitive volume they are one directory.</summary>
    public static string For(string bucket) => bucket.ToUpperInvariant();
}
