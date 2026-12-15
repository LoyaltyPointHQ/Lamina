using Akka.Actor;
using Akka.Cluster.Tools.PublishSubscribe;
using Lamina.Storage.Core.Listing;

namespace Lamina.Coordination.Cluster.Listing;

/// <summary>Applies volume-wide invalidations published by any replica to this replica's index.</summary>
internal sealed class ListingInvalidationSubscriber : ReceiveActor
{
    internal const string Topic = "lamina-listing";

    public static Props Props(ClusterListingEngine engine) => Akka.Actor.Props.Create(() => new ListingInvalidationSubscriber(engine));

    public ListingInvalidationSubscriber(ClusterListingEngine engine)
    {
        DistributedPubSub.Get(Context.System).Mediator.Tell(new Subscribe(Topic, Self));
        Receive<SubscribeAck>(_ => { });
        Receive<InvalidateAllListings>(_ => engine.InvalidateAll(ListingIndexRemovalReason.DirectoryAlias));
    }
}
