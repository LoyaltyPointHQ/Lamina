using System.Net;
using Akka.Actor;
using Akka.Cluster.Sharding;
using Akka.Cluster.Tools.PublishSubscribe;
using Akka.Configuration;
using Akka.Discovery.KubernetesApi;
using Akka.Management.Dsl;
using Akka.Management.Cluster.Bootstrap;
using Lamina.Coordination.Cluster.Listing;
using Lamina.Coordination.Cluster.Locks;

namespace Lamina.Coordination.Cluster;

/// <summary>
/// This replica's membership in the Lamina cluster: an actor system with the shard regions that hold
/// coordination state. No state is persisted; a cluster restarted from scratch starts empty.
/// </summary>
public sealed class ClusterNode : IAsyncDisposable
{
    internal const string LockTypeName = "lamina-lock";
    internal const string ListingTypeName = "lamina-listing";

    private readonly TaskCompletionSource _up = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private readonly TaskCompletionSource _ready = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private int _disposed;

    private ClusterNode(ActorSystem system, IActorRef lockRegion, IActorRef? listingRegion, ClusterCoordinationSettings settings)
    {
        System = system;
        LockRegion = lockRegion;
        ListingRegion = listingRegion;
        Settings = settings;
        Cluster = Akka.Cluster.Cluster.Get(system);
        Cluster.RegisterOnMemberUp(() =>
        {
            _up.TrySetResult();
            _ = WarmUpAsync();
        });
        system.WhenTerminated.ContinueWith(_ =>
        {
            var stopped = new InvalidOperationException("The cluster node stopped.");
            _up.TrySetException(stopped);
            _ready.TrySetException(stopped);
        }, TaskScheduler.Default);
    }

    public ActorSystem System { get; }
    internal IActorRef LockRegion { get; }
    /// <summary>Null when this cluster keeps no listing index.</summary>
    internal IActorRef? ListingRegion { get; }
    internal ClusterCoordinationSettings Settings { get; }
    public Akka.Cluster.Cluster Cluster { get; }
    public Address SelfAddress => Cluster.SelfAddress;
    /// <summary>Completes when this node is an Up member; faults if the node stops first.</summary>
    public Task WhenUp => _up.Task;
    /// <summary>Completes once locks can be granted without waiting for a shard's grace period.</summary>
    public Task WhenReady => _ready.Task;
    public bool IsReady => _ready.Task.IsCompletedSuccessfully && !System.WhenTerminated.IsCompleted;
    public bool IsUp => _up.Task.IsCompletedSuccessfully && !System.WhenTerminated.IsCompleted;
    /// <summary>Completes when the actor system terminates, including after this node was downed.</summary>
    public Task WhenTerminated => System.WhenTerminated;

    /// <param name="listing">This replica's share of the name index; null disables the cluster's listing index.</param>
    public static async Task<ClusterNode> StartAsync(ClusterCoordinationSettings settings, ClusterListingEngine? listing = null,
        CancellationToken cancellationToken = default)
    {
        settings.Validate();
        var system = ActorSystem.Create(settings.SystemName, BuildConfig(settings));
        try
        {
            var sharding = ClusterSharding.Get(system);
            var shardingSettings = ClusterShardingSettings.Create(system);
            var region = await sharding.StartAsync(LockTypeName, _ => LockEntity.Props(settings), shardingSettings,
                new LockMessageExtractor(settings.ShardCount), sharding.DefaultShardAllocationStrategy(shardingSettings),
                LockHandOff.Instance);
            IActorRef? listingRegion = null;
            if (listing != null)
            {
                listingRegion = await sharding.StartAsync(ListingTypeName, _ => BucketListingEntity.Props(listing, settings.ListingTimeout), shardingSettings,
                    new BucketMessageExtractor(settings.ShardCount), sharding.DefaultShardAllocationStrategy(shardingSettings),
                    BucketHandOff.Instance);
                system.ActorOf(ListingInvalidationSubscriber.Props(listing), "listing-invalidation");
            }
            var node = new ClusterNode(system, region, listingRegion, settings);
            cancellationToken.ThrowIfCancellationRequested();
            switch (settings.Discovery)
            {
                case ClusterDiscoveryMode.Kubernetes:
                    await AkkaManagement.Get(system).Start();
                    await ClusterBootstrap.Get(system).Start();
                    break;
                case ClusterDiscoveryMode.Config when settings.SeedNodes.Count > 0:
                    await node.Cluster.JoinSeedNodesAsync(settings.SeedNodes.Select(Address.Parse), cancellationToken);
                    break;
                case ClusterDiscoveryMode.Config:
                    // Without seeds this node forms a cluster of its own (a single replica).
                    await node.Cluster.JoinAsync(node.SelfAddress, cancellationToken);
                    break;
            }
            return node;
        }
        catch
        {
            await system.Terminate();
            throw;
        }
    }

    /// <summary>
    /// A lock shard starts with a grace period. Starting one entity of every shard at once (and again
    /// after each lease, so shards moved by a rebalance restart before traffic reaches them) runs those
    /// periods together, instead of making the first lock of each shard wait for its own.
    /// </summary>
    private async Task WarmUpAsync()
    {
        var extractor = new LockMessageExtractor(Settings.ShardCount);
        var touches = new Dictionary<string, TouchLock>(StringComparer.Ordinal);
        for (var i = 0; touches.Count < Settings.ShardCount && i < Settings.ShardCount * 1000; i++)
        {
            var touch = new TouchLock($"warm-up-{i}");
            touches.TryAdd(extractor.ShardId(touch.EntityId, touch), touch);
        }
        System.Scheduler.Advanced.ScheduleRepeatedly(Settings.Lease, Settings.Lease, () =>
        {
            foreach (var touch in touches.Values) LockRegion.Tell(touch);
        });
        try
        {
            await Task.WhenAll(touches.Values.Select(touch => LockRegion.Ask<LockTouched>(touch, TimeSpan.FromSeconds(30))));
        }
        catch (Exception ex) when (ex is AskTimeoutException or TaskCanceledException)
        {
            // Shards that did not answer start on first use; they are only slower to grant.
        }
        await Task.Delay(Settings.Grace);
        _ready.TrySetResult();
    }

    /// <summary>Asks every replica, including this one, to forget its whole listing index (best effort).</summary>
    internal void PublishInvalidateAllListings() =>
        DistributedPubSub.Get(System).Mediator.Tell(new Publish(ListingInvalidationSubscriber.Topic, InvalidateAllListings.Instance));

    /// <summary>Joins the cluster of <paramref name="address"/> (its own address forms a new cluster).</summary>
    public Task JoinAsync(Address address, CancellationToken cancellationToken = default) => Cluster.JoinAsync(address, cancellationToken);

    /// <summary>Leaves the cluster gracefully, handing off its shards, and stops the node.</summary>
    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0) return;
        await CoordinatedShutdown.Get(System).Run(CoordinatedShutdown.ClrExitReason.Instance);
    }

    internal static Config BuildConfig(ClusterCoordinationSettings settings)
    {
        var hostname = settings.Hostname ?? Environment.GetEnvironmentVariable("POD_IP") ?? Dns.GetHostName();
        var seeds = string.Join(", ", settings.SeedNodes.Select(Quote));
        var kubernetes = settings.Discovery == ClusterDiscoveryMode.Kubernetes
            ? $$"""
              akka.discovery {
                method = kubernetes-api
                kubernetes-api {
                  pod-label-selector = {{Quote(settings.KubernetesPodLabelSelector!)}}
                  {{(settings.KubernetesNamespace == null ? "" : "pod-namespace = " + Quote(settings.KubernetesNamespace))}}
                }
              }
              akka.management {
                http {
                  hostname = {{Quote(hostname)}}
                  port = {{settings.ManagementPort}}
                  bind-hostname = {{Quote(settings.BindHostname)}}
                }
                cluster.bootstrap {
                  contact-point-discovery {
                    service-name = {{Quote(settings.SystemName)}}
                    discovery-method = kubernetes-api
                    # Do not select by name: Kubernetes discovery uses substring matching, so
                    # "management-ui" could be chosen before "management". All replicas use
                    # the same ManagementPort via the fallback below, even without declared ports.
                    port-name = ""
                    required-contact-point-nr = {{settings.RequiredContactPoints}}
                  }
                  # Probing uses this setting itself (not akka.management.http.port) when discovery
                  # returns no port; left unset, contact points are probed on port 80.
                  contact-point.fallback-port = {{settings.ManagementPort}}
                }
              }
              """
            : string.Empty;
        var hocon = $$"""
            akka {
              loglevel = WARNING
              stdout-loglevel = WARNING
              actor.provider = cluster
              remote.dot-netty.tcp {
                hostname = {{Quote(settings.BindHostname)}}
                public-hostname = {{Quote(hostname)}}
                port = {{settings.Port}}
              }
              cluster {
                seed-nodes = [{{seeds}}]
                downing-provider-class = "Akka.Cluster.SBR.SplitBrainResolverProvider, Akka.Cluster"
                split-brain-resolver {
                  active-strategy = {{settings.SplitBrainStrategy}}
                  stable-after = {{settings.SplitBrainStableAfterSeconds}}s
                }
                sharding {
                  state-store-mode = ddata
                  remember-entities = off
                  # Lock entities passivate themselves once they hold and await nothing.
                  passivate-idle-entity-after = off
                  distributed-data.durable.keys = []
                }
                run-coordinated-shutdown-when-down = on
              }
              coordinated-shutdown {
                exit-clr = off
                run-by-clr-shutdown-hook = off
              }
            }
            {{kubernetes}}
            {{settings.ExtraConfig}}
            """;
        return ConfigurationFactory.ParseString(hocon)
            .WithFallback(ClusterSharding.DefaultConfig())
            .WithFallback(DistributedPubSub.DefaultConfig())
            .WithFallback(AkkaManagementProvider.DefaultConfiguration())
            .WithFallback(ClusterBootstrap.DefaultConfiguration())
            // Defines akka.discovery.kubernetes-api, including its `class`. The Kubernetes discovery injects
            // these defaults only once it exists, but Akka.Discovery needs `class` to create it.
            .WithFallback(KubernetesDiscovery.DefaultConfiguration());
    }

    private static string Quote(string value) => "\"" + value.Replace("\\", "\\\\").Replace("\"", "\\\"") + "\"";
}
