using Lamina.Coordination.Cluster;
using Lamina.Coordination.Cluster.Listing;
using Lamina.Storage.Core.Abstract;
using Lamina.Storage.Filesystem;
using Lamina.Storage.Filesystem.Configuration;
using Lamina.Storage.Core.Coordination;
using Lamina.Storage.Filesystem.Coordination;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using Microsoft.Extensions.Options;

namespace Lamina;

/// <summary>Owns this replica's cluster membership when <c>StorageCoordinator:Driver</c> is <c>Cluster</c>.</summary>
public sealed class ClusterNodeHost(IOptions<ClusterCoordinationSettings> settings, IHostApplicationLifetime lifetime,
    IServiceProvider services, ILogger<ClusterNodeHost> logger) : IHostedService
{
    private readonly TaskCompletionSource<ClusterNode> _node = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private ClusterListingEngine? _listing;
    private volatile bool _stopping;

    /// <summary>Set before start when the cluster keeps the filesystem name index.</summary>
    internal bool ListingEnabled { get; set; }

    /// <summary>The started node; waits for the host to start it.</summary>
    public ClusterNode Node => _node.Task.GetAwaiter().GetResult();

    /// <summary>An Up member whose lock shards have passed their grace period.</summary>
    public bool IsReady => _node.Task.IsCompletedSuccessfully && _node.Task.Result.IsReady;

    public async Task StartAsync(CancellationToken cancellationToken)
    {
        try
        {
            // The data storage depends on the coordinator, which depends on this node: resolve it on first use.
            _listing = ListingEnabled
                ? new ClusterListingEngine(services.GetRequiredService<IOptions<FilesystemListingIndexSettings>>(),
                    services.GetRequiredService<FilesystemScanCoordinator>(),
                    () => (FilesystemObjectDataStorage)services.GetRequiredService<IObjectDataStorage>(),
                    services.GetRequiredService<ILogger<ClusterListingEngine>>(),
                    services.GetService<IOptions<FilesystemStorageSettings>>()?.Value)
                : null;
            var node = await ClusterNode.StartAsync(settings.Value, _listing, cancellationToken);
            _node.TrySetResult(node);
            _ = node.WhenTerminated.ContinueWith(_ =>
            {
                if (_stopping) return;
                // Downed by the split brain resolver or otherwise removed: locks can no longer be
                // coordinated. Stop, so that the orchestrator restarts this replica as a new member.
                logger.LogCritical("This replica left the Lamina cluster unexpectedly; stopping");
                lifetime.StopApplication();
            }, TaskScheduler.Default);
        }
        catch (Exception ex)
        {
            _node.TrySetException(ex);
            throw;
        }
    }

    public async Task StopAsync(CancellationToken cancellationToken)
    {
        _stopping = true;
        if (_node.Task.IsCompletedSuccessfully) await _node.Task.Result.DisposeAsync();
        if (_listing != null) await _listing.DisposeAsync();
    }
}

/// <summary>Not ready until this replica is an Up member of the cluster and can grant locks without delay.</summary>
public sealed class ClusterMembershipHealthCheck(ClusterNodeHost host) : IHealthCheck
{
    public Task<HealthCheckResult> CheckHealthAsync(HealthCheckContext context, CancellationToken cancellationToken = default) =>
        Task.FromResult(host.IsReady ? HealthCheckResult.Healthy() : HealthCheckResult.Unhealthy("Not a ready cluster member."));
}

public static class ClusterCoordinationRegistration
{
    public const string DriverName = "Cluster";

    /// <summary>Registers the <c>Cluster</c> driver; the node itself only starts when it is the selected driver.</summary>
    /// <param name="listingEnabled">Filesystem data with the listing index enabled: the cluster keeps the name index.</param>
    public static IServiceCollection AddClusterCoordination(this IServiceCollection services, IConfiguration configuration, bool selected,
        bool listingEnabled)
    {
        services.AddOptions<ClusterCoordinationSettings>()
            .Bind(configuration.GetSection(ClusterCoordinationSettings.SectionName))
            .Validate(value => { value.Validate(); return true; });
        services.AddSingleton(provider =>
        {
            var host = ActivatorUtilities.CreateInstance<ClusterNodeHost>(provider);
            host.ListingEnabled = listingEnabled;
            return host;
        });
        if (selected)
        {
            services.AddHostedService(provider => provider.GetRequiredService<ClusterNodeHost>());
            services.AddHealthChecks().AddCheck<ClusterMembershipHealthCheck>("cluster-membership", tags: ["ready"]);
        }
        services.AddStorageCoordinatorDriver<ClusterStorageCoordinationDriver>(DriverName, provider =>
        {
            var node = provider.GetRequiredService<ClusterNodeHost>().Node;
            return new ClusterStorageCoordinationDriver(node, provider.GetRequiredService<ILogger<ClusterStorageCoordinationDriver>>(),
                listingStrategy: listingEnabled
                    ? new ClusterListingStrategy(node, provider.GetRequiredService<FilesystemScanCoordinator>(),
                        provider.GetRequiredService<ILogger<ClusterListingStrategy>>())
                    : null);
        },
            validate: provider => provider.GetRequiredService<IOptions<ClusterCoordinationSettings>>().Value.Validate());
        return services;
    }
}
