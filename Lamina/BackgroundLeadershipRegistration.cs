using k8s;
using k8s.LeaderElection.ResourceLock;
using Lamina.Coordination.Cluster;
using Lamina.Coordination.Cluster.Leadership;
using Lamina.Storage.Core.Coordination;
using Lamina.Storage.Filesystem.Coordination;
using Lamina.WebApi.Services;

namespace Lamina;

public static class BackgroundLeadershipRegistration
{
    private const string ServiceAccountNamespace = "/var/run/secrets/kubernetes.io/serviceaccount/namespace";

    /// <summary>Registers the <see cref="IBackgroundLeadership"/> chosen by <c>BackgroundLeadership:Driver</c>.</summary>
    public static string AddBackgroundLeadership(this IServiceCollection services, IConfiguration configuration)
    {
        var driver = BackgroundLeadershipSelection.Resolve(configuration);
        var lease = TimeSpan.FromSeconds(configuration.GetValue("BackgroundLeadership:LeaseSeconds", 60));
        if (lease < TimeSpan.FromSeconds(3))
            throw new InvalidOperationException("Configuration error: BackgroundLeadership:LeaseSeconds must be at least 3.");
        switch (driver)
        {
            case BackgroundLeadershipSelection.Storage:
                var data = configuration["FilesystemStorage:DataDirectory"]
                    ?? throw new InvalidOperationException("Configuration error: FilesystemStorage:DataDirectory is required.");
                services.AddSingleton<IBackgroundLeadership>(provider => new StorageBackgroundLeadership(
                    Path.Combine(data, StorageBackgroundLeadership.DirectoryName), lease,
                    logger: provider.GetRequiredService<ILogger<StorageBackgroundLeadership>>()));
                break;
            case BackgroundLeadershipSelection.Cluster:
                // Background services are created before the host starts the cluster node: resolve lazily.
                services.AddSingleton<IBackgroundLeadership>(provider => new ClusterBackgroundLeadership(() =>
                    (ClusterStorageCoordinationDriver)provider.GetRequiredKeyedService<IStorageCoordinationDriver>(
                        ClusterCoordinationRegistration.DriverName.ToUpperInvariant())));
                break;
            case BackgroundLeadershipSelection.Kubernetes:
                var prefix = configuration["BackgroundLeadership:Kubernetes:LeasePrefix"] ?? "lamina";
                services.AddSingleton<IBackgroundLeadership>(provider =>
                {
                    var client = new Lazy<IKubernetes>(() => new Kubernetes(KubernetesClientConfiguration.InClusterConfig()));
                    var ns = configuration["BackgroundLeadership:Kubernetes:Namespace"]
                        ?? (File.Exists(ServiceAccountNamespace) ? File.ReadAllText(ServiceAccountNamespace).Trim() : "default");
                    var identity = Environment.GetEnvironmentVariable("HOSTNAME") ?? Environment.MachineName;
                    return new KubernetesBackgroundLeadership(task => new LeaseLock(client.Value, ns, $"{prefix}-{task}", identity), lease,
                        logger: provider.GetRequiredService<ILogger<KubernetesBackgroundLeadership>>());
                });
                break;
            default:
                services.AddSingleton<IBackgroundLeadership>(UncoordinatedLeadership.Instance);
                break;
        }
        return driver;
    }
}
