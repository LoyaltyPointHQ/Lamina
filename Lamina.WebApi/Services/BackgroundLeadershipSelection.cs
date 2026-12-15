namespace Lamina.WebApi.Services;

/// <summary>Which mechanism keeps background tasks to one replica: <c>BackgroundLeadership:Driver</c>.</summary>
public static class BackgroundLeadershipSelection
{
    public const string None = "None";
    public const string Storage = "Storage";
    public const string Cluster = "Cluster";
    public const string Kubernetes = "Kubernetes";

    /// <summary>
    /// Resolves <c>Auto</c> (the default): the replicas' cluster when it coordinates storage, otherwise
    /// a lease on the filesystem data, and no coordination for in-memory data (a single process).
    /// Rejects a choice the rest of the configuration cannot support.
    /// </summary>
    public static string Resolve(IConfiguration configuration)
    {
        var driver = configuration["BackgroundLeadership:Driver"] ?? "Auto";
        var cluster = string.Equals(configuration["StorageCoordinator:Driver"], Cluster, StringComparison.OrdinalIgnoreCase);
        var filesystem = string.Equals(configuration["StorageType"], "Filesystem", StringComparison.OrdinalIgnoreCase);
        return driver.ToUpperInvariant() switch
        {
            "AUTO" => cluster ? Cluster : filesystem ? Storage : None,
            "CLUSTER" => cluster ? Cluster
                : throw new InvalidOperationException("Configuration error: BackgroundLeadership:Driver=Cluster requires StorageCoordinator:Driver=Cluster."),
            "STORAGE" => filesystem ? Storage
                : throw new InvalidOperationException("Configuration error: BackgroundLeadership:Driver=Storage requires StorageType=Filesystem."),
            "KUBERNETES" => Kubernetes,
            "NONE" => None,
            _ => throw new InvalidOperationException(
                "Configuration error: BackgroundLeadership:Driver must be Auto, Cluster, Storage, Kubernetes or None.")
        };
    }
}
