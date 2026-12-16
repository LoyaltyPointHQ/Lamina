namespace Lamina.Coordination.Cluster;

public enum ClusterDiscoveryMode
{
    /// <summary>Static seed nodes (<see cref="ClusterCoordinationSettings.SeedNodes"/>); for development and fixed hosts.</summary>
    Config,
    /// <summary>Pods found through the Kubernetes API (Akka.Management Cluster Bootstrap); no external state.</summary>
    Kubernetes
}

/// <summary><c>StorageCoordinator:Drivers:Cluster</c>.</summary>
public sealed class ClusterCoordinationSettings
{
    public const string SectionName = "StorageCoordinator:Drivers:Cluster";

    /// <summary>Actor system name; every replica of one Lamina deployment must use the same one.</summary>
    public string SystemName { get; set; } = "lamina";
    public ClusterDiscoveryMode Discovery { get; set; } = ClusterDiscoveryMode.Config;
    /// <summary>Address advertised to the other replicas; defaults to <c>POD_IP</c>, then the host name.</summary>
    public string? Hostname { get; set; }
    public string BindHostname { get; set; } = "0.0.0.0";
    /// <summary>Remoting port; 0 selects a free port.</summary>
    public int Port { get; set; } = 4053;
    /// <summary>Seed node addresses (<c>akka.tcp://lamina@host:4053</c>) for <see cref="ClusterDiscoveryMode.Config"/>.</summary>
    public List<string> SeedNodes { get; set; } = [];
    public int ManagementPort { get; set; } = 8558;
    /// <summary>Label selector of this deployment's pods, e.g. <c>app.kubernetes.io/instance=lamina</c>.</summary>
    public string? KubernetesPodLabelSelector { get; set; }
    /// <summary>Defaults to the pod's own namespace.</summary>
    public string? KubernetesNamespace { get; set; }
    /// <summary>Contact points that must be discovered before a new cluster is formed.</summary>
    public int RequiredContactPoints { get; set; } = 2;
    /// <summary>A lease not renewed for this long is released; holders renew five times per lease.</summary>
    public int LockLeaseSeconds { get; set; } = 15;
    public int AcquisitionTimeoutMs { get; set; } = 30_000;
    public int ShardCount { get; set; } = 100;
    /// <summary>Longest wait for a listing served by the bucket's owner before the listing is rejected (SlowDown).</summary>
    public int ListingTimeoutSeconds { get; set; } = 300;
    /// <summary><c>keep-majority</c> (default) or <c>keep-oldest</c>.</summary>
    public string SplitBrainStrategy { get; set; } = "keep-majority";
    public int SplitBrainStableAfterSeconds { get; set; } = 20;

    /// <summary>Additional HOCON applied last (tests and advanced tuning).</summary>
    public string? ExtraConfig { get; set; }

    internal TimeSpan Lease => TimeSpan.FromSeconds(LockLeaseSeconds);
    internal TimeSpan RenewInterval => Lease / 5;
    /// <summary>A new shard incarnation only grants after every live holder had two chances to reclaim.</summary>
    internal TimeSpan Grace => RenewInterval * 2 + TimeSpan.FromMilliseconds(500);
    internal TimeSpan AcquisitionTimeout => TimeSpan.FromMilliseconds(AcquisitionTimeoutMs);
    internal TimeSpan ListingTimeout => TimeSpan.FromSeconds(ListingTimeoutSeconds);

    public void Validate()
    {
        if (string.IsNullOrWhiteSpace(SystemName) || SystemName.Any(c => !char.IsAsciiLetterOrDigit(c) && c != '-'))
            throw new ArgumentException($"{SectionName}:SystemName must be a nonempty name of letters, digits and '-'.");
        if (Port is < 0 or > 65535 || ManagementPort is < 0 or > 65535)
            throw new ArgumentException($"{SectionName}: ports must be within 0-65535.");
        if (LockLeaseSeconds < 3 || AcquisitionTimeoutMs <= 0 || ShardCount <= 0 || RequiredContactPoints <= 0
            || SplitBrainStableAfterSeconds <= 0 || ListingTimeoutSeconds <= 0)
            throw new ArgumentException($"{SectionName}: LockLeaseSeconds must be at least 3; timeouts, shard and contact point counts must be positive.");
        if (SplitBrainStrategy is not ("keep-majority" or "keep-oldest"))
            throw new ArgumentException($"{SectionName}:SplitBrainStrategy must be keep-majority or keep-oldest.");
        if (Discovery == ClusterDiscoveryMode.Kubernetes && string.IsNullOrWhiteSpace(KubernetesPodLabelSelector))
            throw new ArgumentException($"{SectionName}:KubernetesPodLabelSelector is required for Kubernetes discovery.");
    }
}
