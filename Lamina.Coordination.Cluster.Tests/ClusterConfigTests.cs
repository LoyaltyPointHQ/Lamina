using Akka.Discovery;

namespace Lamina.Coordination.Cluster.Tests;

/// <summary>
/// Cluster Bootstrap resolves its discovery method through <c>akka.discovery.&lt;method&gt;.class</c>; when the
/// Kubernetes discovery's own defaults are missing from the config, the node fails at startup with
/// "akka.discovery.kubernetes-api must contain field `class`".
/// </summary>
public sealed class ClusterConfigTests
{
    [Fact]
    public void KubernetesDiscoveryConfigNamesAServiceDiscoveryImplementation()
    {
        var config = ClusterNode.BuildConfig(new ClusterCoordinationSettings
        {
            Discovery = ClusterDiscoveryMode.Kubernetes,
            KubernetesPodLabelSelector = "app.kubernetes.io/instance=lamina",
            Hostname = "127.0.0.1"
        });

        var method = config.GetString("akka.management.cluster.bootstrap.contact-point-discovery.discovery-method");
        Assert.Equal("kubernetes-api", method);

        var className = config.GetString($"akka.discovery.{method}.class");
        Assert.False(string.IsNullOrWhiteSpace(className));

        var type = Type.GetType(className, throwOnError: true)!;
        Assert.True(typeof(ServiceDiscovery).IsAssignableFrom(type), $"{className} is not a {nameof(ServiceDiscovery)}");
    }

    [Fact]
    public void KubernetesDiscoveryKeepsThePodLabelSelector()
    {
        var config = ClusterNode.BuildConfig(new ClusterCoordinationSettings
        {
            Discovery = ClusterDiscoveryMode.Kubernetes,
            KubernetesPodLabelSelector = "app.kubernetes.io/instance=lamina",
            Hostname = "127.0.0.1"
        });

        Assert.Equal("app.kubernetes.io/instance=lamina", config.GetString("akka.discovery.kubernetes-api.pod-label-selector"));
    }
}
