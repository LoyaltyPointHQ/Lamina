using System.Reflection;
using Akka.Discovery;
using Akka.Discovery.KubernetesApi;
using Akka.Management.Cluster.Bootstrap;
using k8s.Models;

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

    [Theory]
    [InlineData(8558)]
    [InlineData(8600)]
    public void KubernetesContactPointsUseTheSharedManagementPortRegardlessOfPodPortNames(int managementPort)
    {
        var config = ClusterNode.BuildConfig(new ClusterCoordinationSettings
        {
            Discovery = ClusterDiscoveryMode.Kubernetes,
            KubernetesPodLabelSelector = "app.kubernetes.io/instance=lamina",
            Hostname = "127.0.0.1",
            ManagementPort = managementPort
        });

        var discoverySettings = ClusterBootstrapSettings.ContactPointDiscoverySettings.Create(config);
        var contactPointSettings = ClusterBootstrapSettings.ContactPointSettings.Create(config);
        Assert.Null(discoverySettings.PortName);
        Assert.Equal(managementPort, contactPointSettings.FallbackPort);
        Assert.Equal(managementPort, config.GetInt("akka.management.http.port"));

        var pods = new V1PodList(new List<V1Pod>
        {
            new(
                metadata: new V1ObjectMeta(),
                spec: new V1PodSpec(new List<V1Container>
                {
                    new("lamina", ports: new List<V1ContainerPort>
                    {
                        new(managementPort + 1, name: "management-ui"),
                        new(managementPort, name: "management")
                    })
                }),
                status: new V1PodStatus(podIP: "10.0.0.1", phase: "Running")),
            new(
                metadata: new V1ObjectMeta(),
                spec: new V1PodSpec(new List<V1Container> { new("lamina") }),
                status: new V1PodStatus(podIP: "10.0.0.2", phase: "Running"))
        });

        // Exercise the same target selection as KubernetesApiServiceDiscovery.Lookup, whose helper is internal.
        var selectTargets = typeof(KubernetesApiServiceDiscovery).GetMethod("Targets", BindingFlags.NonPublic | BindingFlags.Static);
        Assert.NotNull(selectTargets);
        var targets = Assert.IsAssignableFrom<IEnumerable<ServiceDiscovery.ResolvedTarget>>(
            selectTargets.Invoke(null, new object?[] { pods, discoverySettings.PortName, "default", "cluster.local", true, null }));
        Assert.Collection(targets,
            target => { Assert.Equal("10.0.0.1", target.Host); Assert.Null(target.Port); },
            target => { Assert.Equal("10.0.0.2", target.Host); Assert.Null(target.Port); });
    }
}
