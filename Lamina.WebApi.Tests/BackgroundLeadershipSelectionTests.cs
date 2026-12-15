using Lamina.WebApi.Services;
using Microsoft.Extensions.Configuration;

namespace Lamina.WebApi.Tests;

public sealed class BackgroundLeadershipSelectionTests
{
    private static string Resolve(string? leadership, string? coordinator, string? storage)
    {
        var settings = new Dictionary<string, string?>
        {
            ["BackgroundLeadership:Driver"] = leadership,
            ["StorageCoordinator:Driver"] = coordinator,
            ["StorageType"] = storage
        };
        return BackgroundLeadershipSelection.Resolve(new ConfigurationBuilder().AddInMemoryCollection(settings).Build());
    }

    [Theory]
    [InlineData(null, "Cluster", "Filesystem", "Cluster")]
    [InlineData("Auto", "cluster", "InMemory", "Cluster")]
    [InlineData(null, "Redis", "Filesystem", "Storage")]
    [InlineData(null, null, "Filesystem", "Storage")]
    [InlineData(null, null, null, "None")]
    [InlineData("auto", "Redis", "InMemory", "None")]
    [InlineData("Kubernetes", null, null, "Kubernetes")]
    [InlineData("none", "Cluster", "Filesystem", "None")]
    [InlineData("Storage", "Cluster", "Filesystem", "Storage")]
    public void ResolvesTheLeadershipDriver(string? leadership, string? coordinator, string? storage, string expected) =>
        Assert.Equal(expected, Resolve(leadership, coordinator, storage));

    [Theory]
    [InlineData("Cluster", "Redis", "Filesystem", "StorageCoordinator:Driver=Cluster")]
    [InlineData("Storage", "InMemory", "InMemory", "StorageType=Filesystem")]
    [InlineData("Zookeeper", null, null, "Auto, Cluster, Storage, Kubernetes or None")]
    public void RejectsAnUnsupportedChoice(string leadership, string? coordinator, string? storage, string message)
    {
        var error = Assert.Throws<InvalidOperationException>(() => Resolve(leadership, coordinator, storage));
        Assert.Contains(message, error.Message);
    }
}
