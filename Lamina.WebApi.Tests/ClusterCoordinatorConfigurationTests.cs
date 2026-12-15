using System.Net;
using System.Text;
using Lamina.Coordination.Cluster;
using Lamina.Core.Models;
using Lamina.Storage.Core.Abstract;
using Lamina.Storage.Core.Listing;
using Lamina.Storage.Core.Coordination;
using Microsoft.Extensions.DependencyInjection;

namespace Lamina.WebApi.Tests;

public sealed class ClusterCoordinatorConfigurationTests
{
    private static Dictionary<string, string?> Settings(string driver) => new()
    {
        ["StorageCoordinator:Driver"] = driver,
        ["StorageCoordinator:Drivers:Cluster:SystemName"] = $"lamina-{Guid.NewGuid():N}"[..20],
        ["StorageCoordinator:Drivers:Cluster:Hostname"] = "127.0.0.1",
        ["StorageCoordinator:Drivers:Cluster:BindHostname"] = "127.0.0.1",
        ["StorageCoordinator:Drivers:Cluster:Port"] = "0",
        ["StorageType"] = "InMemory",
        ["Authentication:Enabled"] = "false",
        ["AutoBucketCreation:Enabled"] = "false",
        ["MultipartUploadCleanup:Enabled"] = "false",
        ["MetadataCleanup:Enabled"] = "false",
        ["LifecycleExpiration:Enabled"] = "false"
    };

    [Fact]
    public async Task ASingleReplicaFormsItsOwnClusterAndServesRequestsWithItsLocks()
    {
        await using var factory = new ConfiguredLaminaFactory(Settings("Cluster"));
        using var client = factory.CreateClient();
        var deadline = DateTime.UtcNow.AddSeconds(30);
        while ((await client.GetAsync("/health/ready")).StatusCode != HttpStatusCode.OK)
        {
            Assert.True(DateTime.UtcNow < deadline, "The replica never became an Up cluster member.");
            await Task.Delay(200);
        }

        Assert.Equal(HttpStatusCode.OK, (await client.PutAsync("/cluster-bucket", null)).StatusCode);
        Assert.Equal(HttpStatusCode.OK, (await client.PutAsync("/cluster-bucket/key", new StringContent("payload", Encoding.UTF8))).StatusCode);
        Assert.Equal("payload", await client.GetStringAsync("/cluster-bucket/key"));

        var driver = factory.Services.GetRequiredKeyedService<IStorageCoordinationDriver>("CLUSTER");
        Assert.IsType<ClusterStorageCoordinationDriver>(driver);
    }

    [Fact]
    public async Task FilesystemListingsAreServedFromTheClusterIndex()
    {
        var root = Path.Combine(Path.GetTempPath(), $"lamina-cluster-app-{Guid.NewGuid():N}");
        try
        {
            var settings = Settings("Cluster");
            settings["StorageType"] = "Filesystem";
            settings["FilesystemStorage:DataDirectory"] = Path.Combine(root, "data");
            settings["FilesystemStorage:MetadataDirectory"] = Path.Combine(root, "metadata");
            await using var factory = new ConfiguredLaminaFactory(settings);
            using var client = factory.CreateClient();
            var deadline = DateTime.UtcNow.AddSeconds(30);
            while ((await client.GetAsync("/health/ready")).StatusCode != HttpStatusCode.OK)
            {
                Assert.True(DateTime.UtcNow < deadline, "The replica never became an Up cluster member.");
                await Task.Delay(200);
            }

            Assert.Equal(HttpStatusCode.OK, (await client.PutAsync("/listed", null)).StatusCode);
            var data = factory.Services.GetRequiredService<IObjectDataStorage>();
            var query = new ListingQuery(BucketType.GeneralPurpose, delimiter: "/");
            Assert.Empty((await data.ListDataCandidatesAsync("listed", query)).Entries);
            Assert.Equal(HttpStatusCode.OK, (await client.PutAsync("/listed/dir/key", new StringContent("payload", Encoding.UTF8))).StatusCode);

            var page = await data.ListDataCandidatesAsync("listed", query);
            Assert.Equal("hit", page.Statistics.IndexOutcome);
            Assert.Equal([new ListingEntry("dir/", true)], page.Entries);
        }
        finally { if (Directory.Exists(root)) Directory.Delete(root, recursive: true); }
    }

    [Fact]
    public async Task TheClusterNodeDoesNotStartForAnotherDriver()
    {
        await using var factory = new ConfiguredLaminaFactory(Settings("InMemory"));
        using var client = factory.CreateClient();
        Assert.Equal(HttpStatusCode.OK, (await client.GetAsync("/health/ready")).StatusCode);
        Assert.False(factory.Services.GetRequiredService<ClusterNodeHost>().IsReady);
    }
}
