using System.Net;
using System.Net.Sockets;
using Microsoft.AspNetCore.Hosting;

namespace Lamina.WebApi.Tests;

[Collection("Prometheus contract")]
public class MonitoringPortTests
{
    [Fact]
    public async Task Hosted_listener_serves_metrics_separately_from_s3()
    {
        int port;
        using (var socket = new TcpListener(IPAddress.Loopback, 0))
        {
            socket.Start();
            port = ((IPEndPoint)socket.LocalEndpoint).Port;
        }

        await using var factory = new ConfiguredLaminaFactory(new Dictionary<string, string?>
        {
            ["StorageType"] = "InMemory",
            ["MetadataStorageType"] = "InMemory",
            ["StorageCoordinator:Driver"] = "InMemory",
            ["Authentication:Enabled"] = "false",
            ["AutoBucketCreation:Enabled"] = "false",
            ["MultipartUploadCleanup:Enabled"] = "false",
            ["MetadataCleanup:Enabled"] = "false",
            ["TempFileCleanup:Enabled"] = "false",
            ["LifecycleExpiration:Enabled"] = "false",
            ["Metrics:Enabled"] = "true",
            ["Metrics:Port"] = port.ToString(System.Globalization.CultureInfo.InvariantCulture)
        }).WithWebHostBuilder(builder => builder.UseEnvironment("Test"));
        using var s3 = factory.CreateClient();
        using var create = await s3.PutAsync("/metrics", content: null);
        Assert.Equal(HttpStatusCode.OK, create.StatusCode);
        using var bucketRequest = await s3.GetAsync("/metrics");
        Assert.Equal(HttpStatusCode.OK, bucketRequest.StatusCode);
        var bucketResponse = await bucketRequest.Content.ReadAsStringAsync();
        Assert.Contains("ListBucketResult", bucketResponse);
        Assert.DoesNotContain("lamina_build_info", bucketResponse);

        using var http = new HttpClient(new SocketsHttpHandler { UseProxy = false });
        var scrape = await http.GetStringAsync($"http://127.0.0.1:{port}/metrics");
        Assert.Contains("# TYPE lamina_build_info gauge", scrape);
        Assert.Contains("lamina_s3_requests_started_total{", scrape);
    }
}
