using System.Net;
using System.Xml.Linq;
using StackExchange.Redis;

namespace Lamina.WebApi.Tests;

public sealed class RedisCoordinatorIntegrationTests
{
    [IsolatedRedisFact]
    public async Task TwoHostsShareListingAndObservePublishAndDelete()
    {
        var root = Path.Combine(Path.GetTempPath(), "lamina-redis-coordinator-" + Guid.NewGuid().ToString("N"));
        var prefix = "lamina-http-test-" + Guid.NewGuid().ToString("N");
        var redisConnection = Environment.GetEnvironmentVariable("LAMINA_TEST_REDIS_CONNECTION_STRING")!;
        var settings = new Dictionary<string, string?>
        {
            ["StorageType"] = "Filesystem",
            ["MetadataStorageType"] = "Filesystem",
            ["FilesystemStorage:MetadataMode"] = "SeparateDirectory",
            ["FilesystemStorage:DataDirectory"] = Path.Combine(root, "data"),
            ["FilesystemStorage:MetadataDirectory"] = Path.Combine(root, "metadata"),
            ["StorageCoordinator:Driver"] = "Redis",
            ["StorageCoordinator:ListingIndex:Enabled"] = "true",
            ["StorageCoordinator:Drivers:Redis:ConnectionString"] = redisConnection,
            ["StorageCoordinator:Drivers:Redis:KeyPrefix"] = prefix,
            ["Authentication:Enabled"] = "false",
            ["AutoBucketCreation:Enabled"] = "false",
            ["MultipartUploadCleanup:Enabled"] = "false",
            ["MetadataCleanup:Enabled"] = "false",
            ["TempFileCleanup:Enabled"] = "false",
            ["LifecycleExpiration:Enabled"] = "false"
        };

        try
        {
            await using var first = new ConfiguredLaminaFactory(settings);
            await using var second = new ConfiguredLaminaFactory(settings);
            using var writer = first.CreateClient();
            using var reader = second.CreateClient();

            Assert.Equal(HttpStatusCode.OK, (await writer.PutAsync("/reports", null)).StatusCode);
            Assert.Empty(await Keys(reader)); // Publish an empty shared index on the second host.
            Assert.Equal(HttpStatusCode.OK, (await writer.PutAsync("/reports/report.txt", new StringContent("payload"))).StatusCode);
            Assert.Equal(["report.txt"], await Keys(reader));
            Assert.Equal(HttpStatusCode.NoContent, (await writer.DeleteAsync("/reports/report.txt")).StatusCode);
            Assert.Empty(await Keys(reader));
        }
        finally
        {
            try { await RemoveTestKeysAsync(redisConnection, prefix); }
            finally { if (Directory.Exists(root)) Directory.Delete(root, recursive: true); }
        }
    }

    private static async Task RemoveTestKeysAsync(string connectionString, string prefix)
    {
        try
        {
            using var redis = await ConnectionMultiplexer.ConnectAsync(connectionString);
            var server = redis.GetServer(redis.GetEndPoints(configuredOnly: true).Single());
            var keys = server.Keys(database: 0, pattern: prefix + ":lamina:*").ToArray();
            if (keys.Length > 0) await redis.GetDatabase(0).KeyDeleteAsync(keys);
        }
        catch (Exception exception) when (exception is RedisException or TimeoutException or InvalidOperationException)
        {
            // The test endpoint can contain credentials; do not include it or the original error in test output.
            throw new InvalidOperationException("Could not clean up the isolated Redis test namespace.");
        }
    }

    private static async Task<string[]> Keys(HttpClient client)
    {
        var response = await client.GetAsync("/reports?list-type=2");
        response.EnsureSuccessStatusCode();
        return XDocument.Parse(await response.Content.ReadAsStringAsync()).Descendants()
            .Where(element => element.Name.LocalName == "Key").Select(element => element.Value).ToArray();
    }

    private sealed class IsolatedRedisFactAttribute : FactAttribute
    {
        public IsolatedRedisFactAttribute()
        {
            if (string.IsNullOrWhiteSpace(Environment.GetEnvironmentVariable("LAMINA_TEST_REDIS_CONNECTION_STRING")))
                Skip = "Set LAMINA_TEST_REDIS_CONNECTION_STRING to an isolated test Redis instance.";
        }
    }
}
