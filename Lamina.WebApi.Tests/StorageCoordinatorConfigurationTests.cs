using System.Net;
using System.Net.Sockets;
using System.Text;
using Lamina.Storage.Core;
using Lamina.Core.Models;
using Lamina.Storage.Core.Abstract;
using Lamina.Storage.Core.Coordination;
using Lamina.Storage.Core.Listing;
using Lamina.Storage.Filesystem;
using Lamina.Storage.Filesystem.Coordination;
using Lamina.WebApi.Services;
using Microsoft.AspNetCore.Hosting;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;
using StackExchange.Redis;

namespace Lamina.WebApi.Tests;

public class StorageCoordinatorConfigurationTests
{
    [Theory]
    [InlineData(null, "InMemory")]
    [InlineData("Redis", "InMemory")]
    [InlineData("Redis", null)]
    public void LegacyLockManagerFailsEvenIfStorageCoordinatorIsSet(string? coordinator, string? legacyValue)
    {
        var settings = new Dictionary<string, string?> { ["LockManager"] = legacyValue };
        if (coordinator != null) settings["StorageCoordinator:Driver"] = coordinator;
        var error = Assert.Throws<InvalidOperationException>(() => Validate(settings));
        Assert.Contains("LockManager has been replaced by StorageCoordinator:Driver", error.Message);
    }

    [Fact]
    public void UnknownCoordinatorDoesNotSilentlySelectLocalLocks()
    {
        var services = new ServiceCollection();
        services.AddStorageCoordinatorDriver<StubDriver>("InMemory", _ => new StubDriver());
        var error = Assert.Throws<InvalidOperationException>(() => services.ResolveStorageCoordinatorDriver("Rdeis"));
        Assert.Contains("not registered", error.Message);
    }

    [Fact]
    public void DriverRegistryAcceptsExternalDriverAndRejectsDuplicateNamesIgnoringCase()
    {
        var services = new ServiceCollection();
        services.AddStorageCoordinatorDriver<StubDriver>("Custom", _ => new StubDriver());
        Assert.Equal("CUSTOM", services.ResolveStorageCoordinatorDriver("custom").Key);
        Assert.Throws<InvalidOperationException>(() => services.AddStorageCoordinatorDriver<StubDriver>("CUSTOM", _ => new StubDriver()));
    }

    [Fact]
    public async Task ExternalDriverIsResolvedLazilyByHostAndUsedForPublication()
    {
        var creations = 0;
        var settings = new Dictionary<string, string?>
        {
            ["StorageCoordinator:Driver"] = "Custom",
            ["StorageType"] = "InMemory",
            ["AutoBucketCreation:Enabled"] = "false",
            ["MultipartUploadCleanup:Enabled"] = "false",
            ["MetadataCleanup:Enabled"] = "false",
            ["LifecycleExpiration:Enabled"] = "false"
        };
        await using var factory = new ConfiguredLaminaFactory(settings);
        await using var host = factory.WithWebHostBuilder(builder => builder.ConfigureServices(services =>
            services.AddStorageCoordinatorDriver<StubDriver>("Custom", _ => { creations++; return new StubDriver(); })));
        using var client = host.CreateClient();
        Assert.Equal(HttpStatusCode.OK, (await client.GetAsync("/health/ready")).StatusCode);
        Assert.Equal(0, creations);
        var coordinator = host.Services.GetRequiredService<IStorageCoordinator>();
        await using (await coordinator.AcquireObjectPublicationAsync("bucket", "key")) { }
        Assert.Equal(1, creations);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task DriverWithoutListingIndexFailsStartupUnlessTheIndexIsDisabled(bool indexEnabled)
    {
        var root = Path.Combine(Path.GetTempPath(), "lamina-coordination-" + Guid.NewGuid().ToString("N"));
        try
        {
            var settings = new Dictionary<string, string?>
            {
                ["StorageCoordinator:Driver"] = "Custom",
                ["StorageCoordinator:ListingIndex:Enabled"] = indexEnabled.ToString(),
                ["StorageType"] = "Filesystem",
                ["FilesystemStorage:DataDirectory"] = Path.Combine(root, "data"),
                ["FilesystemStorage:MetadataDirectory"] = Path.Combine(root, "meta"),
                ["AutoBucketCreation:Enabled"] = "false",
                ["MultipartUploadCleanup:Enabled"] = "false",
                ["MetadataCleanup:Enabled"] = "false",
                ["TempFileCleanup:Enabled"] = "false",
                ["LifecycleExpiration:Enabled"] = "false"
            };
            var creations = 0;
            await using var factory = new ConfiguredLaminaFactory(settings);
            await using var host = factory.WithWebHostBuilder(builder => builder.ConfigureServices(services =>
                services.AddStorageCoordinatorDriver<StubDriver>("Custom", _ => { creations++; return new StubDriver(); })));
            if (indexEnabled)
            {
                // A LIST is never served without the index: refuse the configuration at startup.
                var error = Assert.Throws<InvalidOperationException>(() => host.CreateClient());
                Assert.Contains("StorageCoordinator:ListingIndex:Enabled", error.Message);
            }
            else
            {
                using var client = host.CreateClient();
                Assert.Equal(HttpStatusCode.OK, (await client.GetAsync("/health/ready")).StatusCode);
            }
            Assert.Equal(0, creations); // Validation does not construct the driver.
        }
        finally { if (Directory.Exists(root)) Directory.Delete(root, true); }
    }

    [Theory]
    [InlineData("localhost:6379,ssl=not-a-boolean")]
    [InlineData("ssl=true")]
    public async Task InvalidRedisConnectionStringFailsAtStartupWithoutEchoingItsValue(string invalid)
    {
        var settings = SharedSettings();
        settings["StorageCoordinator:Drivers:Redis:ConnectionString"] = invalid;
        await using var factory = new ConfiguredLaminaFactory(settings);
        var error = Assert.Throws<OptionsValidationException>(() => factory.CreateClient());
        Assert.Contains("ConnectionString is invalid", error.Message);
        Assert.DoesNotContain(invalid, error.Message);
    }

    [Theory]
    [InlineData("StorageCoordinator", "Redis")]
    [InlineData("Redis:KeyPrefix", "old")]
    [InlineData("ListingIndex:Enabled", "true")]
    [InlineData("FilesystemScans:MaxConcurrency", "2")]
    [InlineData("FilesystemListingReads:MaxConcurrency", "8")]
    [InlineData("StorageCoordinator:Drivers:Redis:ListingIndexSizeLimit", "536870912")]
    public void LegacySectionsAreRejectedRatherThanIgnored(string key, string value)
    {
        var settings = new Dictionary<string, string?> { ["StorageCoordinator:Driver"] = "InMemory", [key] = value };
        Assert.Throws<InvalidOperationException>(() => Validate(settings));
    }

    [Theory]
    [InlineData("{\"StorageCoordinator\":{}}")]
    [InlineData("{\"StorageCoordinator\":{\"Driver\":\"InMemory\"}}")]
    public void JsonCoordinatorObjectIsNotMistakenForLegacyScalar(string json)
    {
        using var stream = new MemoryStream(Encoding.UTF8.GetBytes(json));
        var config = new ConfigurationBuilder().AddJsonStream(stream).Build();
        ConfigurationValidator.ValidateConfiguration(config);
    }

    [Fact]
    public void EmptyCommandLineObjectParentWithChildrenIsNotLegacyScalar()
    {
        var config = new ConfigurationBuilder().AddCommandLine(
            ["--StorageCoordinator=", "--StorageCoordinator:Driver=InMemory"]).Build();
        ConfigurationValidator.ValidateConfiguration(config);
    }

    [Theory]
    [InlineData(null)]
    [InlineData("")]
    [InlineData("production:media")]
    public void SharedFilesystemIndexDoesNotRequireAPrefix(string? prefix)
    {
        var settings = SharedSettings();
        if (prefix != null) settings["StorageCoordinator:Drivers:Redis:KeyPrefix"] = prefix;
        Validate(settings);
    }

    [Theory]
    [InlineData("Redis:LockKeyPrefix")]
    [InlineData("Redis:StorageNamespace")]
    public void LegacyPrefixSettingsAreNotSilentlyIgnored(string key)
    {
        var settings = SharedSettings();
        settings[key] = "old";
        settings["StorageCoordinator:Drivers:Redis:KeyPrefix"] = "new";
        Assert.Contains("Redis has moved under StorageCoordinator", Assert.Throws<InvalidOperationException>(() => Validate(settings)).Message);
    }

    [Theory]
    [InlineData("data-v1", "metadata", "Filesystem", true)]
    [InlineData("data-v1", "data-v1-metadata", "Filesystem", true)]
    [InlineData("data-v1", "data-v1/meta", "Filesystem", false)]
    [InlineData("data-v1/data", "data-v1", "Filesystem", false)]
    [InlineData("data-v1", "data-v1/../data-v1", "Filesystem", false)]
    [InlineData("data-v1", "data-v1/meta", "Sql", false)]
    [InlineData("data-v1", "metadata", "Sql", true)]
    public void SeparateFilesystemMetadataMustNotOverlapSharedDataRoot(string data, string metadata, string metadataType, bool valid)
    {
        var settings = SharedSettings();
        settings["FilesystemStorage:DataDirectory"] = data;
        settings["FilesystemStorage:MetadataDirectory"] = metadata;
        settings["MetadataStorageType"] = metadataType;
        if (valid) Validate(settings);
        else Assert.Contains("requires disjoint", Assert.Throws<InvalidOperationException>(() => Validate(settings)).Message);
    }

    [Theory]
    [InlineData("TempFilePrefix", "")]
    [InlineData("TempFilePrefix", "parts/")]
    [InlineData("TempFilePrefix", "tmp?")]
    [InlineData("TempFilePrefix", "tmp*")]
    [InlineData("InlineMetadataDirectoryName", "")]
    [InlineData("InlineMetadataDirectoryName", ".")]
    [InlineData("InlineMetadataDirectoryName", "..")]
    [InlineData("InlineMetadataDirectoryName", "hidden/parts")]
    public void SharedIndexRequiresHiddenStagingAndInternalPaths(string option, string value)
    {
        var settings = SharedSettings();
        settings["FilesystemStorage:" + option] = value;
        Assert.Contains(option, Assert.Throws<InvalidOperationException>(() => Validate(settings)).Message);
    }

    [Theory]
    [InlineData("")]
    [InlineData("_multipart_uploads")]
    public void SharedIndexRejectsInternalMetadataDirectoryAlias(string child)
    {
        if (OperatingSystem.IsWindows()) return;
        var root = Path.Combine(Path.GetTempPath(), "lamina-coordination-" + Guid.NewGuid().ToString("N"));
        try
        {
            var target = Directory.CreateDirectory(Path.Combine(root, "visible"));
            var alias = Path.Combine(root, ".lamina-meta", child);
            Directory.CreateDirectory(Path.GetDirectoryName(alias)!);
            Directory.CreateSymbolicLink(alias, target.FullName);
            var settings = SharedSettings();
            settings["FilesystemStorage:DataDirectory"] = root;
            settings["FilesystemStorage:MetadataMode"] = "Inline";
            Assert.Contains("internal metadata tree", Assert.Throws<InvalidOperationException>(() => Validate(settings)).Message);
        }
        finally { if (Directory.Exists(root)) Directory.Delete(root, true); }
    }

    [Theory]
    [InlineData(true, null)]
    [InlineData(true, 3)]
    [InlineData(false, 3)]
    public async Task RedisCoordinatorUsesRedisLocksAndNeverCreatesLocalIndex(bool indexEnabled, int? database)
    {
        var root = Path.Combine(Path.GetTempPath(), "lamina-coordination-" + Guid.NewGuid().ToString("N"));
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        try
        {
            var settings = SharedSettings();
            settings["StorageCoordinator:ListingIndex:Enabled"] = indexEnabled.ToString();
            if (database.HasValue) settings["StorageCoordinator:Drivers:Redis:Database"] = database.Value.ToString();
            var redis = new ConfigurationOptions { AbortOnConnectFail = false, ConnectRetry = 0, ConnectTimeout = 100, DefaultDatabase = 5 };
            redis.EndPoints.Add((IPEndPoint)listener.LocalEndpoint);
            settings["StorageCoordinator:Drivers:Redis:ConnectionString"] = redis.ToString();
            settings["FilesystemStorage:DataDirectory"] = Path.Combine(root, "data");
            settings["FilesystemStorage:MetadataDirectory"] = Path.Combine(root, "meta");
            settings["MultipartUploadCleanup:Enabled"] = "false";
            settings["MetadataCleanup:Enabled"] = "false";
            settings["TempFileCleanup:Enabled"] = "false";
            settings["LifecycleExpiration:Enabled"] = "false";
            await using var factory = new ConfiguredLaminaFactory(settings);
            var coordinator = factory.Services.GetRequiredService<IStorageCoordinator>();
            Assert.IsType<StorageCoordinator>(coordinator);
            Assert.Same(coordinator, factory.Services.GetRequiredService<IStorageCoordinator>());
            Assert.Equal(database ?? 0, factory.Services.GetRequiredService<ConnectionMultiplexer>().GetDatabase().Database);
            var driver = factory.Services.GetRequiredKeyedService<IStorageCoordinationDriver>("REDIS");
            Assert.Equal(indexEnabled, driver.ListingStrategy?.RequiresMutationFence == true);

            var bucket = Path.Combine(root, "data", "reports");
            Directory.CreateDirectory(bucket);
            await File.WriteAllTextAsync(Path.Combine(bucket, "recent"), "payload");
            var data = factory.Services.GetRequiredService<IObjectDataStorage>();
            if (indexEnabled)
            {
                // Redis is unreachable: the shared index cannot serve the LIST, which is rejected
                // rather than scanned without building.
                await Assert.ThrowsAsync<StorageOverloadedException>(() =>
                    data.ListDataCandidatesAsync("reports", new ListingQuery(BucketType.GeneralPurpose)));
                return;
            }
            var page = await data.ListDataCandidatesAsync("reports", new ListingQuery(BucketType.GeneralPurpose));
            Assert.Equal(new ListingEntry("recent", false), Assert.Single(page.Entries));
        }
        finally { if (Directory.Exists(root)) Directory.Delete(root, true); }
    }

    private static Dictionary<string, string?> SharedSettings() => new()
    {
        ["StorageCoordinator:Driver"] = "Redis",
        ["StorageType"] = "Filesystem",
        ["FilesystemStorage:DataDirectory"] = "data",
        ["FilesystemStorage:MetadataDirectory"] = "metadata"
    };

    private static void Validate(Dictionary<string, string?> settings) =>
        ConfigurationValidator.ValidateConfiguration(new ConfigurationBuilder().AddInMemoryCollection(settings).Build(),
            settings.GetValueOrDefault("StorageCoordinator:Driver")?.Equals("Redis", StringComparison.OrdinalIgnoreCase) == true);

    private sealed class StubDriver : IStorageCoordinationDriver
    {
        public ValueTask<IAsyncDisposable> AcquireAsync(CoordinationLock target, LockMode mode, CancellationToken cancellationToken) =>
            ValueTask.FromResult<IAsyncDisposable>(NoopLease.Instance);
    }

    private sealed class NoopLease : IAsyncDisposable
    {
        internal static readonly NoopLease Instance = new();
        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }
}
