using System.Net;
using System.Net.Sockets;
using Lamina.Core.Models;
using Lamina.Storage.Core.Abstract;
using Lamina.Storage.Core.Integrity;
using Lamina.Storage.Core.Listing;
using Lamina.Storage.Filesystem;
using Lamina.Storage.Filesystem.Locking;
using Lamina.WebApi.Services;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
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
        if (coordinator != null) settings["StorageCoordinator"] = coordinator;
        var error = Assert.Throws<InvalidOperationException>(() => Validate(settings));
        Assert.Contains("LockManager has been replaced by StorageCoordinator", error.Message);
    }

    [Fact]
    public void UnknownCoordinatorDoesNotSilentlySelectLocalLocks()
    {
        var error = Assert.Throws<InvalidOperationException>(() => Validate(new()
        {
            ["StorageCoordinator"] = "Rdeis"
        }));
        Assert.Contains("StorageCoordinator must be", error.Message);
    }

    [Theory]
    [InlineData(null)]
    [InlineData("")]
    [InlineData("production:media")]
    public void SharedFilesystemIndexDoesNotRequireAPrefix(string? prefix)
    {
        var settings = SharedSettings();
        if (prefix != null) settings["Redis:KeyPrefix"] = prefix;
        Validate(settings);
    }

    [Theory]
    [InlineData("Redis:LockKeyPrefix")]
    [InlineData("Redis:StorageNamespace")]
    public void LegacyPrefixSettingsAreNotSilentlyIgnored(string key)
    {
        var settings = SharedSettings();
        settings[key] = "old";
        settings["Redis:KeyPrefix"] = "new";
        Assert.Contains("optional Redis:KeyPrefix", Assert.Throws<InvalidOperationException>(() => Validate(settings)).Message);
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
            settings["ListingIndex:Enabled"] = indexEnabled.ToString();
            if (database.HasValue) settings["Redis:Database"] = database.Value.ToString();
            var redis = new ConfigurationOptions { AbortOnConnectFail = false, ConnectRetry = 0, ConnectTimeout = 100, DefaultDatabase = 5 };
            redis.EndPoints.Add((IPEndPoint)listener.LocalEndpoint);
            settings["Redis:ConnectionString"] = redis.ToString();
            settings["FilesystemStorage:DataDirectory"] = Path.Combine(root, "data");
            settings["FilesystemStorage:MetadataDirectory"] = Path.Combine(root, "meta");
            settings["MultipartUploadCleanup:Enabled"] = "false";
            settings["MetadataCleanup:Enabled"] = "false";
            settings["TempFileCleanup:Enabled"] = "false";
            settings["LifecycleExpiration:Enabled"] = "false";
            await using var factory = new ConfiguredLaminaFactory(settings);
            var coordinator = factory.Services.GetRequiredService<IStorageCoordinator>();
            Assert.Equal(database ?? 0, factory.Services.GetRequiredService<ConnectionMultiplexer>().GetDatabase().Database);
            Assert.IsType<RedisLockManager>(coordinator.FileLocks);
            Assert.IsType<RedisObjectPublicationLock>(coordinator.PublicationLocks);
            Assert.Same(coordinator.FileLocks, factory.Services.GetRequiredService<IFileSystemLockManager>());
            Assert.Same(coordinator.PublicationLocks, factory.Services.GetRequiredService<IObjectPublicationLock>());
            Assert.Null(factory.Services.GetService<FilesystemListingIndex>());
            Assert.Null(coordinator.LocalListingIndex);
            var shared = factory.Services.GetService<ISharedFilesystemListingIndex>();
            Assert.Same(coordinator.SharedListingIndex, shared);
            Assert.Equal(indexEnabled, shared != null);

            var bucket = Path.Combine(root, "data", "reports");
            Directory.CreateDirectory(bucket);
            await File.WriteAllTextAsync(Path.Combine(bucket, "recent"), "payload");
            var data = factory.Services.GetRequiredService<IObjectDataStorage>();
            var page = await data.ListDataCandidatesAsync("reports", new ListingQuery(BucketType.GeneralPurpose));
            Assert.Equal(new ListingEntry("recent", false), Assert.Single(page.Entries));
        }
        finally { if (Directory.Exists(root)) Directory.Delete(root, true); }
    }

    private static Dictionary<string, string?> SharedSettings() => new()
    {
        ["StorageCoordinator"] = "Redis",
        ["StorageType"] = "Filesystem",
        ["FilesystemStorage:DataDirectory"] = "data",
        ["FilesystemStorage:MetadataDirectory"] = "metadata"
    };

    private static void Validate(Dictionary<string, string?> settings) =>
        ConfigurationValidator.ValidateConfiguration(new ConfigurationBuilder().AddInMemoryCollection(settings).Build());
}
