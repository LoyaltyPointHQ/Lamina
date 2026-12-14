using System.Net;
using Lamina.Storage.Core.Abstract;
using Lamina.Storage.Core.Integrity;
using Lamina.Storage.Filesystem.Coordination;
using Lamina.Storage.InMemory;
using Lamina.Storage.Filesystem;
using Lamina.Storage.Filesystem.Configuration;
using Lamina.WebApi.Services;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Mvc.Testing;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using Microsoft.Extensions.Options;

namespace Lamina.WebApi.Tests;

public class StorageReadinessTests
{
    [Fact]
    public async Task FullHashQueue_DegradesReadiness_AndRecoversAfterDrain()
    {
        var hashes = new IntegrityHashCoordinator(new() { MaxConcurrency = 1, QueueCapacity = 1 });
        var health = new StorageReadinessHealthCheck(hashes, new StorageCoordinator(() => new InMemoryStorageCoordinationDriver()));
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var storage = new object();
        Task<(string ETag, Dictionary<string, string> Checksums)?> Read(string key) => hashes.RunAsync(
            storage, "bucket", key, 1, DateTime.UnixEpoch, "", async _ =>
            {
                await release.Task;
                return ("etag", new Dictionary<string, string>());
            }, CancellationToken.None);
        var first = Read("first");
        var second = Read("second");
        try
        {
            Assert.Equal(HealthStatus.Degraded, (await health.CheckHealthAsync(new())).Status);
        }
        finally
        {
            release.TrySetResult();
            await Task.WhenAll(first, second).WaitAsync(TimeSpan.FromSeconds(5));
        }
        Assert.Equal(HealthStatus.Healthy, (await health.CheckHealthAsync(new())).Status);
    }

    [Theory]
    [InlineData("StorageCoordinator:Scans:MaxConcurrency", "0")]
    [InlineData("StorageCoordinator:Scans:QueueCapacity", "0")]
    [InlineData("StorageCoordinator:Scans:MaxBackgroundConcurrency", "3")]
    [InlineData("IntegrityHashing:MaxConcurrency", "0")]
    [InlineData("IntegrityHashing:QueueCapacity", "0")]
    public void InvalidAdmissionSettings_FailStartup(string setting, string value)
    {
        using var factory = CreateFactory();
        using var host = factory.WithWebHostBuilder(builder => builder.ConfigureAppConfiguration((_, config) =>
            config.AddInMemoryCollection(new Dictionary<string, string?> { [setting] = value })));
        Assert.Throws<OptionsValidationException>(() => host.CreateClient());
    }

    [Fact]
    public async Task FullScanQueue_DegradesReadiness_AndRecoversAfterDrain()
    {
        var scans = new FilesystemScanCoordinator(Options.Create(new FilesystemScanSettings
        {
            MaxConcurrency = 1,
            QueueCapacity = 1
        }));
        await using var factory = CreateFactory();
        await using var host = factory.WithWebHostBuilder(builder => builder.ConfigureServices(services =>
        {
            services.RemoveAll<FilesystemScanCoordinator>();
            services.AddSingleton(scans);
        }));
        using var client = host.CreateClient();
        using var active = await scans.AcquireAsync();
        using var cancellation = new CancellationTokenSource();
        var waiting = scans.AcquireAsync(cancellation.Token).AsTask();
        try
        {
            using var ready = await client.GetAsync("/health/ready");
            Assert.Equal(HttpStatusCode.ServiceUnavailable, ready.StatusCode);
            using var live = await client.GetAsync("/health");
            Assert.Equal(HttpStatusCode.OK, live.StatusCode);
        }
        finally
        {
            cancellation.Cancel();
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => waiting);
        }
        using var recovered = await client.GetAsync("/health/ready");
        Assert.Equal(HttpStatusCode.OK, recovered.StatusCode);
    }

    [Theory]
    [InlineData(HealthStatus.Degraded)]
    [InlineData(HealthStatus.Unhealthy)]
    public async Task StorageDegradation_DoesNotFailLiveness_ButFailsReadiness(HealthStatus status)
    {
        await using var factory = CreateFactory();
        await using var host = factory.WithWebHostBuilder(builder => builder.ConfigureServices(services =>
            services.AddHealthChecks().AddCheck("test-storage", () => new HealthCheckResult(status), tags: ["ready"])));
        using var client = host.CreateClient();

        using var live = await client.GetAsync("/health");
        Assert.Equal(HttpStatusCode.OK, live.StatusCode);
        using var ready = await client.GetAsync("/health/ready");
        Assert.Equal(HttpStatusCode.ServiceUnavailable, ready.StatusCode);
    }

    [Fact]
    public async Task HealthyApplication_IsLiveAndReady_WithoutScanningStorage()
    {
        await using var factory = CreateFactory();
        using var client = factory.CreateClient();
        using var live = await client.GetAsync("/health");
        using var ready = await client.GetAsync("/health/ready");
        Assert.Equal(HttpStatusCode.OK, live.StatusCode);
        Assert.Equal(HttpStatusCode.OK, ready.StatusCode);
        Assert.Equal("Healthy", await ready.Content.ReadAsStringAsync());
    }

    [Fact]
    public async Task Readiness_DoesNotResolveDriverOrConnectRedis()
    {
        var resolved = 0;
        var coordinator = new StorageCoordinator(() =>
        {
            resolved++;
            throw new InvalidOperationException("The driver must remain lazy for readiness.");
        }, listingEnabled: true);
        var health = new StorageReadinessHealthCheck(new IntegrityHashCoordinator(new()), coordinator);
        Assert.Equal(HealthStatus.Healthy, (await health.CheckHealthAsync(new())).Status);
        Assert.Equal(0, resolved);
    }

    private static WebApplicationFactory<global::Program> CreateFactory() =>
        new WebApplicationFactory<global::Program>().WithWebHostBuilder(builder =>
        {
            builder.UseEnvironment("Test");
            builder.ConfigureAppConfiguration((_, configuration) =>
            {
                configuration.Sources.Clear();
                configuration.AddInMemoryCollection(new Dictionary<string, string?>
                {
                    ["StorageType"] = "InMemory",
                    ["MetadataStorageType"] = "InMemory",
                    ["Authentication:Enabled"] = "false",
                    ["StorageCoordinator:Driver"] = "InMemory",
                    ["AutoBucketCreation:Enabled"] = "false",
                    ["MultipartUploadCleanup:Enabled"] = "false",
                    ["MetadataCleanup:Enabled"] = "false",
                    ["TempFileCleanup:Enabled"] = "false",
                    ["LifecycleExpiration:Enabled"] = "false"
                });
            });
            builder.ConfigureServices(services =>
            {
                // Minimal-host service selection happens before ConfigureAppConfiguration.
                services.RemoveAll<IBucketDataStorage>();
                services.AddSingleton<IBucketDataStorage, InMemoryBucketDataStorage>();
                services.RemoveAll<IBucketMetadataStorage>();
                services.AddSingleton<IBucketMetadataStorage, InMemoryBucketMetadataStorage>();
                services.RemoveAll<IObjectDataStorage>();
                services.AddSingleton<IObjectDataStorage, InMemoryObjectDataStorage>();
                services.RemoveAll<IObjectMetadataStorage>();
                services.AddSingleton<IObjectMetadataStorage, InMemoryObjectMetadataStorage>();
                services.RemoveAll<IMultipartUploadDataStorage>();
                services.AddSingleton<IMultipartUploadDataStorage, InMemoryMultipartUploadDataStorage>();
                services.RemoveAll<IMultipartUploadMetadataStorage>();
                services.AddSingleton<IMultipartUploadMetadataStorage, InMemoryMultipartUploadMetadataStorage>();
            });
        });
}
