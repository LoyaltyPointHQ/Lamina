using System.Text;
using System.Xml;
using System.Reflection;
using System.Runtime.InteropServices;
using Lamina;
using Lamina.Core.Models;
using Lamina.Monitoring;
using Lamina.Storage.Core.Diagnostics;
using Lamina.Core.Streaming;
using Lamina.Storage.Core;
using Lamina.Storage.Core.Abstract;
using Lamina.Storage.Core.Configuration;
using Lamina.Storage.Core.Coordination;
using Lamina.Storage.Core.Integrity;
using Lamina.Storage.Filesystem;
using Lamina.Storage.Filesystem.Configuration;
using Lamina.Storage.Filesystem.Coordination;
using Lamina.Storage.Filesystem.Helpers;
using Lamina.Storage.InMemory;
using Lamina.Storage.Sql;
using Lamina.Storage.Sql.Configuration;
using Lamina.Storage.Sql.Context;
using Lamina.WebApi.Configuration;
using Lamina.WebApi.Extensions;
using Lamina.WebApi.Formatters;
using Lamina.WebApi.Middleware;
using Lamina.WebApi.Services;
using Lamina.WebApi.Streaming;
using Lamina.WebApi.Streaming.Chunked;
using Microsoft.AspNetCore.Diagnostics.HealthChecks;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Migrations;
using Microsoft.Extensions.Options;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using StackExchange.Redis;

var builder = WebApplication.CreateBuilder(args);

// Configure logging
builder.Logging.ClearProviders();
builder.Logging.AddSimpleConsole(options => options.IncludeScopes = true);
builder.Logging.AddDebug();

// Add services to the container.
builder.Services.AddControllers(options =>
{
    options.RespectBrowserAcceptHeader = true;

    // Remove default XML formatters
    options.OutputFormatters.RemoveType<Microsoft.AspNetCore.Mvc.Formatters.XmlSerializerOutputFormatter>();
    options.OutputFormatters.RemoveType<Microsoft.AspNetCore.Mvc.Formatters.XmlDataContractSerializerOutputFormatter>();

    // Add custom S3 XML formatter with UTF-8 encoding and clean namespace output
    var xmlWriterSettings = new XmlWriterSettings
    {
        Encoding = Encoding.UTF8,
        Indent = false,
        OmitXmlDeclaration = false
    };
    options.OutputFormatters.Add(new S3XmlOutputFormatter(xmlWriterSettings));
})
.AddXmlSerializerFormatters() // Still add input formatters for deserialization
.AddXmlDataContractSerializerFormatters();
builder.Services.AddOpenApi();

// Add health checks
builder.Services.AddHealthChecks().AddCheck<StorageReadinessHealthCheck>("storage-admission", tags: ["ready"]);

// Configure authentication
builder.Services.Configure<AuthenticationSettings>(
    builder.Configuration.GetSection("Authentication"));

// Configure auto bucket creation
builder.Services.Configure<AutoBucketCreationSettings>(
    builder.Configuration.GetSection("AutoBucketCreation"));

// Configure bucket defaults
builder.Services.Configure<BucketDefaultsSettings>(
    builder.Configuration.GetSection("BucketDefaults"));

// Configure multipart upload heartbeat (whitespace keep-alive during CompleteMultipartUpload)
builder.Services.Configure<MultipartHeartbeatOptions>(
    builder.Configuration.GetSection(MultipartHeartbeatOptions.SectionName));

// Register authentication service
builder.Services.AddSingleton<IAuthenticationService, AuthenticationService>();
builder.Services.AddSingleton<IStreamingAuthenticationService, StreamingAuthenticationService>();

// Add S3 authentication and authorization
builder.Services.AddS3Security();

// Register chunked data parser for streaming support
builder.Services.AddSingleton<IChunkedDataParser, ChunkedDataParser>();

// Register auto bucket creation service
builder.Services.AddScoped<IAutoBucketCreationService, AutoBucketCreationService>();

var storageType = builder.Configuration["StorageType"] ?? "InMemory";
var metadataStorageType = builder.Configuration["MetadataStorageType"] ?? storageType;
var usesFilesystemData = storageType.Equals("Filesystem", StringComparison.OrdinalIgnoreCase);
var usesFilesystemMetadata = metadataStorageType.Equals("Filesystem", StringComparison.OrdinalIgnoreCase);
var driverName = builder.Configuration["StorageCoordinator:Driver"] ?? "InMemory";
var listingEnabled = usesFilesystemData && builder.Configuration.GetValue("StorageCoordinator:ListingIndex:Enabled", true);

// Every driver is registered by name; resolving the selected driver remains lazy so
// readiness and local scan admission never open a Redis connection.
builder.Services.AddOptions<RedisSettings>()
    .Bind(builder.Configuration.GetSection("StorageCoordinator:Drivers:Redis"))
    .Validate(settings => { settings.Validate(); return true; });
builder.Services.AddSingleton<ConnectionMultiplexer>(provider =>
{
    var settings = provider.GetRequiredService<IOptions<RedisSettings>>().Value;
    var configuration = ConfigurationOptions.Parse(settings.ConnectionString);
    configuration.DefaultDatabase = settings.Database;
    if (listingEnabled)
    {
        configuration.AbortOnConnectFail = false;
        configuration.BacklogPolicy = BacklogPolicy.FailFast;
    }
    return ConnectionMultiplexer.Connect(configuration);
});
builder.Services.AddStorageCoordinatorDriver<InMemoryStorageCoordinationDriver>("InMemory", provider => listingEnabled
    ? InMemoryStorageCoordinationDriver.CreateIndexed(provider.GetRequiredService<IOptions<FilesystemListingIndexSettings>>(),
        provider.GetRequiredService<FilesystemScanCoordinator>(), provider.GetRequiredService<ILoggerFactory>(),
        provider.GetService<IOptions<FilesystemStorageSettings>>()?.Value)
    : new InMemoryStorageCoordinationDriver(), providesListingIndex: true);
builder.Services.AddStorageCoordinatorDriver<RedisStorageCoordinationDriver>("Redis", provider =>
{
    var connection = provider.GetRequiredService<ConnectionMultiplexer>();
    var options = provider.GetRequiredService<IOptions<RedisSettings>>();
    var loggerFactory = provider.GetRequiredService<ILoggerFactory>();
    return listingEnabled
        ? RedisStorageCoordinationDriver.CreateIndexed(connection, options, loggerFactory,
            provider.GetRequiredService<IOptions<FilesystemListingIndexSettings>>(), provider.GetRequiredService<FilesystemScanCoordinator>(),
            provider.GetService<IOptions<FilesystemStorageSettings>>()?.Value)
        : new RedisStorageCoordinationDriver(connection, options, loggerFactory);
}, requiresSharedListingValidation: true, providesListingIndex: true, validate: provider =>
{
    var redisSettings = provider.GetRequiredService<IOptions<RedisSettings>>().Value;
    try
    {
        if (ConfigurationOptions.Parse(redisSettings.ConnectionString).EndPoints.Count == 0)
            throw new FormatException("Redis requires at least one endpoint.");
    }
    catch (Exception ex) when (ex is ArgumentException or FormatException or RedisException)
    {
        // Never echo a connection string: it may contain credentials.
        throw new OptionsValidationException(nameof(RedisSettings), typeof(RedisSettings),
            ["StorageCoordinator:Drivers:Redis:ConnectionString is invalid."]);
    }
});
builder.Services.AddClusterCoordination(builder.Configuration,
    selected: driverName.Equals(ClusterCoordinationRegistration.DriverName, StringComparison.OrdinalIgnoreCase), listingEnabled);
var backgroundLeadership = builder.Services.AddBackgroundLeadership(builder.Configuration);
builder.Services.AddSingleton<IStorageCoordinator>(provider => new StorageCoordinator(
    () => provider.GetRequiredKeyedService<IStorageCoordinationDriver>(
        builder.Services.ResolveStorageCoordinatorDriver(driverName).Key),
    provider.GetService<FilesystemScanCoordinator>(), provider.GetService<FilesystemListingReadLimiter>(),
    // The bound options are authoritative (configuration sources added late, e.g. by hosts or
    // test factories, are visible there but not in the value read above).
    listingEnabled && provider.GetRequiredService<IOptions<FilesystemListingIndexSettings>>().Value.Enabled));

builder.Services.AddOptions<IntegrityPersistenceSettings>()
    .Bind(builder.Configuration.GetSection("IntegrityPersistence"))
    .Validate(settings => settings.Capacity > 0 && settings.Workers > 0,
        "IntegrityPersistence capacity and worker count must be positive.")
    .ValidateOnStart();
builder.Services.AddSingleton(provider => provider.GetRequiredService<IOptions<IntegrityPersistenceSettings>>().Value);
builder.Services.AddSingleton<IntegrityPersistenceQueue>();
builder.Services.AddHostedService<IntegrityPersistenceService>();
builder.Services.AddOptions<IntegrityHashingSettings>()
    .Bind(builder.Configuration.GetSection("IntegrityHashing"))
    .Validate(settings => settings.MaxConcurrency > 0 && settings.QueueCapacity > 0
        && (long)settings.MaxConcurrency + settings.QueueCapacity <= int.MaxValue,
        "IntegrityHashing concurrency and queue capacity must be positive and their sum must fit in Int32.")
    .ValidateOnStart();
builder.Services.AddSingleton(provider => provider.GetRequiredService<IOptions<IntegrityHashingSettings>>().Value);
builder.Services.AddSingleton<IntegrityHashCoordinator>();

// Configure metadata caching
builder.Services.Configure<MetadataCacheSettings>(
    builder.Configuration.GetSection("MetadataCache"));

var metadataCacheSettings = builder.Configuration.GetSection("MetadataCache").Get<MetadataCacheSettings>() ?? new MetadataCacheSettings();

// Add MemoryCache if caching is enabled
if (metadataCacheSettings.Enabled)
{
    builder.Services.AddMemoryCache(options =>
    {
        options.SizeLimit = metadataCacheSettings.SizeLimit;
    });
}

// Configure SQL metadata storage if needed
if (metadataStorageType.Equals("Sql", StringComparison.OrdinalIgnoreCase))
{
    // Configure SQL storage settings
    builder.Services.Configure<SqlStorageSettings>(
        builder.Configuration.GetSection("SqlStorage"));

    var sqlSettings = builder.Configuration.GetSection("SqlStorage").Get<SqlStorageSettings>() ?? new SqlStorageSettings();

    // Add DbContext based on provider
    builder.Services.AddDbContext<LaminaDbContext>(options =>
    {
        if (sqlSettings.Provider == DatabaseProvider.PostgreSQL)
        {
            options.UseNpgsql(sqlSettings.ConnectionString, npgsqlOptions =>
            {
                npgsqlOptions.CommandTimeout(sqlSettings.CommandTimeout);
                npgsqlOptions.MigrationsAssembly("Lamina.Storage.Sql");
                npgsqlOptions.MigrationsHistoryTable("__EFMigrationsHistory", "public");
            });
        }
        else // SQLite
        {
            options.UseSqlite(sqlSettings.ConnectionString, sqliteOptions =>
            {
                sqliteOptions.CommandTimeout(sqlSettings.CommandTimeout);
                sqliteOptions.MigrationsAssembly("Lamina.Storage.Sql");
            });
        }

        options.ReplaceService<IMigrationsAssembly, ProviderAwareMigrationsAssembly>();

        if (sqlSettings.EnableSensitiveDataLogging)
        {
            options.EnableSensitiveDataLogging();
        }

        if (sqlSettings.EnableDetailedErrors)
        {
            options.EnableDetailedErrors();
        }
    });
}

// Shared filesystem-only infrastructure. Needed whenever either the data side or the
// metadata side is filesystem-backed - the metadata stores (SeparateDirectory / Inline /
// Xattr) reuse FilesystemStorageSettings and NetworkFileSystemHelper even when the data
// backend is e.g. InMemory.
if (usesFilesystemData || usesFilesystemMetadata)
{
    builder.Services.Configure<FilesystemStorageSettings>(
        builder.Configuration.GetSection("FilesystemStorage"));
    builder.Services.AddSingleton<NetworkFileSystemHelper>();
    builder.Services.AddOptions<FilesystemListingReadSettings>()
        .Bind(builder.Configuration.GetSection("StorageCoordinator:ListingReads"))
        .Validate(settings => settings.MaxConcurrency > 0, "StorageCoordinator:ListingReads MaxConcurrency must be positive.")
        .ValidateOnStart();
    builder.Services.AddSingleton<FilesystemListingReadLimiter>();
    builder.Services.AddOptions<FilesystemScanSettings>()
        .Bind(builder.Configuration.GetSection("StorageCoordinator:Scans"))
        .Validate(settings => settings.MaxConcurrency > 0 && settings.QueueCapacity > 0
            && settings.MaxBackgroundConcurrency > 0 && settings.MaxBackgroundConcurrency <= settings.MaxConcurrency,
            "StorageCoordinator:Scans limits must be positive; background concurrency cannot exceed total concurrency.")
        .ValidateOnStart();
    builder.Services.AddSingleton<FilesystemScanCoordinator>();
}

// Register data storage services
if (usesFilesystemData)
{
    builder.Services.AddOptions<FilesystemListingIndexSettings>()
        .Bind(builder.Configuration.GetSection("StorageCoordinator:ListingIndex"))
        .Validate(settings => settings.AbsoluteExpirationSeconds > 0 && settings.SlidingExpirationSeconds > 0
            && settings.SizeLimit is > 0 and <= FilesystemListingIndexSettings.MaxSizeLimit && settings.MaxConcurrentBuilds > 0,
            "StorageCoordinator:ListingIndex expiration, size and concurrency limits must be positive; SizeLimit is at most 1 TiB.")
        .ValidateOnStart();
    // LinuxZeroCopyHelper is only needed by the data side (copy_file_range multipart fast path)
    builder.Services.AddSingleton<LinuxZeroCopyHelper>();

    builder.Services.AddSingleton<IBucketDataStorage, FilesystemBucketDataStorage>();
    builder.Services.AddSingleton<IObjectDataStorage, FilesystemObjectDataStorage>();
    builder.Services.AddSingleton<IMultipartUploadDataStorage, FilesystemMultipartUploadDataStorage>();
}
else
{
    builder.Services.AddSingleton<IObjectDataStorage, InMemoryObjectDataStorage>();
    builder.Services.AddSingleton<IBucketDataStorage, InMemoryBucketDataStorage>();
    builder.Services.AddSingleton<IMultipartUploadDataStorage, InMemoryMultipartUploadDataStorage>();
}

// Register metadata storage services as scoped (works with all storage types)
if (metadataStorageType.Equals("Sql", StringComparison.OrdinalIgnoreCase))
{
    // Register SQL metadata services (no caching needed - already optimized)
    builder.Services.AddScoped<IBucketMetadataStorage, SqlBucketMetadataStorage>();
    builder.Services.AddScoped<IObjectMetadataStorage, SqlObjectMetadataStorage>();
    builder.Services.AddScoped<IMultipartUploadMetadataStorage, SqlMultipartUploadMetadataStorage>();
}
else if (usesFilesystemMetadata)
{
    // Register filesystem metadata services based on metadata mode (caching is built-in)
    var metadataMode = builder.Configuration.GetValue<string>("FilesystemStorage:MetadataMode") ?? "Inline";
    if (metadataMode.Equals("Xattr", StringComparison.OrdinalIgnoreCase))
    {
        builder.Services.AddScoped<IBucketMetadataStorage, XattrBucketMetadataStorage>();
        builder.Services.AddScoped<IObjectMetadataStorage, XattrObjectMetadataStorage>();
    }
    else if (metadataMode.Equals("SeparateDirectory", StringComparison.OrdinalIgnoreCase))
    {
        builder.Services.AddScoped<IBucketMetadataStorage, FilesystemBucketMetadataStorage>();
        builder.Services.AddScoped<IObjectMetadataStorage, SeparateDirectoryObjectMetadataStorage>();
    }
    else
    {
        // Inline mode (default)
        builder.Services.AddScoped<IBucketMetadataStorage, FilesystemBucketMetadataStorage>();
        builder.Services.AddScoped<IObjectMetadataStorage, InlineObjectMetadataStorage>();
    }

    // Register filesystem multipart upload metadata service
    builder.Services.AddScoped<IMultipartUploadMetadataStorage, FilesystemMultipartUploadMetadataStorage>();
}
else
{
    // Register in-memory metadata services as singletons (state must persist across requests)
    builder.Services.AddSingleton<IBucketMetadataStorage, InMemoryBucketMetadataStorage>();
    builder.Services.AddSingleton<IObjectMetadataStorage, InMemoryObjectMetadataStorage>();
    builder.Services.AddSingleton<IMultipartUploadMetadataStorage, InMemoryMultipartUploadMetadataStorage>();
}

// Register content type detector
builder.Services.AddSingleton<IContentTypeDetector, FileExtensionContentTypeDetector>();

// Register facade services as scoped (works with all storage types)
builder.Services.AddScoped<IBucketStorageFacade, BucketStorageFacade>();
builder.Services.AddScoped<IObjectStorageFacade, ObjectStorageFacade>();
builder.Services.AddScoped<IMultipartUploadStorageFacade, MultipartUploadStorageFacade>();

var metricsEnabled = builder.Configuration.GetValue("Metrics:Enabled", false);
if (metricsEnabled)
{
    builder.Services.AddSingleton(TimeProvider.System);
    builder.Services.AddSingleton<LaminaMetricRegistry>();
    builder.Services.AddHostedService<MetricsEndpoint>();
}

// Register multipart upload cleanup service if enabled
var cleanupEnabled = builder.Configuration.GetValue<bool>("MultipartUploadCleanup:Enabled", true);
if (cleanupEnabled)
{
    builder.Services.AddHostedService<MultipartUploadCleanupService>();
}

// Register metadata cleanup service if enabled
var metadataCleanupEnabled = builder.Configuration.GetValue<bool>("MetadataCleanup:Enabled", true);
if (metadataCleanupEnabled)
{
    builder.Services.AddHostedService<MetadataCleanupService>();
}

// Register temp file cleanup service if enabled and using filesystem storage
var tempFileCleanupEnabled = builder.Configuration.GetValue<bool>("TempFileCleanup:Enabled", true);
if (tempFileCleanupEnabled && storageType.Equals("Filesystem", StringComparison.OrdinalIgnoreCase))
{
    builder.Services.AddHostedService<TempFileCleanupService>();
}

// Register lifecycle expiration service if enabled
var lifecycleExpirationEnabled = builder.Configuration.GetValue<bool>("LifecycleExpiration:Enabled", true);
if (lifecycleExpirationEnabled)
{
    builder.Services.AddHostedService<LifecycleExpirationService>();
}

var app = builder.Build();

// Validate the selected registration and its options without constructing a driver
// or connecting to Redis. Third-party registrations can opt into the same hook.
var selectedDriver = builder.Services.ResolveStorageCoordinatorDriver(driverName);
// A LIST is never served without the index (see IFilesystemListingStrategy): a driver that does
// not provide one cannot be selected while the index is enabled.
if (listingEnabled && !selectedDriver.ProvidesListingIndex)
    throw new InvalidOperationException(
        $"Configuration error: StorageCoordinator:Driver '{driverName}' does not provide a LIST index, but " +
        "StorageCoordinator:ListingIndex:Enabled is true. Select a driver with a listing index, or set " +
        "StorageCoordinator:ListingIndex:Enabled=false to list by scanning the filesystem.");
ConfigurationValidator.ValidateConfiguration(builder.Configuration, selectedDriver.RequiresSharedListingValidation);
selectedDriver.Validate?.Invoke(app.Services);

if (metricsEnabled)
{
    // Attach before startup storage work and before background workers start.
    _ = app.Services.GetRequiredService<LaminaMetricRegistry>();
    var scans = app.Services.GetRequiredService<IOptions<FilesystemScanSettings>>().Value;
    var hashing = app.Services.GetRequiredService<IOptions<IntegrityHashingSettings>>().Value;
    StorageMetrics.SetAdmissionLimits(usesFilesystemData || usesFilesystemMetadata ? scans.MaxConcurrency : 0,
        usesFilesystemData || usesFilesystemMetadata ? scans.QueueCapacity : 0,
        usesFilesystemData || usesFilesystemMetadata ? scans.MaxBackgroundConcurrency : 0,
        hashing.MaxConcurrency, hashing.QueueCapacity);
}

var assembly = typeof(Program).Assembly;
app.Logger.LogInformation("Starting Lamina {Version}, Git revision {GitRevision}, runtime {Runtime}",
    assembly.GetCustomAttribute<AssemblyInformationalVersionAttribute>()?.InformationalVersion ?? "unknown",
    assembly.GetCustomAttributes<AssemblyMetadataAttribute>().FirstOrDefault(a => a.Key == "GitCommit")?.Value ?? "unknown",
    RuntimeInformation.FrameworkDescription);
app.Logger.LogInformation("Storage coordination: {Driver}; background task leadership: {Leadership}", driverName, backgroundLeadership);

// Run database migrations if SQL metadata storage is enabled
if (metadataStorageType.Equals("Sql", StringComparison.OrdinalIgnoreCase))
{
    using (var scope = app.Services.CreateScope())
    {
        var sqlSettings = scope.ServiceProvider.GetRequiredService<IOptions<SqlStorageSettings>>().Value;
        if (sqlSettings.MigrateOnStartup)
        {
            try
            {
                var context = scope.ServiceProvider.GetRequiredService<LaminaDbContext>();
                await context.Database.MigrateAsync();
                app.Logger.LogInformation("Database migrations applied successfully");
            }
            catch (Exception ex)
            {
                app.Logger.LogError(ex, "Failed to apply database migrations");
                throw;
            }
        }
    }
}

// Create configured buckets on startup
using (var scope = app.Services.CreateScope())
{
    var autoBucketService = scope.ServiceProvider.GetRequiredService<IAutoBucketCreationService>();
    await autoBucketService.CreateConfiguredBucketsAsync();
}

// Configure the HTTP request pipeline.
if (app.Environment.IsDevelopment())
{
    app.MapOpenApi();
}

if (metricsEnabled)
{
    app.UseRouting();
    app.UseMiddleware<S3RequestMetricsMiddleware>();
}

// Add S3 response headers middleware (must be early in pipeline)
app.UseMiddleware<S3ResponseHeadersMiddleware>();
app.UseMiddleware<S3ExceptionHandlingMiddleware>();

// Add standard authentication and authorization middleware
app.UseAuthentication();
app.UseAuthorization();

app.MapControllers();

// Liveness deliberately excludes storage checks: a slow mount must not cause restart loops.
app.MapHealthChecks("/health", new HealthCheckOptions { Predicate = _ => false }).AllowAnonymous();
app.MapHealthChecks("/health/ready", new HealthCheckOptions
{
    Predicate = check => check.Tags.Contains("ready"),
    ResultStatusCodes =
    {
        [HealthStatus.Degraded] = StatusCodes.Status503ServiceUnavailable
    }
}).AllowAnonymous();

app.Run();

public partial class Program { }
