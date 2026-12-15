using Lamina.Core.Models;
using Lamina.Storage.Core;
using Lamina.Storage.Core.Abstract;
using Lamina.Storage.Core.Configuration;
using Lamina.Storage.Core.Listing;
using Lamina.Storage.Filesystem.Configuration;
using Lamina.Storage.Filesystem.Helpers;
using Lamina.Storage.Filesystem.Coordination;
using Lamina.Storage.Core.Coordination;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using Moq;
using StackExchange.Redis;

namespace Lamina.Storage.Filesystem.Tests;

public sealed class SharedFilesystemListingMutationTests : IDisposable
{
    private readonly string _root = Path.Combine(Path.GetTempPath(), $"lamina-fences-{Guid.NewGuid():N}");

    [Fact]
    public async Task DirectoryCreationPublicationAndDeleteAreGuardedButStreamingIsNot()
    {
        var target = Path.Combine(_root, "bucket", "logs", "object");
        var events = new List<(string Bucket, bool VolumeWide, bool Published, bool ParentExists)>();
        var index = new TestSharedIndex
        {
            OnBegin = Record,
            OnEnd = Record
        };
        var storage = CreateObjectStorage(index);

        await using (var write = await storage.BeginWriteAsync("bucket", "logs/object"))
        {
            // Creating the staging directory is an incremental change of that directory,
            // not a volume-wide invalidation.
            Assert.Equal([("bucket", false, false, false), ("bucket", false, false, true)], events);
            Assert.Equal(0, index.Active);
            events.Clear();

            await write.Stream.WriteAsync("payload"u8.ToArray());
            using var prepared = await write.SealAsync();
            await storage.CommitPreparedDataAsync(prepared);
        }
        Assert.Equal([("bucket", false, false, true), ("bucket", false, true, true)], events);
        events.Clear();

        Assert.True(await storage.DeleteDataAsync("bucket", "logs/object"));
        Assert.Equal([("bucket", false, true, true), ("bucket", false, false, false)], events);
        Assert.Equal(["logs/", "logs/object", "logs/object"], index.Changes);

        void Record(string bucket, bool volumeWide) =>
            events.Add((bucket, volumeWide, File.Exists(target), Directory.Exists(Path.GetDirectoryName(target))));
    }

    [Fact]
    public async Task UnavailableFencePreventsObjectAndBucketMutations()
    {
        var index = new TestSharedIndex();
        var objects = CreateObjectStorage(index);
        await using var write = await objects.BeginWriteAsync("bucket", "object");
        using var prepared = await write.SealAsync();
        index.Reject = true;

        await Assert.ThrowsAsync<StorageOverloadedException>(() => objects.CommitPreparedDataAsync(prepared));
        Assert.False(File.Exists(Path.Combine(_root, "bucket", "object")));
        Assert.True(File.Exists(prepared.Tag));
        await Assert.ThrowsAsync<StorageOverloadedException>(() => objects.BeginWriteAsync("other", "logs/object"));
        Assert.False(Directory.Exists(Path.Combine(_root, "other")));

        var settings = Settings();
        var buckets = new FilesystemBucketDataStorage(settings, Network(settings),
            NullLogger<FilesystemBucketDataStorage>.Instance, TestCoordination.Shared(index));
        await Assert.ThrowsAsync<StorageOverloadedException>(() => buckets.CreateBucketAsync("other"));
        await Assert.ThrowsAsync<StorageOverloadedException>(() => buckets.DeleteBucketAsync("bucket", force: true));
        Assert.True(Directory.Exists(Path.Combine(_root, "bucket")));
    }

    [Fact]
    public async Task EnsureExistingOrPruneMissingDirectoryDoesNotNeedAFence()
    {
        var index = new TestSharedIndex { Reject = true };
        var coordinator = TestCoordination.Shared(index);
        var bucket = Path.Combine(_root, "bucket");
        Directory.CreateDirectory(bucket);
        await using var ensure = await coordinator.BeginMutationAsync(new("bucket", bucket, Path: bucket),
            intent: FilesystemMutationIntent.EnsureDirectory);
        await using var prune = await coordinator.BeginMutationAsync(new("bucket", bucket, Path: Path.Combine(bucket, "missing", "sidecar")),
            intent: FilesystemMutationIntent.PruneExistingDirectory);
        Assert.False(ensure.ShouldRun);
        Assert.False(prune.ShouldRun);
        Assert.Equal(0, index.Active);
    }

    [Fact]
    public async Task SeparateMetadataWritesUpdatesAndDeletesDoNotFenceTheDataIndex()
    {
        var index = new TestSharedIndex { Reject = true };
        var coordinator = TestCoordination.Shared(index);
        var settings = Options.Create(new FilesystemStorageSettings
        {
            DataDirectory = Path.Combine(_root, "data"),
            MetadataDirectory = Path.Combine(_root, "metadata"),
            MetadataMode = MetadataStorageMode.SeparateDirectory
        });
        var bucketStorage = new Mock<IBucketStorageFacade>();
        bucketStorage.Setup(x => x.BucketExistsAsync("bucket", It.IsAny<CancellationToken>())).ReturnsAsync(true);
        var data = new Mock<IObjectDataStorage>();
        data.Setup(x => x.DataExistsAsync("bucket", "logs/object", It.IsAny<CancellationToken>())).ReturnsAsync(true);
        var metadata = new SeparateDirectoryObjectMetadataStorage(settings, Options.Create(new MetadataCacheSettings()),
            bucketStorage.Object, data.Object, coordinator, Network(settings), NullLogger<SeparateDirectoryObjectMetadataStorage>.Instance);

        Assert.NotNull(await metadata.StoreMetadataAsync("bucket", "logs/object", "etag", 1));
        Assert.True(await metadata.SetObjectTagsAsync("bucket", "logs/object", new() { ["example"] = "value" }));
        Assert.True(await metadata.DeleteMetadataAsync("bucket", "logs/object"));
        Assert.Equal(0, index.Active);
    }

    [Fact]
    public async Task InlineMetadataCanCreateAndPruneVisibleParentsOnlyUnderTheFence()
    {
        var parent = Path.Combine(_root, "bucket", "logs");
        var events = new List<bool>();
        var index = new TestSharedIndex
        {
            OnBegin = (_, _) => events.Add(Directory.Exists(parent)),
            OnEnd = (_, _) => events.Add(Directory.Exists(parent))
        };
        var data = CreateObjectStorage(index);
        Directory.CreateDirectory(Path.Combine(_root, "bucket"));
        var bucketStorage = new Mock<IBucketStorageFacade>();
        bucketStorage.Setup(x => x.BucketExistsAsync("bucket", It.IsAny<CancellationToken>())).ReturnsAsync(true);
        var settings = Settings();
        var metadata = new InlineObjectMetadataStorage(settings, Options.Create(new MetadataCacheSettings()),
            bucketStorage.Object, data, TestCoordination.Shared(index), Network(settings),
            NullLogger<InlineObjectMetadataStorage>.Instance);

        Assert.NotNull(await metadata.StoreMetadataAsync("bucket", "logs/object", "etag", 1));
        Assert.Equal([false, true], events);
        events.Clear();

        Assert.True(await metadata.DeleteMetadataAsync("bucket", "logs/object"));
        Assert.Equal([true, false], events);
    }

    [RedisFact]
    public async Task InlineRedisWritesUsingAnExistingParentNeverRecreateItOutsideAVolumeFence()
    {
        using var redis = await ConnectionMultiplexer.ConnectAsync(
            Environment.GetEnvironmentVariable("LAMINA_TEST_REDIS_CONNECTION_STRING")!);
        var parent = Path.Combine(_root, "bucket", "logs", ".lamina-meta");
        var index = new TestSharedIndex
        {
            OnBegin = (_, volumeWide) =>
            {
                Assert.False(volumeWide);
                Directory.Delete(parent);
            }
        };
        var driver = new RedisStorageCoordinationDriver(redis, Options.Create(new RedisSettings
        {
            KeyPrefix = $"lamina-test:{Guid.NewGuid():N}"
        }), NullLoggerFactory.Instance, index);
        var locks = new StorageCoordinator(() => driver, listingEnabled: true);
        var data = CreateObjectStorage(index);
        Directory.CreateDirectory(parent);
        await File.WriteAllTextAsync(Path.Combine(_root, "bucket", "logs", "object"), "");
        var bucketStorage = new Mock<IBucketStorageFacade>();
        bucketStorage.Setup(x => x.BucketExistsAsync("bucket", It.IsAny<CancellationToken>())).ReturnsAsync(true);
        var settings = Settings();
        var metadata = new InlineObjectMetadataStorage(settings, Options.Create(new MetadataCacheSettings()),
            bucketStorage.Object, data, locks, Network(settings),
            NullLogger<InlineObjectMetadataStorage>.Instance);

        await Assert.ThrowsAsync<DirectoryNotFoundException>(() => metadata.StoreMetadataAsync("bucket", "logs/object", "etag", 1));
        Assert.False(Directory.Exists(parent));
        Assert.Equal(0, index.Active);

        Directory.CreateDirectory(parent);
        await Assert.ThrowsAsync<DirectoryNotFoundException>(() => metadata.SetObjectTagsAsync("bucket", "logs/object", []));
        Assert.False(Directory.Exists(parent));
        Assert.Equal(0, index.Active);
    }

    [Fact]
    public async Task PublicationThroughDirectoryAliasGuardsTheWholeVolume()
    {
        if (OperatingSystem.IsWindows()) return; // Local symlink creation may require a privilege.

        var begins = 0;
        var index = new TestSharedIndex
        {
            OnBegin = (bucket, volumeWide) =>
            {
                begins++;
                Assert.Equal("alias", bucket);
                Assert.True(volumeWide);
            }
        };
        var storage = CreateObjectStorage(index);
        var realBucket = Path.Combine(_root, "real");
        Directory.CreateDirectory(realBucket);
        Directory.CreateSymbolicLink(Path.Combine(_root, "alias"), realBucket);

        await using var write = await storage.BeginWriteAsync("alias", "object");
        using var prepared = await write.SealAsync();
        await storage.CommitPreparedDataAsync(prepared);

        Assert.True(File.Exists(Path.Combine(realBucket, "object")));
        Assert.Equal(1, begins);
        Assert.Equal(0, index.Active);
    }

    [Fact]
    public async Task XattrLifecycleSupplementCreationAndRemovalAreGuarded()
    {
        if (!OperatingSystem.IsLinux() && !OperatingSystem.IsMacOS()) return;

        var bucketPath = Path.Combine(_root, "bucket");
        Directory.CreateDirectory(bucketPath);
        var sidecar = Path.Combine(bucketPath, ".lamina-bucket.json");
        var events = new List<bool>();
        var index = new TestSharedIndex
        {
            OnBegin = (_, _) => events.Add(File.Exists(sidecar)),
            OnEnd = (_, _) => events.Add(File.Exists(sidecar))
        };
        var settings = Options.Create(new FilesystemStorageSettings { DataDirectory = _root, MetadataMode = MetadataStorageMode.Xattr });
        var buckets = new FilesystemBucketDataStorage(settings, Network(settings),
            NullLogger<FilesystemBucketDataStorage>.Instance, TestCoordination.Shared(index));
        var metadata = new XattrBucketMetadataStorage(settings, Network(settings), buckets,
            NullLogger<XattrBucketMetadataStorage>.Instance, NullLoggerFactory.Instance, TestCoordination.Shared(index));

        Assert.True(await metadata.UpdateBucketLifecycleAsync("bucket", new LifecycleConfiguration()));
        Assert.Equal([false, true], events);
        events.Clear();

        Assert.True(await metadata.UpdateBucketLifecycleAsync("bucket", lifecycle: null));
        Assert.Equal([true, false], events);
    }

    [Fact]
    public async Task InlineAliasedDeleteUsesOnlyOneVolumeFenceThroughCleanup()
    {
        if (OperatingSystem.IsWindows()) return;

        var target = Path.Combine(_root, "target");
        var sidecarParent = Path.Combine(target, ".lamina-meta");
        Directory.CreateDirectory(sidecarParent);
        await File.WriteAllTextAsync(Path.Combine(sidecarParent, "object.json"), "{}");
        var bucket = Path.Combine(_root, "bucket");
        Directory.CreateDirectory(bucket);
        Directory.CreateSymbolicLink(Path.Combine(bucket, "alias"), target);
        var events = new List<(bool VolumeWide, bool ParentExists)>();
        var index = new TestSharedIndex
        {
            OnBegin = (_, volume) => events.Add((volume, Directory.Exists(sidecarParent))),
            OnEnd = (_, volume) => events.Add((volume, Directory.Exists(sidecarParent)))
        };
        var settings = Settings();
        var metadata = new InlineObjectMetadataStorage(settings, Options.Create(new MetadataCacheSettings()),
            Mock.Of<IBucketStorageFacade>(), Mock.Of<IObjectDataStorage>(), TestCoordination.Shared(index),
            Network(settings), NullLogger<InlineObjectMetadataStorage>.Instance);

        Assert.True(await metadata.DeleteMetadataAsync("bucket", "alias/object"));
        Assert.Equal([(true, true), (true, false)], events);
        Assert.Equal(0, index.Active);
    }

    [Fact]
    public async Task XattrLifecycleWriteFollowsTheSidecarSymlinkInsideAVolumeFence()
    {
        if (!OperatingSystem.IsLinux() && !OperatingSystem.IsMacOS()) return;

        var bucketPath = Path.Combine(_root, "bucket");
        Directory.CreateDirectory(bucketPath);
        var target = Path.Combine(_root, "other-file");
        await File.WriteAllTextAsync(target, "before");
        var sidecar = Path.Combine(bucketPath, ".lamina-bucket.json");
        File.CreateSymbolicLink(sidecar, target);
        var events = new List<(bool VolumeWide, bool TargetUnchanged)>();
        var index = new TestSharedIndex
        {
            OnBegin = (_, volume) => events.Add((volume, File.ReadAllText(target) == "before")),
            OnEnd = (_, volume) => events.Add((volume, File.ReadAllText(target) == "before"))
        };
        var settings = Options.Create(new FilesystemStorageSettings { DataDirectory = _root, MetadataMode = MetadataStorageMode.Xattr });
        var buckets = new FilesystemBucketDataStorage(settings, Network(settings),
            NullLogger<FilesystemBucketDataStorage>.Instance, TestCoordination.Shared(index));
        var metadata = new XattrBucketMetadataStorage(settings, Network(settings), buckets,
            NullLogger<XattrBucketMetadataStorage>.Instance, NullLoggerFactory.Instance, TestCoordination.Shared(index));

        Assert.True(await metadata.UpdateBucketLifecycleAsync("bucket", new LifecycleConfiguration()));
        Assert.Equal(target, new FileInfo(sidecar).LinkTarget);
        Assert.Equal([(true, true), (true, false)], events);
    }

    [Fact]
    public async Task DirectListingOfInternalDirectoryStillUsesTheLocalIndex()
    {
        await using var index = new FilesystemListingIndex(Options.Create(new FilesystemListingIndexSettings()));
        var settings = Options.Create(new FilesystemStorageSettings { DataDirectory = _root, MetadataMode = MetadataStorageMode.Xattr });
        var storage = new FilesystemObjectDataStorage(settings, Network(settings),
            new LinuxZeroCopyHelper(NullLogger<LinuxZeroCopyHelper>.Instance), NullLogger<FilesystemObjectDataStorage>.Instance,
            TestCoordination.Local(index));
        var hidden = Path.Combine(_root, ".lamina-meta", "_multipart_uploads");
        Directory.CreateDirectory(hidden);
        await File.WriteAllTextAsync(Path.Combine(hidden, "part"), "");

        var query = new ListingQuery(BucketType.GeneralPurpose);
        Assert.Equal("build", (await storage.ListDataCandidatesAsync(".lamina-meta", query)).Statistics.IndexOutcome);
        Assert.Equal("hit", (await storage.ListDataCandidatesAsync(".lamina-meta", query)).Statistics.IndexOutcome);
    }

    [Fact]
    public async Task DirectListingOfInternalDirectoryDoesNotCacheMultipartNames()
    {
        var index = new TestSharedIndex();
        var settings = Options.Create(new FilesystemStorageSettings { DataDirectory = _root, MetadataMode = MetadataStorageMode.Xattr });
        var storage = new FilesystemObjectDataStorage(settings, Network(settings),
            new LinuxZeroCopyHelper(NullLogger<LinuxZeroCopyHelper>.Instance), NullLogger<FilesystemObjectDataStorage>.Instance,
            TestCoordination.Shared(index));
        var hidden = Path.Combine(_root, ".lamina-meta", "_multipart_uploads");
        Directory.CreateDirectory(hidden);
        await File.WriteAllTextAsync(Path.Combine(hidden, "part"), "");

        var page = await storage.ListDataCandidatesAsync(".lamina-meta", new ListingQuery(BucketType.GeneralPurpose));

        Assert.Equal(default, index.LastScope);
        Assert.Equal("_multipart_uploads/part", Assert.Single(page.Entries).Name);
        Assert.Equal("fallback_hidden_key", page.Statistics.IndexOutcome);
    }

    [Theory]
    [InlineData(BucketType.GeneralPurpose, "logs/")]
    [InlineData(BucketType.Directory, "logs/report")]
    public async Task SharedReadReceivesLogicalBucketAndIndexScope(BucketType type, string indexPrefix)
    {
        var index = new TestSharedIndex();
        var storage = CreateObjectStorage(index);
        Directory.CreateDirectory(Path.Combine(_root, "bucket", "logs"));
        await File.WriteAllTextAsync(Path.Combine(_root, "bucket", "logs", "report.txt"), "");
        var query = new ListingQuery(type, "logs/report", delimiter: "/");

        var page = await storage.ListDataCandidatesAsync("bucket", query);
        Assert.Equal(("bucket", indexPrefix), index.LastScope);
        Assert.Equal("logs/report.txt", Assert.Single(page.Entries).Name);
    }

    private FilesystemObjectDataStorage CreateObjectStorage(TestSharedIndex index)
    {
        var settings = Settings();
        return new FilesystemObjectDataStorage(settings, Network(settings),
            new LinuxZeroCopyHelper(NullLogger<LinuxZeroCopyHelper>.Instance), NullLogger<FilesystemObjectDataStorage>.Instance,
            TestCoordination.Shared(index));
    }

    private IOptions<FilesystemStorageSettings> Settings() =>
        Options.Create(new FilesystemStorageSettings { DataDirectory = _root, MetadataMode = MetadataStorageMode.Inline });

    private static NetworkFileSystemHelper Network(IOptions<FilesystemStorageSettings> settings) =>
        new(settings, NullLogger<NetworkFileSystemHelper>.Instance);

    public void Dispose()
    {
        if (Directory.Exists(_root)) Directory.Delete(_root, recursive: true);
    }

    private sealed class TestSharedIndex : ISharedFilesystemListingIndex
    {
        public bool Reject { get; set; }
        public int Active { get; private set; }
        public Action<string, bool>? OnBegin { get; init; }
        public Action<string, bool>? OnEnd { get; init; }
        public (string Bucket, string Prefix) LastScope { get; private set; }

        /// <summary>Paths reported as incremental changes (directories end with '/').</summary>
        public List<string> Changes { get; } = [];

        public ValueTask<IAsyncDisposable> BeginMutationAsync(string bucket, bool volumeWide, CancellationToken cancellationToken)
        {
            if (Reject) throw new StorageOverloadedException("Test fence unavailable.");
            OnBegin?.Invoke(bucket, volumeWide);
            Active++;
            return ValueTask.FromResult<IAsyncDisposable>(new Mutation(this, bucket, volumeWide));
        }

        public ValueTask<ISharedListingChangeScope> BeginChangeAsync(SharedListingChange change, CancellationToken cancellationToken)
        {
            if (Reject) throw new StorageOverloadedException("Test fence unavailable.");
            OnBegin?.Invoke(change.Bucket, false);
            Active++;
            Changes.Add(change.IsDirectory ? change.RelativePath + "/" : change.RelativePath);
            return ValueTask.FromResult<ISharedListingChangeScope>(new Mutation(this, change.Bucket, false));
        }

        public Task<ListingCandidates> GetAsync(string bucket, ListingQuery query, ListingQuery indexQuery,
            IndexedFilesystemScan scan, IndexedFilesystemScan indexScan, CancellationToken cancellationToken,
            Func<ListingEntry, bool>? probe = null)
        {
            LastScope = (bucket, indexQuery.Prefix);
            return Task.FromResult(indexScan((_, _) => { }, null, cancellationToken).Page);
        }

        private sealed class Mutation(TestSharedIndex index, string bucket, bool volumeWide) : ISharedListingChangeScope
        {
            public void MarkChanged() { }

            public ValueTask DisposeAsync()
            {
                index.Active--;
                index.OnEnd?.Invoke(bucket, volumeWide);
                return ValueTask.CompletedTask;
            }
        }
    }
}
