using Lamina.Core.Models;
using Lamina.Storage.Core.Abstract;
using Lamina.Storage.Core.Configuration;
using Lamina.Storage.Filesystem.Configuration;
using Lamina.Storage.Filesystem.Helpers;
using Lamina.Storage.Filesystem.Coordination;
using Lamina.Storage.Core.Coordination;
using Lamina.Storage.InMemory;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;

namespace Lamina.Storage.Filesystem.Tests;

public sealed class MultipartUploadKeyStreamingTests : IDisposable
{
    private readonly string _root = Path.Combine(Path.GetTempPath(), "lamina-key-stream-" + Guid.NewGuid().ToString("N"));
    private readonly TestLockManager _locks = new();

    private FilesystemMultipartUploadMetadataStorage Create(MetadataStorageMode mode, FilesystemScanCoordinator? coordinator = null)
    {
        var options = Options.Create(new FilesystemStorageSettings
        {
            DataDirectory = _root,
            MetadataDirectory = Path.Combine(_root, "metadata"),
            MetadataMode = mode
        });
        _locks.ScanCoordinator = coordinator;
        return new(options, Options.Create(new MetadataCacheSettings { Enabled = false }),
            new NetworkFileSystemHelper(options, NullLogger<NetworkFileSystemHelper>.Instance),
            _locks, NullLogger<FilesystemMultipartUploadMetadataStorage>.Instance);
    }

    [Theory]
    [InlineData("keys")]
    [InlineData("bucket")]
    [InlineData("global")]
    public async Task Listings_WaitForScanAdmission_AndCancelWithoutReading(string kind)
    {
        var coordinator = new FilesystemScanCoordinator(Options.Create(new FilesystemScanSettings { MaxConcurrency = 1 }));
        var storage = Create(MetadataStorageMode.Inline, coordinator);
        await storage.InitiateUploadAsync("bucket", "key", new());
        using var occupied = await coordinator.AcquireAsync();
        using var cancellation = new CancellationTokenSource();
        var listing = List(storage, kind, cancellation.Token);
        Assert.False(listing.IsCompleted);
        Assert.Equal(0, _locks.ReadCount);
        cancellation.Cancel();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => listing.WaitAsync(TimeSpan.FromSeconds(2)));
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => List(storage, kind, new CancellationToken(true)));
        Assert.Equal(0, _locks.ReadCount);
    }

    [Theory]
    [InlineData("keys")]
    [InlineData("bucket")]
    [InlineData("global")]
    public async Task Listings_ReleaseScanAdmissionBeforeMetadataRead(string kind)
    {
        var coordinator = new FilesystemScanCoordinator(Options.Create(new FilesystemScanSettings { MaxConcurrency = 1 }));
        var storage = Create(MetadataStorageMode.Inline, coordinator);
        await storage.InitiateUploadAsync("bucket", "key", new());
        _locks.BeforeRead = () => Assert.Equal(0, coordinator.ActiveScans);
        await List(storage, kind, CancellationToken.None).WaitAsync(TimeSpan.FromSeconds(2));
        Assert.Equal(1, _locks.ReadCount);
    }

    [Fact]
    public async Task GlobalListing_UsesBackgroundBudget_WhileBucketListingCanProceed()
    {
        var coordinator = new FilesystemScanCoordinator(Options.Create(new FilesystemScanSettings
        {
            MaxConcurrency = 2,
            MaxBackgroundConcurrency = 1
        }));
        var storage = Create(MetadataStorageMode.Inline, coordinator);
        await storage.InitiateUploadAsync("bucket", "key", new());
        using var background = await coordinator.AcquireBackgroundAsync();
        using var cancellation = new CancellationTokenSource();
        var global = storage.ListAllUploadsAsync(cancellation.Token);
        Assert.False(global.IsCompleted);
        Assert.Single(await storage.ListUploadsAsync("bucket").WaitAsync(TimeSpan.FromSeconds(2)));
        cancellation.Cancel();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => global);
    }

    private static async Task List(FilesystemMultipartUploadMetadataStorage storage, string kind, CancellationToken token)
    {
        if (kind == "global") await storage.ListAllUploadsAsync(token);
        else if (kind == "bucket") await storage.ListUploadsAsync("bucket", token);
        else await foreach (var key in storage.EnumerateUploadKeysAsync("bucket", token)) { }
    }

    [Theory]
    [InlineData(MetadataStorageMode.Inline)]
    [InlineData(MetadataStorageMode.SeparateDirectory)]
    [InlineData(MetadataStorageMode.Xattr)]
    public async Task Filesystem_FiltersBucket_PreservesDuplicateKeys_AndReadsLazily(MetadataStorageMode mode)
    {
        var storage = Create(mode);
        await storage.InitiateUploadAsync("bucket", "wal/a", new());
        await storage.InitiateUploadAsync("bucket", "wal/a", new());
        await storage.InitiateUploadAsync("other", "hidden", new());
        var stream = storage.EnumerateUploadKeysAsync("bucket");
        Assert.Equal(0, _locks.ReadCount);
        var keys = new List<string>();
        await foreach (var key in stream) keys.Add(key);
        Assert.Equal(new[] { "wal/a", "wal/a" }, keys);
        Assert.Equal(3, _locks.ReadCount);
    }

    [Fact]
    public async Task InMemory_GlobalListing_IncludesAllBuckets()
    {
        var storage = new InMemoryMultipartUploadMetadataStorage();
        await storage.InitiateUploadAsync("one", "key", new());
        await storage.InitiateUploadAsync("two", "key", new());
        Assert.Equal(new[] { "one", "two" }, (await storage.ListAllUploadsAsync()).Select(u => u.BucketName).Order());
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => storage.ListAllUploadsAsync(new CancellationToken(true)));
    }

    [Fact]
    public async Task Filesystem_GlobalListing_ReadsEachUploadOnce()
    {
        var storage = Create(MetadataStorageMode.Inline);
        await storage.InitiateUploadAsync("one", "key", new());
        await storage.InitiateUploadAsync("two", "key", new());
        Assert.Equal(2, (await storage.ListAllUploadsAsync()).Count);
        Assert.Equal(2, _locks.ReadCount);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Filesystem_ListingDoesNotReturnPartialSuccessOnReadFailure(bool global)
    {
        var storage = Create(MetadataStorageMode.Inline);
        await storage.InitiateUploadAsync("bucket", "key", new());
        _locks.ReadException = new IOException("unavailable");
        var exception = await Record.ExceptionAsync(() => global
            ? storage.ListAllUploadsAsync()
            : storage.ListUploadsAsync("bucket"));
        Assert.Same(_locks.ReadException, exception);
    }

    [Fact]
    public async Task Filesystem_MissingUploadDirectory_ReturnsEmpty()
    {
        var storage = Create(MetadataStorageMode.Inline);
        await foreach (var unused in storage.EnumerateUploadKeysAsync("bucket")) Assert.Fail("No uploads exist.");
        Assert.Equal(0, _locks.ReadCount);
    }

    [Fact]
    public async Task Filesystem_ProjectsOnlyBucketAndKey()
    {
        var storage = Create(MetadataStorageMode.Inline);
        var upload = await storage.InitiateUploadAsync("bucket", "key", new());
        var path = Path.Combine(_root, ".lamina-meta", "_multipart_uploads", upload.UploadId, "upload.metadata.json");
        await File.WriteAllTextAsync(path, """{"BucketName":"bucket","Key":"key","Metadata":42,"Parts":"not a dictionary"}""");
        var keys = new List<string>();
        await foreach (var key in storage.EnumerateUploadKeysAsync("bucket")) keys.Add(key);
        Assert.Equal(new[] { "key" }, keys);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Filesystem_PropagatesReadCancellationAndAccessErrors(bool cancelled)
    {
        var storage = Create(MetadataStorageMode.Inline);
        await storage.InitiateUploadAsync("bucket", "key", new());
        _locks.ReadException = cancelled ? new OperationCanceledException() : new UnauthorizedAccessException();
        var exception = await Record.ExceptionAsync(async () =>
        {
            await foreach (var unused in storage.EnumerateUploadKeysAsync("bucket")) { }
        });
        Assert.Same(_locks.ReadException, exception);
    }

    [Fact]
    public async Task Filesystem_StopAfterFirst_DoesNotReadRemainingMetadata()
    {
        var storage = Create(MetadataStorageMode.Inline);
        for (var i = 0; i < 10; i++) await storage.InitiateUploadAsync("bucket", "key" + i, new());
        await foreach (var unused in storage.EnumerateUploadKeysAsync("bucket")) break;
        Assert.Equal(1, _locks.ReadCount);
    }

    [Fact]
    public async Task Filesystem_SkipsDisappearedMetadata()
    {
        var storage = Create(MetadataStorageMode.Inline);
        await storage.InitiateUploadAsync("bucket", "key", new());
        _locks.ReadException = new FileNotFoundException();
        await foreach (var unused in storage.EnumerateUploadKeysAsync("bucket")) Assert.Fail("Missing upload must be skipped.");
    }

    [Fact]
    public async Task Filesystem_DoesNotSwallowIoErrors()
    {
        var storage = Create(MetadataStorageMode.Inline);
        await storage.InitiateUploadAsync("bucket", "key", new());
        _locks.ReadException = new IOException("test failure");
        await Assert.ThrowsAsync<IOException>(async () =>
        {
            await foreach (var unused in storage.EnumerateUploadKeysAsync("bucket")) { }
        });
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Enumeration_ObservesCancellation(bool filesystem)
    {
        IMultipartUploadMetadataStorage storage = filesystem ? Create(MetadataStorageMode.Inline) : new InMemoryMultipartUploadMetadataStorage();
        await storage.InitiateUploadAsync("bucket", "key", new());
        using var cancellation = new CancellationTokenSource();
        await using var iterator = storage.EnumerateUploadKeysAsync("bucket", cancellation.Token).GetAsyncEnumerator();
        Assert.True(await iterator.MoveNextAsync());
        cancellation.Cancel();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(async () => await iterator.MoveNextAsync());
    }

    [Fact]
    public async Task InMemory_FiltersBucketAndPreservesDuplicateKeys()
    {
        var storage = new InMemoryMultipartUploadMetadataStorage();
        await storage.InitiateUploadAsync("bucket", "key", new());
        await storage.InitiateUploadAsync("bucket", "key", new());
        await storage.InitiateUploadAsync("other", "hidden", new());
        var keys = new List<string>();
        await foreach (var key in storage.EnumerateUploadKeysAsync("bucket")) keys.Add(key);
        Assert.Equal(new[] { "key", "key" }, keys);
    }

    public void Dispose() { if (Directory.Exists(_root)) Directory.Delete(_root, true); }

    private sealed class TestLockManager : TestCoordinator
    {
        internal FilesystemScanCoordinator? ScanCoordinator { get; set; }
        public override ValueTask<IDisposable> AcquireScanAsync(CancellationToken ct = default, bool background = false) =>
            ScanCoordinator?.AcquireAsync(ct, background) ?? base.AcquireScanAsync(ct, background);
        public Action? BeforeRead { get; set; }
        public int ReadCount { get; private set; }
        public Exception? ReadException { get; set; }
        public override async Task<T?> ReadFileAsync<T>(string path, Func<string, Task<T>> operation, CancellationToken cancellationToken = default) where T : default
        {
            BeforeRead?.Invoke();
            ReadCount++;
            if (ReadException is not null) throw ReadException;
            return await operation(await File.ReadAllTextAsync(path, cancellationToken));
        }
        public override Task WriteFileAsync(string path, string content, CancellationToken cancellationToken = default, bool createDirectory = true) => File.WriteAllTextAsync(path, content, cancellationToken);
        public override Task<bool> DeleteFileAsync(string path, CancellationToken cancellationToken = default) { File.Delete(path); return Task.FromResult(true); }
        public override Task<bool> UpdateFileAsync(string path, Func<string?, Task<string?>> transform, CancellationToken cancellationToken = default, bool createDirectory = true) => throw new NotSupportedException();
    }
}
