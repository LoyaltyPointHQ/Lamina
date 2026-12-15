using System.Text;
using Lamina.Core.Models;
using Lamina.Storage.Core.Abstract;
using Lamina.Storage.Core.Coordination;
using Lamina.Storage.Core.Helpers;
using Microsoft.Extensions.Logging.Abstractions;
using Moq;

namespace Lamina.Storage.Core.Tests;

/// <summary>
/// GET/HEAD read the data and its metadata under a shared publication lease, so a publication of
/// the same object (on any replica) cannot interleave and pair one version's body with another's headers.
/// </summary>
public sealed class ObjectReadCoordinationTests
{
    private const string Bucket = "bucket";
    private const string Key = "key";
    private static readonly DateTime Written = new(2026, 12, 1, 0, 0, 0, DateTimeKind.Utc);
    private static readonly byte[] Content = "v1"u8.ToArray();

    private readonly Mock<IObjectDataStorage> _data = new();
    private readonly Mock<IObjectMetadataStorage> _metadata = new();
    private readonly IStorageCoordinator _coordinator = TestStorageCoordinator.Create();
    private readonly ObjectStorageFacade _facade;

    public ObjectReadCoordinationTests()
    {
        _data.Setup(x => x.GetDataInfoAsync(Bucket, Key, It.IsAny<CancellationToken>())).ReturnsAsync((Content.LongLength, Written));
        _data.Setup(x => x.OpenReadAsync(Bucket, Key, It.IsAny<CancellationToken>()))
            .ReturnsAsync(() => new MemoryStream(Content, writable: false));
        _metadata.Setup(x => x.GetMetadataAsync(Bucket, Key, It.IsAny<CancellationToken>()))
            .ReturnsAsync(() => new ObjectMetadataSnapshot(new S3ObjectInfo
            {
                Key = Key, Size = Content.LongLength, LastModified = Written, ETag = ETagHelper.ComputeETag(Content),
                ContentType = "text/plain"
            }, Written));
        _facade = new ObjectStorageFacade(_data.Object, _metadata.Object, Mock.Of<IBucketStorageFacade>(),
            Mock.Of<IMultipartUploadStorageFacade>(), NullLogger<ObjectStorageFacade>.Instance, Mock.Of<IContentTypeDetector>(),
            _coordinator);
    }

    [Fact]
    public async Task ObjectInfoWaitsForAnInProgressPublication()
    {
        var publication = await _coordinator.AcquireObjectPublicationAsync(Bucket, Key);
        var info = _facade.GetObjectInfoAsync(Bucket, Key);
        await Task.Delay(200);

        Assert.False(info.IsCompleted);
        _metadata.Verify(x => x.GetMetadataAsync(It.IsAny<string>(), It.IsAny<string>(), It.IsAny<CancellationToken>()), Times.Never);

        await publication.DisposeAsync();
        Assert.Equal(ETagHelper.ComputeETag(Content), (await info)!.ETag);
    }

    [Fact]
    public async Task OpenedObjectPairsItsMetadataWithTheSameDataVersion()
    {
        var publication = await _coordinator.AcquireObjectPublicationAsync(Bucket, Key);
        var opening = _facade.OpenObjectAsync(Bucket, Key);
        await Task.Delay(200);

        Assert.False(opening.IsCompleted);
        _data.Verify(x => x.OpenReadAsync(It.IsAny<string>(), It.IsAny<string>(), It.IsAny<CancellationToken>()), Times.Never);

        await publication.DisposeAsync();
        await using var handle = await opening;
        Assert.NotNull(handle);
        Assert.Equal(ETagHelper.ComputeETag(Content), handle.Info.ETag);
        using var reader = new StreamReader(handle.Content, Encoding.UTF8);
        Assert.Equal("v1", await reader.ReadToEndAsync());
    }

    [Fact]
    public async Task APublicationWaitsUntilTheObjectIsOpened()
    {
        var metadataRead = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseMetadata = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        _metadata.Setup(x => x.GetMetadataAsync(Bucket, Key, It.IsAny<CancellationToken>()))
            .Returns(async () =>
            {
                metadataRead.SetResult();
                await releaseMetadata.Task;
                return new ObjectMetadataSnapshot(new S3ObjectInfo
                {
                    Key = Key, Size = Content.LongLength, LastModified = Written, ETag = ETagHelper.ComputeETag(Content)
                }, Written);
            });

        var opening = _facade.OpenObjectAsync(Bucket, Key);
        await metadataRead.Task.WaitAsync(TimeSpan.FromSeconds(5));
        var publication = _coordinator.AcquireObjectPublicationAsync(Bucket, Key).AsTask();
        await Task.Delay(200);
        Assert.False(publication.IsCompleted);

        releaseMetadata.SetResult();
        await using (await opening) { }
        await (await publication.WaitAsync(TimeSpan.FromSeconds(5))).DisposeAsync();
    }

    [Fact]
    public async Task OpeningAMissingObjectReturnsNull()
    {
        _data.Setup(x => x.OpenReadAsync(Bucket, Key, It.IsAny<CancellationToken>())).ReturnsAsync((Stream?)null);
        Assert.Null(await _facade.OpenObjectAsync(Bucket, Key));
    }
}
