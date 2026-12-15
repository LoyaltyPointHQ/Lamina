using Lamina.Core.Models;
using Lamina.Storage.Core.Abstract;
using Lamina.Storage.Core.Coordination;
using Microsoft.Extensions.Logging.Abstractions;
using Moq;

namespace Lamina.Storage.Core.Tests;

/// <summary>A deletion decided on an earlier observation must not remove a version published since.</summary>
public sealed class ConditionalDeleteTests
{
    private const string Bucket = "bucket";
    private const string Key = "key";
    private static readonly DateTime Old = new(2026, 1, 1, 0, 0, 0, DateTimeKind.Utc);
    private static readonly DateTime Recent = new(2026, 12, 1, 0, 0, 0, DateTimeKind.Utc);

    private readonly Mock<IObjectDataStorage> _data = new();
    private readonly Mock<IObjectMetadataStorage> _metadata = new();
    private readonly IStorageCoordinator _coordinator = TestStorageCoordinator.Create();
    private readonly ObjectStorageFacade _facade;

    public ConditionalDeleteTests()
    {
        _data.Setup(x => x.DeleteDataAsync(Bucket, Key, It.IsAny<CancellationToken>())).ReturnsAsync(true);
        _facade = new ObjectStorageFacade(_data.Object, _metadata.Object, Mock.Of<IBucketStorageFacade>(),
            Mock.Of<IMultipartUploadStorageFacade>(), NullLogger<ObjectStorageFacade>.Instance, Mock.Of<IContentTypeDetector>(),
            _coordinator);
    }

    private void Current(DateTime written, Dictionary<string, string>? tags = null)
    {
        _data.Setup(x => x.GetDataInfoAsync(Bucket, Key, It.IsAny<CancellationToken>())).ReturnsAsync((4L, written));
        _metadata.Setup(x => x.GetMetadataAsync(Bucket, Key, It.IsAny<CancellationToken>())).ReturnsAsync(new ObjectMetadataSnapshot(
            new S3ObjectInfo { Key = Key, Size = 4, LastModified = written, ETag = "etag", Tags = tags ?? [] }, written));
    }

    private static bool OlderThanJune(S3ObjectInfo info) => info.LastModified < new DateTime(2026, 6, 1, 0, 0, 0, DateTimeKind.Utc);

    [Fact]
    public async Task DeletesTheVersionThatStillQualifies()
    {
        Current(Old);
        Assert.True(await _facade.DeleteObjectIfAsync(Bucket, Key, OlderThanJune));
        _data.Verify(x => x.DeleteDataAsync(Bucket, Key, It.IsAny<CancellationToken>()), Times.Once);
        _metadata.Verify(x => x.DeleteMetadataAsync(Bucket, Key, It.IsAny<CancellationToken>()), Times.Once);
    }

    [Fact]
    public async Task KeepsAVersionPublishedAfterTheDecision()
    {
        Current(Recent);
        Assert.False(await _facade.DeleteObjectIfAsync(Bucket, Key, OlderThanJune));
        _data.Verify(x => x.DeleteDataAsync(It.IsAny<string>(), It.IsAny<string>(), It.IsAny<CancellationToken>()), Times.Never);
    }

    [Fact]
    public async Task ConditionSeesTheCurrentTags()
    {
        Current(Old, new Dictionary<string, string> { ["keep"] = "true" });
        Assert.False(await _facade.DeleteObjectIfAsync(Bucket, Key, info => !info.Tags.ContainsKey("keep")));
    }

    [Fact]
    public async Task MissingObjectIsNotDeleted()
    {
        _data.Setup(x => x.GetDataInfoAsync(Bucket, Key, It.IsAny<CancellationToken>())).ReturnsAsync(((long, DateTime)?)null);
        Assert.False(await _facade.DeleteObjectIfAsync(Bucket, Key, _ => true));
    }

    [Fact]
    public async Task WaitsForAnInProgressPublication()
    {
        Current(Old);
        var publication = await _coordinator.AcquireObjectPublicationAsync(Bucket, Key);
        var deletion = _facade.DeleteObjectIfAsync(Bucket, Key, OlderThanJune);
        await Task.Delay(200);
        Assert.False(deletion.IsCompleted);
        _data.Verify(x => x.GetDataInfoAsync(It.IsAny<string>(), It.IsAny<string>(), It.IsAny<CancellationToken>()), Times.Never);

        // The publication replaces the version the lifecycle evaluated.
        Current(Recent);
        await publication.DisposeAsync();
        Assert.False(await deletion);
    }
}
