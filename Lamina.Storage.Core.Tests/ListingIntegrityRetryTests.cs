using Lamina.Core.Models;
using Lamina.Storage.Core.Abstract;
using Lamina.Storage.Core.Listing;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Moq;

namespace Lamina.Storage.Core.Tests;

public class ListingIntegrityRetryTests
{
    [Fact]
    public async Task ChangedObject_ReloadsMetadataAndData_WithoutChangingPageBoundary()
    {
        var data = new Mock<IObjectDataStorage>();
        var metadata = new Mock<IObjectMetadataStorage>();
        var time = DateTime.UtcNow;
        data.Setup(x => x.ListDataCandidatesAsync("b", It.IsAny<ListingQuery>(), default))
            .ReturnsAsync(ListingTestData.Candidates(new ListDataResult { Keys = ["a", "z"] }));
        data.SetupSequence(x => x.GetDataInfoAsync("b", "a", default))
            .ReturnsAsync((1L, time)).ReturnsAsync((2L, time.AddSeconds(1))).ReturnsAsync((2L, time.AddSeconds(1)));
        data.Setup(x => x.OpenReadAsync("b", "a", default)).ReturnsAsync(new MemoryStream([1]));
        metadata.SetupSequence(x => x.GetMetadataAsync("b", "a", default))
            .ReturnsAsync((ObjectMetadataSnapshot?)null)
            .ReturnsAsync(new ObjectMetadataSnapshot(new S3ObjectInfo { Key = "a", Size = 2, ETag = "new-version" }, time.AddSeconds(1)));
        var facade = new ObjectStorageFacade(data.Object, metadata.Object, Mock.Of<IBucketStorageFacade>(),
            Mock.Of<IMultipartUploadStorageFacade>(), NullLogger<ObjectStorageFacade>.Instance, Mock.Of<IContentTypeDetector>(), TestStorageCoordinator.Create());

        var result = await facade.ListObjectsAsync("b", new ListObjectsRequest { MaxKeys = 1 });

        Assert.True(result.IsSuccess);
        Assert.Equal("new-version", Assert.Single(result.Value!.Contents).ETag);
        Assert.True(result.Value.IsTruncated);
        Assert.Equal("a", result.Value.NextContinuationToken);
        metadata.Verify(x => x.GetMetadataAsync("b", "a", default), Times.Exactly(2));
    }
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task OnlyVersionConflictsAreRetried_AndRetriesAreBounded(bool versionConflict)
    {
        var data = new Mock<IObjectDataStorage>();
        var metadata = new Mock<IObjectMetadataStorage>();
        data.Setup(x => x.ListDataCandidatesAsync("b", It.IsAny<ListingQuery>(), default))
            .ReturnsAsync(ListingTestData.Candidates(new ListDataResult { Keys = ["a"] }));
        data.Setup(x => x.GetDataInfoAsync("b", "a", default)).ReturnsAsync((1L, DateTime.UnixEpoch));
        IOException error = versionConflict
            ? new Integrity.ObjectDataVersionChangedException("changed") : new IOException("storage unavailable");
        data.Setup(x => x.OpenReadAsync("b", "a", default)).ThrowsAsync(error);
        var facade = new ObjectStorageFacade(data.Object, metadata.Object, Mock.Of<IBucketStorageFacade>(),
            Mock.Of<IMultipartUploadStorageFacade>(), NullLogger<ObjectStorageFacade>.Instance, Mock.Of<IContentTypeDetector>(), TestStorageCoordinator.Create());

        Assert.Same(error, await Assert.ThrowsAnyAsync<IOException>(() => facade.ListObjectsAsync("b")));
        data.Verify(x => x.OpenReadAsync("b", "a", default), Times.Exactly(versionConflict ? 3 : 1));
    }
    [Fact]
    public async Task MetadataFailureStillRecordsElapsedPhaseTime()
    {
        var data = new Mock<IObjectDataStorage>();
        var metadata = new Mock<IObjectMetadataStorage>();
        var logger = new CapturingLogger();
        data.Setup(x => x.ListDataCandidatesAsync("b", It.IsAny<ListingQuery>(), default))
            .ReturnsAsync(ListingTestData.Candidates(new ListDataResult { Keys = ["a"] }));
        async Task<ObjectMetadataSnapshot?> FailRead()
        {
            await Task.Yield();
            throw new IOException("storage unavailable");
        }
        metadata.Setup(x => x.GetMetadataAsync("b", "a", default)).Returns(FailRead);
        var facade = new ObjectStorageFacade(data.Object, metadata.Object, Mock.Of<IBucketStorageFacade>(),
            Mock.Of<IMultipartUploadStorageFacade>(), logger, Mock.Of<IContentTypeDetector>(), TestStorageCoordinator.Create());
        await Assert.ThrowsAsync<IOException>(() => facade.ListObjectsAsync("b"));
        Assert.Equal("error", logger.Fields["Outcome"]);
        Assert.True((double)logger.Fields["MetadataMs"]! > 0);
        Assert.True((double)logger.Fields["MetadataReadMs"]! > 0);
        Assert.Equal("b", logger.Fields["Bucket"]);
        Assert.Equal("not_used", logger.Fields["IndexOutcome"]);
        Assert.Equal(0d, logger.Fields["ResolveMs"]);
    }

    private sealed class CapturingLogger : ILogger<ObjectStorageFacade>
    {
        public Dictionary<string, object?> Fields { get; private set; } = new();
        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;
        public bool IsEnabled(LogLevel logLevel) => true;
        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter) =>
            Fields = ((IEnumerable<KeyValuePair<string, object?>>)state!).ToDictionary(x => x.Key, x => x.Value);
    }
}
