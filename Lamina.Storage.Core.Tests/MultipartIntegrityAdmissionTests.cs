using Lamina.Core.Models;
using Lamina.Core.Streaming;
using Lamina.Storage.Core.Abstract;
using Lamina.Storage.Core.Integrity;
using Microsoft.Extensions.Logging.Abstractions;
using Moq;

namespace Lamina.Storage.Core.Tests;

public class MultipartIntegrityAdmissionTests
{
    [Fact]
    public async Task MissingPartIntegrityUsesSharedHashAdmissionBeforeOpeningReaders()
    {
        var coordinator = new IntegrityHashCoordinator(new() { MaxConcurrency = 1, QueueCapacity = 1 });
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        async Task<(string, Dictionary<string, string>)?> Hash(CancellationToken ct)
        {
            await release.Task.WaitAsync(ct);
            return ("etag", new());
        }
        var active = coordinator.RunAsync(new object(), "b", "k", 1, DateTime.UnixEpoch, "", Hash, default);
        var queued = coordinator.RunAsync(new object(), "b", "k", 1, DateTime.UnixEpoch, "", Hash, default);
        var data = new Mock<IMultipartUploadDataStorage>();
        data.Setup(x => x.GetStoredPartsAsync("b", "k", "upload", default))
            .ReturnsAsync([new UploadPart { PartNumber = 1, Size = 1 }]);
        var facade = new MultipartUploadStorageFacade(data.Object, Mock.Of<IMultipartUploadMetadataStorage>(),
            Mock.Of<IObjectDataStorage>(), Mock.Of<IObjectMetadataStorage>(), NullLogger<MultipartUploadStorageFacade>.Instance,
            Mock.Of<IChunkedDataParser>(), TestStorageCoordinator.Create(), hashCoordinator: coordinator);
        try
        {
            await Assert.ThrowsAsync<StorageOverloadedException>(() => facade.ListPartsAsync("b", "k", "upload"));
            data.Verify(x => x.GetPartReadersAsync(It.IsAny<string>(), It.IsAny<string>(), It.IsAny<string>(),
                It.IsAny<List<CompletedPart>>(), It.IsAny<CancellationToken>()), Times.Never);
        }
        finally { release.SetResult(); await Task.WhenAll(active, queued); }
    }
}
