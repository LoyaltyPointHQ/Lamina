using System.IO.Pipelines;
using Lamina.Core.Models;
using Lamina.Core.Streaming;
using Lamina.Storage.Core;
using Lamina.Storage.Core.Abstract;
using Lamina.Storage.Core.Coordination;
using Microsoft.Extensions.Logging.Abstractions;
using Moq;

namespace Lamina.Storage.Core.Tests;

/// <summary>
/// The per-upload lock must be a coordinator lock: replicas share upload state, so a lock held
/// by another replica has to delay this replica's part publication and metadata update.
/// </summary>
public sealed class MultipartUploadCoordinationTests
{
    private const string Bucket = "bucket";
    private const string Key = "key";
    private const string UploadId = "upload";

    private readonly Mock<IMultipartUploadDataStorage> _data = new();
    private readonly Mock<IMultipartUploadMetadataStorage> _metadata = new();
    private readonly TaskCompletionSource<IAsyncDisposable> _otherReplica = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private readonly List<(CoordinationLock Target, LockMode Mode)> _requested = [];
    private readonly MultipartUploadStorageFacade _facade;

    public MultipartUploadCoordinationTests()
    {
        _data.Setup(x => x.BeginPartWriteAsync(Bucket, Key, UploadId, It.IsAny<int>(), It.IsAny<CancellationToken>()))
            .ReturnsAsync((string bucket, string key, string _, int _, CancellationToken _) =>
                new StagedDataWrite(new MemoryStream(), size => new PreparedData { BucketName = bucket, Key = key, Size = size }, () => { }));
        _data.Setup(x => x.HasAnyPartsAsync(Bucket, Key, UploadId, It.IsAny<CancellationToken>())).ReturnsAsync(true);
        _data.Setup(x => x.GetStoredPartsAsync(Bucket, Key, UploadId, It.IsAny<CancellationToken>())).ReturnsAsync([]);

        var coordinator = new Mock<IStorageCoordinator>(MockBehavior.Strict);
        coordinator.Setup(x => x.AcquireAsync(It.IsAny<CoordinationLock>(), It.IsAny<LockMode>(), It.IsAny<CancellationToken>()))
            .Returns((CoordinationLock target, LockMode mode, CancellationToken _) =>
            {
                lock (_requested) _requested.Add((target, mode));
                return new ValueTask<IAsyncDisposable>(_otherReplica.Task);
            });

        _facade = new MultipartUploadStorageFacade(_data.Object, _metadata.Object, Mock.Of<IObjectDataStorage>(),
            Mock.Of<IObjectMetadataStorage>(), NullLogger<MultipartUploadStorageFacade>.Instance, Mock.Of<IChunkedDataParser>(),
            coordinator.Object);
    }

    [Fact]
    public async Task UploadPartWaitsForTheUploadLockHeldByAnotherReplica()
    {
        var pipe = new Pipe();
        await pipe.Writer.WriteAsync("part"u8.ToArray());
        await pipe.Writer.CompleteAsync();

        var upload = _facade.UploadPartAsync(Bucket, Key, UploadId, 1, pipe.Reader);
        await Task.Delay(200);

        Assert.False(upload.IsCompleted);
        _data.Verify(x => x.CommitPreparedPartAsync(It.IsAny<string>(), It.IsAny<string>(), It.IsAny<string>(), It.IsAny<int>(),
            It.IsAny<PreparedData>(), It.IsAny<CancellationToken>()), Times.Never);
        Assert.Contains((CoordinationLock.ForUpload(Bucket, UploadId), LockMode.Exclusive), _requested);

        _otherReplica.SetResult(Mock.Of<IAsyncDisposable>());
        Assert.True((await upload).IsSuccess);
        _data.Verify(x => x.CommitPreparedPartAsync(Bucket, Key, UploadId, 1, It.IsAny<PreparedData>(), It.IsAny<CancellationToken>()),
            Times.Once);
    }

    [Fact]
    public async Task ListPartsAndAbortWaitForTheUploadLockHeldByAnotherReplica()
    {
        var list = _facade.ListPartsAsync(Bucket, Key, UploadId);
        var abort = _facade.AbortMultipartUploadAsync(Bucket, Key, UploadId);
        await Task.Delay(200);

        Assert.False(list.IsCompleted);
        Assert.False(abort.IsCompleted);
        _data.Verify(x => x.DeleteAllPartsAsync(It.IsAny<string>(), It.IsAny<string>(), It.IsAny<string>(), It.IsAny<CancellationToken>()),
            Times.Never);

        _otherReplica.SetResult(Mock.Of<IAsyncDisposable>());
        await list;
        await abort;
        _data.Verify(x => x.DeleteAllPartsAsync(Bucket, Key, UploadId, It.IsAny<CancellationToken>()), Times.Once);
    }

    [Fact]
    public async Task CompleteWaitsForTheUploadLockHeldByAnotherReplica()
    {
        var complete = _facade.CompleteMultipartUploadAsync(Bucket, Key,
            new CompleteMultipartUploadRequest { UploadId = UploadId, Parts = [] });
        await Task.Delay(200);

        Assert.False(complete.IsCompleted);
        _metadata.Verify(x => x.GetUploadMetadataAsync(It.IsAny<string>(), It.IsAny<string>(), It.IsAny<string>(), It.IsAny<CancellationToken>()),
            Times.Never);

        _otherReplica.SetResult(Mock.Of<IAsyncDisposable>());
        await complete;
    }
}
