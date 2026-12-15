using System.IO.Pipelines;
using Lamina.Core.Models;
using Lamina.Core.Streaming;
using Lamina.Storage.Core.Helpers;

namespace Lamina.Storage.Core.Abstract;

public interface IObjectStorageFacade
{
    Task<StorageResult<S3Object>> PutObjectAsync(string bucketName, string key, PipeReader dataReader, PutObjectRequest? request = null, byte[]? expectedMd5 = null, CancellationToken cancellationToken = default);
    Task<StorageResult<S3Object>> PutObjectAsync(string bucketName, string key, PipeReader dataReader, IChunkSignatureValidator? chunkValidator, PutObjectRequest? request = null, byte[]? expectedMd5 = null, CancellationToken cancellationToken = default);
    Task<S3ObjectInfo?> GetObjectInfoAsync(string bucketName, string key, CancellationToken cancellationToken = default);
    /// <summary>
    /// Opens the object's data and reads its metadata as one consistent version (no publication can
    /// interleave). Returns null when the object does not exist.
    /// </summary>
    Task<ObjectReadHandle?> OpenObjectAsync(string bucketName, string key, CancellationToken cancellationToken = default);
    Task<bool> WriteObjectToStreamAsync(string bucketName, string key, PipeWriter writer, long? byteRangeStart = null, long? byteRangeEnd = null, CancellationToken cancellationToken = default);
    Task<bool> DeleteObjectAsync(string bucketName, string key, CancellationToken cancellationToken = default);
    /// <summary>
    /// Deletes the object only if <paramref name="condition"/> still holds for its current version,
    /// evaluated under the publication lock (no publication can intervene). Integrity fields
    /// (ETag, checksums) of the version passed to the condition are not resolved.
    /// </summary>
    Task<bool> DeleteObjectIfAsync(string bucketName, string key, Func<S3ObjectInfo, bool> condition, CancellationToken cancellationToken = default);
    Task<StorageResult<ListObjectsResponse>> ListObjectsAsync(string bucketName, ListObjectsRequest? request = null, CancellationToken cancellationToken = default);
    Task<bool> ObjectExistsAsync(string bucketName, string key, CancellationToken cancellationToken = default);
    bool IsValidObjectKey(string key);
    Task<DeleteMultipleObjectsResponse> DeleteMultipleObjectsAsync(string bucketName, List<ObjectIdentifier> objectsToDelete, bool quiet = false, CancellationToken cancellationToken = default);
    Task<S3Object?> CopyObjectAsync(string sourceBucketName, string sourceKey, string destBucketName, string destKey, string? metadataDirective = null, PutObjectRequest? request = null, string? taggingDirective = null, CancellationToken cancellationToken = default);
    Task<UploadPart?> CopyObjectPartAsync(string sourceBucketName, string sourceKey, string destBucketName, string destKey, string uploadId, int partNumber, long? byteRangeStart = null, long? byteRangeEnd = null, ChecksumRequest? checksumRequest = null, CancellationToken cancellationToken = default);

    Task<Dictionary<string, string>?> GetObjectTagsAsync(string bucketName, string key, CancellationToken cancellationToken = default);
    Task<bool> SetObjectTagsAsync(string bucketName, string key, Dictionary<string, string> tags, CancellationToken cancellationToken = default);
    Task<bool> DeleteObjectTagsAsync(string bucketName, string key, CancellationToken cancellationToken = default);
}