using System.Xml.Serialization;
using Lamina.Core.Models;
using Lamina.Core.Streaming;
using Lamina.Storage.Core;
using Lamina.Storage.Core.Abstract;
using Lamina.Storage.Core.Helpers;
using Lamina.WebApi.ActionResults;
using Lamina.WebApi.Authorization;
using Lamina.WebApi.Configuration;
using Lamina.WebApi.Controllers.Attributes;
using Lamina.WebApi.Controllers.Base;
using Lamina.WebApi.Helpers;
using Lamina.WebApi.Services;
using Microsoft.AspNetCore.Mvc;
using Microsoft.Extensions.Options;

namespace Lamina.WebApi.Controllers;

[Route("{bucketName}")]
public class S3MultipartController : S3ControllerBase
{
    private readonly IMultipartUploadStorageFacade _multipartStorage;
    private readonly IBucketStorageFacade _bucketStorage;
    private readonly IObjectStorageFacade _objectStorage;
    private readonly ILogger<S3MultipartController> _logger;
    private readonly MultipartHeartbeatOptions _heartbeatOptions;

    public S3MultipartController(
        IMultipartUploadStorageFacade multipartStorage,
        IBucketStorageFacade bucketStorage,
        IObjectStorageFacade objectStorage,
        ILogger<S3MultipartController> logger,
        IOptions<MultipartHeartbeatOptions> heartbeatOptions
    )
    {
        _multipartStorage = multipartStorage;
        _bucketStorage = bucketStorage;
        _objectStorage = objectStorage;
        _logger = logger;
        _heartbeatOptions = heartbeatOptions.Value;
    }

    private static XmlDeserializationResult<List<CompletedPart>> TryDeserializeCompleteRequest(string xmlContent)
    {
        var result = S3XmlDeserializer.Deserialize<CompleteMultipartUploadXml, CompleteMultipartUploadXmlNoNamespace>(
            xmlContent,
            noNs => new CompleteMultipartUploadXml
            {
                Parts = noNs.Parts.Select(p => new CompletedPartXml
                {
                    PartNumber = p.PartNumber,
                    ETag = p.ETag,
                    ChecksumCRC32 = p.ChecksumCRC32,
                    ChecksumCRC32C = p.ChecksumCRC32C,
                    ChecksumCRC64NVME = p.ChecksumCRC64NVME,
                    ChecksumSHA1 = p.ChecksumSHA1,
                    ChecksumSHA256 = p.ChecksumSHA256
                }).ToList()
            });

        if (!result.IsSuccess)
            return XmlDeserializationResult<List<CompletedPart>>.Error(result.ErrorMessage!);

        return XmlDeserializationResult<List<CompletedPart>>.Success(
            result.Value!.Parts.Select(p => new CompletedPart
            {
                PartNumber = p.PartNumber,
                ETag = p.ETag,
                ChecksumCRC32 = p.ChecksumCRC32,
                ChecksumCRC32C = p.ChecksumCRC32C,
                ChecksumCRC64NVME = p.ChecksumCRC64NVME,
                ChecksumSHA1 = p.ChecksumSHA1,
                ChecksumSHA256 = p.ChecksumSHA256
            }).ToList());
    }

    [HttpGet("")]
    [RequireQueryParameter("uploads")]
    [S3Authorize(S3Operations.List, S3ResourceType.Object)]
    public async Task<IActionResult> ListMultipartUploads(
        string bucketName,
        [FromQuery(Name = "key-marker")] string? keyMarker,
        [FromQuery(Name = "upload-id-marker")] string? uploadIdMarker,
        [FromQuery(Name = "max-uploads")] int? maxUploads,
        [FromQuery] string? prefix,
        [FromQuery] string? delimiter,
        [FromQuery(Name = "encoding-type")] string? encodingType,
        CancellationToken cancellationToken = default
    )
    {
        if (!string.IsNullOrEmpty(encodingType) && !encodingType.Equals("url", StringComparison.OrdinalIgnoreCase))
            return S3Error("InvalidArgument",
                $"Invalid Encoding Method specified in Request. The encoding-type parameter value '{encodingType}' is invalid. Valid value is 'url'.",
                $"/{bucketName}", 400);

        var allUploads = await _multipartStorage.ListMultipartUploadsAsync(bucketName, cancellationToken);

        // Cap max-uploads to S3's maximum of 1000
        var effectiveMaxUploads = Math.Min(maxUploads ?? 1000, 1000);

        // Filter by prefix
        var filteredUploads = allUploads.AsEnumerable();
        if (!string.IsNullOrEmpty(prefix))
        {
            filteredUploads = filteredUploads.Where(u => u.Key.StartsWith(prefix, StringComparison.Ordinal));
        }

        // Sort by (Key, UploadId) for deterministic ordering
        var sortedUploads = filteredUploads
            .OrderBy(u => u.Key, StringComparer.Ordinal)
            .ThenBy(u => u.UploadId, StringComparer.Ordinal)
            .ToList();

        // Filter by markers: uploads where (Key > keyMarker) OR (Key == keyMarker AND UploadId > uploadIdMarker)
        if (!string.IsNullOrEmpty(keyMarker))
        {
            sortedUploads = sortedUploads.Where(u =>
                string.Compare(u.Key, keyMarker, StringComparison.Ordinal) > 0 ||
                (u.Key == keyMarker && !string.IsNullOrEmpty(uploadIdMarker) &&
                 string.Compare(u.UploadId, uploadIdMarker, StringComparison.Ordinal) > 0)
            ).ToList();
        }

        // Apply delimiter: partition uploads into common prefixes and direct entries
        var commonPrefixSet = new SortedSet<string>(StringComparer.Ordinal);
        if (!string.IsNullOrEmpty(delimiter))
        {
            var prefixLength = prefix?.Length ?? 0;
            var directUploads = new List<MultipartUpload>();
            foreach (var upload in sortedUploads)
            {
                var delimIdx = upload.Key.IndexOf(delimiter, prefixLength, StringComparison.Ordinal);
                if (delimIdx >= 0)
                    commonPrefixSet.Add(upload.Key[..(delimIdx + delimiter.Length)]);
                else
                    directUploads.Add(upload);
            }
            sortedUploads = directUploads;
        }

        // Pagination: max-uploads counts both common prefixes and direct uploads combined
        var totalCount = commonPrefixSet.Count + sortedUploads.Count;
        var returnedPrefixes = commonPrefixSet.Take(effectiveMaxUploads).ToList();
        var uploadSlots = Math.Max(0, effectiveMaxUploads - returnedPrefixes.Count);
        var returnedUploads = sortedUploads.Take(uploadSlots).ToList();
        var isTruncated = totalCount > effectiveMaxUploads;

        var lastKey = returnedUploads.Count > 0 ? returnedUploads.Last().Key : returnedPrefixes.LastOrDefault();
        var lastUploadId = returnedUploads.Count > 0 ? returnedUploads.Last().UploadId : null;

        var result = new ListMultipartUploadsResult
        {
            Bucket = bucketName,
            KeyMarker = keyMarker,
            UploadIdMarker = uploadIdMarker,
            Prefix = S3UrlEncoder.ConditionalEncode(prefix, encodingType),
            Delimiter = delimiter,
            MaxUploads = effectiveMaxUploads,
            EncodingType = encodingType,
            IsTruncated = isTruncated,
            NextKeyMarker = isTruncated ? S3UrlEncoder.ConditionalEncode(lastKey, encodingType) : null,
            NextUploadIdMarker = isTruncated ? lastUploadId : null,
            Uploads = returnedUploads.Select(u => new Upload
            {
                Key = S3UrlEncoder.ConditionalEncode(u.Key, encodingType) ?? u.Key,
                UploadId = u.UploadId,
                StorageClass = "STANDARD",
                Initiated = u.Initiated.ToString("yyyy-MM-dd'T'HH:mm:ss.fff'Z'"),
                Owner = new Owner(),
                Initiator = new Owner()
            }).ToList(),
            CommonPrefixesList = returnedPrefixes
                .Select(p => new CommonPrefixes { Prefix = S3UrlEncoder.ConditionalEncode(p, encodingType) ?? p })
                .ToList()
        };

        Response.ContentType = "application/xml";
        return Ok(result);
    }

    [HttpPost("{*key}")]
    [RequireQueryParameter("uploads")]
    [S3Authorize(S3Operations.Write, S3ResourceType.Object)]
    public async Task<IActionResult> InitiateMultipartUpload(
        string bucketName,
        string key,
        CancellationToken cancellationToken = default
    )
    {
        // Validate the object key
        var objectStorage = HttpContext.RequestServices.GetRequiredService<IObjectStorageFacade>();
        if (!objectStorage.IsValidObjectKey(key))
        {
            return S3Error("InvalidObjectName", "Object key is forbidden", $"/{bucketName}/{key}", 400);
        }

        // Parse and validate checksum headers
        var checksum = ChecksumHeaderParser.Parse(Request.Headers);
        if (!checksum.IsValid)
        {
            return S3Error(checksum.ErrorCode!, checksum.ErrorMessage!, $"/{bucketName}/{key}", 400);
        }

        Dictionary<string, string>? tagsFromHeader = null;
        if (Request.Headers.TryGetValue("x-amz-tagging", out var taggingHeader) && !string.IsNullOrEmpty(taggingHeader.ToString()))
        {
            var parseResult = TaggingHeaderParser.Parse(taggingHeader.ToString());
            if (!parseResult.IsSuccess)
            {
                return S3Error("InvalidArgument", parseResult.ErrorMessage!, $"/{bucketName}/{key}", 400);
            }
            var validation = TagValidator.Validate(parseResult.Tags);
            if (!validation.IsValid)
            {
                return S3Error("InvalidTag", validation.ErrorMessage!, $"/{bucketName}/{key}", 400);
            }
            tagsFromHeader = parseResult.Tags;
        }

        var request = new InitiateMultipartUploadRequest
        {
            Key = key,
            ContentType = Request.ContentType,
            Metadata = Request.Headers
                .Where(h => h.Key.StartsWith("x-amz-meta-", StringComparison.OrdinalIgnoreCase))
                .ToDictionary(h => h.Key.Substring(11), h => h.Value.ToString()),
            Tags = tagsFromHeader,
            ChecksumAlgorithm = checksum.Algorithm
        };

        try
        {
            if (!await _bucketStorage.BucketExistsAsync(bucketName, cancellationToken))
            {
                return S3Error("NoSuchBucket", "The specified bucket does not exist", bucketName, 404);
            }

            var upload = await _multipartStorage.InitiateMultipartUploadAsync(bucketName, key, request, cancellationToken);

            var result = new InitiateMultipartUploadResult
            {
                Bucket = bucketName,
                Key = key,
                UploadId = upload.UploadId
            };

            Response.ContentType = "application/xml";
            return Ok(result);
        }
        catch (Exception ex) when (ex is not OperationCanceledException and not StorageOverloadedException)
        {
            _logger.LogError(ex, "Failed to initiate multipart upload for {Bucket}/{Key}", bucketName, key);
            return S3Error("InternalError", "We encountered an internal error. Please try again.", $"{bucketName}/{key}", 500);
        }
    }

    [HttpPut("{*key}")]
    [RequireQueryParameter("partNumber", "uploadId")]
    [DisableRequestSizeLimit]
    [DisableFormValueModelBinding]
    [S3Authorize(S3Operations.Write, S3ResourceType.Object)]
    public async Task<IActionResult> UploadPart(
        string bucketName,
        string key,
        [FromQuery] int partNumber,
        [FromQuery] string uploadId,
        CancellationToken cancellationToken = default
    )
    {
        // Log comprehensive request headers for diagnostics
        LogUploadRequestHeaders(_logger, "UploadPart", bucketName, key, ("Part", partNumber), ("UploadId", uploadId));

        // Check if this is an UploadPartCopy operation
        if (S3RequestVariants.IsUploadPartCopy(Request.Headers))
        {
            return await HandleUploadPartCopy(bucketName, key, partNumber, uploadId, cancellationToken);
        }

        // Validate Content-Length header (required by S3 API for regular uploads)
        var contentLengthError = ValidateContentLengthHeader($"/{bucketName}/{key}");
        if (contentLengthError != null)
        {
            _logger.LogWarning("UploadPart request missing Content-Length header for part {PartNumber} of upload {UploadId}", partNumber, uploadId);
            return contentLengthError;
        }

        // Validate x-amz-content-sha256 header when using AWS Signature V4
        var contentSha256Error = ValidateContentSha256Header($"/{bucketName}/{key}");
        if (contentSha256Error != null)
        {
            _logger.LogWarning("UploadPart request has invalid or missing x-amz-content-sha256 header for part {PartNumber} of upload {UploadId}", partNumber, uploadId);
            return contentSha256Error;
        }

        // Parse Content-MD5 header (optional). If present, AWS requires the server to validate the
        // received body against it and return BadDigest on mismatch (AWS UploadPart docs, Data integrity).
        byte[]? expectedMd5 = null;
        if (Request.Headers.TryGetValue("Content-MD5", out var contentMd5Header) && !string.IsNullOrEmpty(contentMd5Header.ToString()))
        {
            try
            {
                expectedMd5 = Convert.FromBase64String(contentMd5Header.ToString());
                if (expectedMd5.Length != 16)
                {
                    return S3Error("InvalidDigest", "The Content-MD5 you specified is not valid.", $"/{bucketName}/{key}", 400);
                }
            }
            catch (FormatException)
            {
                return S3Error("InvalidDigest", "The Content-MD5 you specified is not valid.", $"/{bucketName}/{key}", 400);
            }
        }

        // Parse and validate checksum headers
        var checksum = ChecksumHeaderParser.Parse(Request.Headers);
        if (!checksum.IsValid)
        {
            return S3Error(checksum.ErrorCode!, checksum.ErrorMessage!, $"/{bucketName}/{key}", 400);
        }

        // Build checksum request if any checksums were provided
        ChecksumRequest? checksumRequest = null;
        if (checksum.Algorithm != null || checksum.CRC32 != null || checksum.CRC32C != null ||
            checksum.SHA1 != null || checksum.SHA256 != null || checksum.CRC64NVME != null)
        {
            checksumRequest = new ChecksumRequest
            {
                Algorithm = checksum.Algorithm,
                ProvidedChecksums = new Dictionary<string, string>()
            };

            if (checksum.CRC32 != null) checksumRequest.ProvidedChecksums["CRC32"] = checksum.CRC32;
            if (checksum.CRC32C != null) checksumRequest.ProvidedChecksums["CRC32C"] = checksum.CRC32C;
            if (checksum.SHA1 != null) checksumRequest.ProvidedChecksums["SHA1"] = checksum.SHA1;
            if (checksum.SHA256 != null) checksumRequest.ProvidedChecksums["SHA256"] = checksum.SHA256;
            if (checksum.CRC64NVME != null) checksumRequest.ProvidedChecksums["CRC64NVME"] = checksum.CRC64NVME;
        }

        // The x-amz-trailer header signals which checksum (AWS CLI v2 default CRC64NVME) arrives
        // as a chunked trailer rather than a request header. Pre-register the algorithm so the
        // streaming calculator activates its hash state from byte 0; the real value is injected
        // from the parsed trailer by the storage layer just before Finish.
        if (Request.Headers.TryGetValue("x-amz-trailer", out var trailerHeader) && !string.IsNullOrEmpty(trailerHeader.ToString()))
        {
            var trailerNames = trailerHeader.ToString().Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries);
            checksumRequest = TrailerChecksumMerger.RegisterExpectedTrailers(trailerNames, checksumRequest);
        }

        try
        {
            // Use PipeReader from the request body
            var reader = Request.BodyReader;

            // Check if there's a chunk validator from the authentication middleware (for streaming uploads)
            var chunkValidator = HttpContext.Items["ChunkValidator"] as IChunkSignatureValidator;

            // Guard: if client uses aws-chunked encoding but no validator was created, reject early.
            if (chunkValidator == null && Request.Headers["Content-Encoding"].ToString().Contains("aws-chunked"))
                return S3Error("NotImplemented", "The specified streaming upload method is not supported.", $"/{bucketName}/{key}", 501);

            var partResult = chunkValidator != null
                ? await _multipartStorage.UploadPartAsync(bucketName, key, uploadId, partNumber, reader, chunkValidator, checksumRequest, expectedMd5, cancellationToken)
                : await _multipartStorage.UploadPartAsync(bucketName, key, uploadId, partNumber, reader, checksumRequest, expectedMd5, cancellationToken);

            if (!partResult.IsSuccess)
            {
                // Handle specific error cases
                if (partResult.ErrorCode == "BadDigest")
                {
                    _logger.LogWarning("Content-MD5 mismatch for part {PartNumber} of upload {UploadId}", partNumber, uploadId);
                    return S3Error("BadDigest", partResult.ErrorMessage!, $"/{bucketName}/{key}", 400);
                }

                if (partResult.ErrorCode == "InvalidChecksum")
                {
                    _logger.LogWarning("Checksum validation failed for part {PartNumber} of upload {UploadId}: {ErrorMessage}",
                        partNumber, uploadId, partResult.ErrorMessage);
                    return S3Error("InvalidChecksum", partResult.ErrorMessage!, $"/{bucketName}/{key}", 400);
                }

                // If we had a chunk validator and the operation failed, it's likely due to invalid signature
                if (chunkValidator != null || partResult.ErrorCode == "SignatureDoesNotMatch")
                {
                    _logger.LogWarning("Chunk signature validation failed for part {PartNumber} of upload {UploadId}", partNumber, uploadId);
                    return S3Error("SignatureDoesNotMatch", "The request signature we calculated does not match the signature you provided.", $"/{bucketName}/{key}", 403);
                }

                // Otherwise, generic error
                _logger.LogError("Failed to upload part {PartNumber} of upload {UploadId}: {ErrorCode} - {ErrorMessage}",
                    partNumber, uploadId, partResult.ErrorCode, partResult.ErrorMessage);
                return StorageError(partResult, $"/{bucketName}/{key}");
            }

            var part = partResult.Value!;
            Response.Headers.Append("ETag", $"\"{part.ETag}\"");

            // Add checksum headers if present
            if (!string.IsNullOrEmpty(part.ChecksumCRC32))
                Response.Headers.Append("x-amz-checksum-crc32", part.ChecksumCRC32);
            if (!string.IsNullOrEmpty(part.ChecksumCRC32C))
                Response.Headers.Append("x-amz-checksum-crc32c", part.ChecksumCRC32C);
            if (!string.IsNullOrEmpty(part.ChecksumSHA1))
                Response.Headers.Append("x-amz-checksum-sha1", part.ChecksumSHA1);
            if (!string.IsNullOrEmpty(part.ChecksumSHA256))
                Response.Headers.Append("x-amz-checksum-sha256", part.ChecksumSHA256);
            if (!string.IsNullOrEmpty(part.ChecksumCRC64NVME))
                Response.Headers.Append("x-amz-checksum-crc64nvme", part.ChecksumCRC64NVME);

            return Ok();
        }
        catch (InvalidOperationException ex)
        {
            _logger.LogError(ex, "Failed to upload part {PartNumber} of upload {UploadId}", partNumber, uploadId);
            return S3Error("InternalError", "We encountered an internal error. Please try again.", $"{bucketName}/{key}", 500);
        }
    }

    private async Task<IActionResult> HandleUploadPartCopy(
        string bucketName,
        string key,
        int partNumber,
        string uploadId,
        CancellationToken cancellationToken)
    {
        try
        {
            // Check if this part already exists (idempotent retry handling)
            // This prevents unnecessary re-copying when clients retry due to timeout
            var existingParts = await _multipartStorage.ListPartsAsync(bucketName, key, uploadId, cancellationToken);
            if (!existingParts.IsSuccess)
            {
                return StorageError(existingParts, $"/{bucketName}/{key}");
            }
            var existingPart = existingParts.Value!.FirstOrDefault(p => p.PartNumber == partNumber);

            if (existingPart != null)
            {
                _logger.LogInformation(
                    "UploadPartCopy part {PartNumber} already exists for upload {UploadId}, returning existing part (idempotent retry)",
                    partNumber, uploadId);

                // Return the existing part information
                Response.Headers.Append("x-amz-copy-source-version-id", "null");

                // Add checksum headers if present
                if (!string.IsNullOrEmpty(existingPart.ChecksumCRC32))
                    Response.Headers.Append("x-amz-checksum-crc32", existingPart.ChecksumCRC32);
                if (!string.IsNullOrEmpty(existingPart.ChecksumCRC32C))
                    Response.Headers.Append("x-amz-checksum-crc32c", existingPart.ChecksumCRC32C);
                if (!string.IsNullOrEmpty(existingPart.ChecksumSHA1))
                    Response.Headers.Append("x-amz-checksum-sha1", existingPart.ChecksumSHA1);
                if (!string.IsNullOrEmpty(existingPart.ChecksumSHA256))
                    Response.Headers.Append("x-amz-checksum-sha256", existingPart.ChecksumSHA256);
                if (!string.IsNullOrEmpty(existingPart.ChecksumCRC64NVME))
                    Response.Headers.Append("x-amz-checksum-crc64nvme", existingPart.ChecksumCRC64NVME);

                // Return CopyPartResult XML response
                var cachedResult = new CopyPartResult
                {
                    LastModified = existingPart.LastModified.ToString("yyyy-MM-dd'T'HH:mm:ss.fff'Z'"),
                    ETag = $"\"{existingPart.ETag}\"",
                    ChecksumCRC32 = existingPart.ChecksumCRC32,
                    ChecksumCRC32C = existingPart.ChecksumCRC32C,
                    ChecksumCRC64NVME = existingPart.ChecksumCRC64NVME,
                    ChecksumSHA1 = existingPart.ChecksumSHA1,
                    ChecksumSHA256 = existingPart.ChecksumSHA256
                };

                Response.ContentType = "application/xml";
                return Ok(cachedResult);
            }

            // Parse x-amz-copy-source header
            if (!Request.Headers.TryGetValue("x-amz-copy-source", out var copySourceValue))
            {
                return S3Error("InvalidArgument", "x-amz-copy-source header is required for copy operations", $"/{bucketName}/{key}", 400);
            }

            var copySource = copySourceValue.ToString();

            // Copy source format: /sourceBucket/sourceKey or sourceBucket/sourceKey
            var copySourceParts = copySource.TrimStart('/').Split('/', 2);
            if (copySourceParts.Length != 2)
            {
                return S3Error("InvalidArgument", "Invalid x-amz-copy-source format. Expected: /sourceBucket/sourceKey", $"/{bucketName}/{key}", 400);
            }

            var sourceBucketName = Uri.UnescapeDataString(copySourceParts[0]);
            var sourceKey = Uri.UnescapeDataString(copySourceParts[1]);

            // Parse optional byte range header (x-amz-copy-source-range: bytes=start-end)
            long? byteRangeStart = null;
            long? byteRangeEnd = null;

            if (Request.Headers.TryGetValue("x-amz-copy-source-range", out var rangeValue))
            {
                var rangeStr = rangeValue.ToString();
                if (rangeStr.StartsWith("bytes=", StringComparison.OrdinalIgnoreCase))
                {
                    var bytesRange = rangeStr.Substring(6); // Remove "bytes=" prefix
                    var rangeParts = bytesRange.Split('-');

                    if (rangeParts.Length == 2 &&
                        long.TryParse(rangeParts[0], out var start) &&
                        long.TryParse(rangeParts[1], out var end))
                    {
                        byteRangeStart = start;
                        byteRangeEnd = end;
                    }
                    else
                    {
                        return S3Error("InvalidArgument", "Invalid x-amz-copy-source-range format. Expected: bytes=start-end", $"/{bucketName}/{key}", 400);
                    }
                }
            }

            _logger.LogInformation(
                "UploadPartCopy: source={SourceBucket}/{SourceKey}, dest={DestBucket}/{DestKey}, part={PartNumber}, uploadId={UploadId}, range={RangeStart}-{RangeEnd}",
                sourceBucketName, sourceKey, bucketName, key, partNumber, uploadId, byteRangeStart, byteRangeEnd);

            // Evaluate copy-source conditional headers
            var hasCopySourceConditionals =
                Request.Headers.ContainsKey("x-amz-copy-source-if-match") ||
                Request.Headers.ContainsKey("x-amz-copy-source-if-none-match") ||
                Request.Headers.ContainsKey("x-amz-copy-source-if-modified-since") ||
                Request.Headers.ContainsKey("x-amz-copy-source-if-unmodified-since");

            if (hasCopySourceConditionals)
            {
                var sourceInfo = await _objectStorage.GetObjectInfoAsync(sourceBucketName, sourceKey, cancellationToken);
                if (sourceInfo == null)
                    return S3Error("NoSuchKey", "The specified source key does not exist.", $"/{sourceBucketName}/{sourceKey}", 404);

                var condStatus = ConditionalRequestEvaluator.EvaluateCopySource(
                    sourceInfo.ETag,
                    sourceInfo.LastModified,
                    Request.Headers["x-amz-copy-source-if-match"],
                    Request.Headers["x-amz-copy-source-if-none-match"],
                    Request.Headers["x-amz-copy-source-if-modified-since"],
                    Request.Headers["x-amz-copy-source-if-unmodified-since"]);
                if (condStatus == 412)
                    return S3Error("PreconditionFailed", "At least one of the pre-conditions you specified did not hold.", $"/{sourceBucketName}/{sourceKey}", 412);
            }

            // Parse and validate checksum headers
            var checksum = ChecksumHeaderParser.Parse(Request.Headers);
            if (!checksum.IsValid)
            {
                return S3Error(checksum.ErrorCode!, checksum.ErrorMessage!, $"/{bucketName}/{key}", 400);
            }

            // Build checksum request if any checksums were provided
            ChecksumRequest? checksumRequest = null;
            if (checksum.Algorithm != null || checksum.CRC32 != null || checksum.CRC32C != null ||
                checksum.SHA1 != null || checksum.SHA256 != null || checksum.CRC64NVME != null)
            {
                checksumRequest = new ChecksumRequest
                {
                    Algorithm = checksum.Algorithm,
                    ProvidedChecksums = new Dictionary<string, string>()
                };

                if (checksum.CRC32 != null) checksumRequest.ProvidedChecksums["CRC32"] = checksum.CRC32;
                if (checksum.CRC32C != null) checksumRequest.ProvidedChecksums["CRC32C"] = checksum.CRC32C;
                if (checksum.SHA1 != null) checksumRequest.ProvidedChecksums["SHA1"] = checksum.SHA1;
                if (checksum.SHA256 != null) checksumRequest.ProvidedChecksums["SHA256"] = checksum.SHA256;
                if (checksum.CRC64NVME != null) checksumRequest.ProvidedChecksums["CRC64NVME"] = checksum.CRC64NVME;
            }

            // Call the facade to copy the object part
            var uploadPart = await _objectStorage.CopyObjectPartAsync(
                sourceBucketName,
                sourceKey,
                bucketName,
                key,
                uploadId,
                partNumber,
                byteRangeStart,
                byteRangeEnd,
                checksumRequest,
                cancellationToken);

            if (uploadPart == null)
            {
                // Check if source object exists
                var sourceExists = await _objectStorage.ObjectExistsAsync(sourceBucketName, sourceKey, cancellationToken);
                if (!sourceExists)
                {
                    return S3Error("NoSuchKey", "The specified key does not exist.", $"/{sourceBucketName}/{sourceKey}", 404);
                }

                // Check if the byte range is invalid
                if (byteRangeStart.HasValue || byteRangeEnd.HasValue)
                {
                    return S3Error("InvalidRange", "The requested range is not satisfiable", $"/{sourceBucketName}/{sourceKey}", 416);
                }

                // Generic error
                return S3Error("InternalError", "We encountered an internal error. Please try again.", $"/{bucketName}/{key}", 500);
            }

            // Return success with copy metadata
            Response.Headers.Append("x-amz-copy-source-version-id", "null"); // No versioning support yet

            // Add checksum headers if present
            if (!string.IsNullOrEmpty(uploadPart.ChecksumCRC32))
                Response.Headers.Append("x-amz-checksum-crc32", uploadPart.ChecksumCRC32);
            if (!string.IsNullOrEmpty(uploadPart.ChecksumCRC32C))
                Response.Headers.Append("x-amz-checksum-crc32c", uploadPart.ChecksumCRC32C);
            if (!string.IsNullOrEmpty(uploadPart.ChecksumSHA1))
                Response.Headers.Append("x-amz-checksum-sha1", uploadPart.ChecksumSHA1);
            if (!string.IsNullOrEmpty(uploadPart.ChecksumSHA256))
                Response.Headers.Append("x-amz-checksum-sha256", uploadPart.ChecksumSHA256);
            if (!string.IsNullOrEmpty(uploadPart.ChecksumCRC64NVME))
                Response.Headers.Append("x-amz-checksum-crc64nvme", uploadPart.ChecksumCRC64NVME);

            // Return CopyPartResult XML response
            var copyPartResult = new CopyPartResult
            {
                LastModified = uploadPart.LastModified.ToString("yyyy-MM-dd'T'HH:mm:ss.fff'Z'"),
                ETag = $"\"{uploadPart.ETag}\"",
                ChecksumCRC32 = uploadPart.ChecksumCRC32,
                ChecksumCRC32C = uploadPart.ChecksumCRC32C,
                ChecksumCRC64NVME = uploadPart.ChecksumCRC64NVME,
                ChecksumSHA1 = uploadPart.ChecksumSHA1,
                ChecksumSHA256 = uploadPart.ChecksumSHA256
            };

            Response.ContentType = "application/xml";
            return Ok(copyPartResult);
        }
        catch (Exception ex) when (ex is not OperationCanceledException and not StorageOverloadedException)
        {
            _logger.LogError(ex, "Error in UploadPartCopy for {Bucket}/{Key} part {PartNumber}", bucketName, key, partNumber);
            return S3Error("InternalError", "We encountered an internal error. Please try again.", $"/{bucketName}/{key}", 500);
        }
    }

    [HttpPost("{*key}")]
    [RequireQueryParameter("uploadId")]
    [RequireNoQueryParameters("uploads")]
    [S3Authorize(S3Operations.Write, S3ResourceType.Object)]
    public async Task<IActionResult> CompleteMultipartUpload(
        string bucketName,
        string key,
        [FromQuery] string uploadId,
        CancellationToken cancellationToken = default
    )
    {
        try
        {
            // Read the XML request body using PipeReader
            var xmlContent = await PipeReaderHelper.ReadAllTextAsync(Request.BodyReader, false, cancellationToken);

            // Deserialize XML without exception-driven control flow
            var deserializationResult = TryDeserializeCompleteRequest(xmlContent);
            if (!deserializationResult.IsSuccess)
            {
                return S3Error("MalformedXML", deserializationResult.ErrorMessage!, $"{bucketName}/{key}", 400);
            }

            var parts = deserializationResult.Value!;

            // Phase 2 Validation: Part number ordering (parts must be consecutive starting from 1)
            // Check if the provided parts are already in ascending order
            bool isInOrder = true;
            for (int i = 0; i < parts.Count - 1; i++)
            {
                if (parts[i].PartNumber >= parts[i + 1].PartNumber)
                {
                    isInOrder = false;
                    break;
                }
            }

            if (!isInOrder)
            {
                return S3Error("InvalidPartOrder", "The list of parts was not in ascending order. The parts list must be specified in order by part number.", $"{bucketName}/{key}", 400);
            }

            // Additional validation: Part numbers must be between 1 and 10000
            foreach (var part in parts)
            {
                if (part.PartNumber < 1 || part.PartNumber > 10000)
                {
                    return S3Error("InvalidPartOrder", "Part numbers must be between 1 and 10000.", $"{bucketName}/{key}", 400);
                }
            }

            var completeRequest = new CompleteMultipartUploadRequest
            {
                UploadId = uploadId,
                Parts = parts
            };

            return new S3HeartbeatedXmlResult(
                ct => CompleteAndBuildPayloadAsync(bucketName, key, completeRequest, ct),
                interval: TimeSpan.FromSeconds(_heartbeatOptions.IntervalSeconds),
                enabled: _heartbeatOptions.Enabled,
                logger: _logger);
        }
        catch (Exception ex) when (ex is not OperationCanceledException and not StorageOverloadedException)
        {
            _logger.LogError(ex, "Unexpected error completing multipart upload {UploadId} for key {Key} in bucket {BucketName}", uploadId, key, bucketName);
            return S3Error("InternalError", "We encountered an internal error. Please try again.", $"{bucketName}/{key}", 500);
        }
    }

    private async Task<HeartbeatedXmlPayload> CompleteAndBuildPayloadAsync(
        string bucketName,
        string key,
        CompleteMultipartUploadRequest request,
        CancellationToken cancellationToken)
    {
        var storageResult = await _multipartStorage.CompleteMultipartUploadAsync(bucketName, key, request, cancellationToken);

        if (!storageResult.IsSuccess)
        {
            var (status, code) = storageResult.ErrorCode switch
            {
                "NoSuchUpload" => (404, "NoSuchUpload"),
                "InvalidPart" => (400, "InvalidPart"),
                "EntityTooSmall" => (400, "EntityTooSmall"),
                _ => (500, "InternalError")
            };
            var s3Error = new S3Error
            {
                Code = code,
                Message = storageResult.ErrorMessage!,
                Resource = $"{bucketName}/{key}",
                RequestId = GetRequestId(),
                HostId = GetExtendedRequestId()
            };
            return new HeartbeatedXmlPayload(s3Error, FallbackStatusCode: status);
        }

        var completeResponse = storageResult.Value!;
        var result = new CompleteMultipartUploadResult
        {
            Location = $"http://{Request.Host}/{bucketName}/{key}",
            Bucket = bucketName,
            Key = key,
            ETag = $"\"{completeResponse.ETag}\"",
            ChecksumCRC32 = completeResponse.ChecksumCRC32,
            ChecksumCRC32C = completeResponse.ChecksumCRC32C,
            ChecksumCRC64NVME = completeResponse.ChecksumCRC64NVME,
            ChecksumSHA1 = completeResponse.ChecksumSHA1,
            ChecksumSHA256 = completeResponse.ChecksumSHA256
        };

        // Headers can only be added before the response body has started.
        // When heartbeat is active and has already ticked, HasStarted == true and the
        // checksum/version-id headers are omitted (clients still get checksums in XML body).
        if (!Response.HasStarted)
        {
            Response.Headers.Append("x-amz-version-id", "null");
            if (!string.IsNullOrEmpty(completeResponse.ChecksumCRC32))
                Response.Headers.Append("x-amz-checksum-crc32", completeResponse.ChecksumCRC32);
            if (!string.IsNullOrEmpty(completeResponse.ChecksumCRC32C))
                Response.Headers.Append("x-amz-checksum-crc32c", completeResponse.ChecksumCRC32C);
            if (!string.IsNullOrEmpty(completeResponse.ChecksumSHA1))
                Response.Headers.Append("x-amz-checksum-sha1", completeResponse.ChecksumSHA1);
            if (!string.IsNullOrEmpty(completeResponse.ChecksumSHA256))
                Response.Headers.Append("x-amz-checksum-sha256", completeResponse.ChecksumSHA256);
            if (!string.IsNullOrEmpty(completeResponse.ChecksumCRC64NVME))
                Response.Headers.Append("x-amz-checksum-crc64nvme", completeResponse.ChecksumCRC64NVME);
        }

        return new HeartbeatedXmlPayload(result);
    }

    [HttpDelete("{*key}")]
    [RequireQueryParameter("uploadId")]
    [S3Authorize(S3Operations.Delete, S3ResourceType.Object)]
    public async Task<IActionResult> AbortMultipartUpload(
        string bucketName,
        string key,
        [FromQuery] string uploadId,
        CancellationToken cancellationToken = default
    )
    {
        _logger.LogInformation("Aborting multipart upload {UploadId} for key {Key} in bucket {BucketName}", uploadId, key, bucketName);
        await _multipartStorage.AbortMultipartUploadAsync(bucketName, key, uploadId, cancellationToken);
        return NoContent();
    }

    [HttpGet("{*key}")]
    [RequireQueryParameter("uploadId")]
    [S3Authorize(S3Operations.Read, S3ResourceType.Object)]
    public async Task<IActionResult> ListParts(
        string bucketName,
        string key,
        [FromQuery] string uploadId,
        [FromQuery(Name = "part-number-marker")]
        int? partNumberMarker,
        [FromQuery(Name = "max-parts")] int? maxParts,
        CancellationToken cancellationToken = default
    )
    {
        var allParts = await _multipartStorage.ListPartsAsync(bucketName, key, uploadId, cancellationToken);
        if (!allParts.IsSuccess)
        {
            return StorageError(allParts, $"/{bucketName}/{key}");
        }

        // Cap max-parts to S3's maximum of 1000
        var effectiveMaxParts = Math.Min(maxParts ?? 1000, 1000);

        // Filter parts after the marker and sort by part number
        var filteredParts = allParts.Value!
            .Where(p => p.PartNumber > (partNumberMarker ?? 0))
            .OrderBy(p => p.PartNumber)
            .ToList();

        // Take only up to effectiveMaxParts
        var returnedParts = filteredParts.Take(effectiveMaxParts).ToList();
        var isTruncated = filteredParts.Count > effectiveMaxParts;

        var result = new ListPartsResult
        {
            Bucket = bucketName,
            Key = key,
            UploadId = uploadId,
            StorageClass = "STANDARD",
            PartNumberMarker = partNumberMarker ?? 0,
            MaxParts = effectiveMaxParts,
            IsTruncated = isTruncated,
            NextPartNumberMarker = isTruncated ? returnedParts.Last().PartNumber : null,
            Owner = new Owner(),
            Initiator = new Owner(),
            Parts = returnedParts.Select(p => new Part
            {
                PartNumber = p.PartNumber,
                LastModified = p.LastModified.ToString("yyyy-MM-dd'T'HH:mm:ss.fff'Z'"),
                ETag = $"\"{p.ETag}\"",
                Size = p.Size,
                ChecksumCRC32 = p.ChecksumCRC32,
                ChecksumCRC32C = p.ChecksumCRC32C,
                ChecksumCRC64NVME = p.ChecksumCRC64NVME,
                ChecksumSHA1 = p.ChecksumSHA1,
                ChecksumSHA256 = p.ChecksumSHA256
            }).ToList()
        };

        Response.ContentType = "application/xml";
        return Ok(result);
    }

    [HttpHead("{*key}")]
    [RequireQueryParameter("uploadId")]
    [S3Authorize(S3Operations.Read, S3ResourceType.Object)]
    public async Task<IActionResult> HeadParts(
        string bucketName,
        string key,
        [FromQuery] string uploadId,
        CancellationToken cancellationToken = default
    )
    {
        try
        {
            var partsResult = await _multipartStorage.ListPartsAsync(bucketName, key, uploadId, cancellationToken);
            if (!partsResult.IsSuccess)
            {
                // Keep HEAD errors bodyless while using the shared S3 status mapping.
                StorageError(partsResult, $"/{bucketName}/{key}");
                return new EmptyResult();
            }
            var parts = partsResult.Value!;

            // Preserve HEAD's existing requirement for upload metadata, even when
            // ListParts can recover stored parts without metadata (data-first).
            var uploads = await _multipartStorage.ListMultipartUploadsAsync(bucketName, cancellationToken);
            var uploadExists = uploads.Any(u => u.UploadId == uploadId && u.Key == key);

            if (!uploadExists)
            {
                Response.StatusCode = 404;
                Response.ContentType = "application/xml";
                return new EmptyResult();
            }

            // Add metadata to response headers for HEAD request
            Response.Headers.Append("x-amz-parts-count", parts.Count.ToString());
            if (parts.Any())
            {
                Response.Headers.Append("x-amz-last-part-number", parts.Max(p => p.PartNumber).ToString());
                Response.Headers.Append("x-amz-total-size", parts.Sum(p => p.Size).ToString());
            }

            return Ok();
        }
        catch (InvalidOperationException ex)
        {
            _logger.LogError(ex, "Failed to inspect multipart upload {UploadId}", uploadId);
            Response.StatusCode = 500;
            Response.ContentType = "application/xml";
            return new EmptyResult();
        }
    }
}
