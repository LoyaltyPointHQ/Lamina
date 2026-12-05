using System.Collections.Concurrent;
using System.Diagnostics.Metrics;
using Lamina.WebApi.Controllers;
using Lamina.WebApi.Helpers;
using Microsoft.AspNetCore.Http.Features;
using Microsoft.AspNetCore.Mvc.Controllers;

namespace Lamina.WebApi.Middleware;

/// <summary>Observes the S3 pipeline without buffering bodies or labelling metrics with request data.</summary>
public sealed class S3RequestMetricsMiddleware(RequestDelegate next, TimeProvider clock)
{
    public async Task InvokeAsync(HttpContext context)
    {
        if (GetOperation(context) is not { } operation)
        {
            await next(context);
            return;
        }

        var state = new S3RequestMeasurement(operation, clock, context);
        var features = context.Features;
        var requestStream = context.Request.Body;
        IRequestBodyPipeFeature? requestPipe = null;
        MeasuredRequestPipe? measuredRequest = null;
        MeasuredBodyStream? measuredStream = null;
        if (features.Get<IHttpRequestBodyDetectionFeature>()?.CanHaveBody != false)
        {
            // Capture the server's reader before wrapping the stream. It may depend on the current Body.
            var requestReader = context.Request.BodyReader;
            requestPipe = features.Get<IRequestBodyPipeFeature>();
            measuredRequest = new MeasuredRequestPipe(requestReader, state);
            measuredStream = new MeasuredBodyStream(requestStream, state, reading: true);
            context.Request.Body = measuredStream;
            features.Set<IRequestBodyPipeFeature>(measuredRequest);
        }

        var responseBody = features.Get<IHttpResponseBodyFeature>()!;
        var measuredResponse = new MeasuredResponseBody(responseBody, state);
        features.Set<IHttpResponseBodyFeature>(measuredResponse);
        context.Response.OnStarting(() =>
        {
            state.StartResponse();
            return Task.CompletedTask;
        });
        context.Response.OnCompleted(() =>
        {
            // The server can finish flushing a writer after the middleware pipeline returned.
            if (!state.IsRequestAborted) measuredResponse.PublishPending();
            state.Finish();
            return Task.CompletedTask;
        });
        try
        {
            await next(context);
        }
        catch (Exception exception)
        {
            state.Finish(exception);
            throw;
        }
        finally
        {
            if (ReferenceEquals(features.Get<IHttpResponseBodyFeature>(), measuredResponse))
                features.Set(responseBody);
            if (measuredRequest != null && ReferenceEquals(features.Get<IRequestBodyPipeFeature>(), measuredRequest))
                features.Set(requestPipe);
            if (measuredStream != null && ReferenceEquals(context.Request.Body, measuredStream))
                context.Request.Body = requestStream;
        }
    }

    private static string? GetOperation(HttpContext context)
    {
        var endpoint = context.GetEndpoint()?.Metadata.GetMetadata<ControllerActionDescriptor>();
        var controller = endpoint?.ControllerTypeInfo.AsType();
        if (controller != typeof(S3BucketsController)
            && controller != typeof(S3ObjectsController)
            && controller != typeof(S3MultipartController))
            return null;

        return endpoint!.ActionName switch
        {
            "ListObjects" when S3RequestVariants.IsListV2(context.Request.Query) => "ListObjectsV2",
            "PutObject" when S3RequestVariants.GetCopyObjectSource(context.Request.Headers) != null => "CopyObject",
            "UploadPart" when S3RequestVariants.IsUploadPartCopy(context.Request.Headers) => "UploadPartCopy",
            "CreateBucket" or "ListBuckets" or "GetBucketLocation" or "GetBucketVersioning"
                or "DeleteBucket" or "HeadBucket" or "PutBucketLifecycleConfiguration"
                or "GetBucketLifecycleConfiguration" or "DeleteBucketLifecycle"
                or "ListMultipartUploads" or "InitiateMultipartUpload" or "UploadPart"
                or "CompleteMultipartUpload" or "AbortMultipartUpload" or "ListParts" or "HeadParts"
                or "ListObjects" or "PutObject" or "GetObject" or "DeleteObject" or "HeadObject"
                or "DeleteMultipleObjects" or "PutObjectTagging" or "GetObjectTagging"
                or "DeleteObjectTagging" => endpoint.ActionName,
            _ => "Other"
        };
    }
}

internal sealed class S3RequestMeasurement
{
    private static readonly Meter Meter = new("Lamina.S3");
    private static readonly Counter<long> Started = Meter.CreateCounter<long>("s3.requests.started");
    private static readonly Counter<long> Completed = Meter.CreateCounter<long>("s3.requests.completed");
    private static readonly Histogram<double> ResponseStart = Meter.CreateHistogram<double>("s3.response.start", "s");
    private static readonly Histogram<double> Duration = Meter.CreateHistogram<double>("s3.request.duration", "s");
    private static readonly Histogram<double> BodyRead = Meter.CreateHistogram<double>("s3.request.body_read", "s");
    private static readonly UpDownCounter<long> BodyReadsActive = Meter.CreateUpDownCounter<long>("s3.request.body_read.active");
    private static readonly Counter<long> Transfer = Meter.CreateCounter<long>("s3.transfer.bytes", "By");
    private static readonly Counter<long> StreamAborts = Meter.CreateCounter<long>("s3.stream.aborts");
    private static readonly ConcurrentDictionary<string, ConcurrentDictionary<S3RequestMeasurement, byte>> ActiveByOperation = new();

    static S3RequestMeasurement()
    {
        Meter.CreateObservableGauge<long>("s3.requests.active", () =>
            ObservePhases((count, _) => count));
        Meter.CreateObservableGauge<double>("s3.requests.oldest", () =>
            ObservePhases((_, oldest) => oldest), "s");
    }

    private readonly string _operation;
    private readonly TimeProvider _clock;
    private readonly HttpContext _context;
    private readonly CancellationToken _requestAborted;
    private readonly long _started;
    private readonly ConcurrentDictionary<S3RequestMeasurement, byte> _active;
    private long _bodyReadTicks;
    private long _sent;
    private int _bodyWasRead;
    private int _headersStarted;
    private int _finished;

    private KeyValuePair<string, object?> Operation => new("operation", _operation);

    public S3RequestMeasurement(string operation, TimeProvider clock, HttpContext context)
    {
        _operation = operation;
        _clock = clock;
        _context = context;
        _requestAborted = context.RequestAborted;
        _started = clock.GetTimestamp();
        _active = ActiveByOperation.GetOrAdd(operation, static _ => new());
        _active.TryAdd(this, 0);
        Started.Add(1, Operation);
    }

    public long Now() => _clock.GetTimestamp();
    public bool IsRequestAborted => _requestAborted.IsCancellationRequested;

    public ValueTask<T> ObserveBodyRead<T>(ValueTask<T> read) => read.IsCompleted ? read : AwaitBodyRead(read);

    private async ValueTask<T> AwaitBodyRead<T>(ValueTask<T> read)
    {
        BodyReadsActive.Add(1, Operation);
        try { return await read; }
        finally { BodyReadsActive.Add(-1, Operation); }
    }

    public void RecordBodyRead(long started)
    {
        Interlocked.Add(ref _bodyReadTicks, _clock.GetElapsedTime(started).Ticks);
        Volatile.Write(ref _bodyWasRead, 1);
    }

    public void RecordReceived(long bytes)
    {
        if (bytes > 0) Transfer.Add(bytes, Operation, new("direction", "received"));
    }

    public void RecordSent(long bytes)
    {
        if (bytes <= 0 || HttpMethods.IsHead(_context.Request.Method)) return;
        Interlocked.Add(ref _sent, bytes);
        Transfer.Add(bytes, Operation, new("direction", "sent"));
    }

    public void StartResponse()
    {
        if (Volatile.Read(ref _finished) != 0 || Interlocked.Exchange(ref _headersStarted, 1) != 0) return;
        ResponseStart.Record(_clock.GetElapsedTime(_started).TotalSeconds, Operation);
    }

    public void Finish(Exception? exception = null)
    {
        if (Interlocked.Exchange(ref _finished, 1) != 0) return;
        _active.TryRemove(this, out _);
        var headersStarted = _context.Response.HasStarted || Volatile.Read(ref _headersStarted) != 0;
        var status = exception is BadHttpRequestException badRequest && !headersStarted
            ? badRequest.StatusCode
            : _context.Response.StatusCode;
        var statusClass = !headersStarted && (_requestAborted.IsCancellationRequested
            || exception is not null and not BadHttpRequestException)
            ? "no_status"
            : status switch
            {
                >= 100 and < 200 => "1xx",
                >= 200 and < 300 => "2xx",
                >= 300 and < 400 => "3xx",
                >= 400 and < 500 => "4xx",
                >= 500 and < 600 => "5xx",
                _ => "no_status"
            };
        var timeout = exception is TimeoutException or BadHttpRequestException { StatusCode: StatusCodes.Status408RequestTimeout }
            || exception?.InnerException is TimeoutException;
        var canceled = !timeout && _requestAborted.IsCancellationRequested
            && (exception == null || exception is OperationCanceledException);
        var incompleteBody = headersStarted && status is >= 200 and < 300 and not 204 and not 205
            && !HttpMethods.IsHead(_context.Request.Method)
            && _context.Response.ContentLength is long expected
            && Interlocked.Read(ref _sent) < expected;
        var transportOutcome = canceled ? "client_canceled"
            : timeout ? "timeout"
            : (exception is not null and not BadHttpRequestException || incompleteBody) ? "failed"
            : "completed";
        var outcome = transportOutcome == "completed" && S3ResponseOutcome.HasLogicalError(_context)
            ? "s3_error"
            : transportOutcome;
        Completed.Add(1, Operation, new("outcome", outcome), new("status_class", statusClass));
        Duration.Record(_clock.GetElapsedTime(_started).TotalSeconds, Operation);
        if (Volatile.Read(ref _bodyWasRead) != 0)
            BodyRead.Record(TimeSpan.FromTicks(Interlocked.Read(ref _bodyReadTicks)).TotalSeconds, Operation);
        if (headersStarted && transportOutcome != "completed")
        {
            var reason = canceled ? "client_canceled" : timeout ? "timeout"
                : exception is IOException ? "io" : "other";
            StreamAborts.Add(1, Operation, new("reason", reason));
        }
    }

    private static IEnumerable<Measurement<T>> ObservePhases<T>(Func<long, double, T> sample) where T : struct
    {
        foreach (var (operation, requests) in ActiveByOperation)
        {
            long before = 0, after = 0;
            double oldestBefore = 0, oldestAfter = 0;
            foreach (var (request, _) in requests)
            {
                var age = request._clock.GetElapsedTime(request._started).TotalSeconds;
                if (Volatile.Read(ref request._headersStarted) == 0)
                {
                    before++;
                    oldestBefore = Math.Max(oldestBefore, age);
                }
                else
                {
                    after++;
                    oldestAfter = Math.Max(oldestAfter, age);
                }
            }

            yield return new Measurement<T>(sample(before, oldestBefore), new KeyValuePair<string, object?>("operation", operation), new KeyValuePair<string, object?>("phase", "before_headers"));
            yield return new Measurement<T>(sample(after, oldestAfter), new KeyValuePair<string, object?>("operation", operation), new KeyValuePair<string, object?>("phase", "after_headers"));
        }
    }
}

internal static class S3ResponseOutcome
{
    private static readonly object LogicalError = new();

    internal static void MarkLogicalError(HttpContext context) => context.Items[LogicalError] = true;
    internal static bool HasLogicalError(HttpContext context) => context.Items.ContainsKey(LogicalError);
}
