using System.Collections.Concurrent;
using System.Diagnostics.Metrics;
using System.IO.Pipelines;
using System.Reflection;
using System.Xml.Linq;
using Lamina.Core.Models;
using Lamina.WebApi.ActionResults;
using Lamina.WebApi.Controllers;
using Lamina.WebApi.Middleware;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Http.Features;
using Microsoft.AspNetCore.Mvc;
using Microsoft.AspNetCore.Mvc.Controllers;
using Microsoft.AspNetCore.Routing;

namespace Lamina.WebApi.Tests;

[Collection("Prometheus contract")]
public class S3RequestMetricsMiddlewareTests
{
    [Fact]
    public async Task ResponseStartAndFullDuration_AreDistinctAndAbortedBodyIsNotSuccess()
    {
        using var metrics = new Samples();
        var clock = new TestClock();
        var context = CreateContext("GetObject", "GET", out var response);
        context.Response.ContentLength = 10;
        var error = new IOException("internal file and request data do not belong in tags");
        var middleware = new S3RequestMetricsMiddleware(async http =>
        {
            clock.Advance(10);
            metrics.Observe();
            Assert.Equal(1d, metrics.Last("s3.requests.active", "GetObject", "phase", "before_headers"));
            Assert.Equal(10d, metrics.Last("s3.requests.oldest", "GetObject", "phase", "before_headers"));

            await response.Start();
            await http.Response.Body.WriteAsync("abc"u8.ToArray());
            clock.Advance(20);
            metrics.Observe();
            Assert.Equal(1d, metrics.Last("s3.requests.active", "GetObject", "phase", "after_headers"));
            Assert.Equal(30d, metrics.Last("s3.requests.oldest", "GetObject", "phase", "after_headers"));
            throw error;
        }, clock);

        Assert.Same(error, await Assert.ThrowsAsync<IOException>(() => middleware.InvokeAsync(context)));
        await response.Complete();
        metrics.Observe();
        Assert.Equal(0d, metrics.Last("s3.requests.active", "GetObject", "phase", "before_headers"));
        Assert.Equal(0d, metrics.Last("s3.requests.active", "GetObject", "phase", "after_headers"));
        Assert.Equal(0d, metrics.Last("s3.requests.oldest", "GetObject", "phase", "after_headers"));
        Assert.Equal(10d, metrics.One("s3.response.start", "GetObject").Value);
        Assert.Equal(30d, metrics.One("s3.request.duration", "GetObject").Value);
        Assert.Equal(3d, metrics.One("s3.transfer.bytes", "GetObject").Value);
        Assert.Equal("io", metrics.One("s3.stream.aborts", "GetObject").Tags["reason"]);
        var completed = metrics.One("s3.requests.completed", "GetObject");
        Assert.Equal("2xx", completed.Tags["status_class"]);
        Assert.Equal("failed", completed.Tags["outcome"]);
    }

    [Fact]
    public async Task Pipes_CountOnlyConsumedBytesAndDoNotCountARepeatedReadTwice()
    {
        using var metrics = new Samples();
        var clock = new TestClock();
        var context = CreateContext("PutObject", "PUT", out var response);
        using var stream = new SlowReadStream("abcde"u8.ToArray(), clock);
        context.Request.Body = stream;

        var middleware = new S3RequestMetricsMiddleware(async http =>
        {
            var reader = http.Request.BodyReader;
            var first = await reader.ReadAsync();
            reader.AdvanceTo(first.Buffer.GetPosition(2));
            clock.Advance(100); // Time between reads is not spent reading the request body.
            var second = await reader.ReadAtLeastAsync(3);
            reader.AdvanceTo(second.Buffer.End);

            await response.Start();
            var writer = http.Response.BodyWriter;
            await writer.WriteAsync("12"u8.ToArray());
            WriteToBuffer(writer, '3');
            await writer.FlushAsync();
        }, clock);

        await middleware.InvokeAsync(context);
        await response.Complete();
        Assert.Equal(5d, metrics.Total("s3.transfer.bytes", "PutObject", "direction", "received"));
        Assert.Equal(3d, metrics.Total("s3.transfer.bytes", "PutObject", "direction", "sent"));
        Assert.True(stream.ReadSeconds > 0);
        Assert.Equal(stream.ReadSeconds, metrics.One("s3.request.body_read", "PutObject").Value);
    }

    [Fact]
    public async Task HeadDoesNotCountDeclaredBytesAndUnmatchedEndpointsAreExcluded()
    {
        using var metrics = new Samples();
        var context = CreateContext("HeadObject", "HEAD", out var response);
        context.Response.ContentLength = 12345;
        var middleware = new S3RequestMetricsMiddleware(_ => response.Start(), new TestClock());

        await middleware.InvokeAsync(context);
        await response.Complete();
        Assert.Equal(0d, metrics.Total("s3.transfer.bytes", "HeadObject", "direction", "sent"));
        Assert.Equal("completed", metrics.One("s3.requests.completed", "HeadObject").Tags["outcome"]);
        Assert.Equal(0d, metrics.Total("s3.stream.aborts", "HeadObject"));

        await middleware.InvokeAsync(new DefaultHttpContext());
        Assert.Single(metrics.Items, m => m.Name == "s3.requests.started");
    }

    [Fact]
    public async Task ClientCancellationIsSeparateFromTimeoutAndZeroesState()
    {
        using var metrics = new Samples();
        using var cancellation = new CancellationTokenSource();
        var context = CreateContext("ListObjects", "GET", out var response);
        context.Request.QueryString = new QueryString("?list-type=2&prefix=private-prefix");
        context.RequestAborted = cancellation.Token;
        var middleware = new S3RequestMetricsMiddleware(async _ =>
        {
            await response.Start();
            await cancellation.CancelAsync();
            cancellation.Token.ThrowIfCancellationRequested();
        }, new TestClock());

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => middleware.InvokeAsync(context));
        await response.Complete();
        Assert.Equal("client_canceled", metrics.One("s3.requests.completed", "ListObjectsV2").Tags["outcome"]);
        Assert.Equal("client_canceled", metrics.One("s3.stream.aborts", "ListObjectsV2").Tags["reason"]);
        Assert.DoesNotContain(metrics.Items.SelectMany(i => i.Tags.Values), tag => Equals(tag, "private-prefix"));
        metrics.Observe();
        Assert.Equal(0d, metrics.Last("s3.requests.active", "ListObjectsV2", "phase", "after_headers"));
    }

    [Fact]
    public async Task SlowRequestBody_IsVisibleWhileWaitingAndClearsAfterCancellation()
    {
        using var metrics = new Samples();
        using var cancellation = new CancellationTokenSource();
        var clock = new TestClock();
        var context = CreateContext("UploadPart", "PUT", out var response);
        context.RequestAborted = cancellation.Token;
        using var body = new WaitingReadStream();
        context.Request.Body = body;
        var middleware = new S3RequestMetricsMiddleware(async http =>
        {
            await http.Request.Body.ReadExactlyAsync(new byte[8], http.RequestAborted);
        }, clock);

        var request = middleware.InvokeAsync(context);
        Assert.False(request.IsCompleted);
        try
        {
            Assert.Equal(1d, metrics.Total("s3.request.body_read.active", "UploadPart"));
            clock.Advance(10);
        }
        finally { await cancellation.CancelAsync(); }

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => request);
        await response.Complete();
        Assert.Equal(0d, metrics.Total("s3.request.body_read.active", "UploadPart"));
        Assert.Equal(10d, metrics.One("s3.request.body_read", "UploadPart").Value);
    }

    [Theory]
    [InlineData(true, "2xx", "s3_error")]
    [InlineData(false, "4xx", "completed")]
    public async Task WellFormedMultipartErrorAfterHeartbeat_IsAnS3ErrorNotAStreamAbort(
        bool heartbeat, string statusClass, string outcome)
    {
        using var metrics = new Samples();
        var context = CreateContext("CompleteMultipartUpload", "POST", out var response);
        using var body = new HeartbeatResponseStream(response);
        context.Response.Body = body;
        var middleware = new S3RequestMetricsMiddleware(http =>
        {
            var result = new S3HeartbeatedXmlResult(async ct =>
            {
                if (heartbeat) await body.FirstFlush.Task.WaitAsync(TimeSpan.FromSeconds(5), ct);
                return new HeartbeatedXmlPayload(new S3Error { Code = "InvalidPart", Message = "Invalid part." }, 400);
            }, TimeSpan.FromMilliseconds(1), heartbeat);
            return result.ExecuteResultAsync(new ActionContext(http, new RouteData(), new ControllerActionDescriptor()));
        }, new TestClock());

        await middleware.InvokeAsync(context);
        await response.Complete();
        var completed = metrics.One("s3.requests.completed", "CompleteMultipartUpload");
        Assert.Equal(statusClass, completed.Tags["status_class"]);
        Assert.Equal(outcome, completed.Tags["outcome"]);
        Assert.Equal(0d, metrics.Total("s3.stream.aborts", "CompleteMultipartUpload"));
        body.Position = 0;
        var xml = XDocument.Load(body);
        Assert.Equal("Error", xml.Root?.Name.LocalName);
        Assert.Contains(xml.Descendants(), element => element.Name.LocalName == "Code" && element.Value == "InvalidPart");
    }

    private static void WriteToBuffer(PipeWriter writer, char value)
    {
        writer.GetSpan(1)[0] = (byte)value;
        writer.Advance(1);
    }

    private static DefaultHttpContext CreateContext(string action, string method, out TestResponseFeature response)
    {
        var context = new DefaultHttpContext();
        response = new TestResponseFeature();
        context.Features.Set<IHttpResponseFeature>(response);
        context.Response.Body = new MemoryStream();
        context.Request.Method = method;
        context.Request.Path = "/private-bucket/private-key";
        context.SetEndpoint(new Endpoint(_ => Task.CompletedTask,
            new EndpointMetadataCollection(new ControllerActionDescriptor
            {
                ControllerTypeInfo = typeof(S3ObjectsController).GetTypeInfo(),
                ActionName = action
            }),
            "fixture"));
        return context;
    }

    private sealed class TestClock : TimeProvider
    {
        private long _time;
        public override long TimestampFrequency => 1;
        public override long GetTimestamp() => _time;
        public void Advance(long seconds) => _time += seconds;
    }

    private sealed class SlowReadStream(byte[] content, TestClock clock) : MemoryStream(content)
    {
        public double ReadSeconds { get; private set; }

        public override ValueTask<int> ReadAsync(Memory<byte> buffer, CancellationToken cancellationToken = default)
        {
            const int readSeconds = 7;
            clock.Advance(readSeconds);
            ReadSeconds += readSeconds;
            return base.ReadAsync(buffer, cancellationToken);
        }
    }

    private sealed class WaitingReadStream : MemoryStream
    {
        private readonly TaskCompletionSource<int> _read = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public override ValueTask<int> ReadAsync(Memory<byte> buffer, CancellationToken cancellationToken = default) =>
            new(_read.Task.WaitAsync(cancellationToken));
    }

    private sealed class HeartbeatResponseStream(TestResponseFeature feature) : MemoryStream
    {
        public TaskCompletionSource FirstFlush { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public override async ValueTask WriteAsync(ReadOnlyMemory<byte> buffer, CancellationToken cancellationToken = default)
        {
            if (!feature.HasStarted) await feature.Start();
            await base.WriteAsync(buffer, cancellationToken);
        }

        public override async Task FlushAsync(CancellationToken cancellationToken)
        {
            await base.FlushAsync(cancellationToken);
            FirstFlush.TrySetResult();
        }
    }

    private sealed class TestResponseFeature : HttpResponseFeature
    {
        private readonly Stack<(Func<object, Task> Callback, object State)> _starting = new();
        private readonly Stack<(Func<object, Task> Callback, object State)> _completed = new();
        private bool _hasStarted;
        public override bool HasStarted => _hasStarted;
        public override void OnStarting(Func<object, Task> callback, object state) => _starting.Push((callback, state));
        public override void OnCompleted(Func<object, Task> callback, object state) => _completed.Push((callback, state));

        public async Task Start()
        {
            while (_starting.TryPop(out var entry)) await entry.Callback(entry.State);
            _hasStarted = true;
        }

        public async Task Complete()
        {
            while (_completed.TryPop(out var entry)) await entry.Callback(entry.State);
        }
    }

    private sealed class Samples : IDisposable
    {
        public readonly record struct Sample(string Name, double Value, Dictionary<string, object?> Tags);
        public ConcurrentQueue<Sample> Items { get; } = new();
        private readonly MeterListener _listener = new();

        public Samples()
        {
            _listener.InstrumentPublished = (instrument, listener) =>
            {
                if (instrument.Meter.Name == "Lamina.S3") listener.EnableMeasurementEvents(instrument);
            };
            _listener.SetMeasurementEventCallback<long>((i, v, t, _) => Record(i, v, t));
            _listener.SetMeasurementEventCallback<double>((i, v, t, _) => Record(i, v, t));
            _listener.Start();
        }

        private void Record(Instrument instrument, double value, ReadOnlySpan<KeyValuePair<string, object?>> tags) =>
            Items.Enqueue(new(instrument.Name, value, tags.ToArray().ToDictionary()));

        private IEnumerable<Sample> Match(string name, string operation, string? key, string? value) =>
            Items.Where(s => s.Name == name && Equals(s.Tags["operation"], operation)
                && (key == null || Equals(s.Tags[key], value)));

        public Sample One(string name, string operation) => Assert.Single(Match(name, operation, null, null));
        public double Last(string name, string operation, string key, string value) => Match(name, operation, key, value).Last().Value;
        public double Total(string name, string operation, string? key = null, string? value = null) =>
            Match(name, operation, key, value).Sum(x => x.Value);

        public void Observe() => _listener.RecordObservableInstruments();
        public void Dispose() => _listener.Dispose();
    }
}
