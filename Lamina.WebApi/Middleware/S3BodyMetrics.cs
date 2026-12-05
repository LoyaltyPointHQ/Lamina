using System.Buffers;
using System.IO.Pipelines;
using Microsoft.AspNetCore.Http.Features;

namespace Lamina.WebApi.Middleware;

internal sealed class MeasuredRequestPipe(PipeReader inner, S3RequestMeasurement measurement) : PipeReader, IRequestBodyPipeFeature
{
    private ReadOnlySequence<byte> _buffer;

    PipeReader IRequestBodyPipeFeature.Reader => this;

    public override void AdvanceTo(SequencePosition consumed) => AdvanceTo(consumed, consumed);

    public override void AdvanceTo(SequencePosition consumed, SequencePosition examined)
    {
        // Count only bytes consumed; ReadAsync can return previously examined data again.
        var bytes = _buffer.Slice(0, consumed).Length;
        inner.AdvanceTo(consumed, examined);
        _buffer = default;
        measurement.RecordReceived(bytes);
    }

    public override ValueTask<ReadResult> ReadAsync(CancellationToken cancellationToken = default) =>
        ReadAsync(null, cancellationToken);

    protected override ValueTask<ReadResult> ReadAtLeastAsyncCore(int minimumSize, CancellationToken cancellationToken) =>
        ReadAsync(minimumSize, cancellationToken);

    private async ValueTask<ReadResult> ReadAsync(int? minimumSize, CancellationToken cancellationToken)
    {
        var started = measurement.Now();
        try
        {
            var read = minimumSize.HasValue
                ? inner.ReadAtLeastAsync(minimumSize.Value, cancellationToken)
                : inner.ReadAsync(cancellationToken);
            var result = await measurement.ObserveBodyRead(read);
            _buffer = result.Buffer;
            return result;
        }
        finally { measurement.RecordBodyRead(started); }
    }

    public override bool TryRead(out ReadResult result)
    {
        if (!inner.TryRead(out result)) return false;
        _buffer = result.Buffer;
        return true;
    }

    public override void CancelPendingRead() => inner.CancelPendingRead();
    public override void Complete(Exception? exception = null) => inner.Complete(exception);
    public override ValueTask CompleteAsync(Exception? exception = null) => inner.CompleteAsync(exception);
}

internal sealed class MeasuredResponseBody(IHttpResponseBodyFeature inner, S3RequestMeasurement measurement) : IHttpResponseBodyFeature
{
    private MeasuredPipeWriter? _writer;

    public Stream Stream { get; } = new MeasuredBodyStream(inner.Stream, measurement, reading: false);
    public PipeWriter Writer => _writer ??= new MeasuredPipeWriter(inner.Writer, measurement);

    public void DisableBuffering() => inner.DisableBuffering();
    public Task StartAsync(CancellationToken cancellationToken = default) => inner.StartAsync(cancellationToken);

    public async Task CompleteAsync()
    {
        await inner.CompleteAsync();
        PublishPending();
    }

    public async Task SendFileAsync(string path, long offset, long? count, CancellationToken cancellationToken = default)
    {
        await inner.SendFileAsync(path, offset, count, cancellationToken);
        // No S3 action uses SendFileAsync directly. Do not stat a file just to measure an unspecified count.
        if (count.HasValue) measurement.RecordSent(count.Value);
    }

    public void PublishPending() => _writer?.PublishPending();

    private sealed class MeasuredPipeWriter(PipeWriter inner, S3RequestMeasurement measurement) : PipeWriter
    {
        private long _pending;

        public override bool CanGetUnflushedBytes => inner.CanGetUnflushedBytes;
        public override long UnflushedBytes => inner.UnflushedBytes;
        public override Memory<byte> GetMemory(int sizeHint = 0) => inner.GetMemory(sizeHint);
        public override Span<byte> GetSpan(int sizeHint = 0) => inner.GetSpan(sizeHint);

        public override void Advance(int bytes)
        {
            inner.Advance(bytes);
            Interlocked.Add(ref _pending, bytes);
        }

        public override async ValueTask<FlushResult> FlushAsync(CancellationToken cancellationToken = default)
        {
            var result = await inner.FlushAsync(cancellationToken);
            if (!result.IsCanceled && !result.IsCompleted) PublishPending();
            return result;
        }

        public override async ValueTask<FlushResult> WriteAsync(ReadOnlyMemory<byte> source, CancellationToken cancellationToken = default)
        {
            // Forward the native WriteAsync; Kestrel can start headers here without GetMemory.
            var result = await inner.WriteAsync(source, cancellationToken);
            if (!result.IsCanceled && !result.IsCompleted)
            {
                PublishPending();
                measurement.RecordSent(source.Length);
            }
            return result;
        }

        public override void CancelPendingFlush() => inner.CancelPendingFlush();

        public override void Complete(Exception? exception = null)
        {
            inner.Complete(exception);
            if (exception == null) PublishPending();
        }

        public override async ValueTask CompleteAsync(Exception? exception = null)
        {
            await inner.CompleteAsync(exception);
            if (exception == null) PublishPending();
        }

        internal void PublishPending() => measurement.RecordSent(Interlocked.Exchange(ref _pending, 0));
    }
}

// Use the original server stream and pipe independently. Adapting one to the other would add
// buffering, alter backpressure/cancellation and potentially count the same bytes twice.
internal sealed class MeasuredBodyStream(Stream inner, S3RequestMeasurement measurement, bool reading) : Stream
{
    public override bool CanRead => inner.CanRead;
    public override bool CanWrite => inner.CanWrite;
    public override bool CanSeek => inner.CanSeek;
    public override bool CanTimeout => inner.CanTimeout;
    public override int ReadTimeout { get => inner.ReadTimeout; set => inner.ReadTimeout = value; }
    public override int WriteTimeout { get => inner.WriteTimeout; set => inner.WriteTimeout = value; }
    public override long Length => inner.Length;
    public override long Position { get => inner.Position; set => inner.Position = value; }

    public override int Read(byte[] buffer, int offset, int count) => Read(buffer.AsSpan(offset, count));

    public override int Read(Span<byte> buffer)
    {
        var started = measurement.Now();
        try
        {
            var bytes = inner.Read(buffer);
            if (reading) measurement.RecordReceived(bytes);
            return bytes;
        }
        finally { if (reading) measurement.RecordBodyRead(started); }
    }

    public override async ValueTask<int> ReadAsync(Memory<byte> buffer, CancellationToken cancellationToken = default)
    {
        var started = measurement.Now();
        try
        {
            var read = inner.ReadAsync(buffer, cancellationToken);
            var bytes = await (reading ? measurement.ObserveBodyRead(read) : read);
            if (reading) measurement.RecordReceived(bytes);
            return bytes;
        }
        finally { if (reading) measurement.RecordBodyRead(started); }
    }

    public override Task<int> ReadAsync(byte[] buffer, int offset, int count, CancellationToken cancellationToken) =>
        ReadAsync(buffer.AsMemory(offset, count), cancellationToken).AsTask();

    public override void Write(byte[] buffer, int offset, int count) => Write(buffer.AsSpan(offset, count));

    public override void Write(ReadOnlySpan<byte> buffer)
    {
        inner.Write(buffer);
        if (!reading) measurement.RecordSent(buffer.Length);
    }

    public override async ValueTask WriteAsync(ReadOnlyMemory<byte> buffer, CancellationToken cancellationToken = default)
    {
        await inner.WriteAsync(buffer, cancellationToken);
        if (!reading) measurement.RecordSent(buffer.Length);
    }

    public override Task WriteAsync(byte[] buffer, int offset, int count, CancellationToken cancellationToken) =>
        WriteAsync(buffer.AsMemory(offset, count), cancellationToken).AsTask();

    protected override void Dispose(bool disposing)
    {
        if (disposing) inner.Dispose();
        base.Dispose(disposing);
    }

    public override ValueTask DisposeAsync() => inner.DisposeAsync();

    public override void Flush() => inner.Flush();
    public override Task FlushAsync(CancellationToken cancellationToken) => inner.FlushAsync(cancellationToken);
    public override long Seek(long offset, SeekOrigin origin) => inner.Seek(offset, origin);
    public override void SetLength(long value) => inner.SetLength(value);
}
