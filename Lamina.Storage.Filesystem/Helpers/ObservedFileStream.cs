using System.Diagnostics;
using Lamina.Storage.Core.Diagnostics;

namespace Lamina.Storage.Filesystem.Helpers;

/// <summary>Observes the FileStream boundary, so time spent waiting on the HTTP peer is excluded.</summary>
internal sealed class ObservedFileStream : Stream
{
    private readonly Stream _inner;
    private readonly string _direction;
    private readonly StorageMetrics.IoMeasurement _sample;
    private long _pendingBytes;
    private long _busyTicks;
    private int _disposed;

    internal static Stream Wrap(Stream inner, string direction) =>
        StorageMetrics.ObserveStreams ? new ObservedFileStream(inner, direction) : inner;

    private ObservedFileStream(Stream inner, string direction)
    {
        _inner = inner;
        _direction = direction;
        _sample = StorageMetrics.StartIo(direction == "read" ? "read_stream" : "write_stream");
    }

    private void Count(int count)
    {
        // Keep the 4 KiB streaming path free of exporter callbacks on each chunk.
        _pendingBytes += count;
        if (_pendingBytes >= 1024 * 1024) PublishBytes();
    }

    private void PublishBytes()
    {
        StorageMetrics.CountBytes(_direction, _pendingBytes);
        _pendingBytes = 0;
    }

    private long Start() => Stopwatch.GetTimestamp();
    private void Finish(long start) => _busyTicks += Stopwatch.GetTimestamp() - start;

    public override bool CanRead => _inner.CanRead;
    public override bool CanSeek => _inner.CanSeek;
    public override bool CanWrite => _inner.CanWrite;
    public override long Length => _inner.Length;
    public override long Position { get => _inner.Position; set => _inner.Position = value; }
    public override long Seek(long offset, SeekOrigin origin) => _inner.Seek(offset, origin);
    public override void SetLength(long value) => _inner.SetLength(value);

    public override int Read(byte[] buffer, int offset, int count) => Read(buffer.AsSpan(offset, count));
    public override int Read(Span<byte> buffer)
    {
        var started = Start();
        try { var count = _inner.Read(buffer); Count(count); return count; }
        catch (Exception exception) { _sample.Fail(exception); throw; }
        finally { Finish(started); }
    }

    public override Task<int> ReadAsync(byte[] buffer, int offset, int count, CancellationToken cancellationToken) =>
        ReadAsync(buffer.AsMemory(offset, count), cancellationToken).AsTask();

    public override async ValueTask<int> ReadAsync(Memory<byte> buffer, CancellationToken cancellationToken = default)
    {
        var started = Start();
        try { var count = await _inner.ReadAsync(buffer, cancellationToken); Count(count); return count; }
        catch (Exception exception) { _sample.Fail(exception); throw; }
        finally { Finish(started); }
    }

    public override void Write(byte[] buffer, int offset, int count) => Write(buffer.AsSpan(offset, count));
    public override void Write(ReadOnlySpan<byte> buffer)
    {
        var started = Start();
        try { _inner.Write(buffer); Count(buffer.Length); }
        catch (Exception exception) { _sample.Fail(exception); throw; }
        finally { Finish(started); }
    }

    public override Task WriteAsync(byte[] buffer, int offset, int count, CancellationToken cancellationToken) =>
        WriteAsync(buffer.AsMemory(offset, count), cancellationToken).AsTask();

    public override async ValueTask WriteAsync(ReadOnlyMemory<byte> buffer, CancellationToken cancellationToken = default)
    {
        var started = Start();
        try { await _inner.WriteAsync(buffer, cancellationToken); Count(buffer.Length); }
        catch (Exception exception) { _sample.Fail(exception); throw; }
        finally { Finish(started); }
    }

    public override void Flush()
    {
        var started = Start();
        try { _inner.Flush(); }
        catch (Exception exception) { _sample.Fail(exception); throw; }
        finally { Finish(started); }
    }

    public override async Task FlushAsync(CancellationToken cancellationToken)
    {
        var started = Start();
        try { await _inner.FlushAsync(cancellationToken); }
        catch (Exception exception) { _sample.Fail(exception); throw; }
        finally { Finish(started); }
    }

    protected override void Dispose(bool disposing)
    {
        if (disposing && Interlocked.Exchange(ref _disposed, 1) == 0)
        {
            var started = Start();
            try { _inner.Dispose(); }
            catch (Exception exception) { _sample.Fail(exception); throw; }
            finally { Finish(started); Publish(); }
        }
        base.Dispose(disposing);
    }

    public override async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0) return;
        var started = Start();
        try { await _inner.DisposeAsync(); }
        catch (Exception exception) { _sample.Fail(exception); throw; }
        finally { Finish(started); Publish(); GC.SuppressFinalize(this); }
    }

    private void Publish()
    {
        PublishBytes();
        _sample.Complete(_busyTicks / (double)Stopwatch.Frequency);
    }
}
