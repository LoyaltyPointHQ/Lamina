using System.Diagnostics;
using System.Diagnostics.Metrics;
using System.Threading.Channels;

namespace Lamina.Storage.Core.Integrity;

public sealed class IntegrityPersistenceQueue
{
    private static readonly Meter Meter = new("Lamina.Integrity");
    private static readonly UpDownCounter<long> Pending = Meter.CreateUpDownCounter<long>("integrity.queue.pending");
    private static readonly Histogram<double> Wait = Meter.CreateHistogram<double>("integrity.queue.wait", "ms");
    private readonly Channel<ObjectIntegrityWrite> _channel;
    private readonly object _sync = new();
    private readonly HashSet<WriteIdentity> _queued = new();
    private bool _completed;
    private static readonly Counter<long> Coalesced = Meter.CreateCounter<long>("integrity.queue.coalesced");
    public bool Enabled { get; }

    public IntegrityPersistenceQueue(IntegrityPersistenceSettings settings)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(settings.Capacity, 1);
        ArgumentOutOfRangeException.ThrowIfLessThan(settings.Workers, 1);
        Enabled = settings.Enabled;
        _channel = Channel.CreateBounded<ObjectIntegrityWrite>(new BoundedChannelOptions(settings.Capacity)
        {
            FullMode = BoundedChannelFullMode.Wait,
            SingleReader = false,
            SingleWriter = false
        });
    }

    public async ValueTask EnqueueAsync(ObjectIntegrityWrite write, CancellationToken cancellationToken)
    {
        var started = Stopwatch.GetTimestamp();
        // Copy before awaiting: no mutable request-owned state survives admission.
        var detached = write with { Checksums = new Dictionary<string, string>(write.Checksums) };
        var identity = WriteIdentity.From(detached);
        try
        {
            while (true)
            {
                cancellationToken.ThrowIfCancellationRequested();
                lock (_sync)
                {
                    if (_completed) throw new ChannelClosedException();
                    if (_queued.Contains(identity))
                    {
                        Coalesced.Add(1);
                        return;
                    }
                    if (_channel.Writer.TryWrite(detached))
                    {
                        _queued.Add(identity);
                        Pending.Add(1);
                        return;
                    }
                }
                if (!await _channel.Writer.WaitToWriteAsync(cancellationToken))
                    throw new ChannelClosedException();
            }
        }
        finally { Wait.Record(Stopwatch.GetElapsedTime(started).TotalMilliseconds); }
    }

    public async IAsyncEnumerable<ObjectIntegrityWrite> ReadAllAsync([System.Runtime.CompilerServices.EnumeratorCancellation] CancellationToken cancellationToken)
    {
        await foreach (var write in _channel.Reader.ReadAllAsync(cancellationToken))
        {
            lock (_sync)
            {
                _queued.Remove(WriteIdentity.From(write));
                Pending.Add(-1);
            }
            yield return write;
        }
    }

    // Identity includes expected metadata and all resulting checksums: different writes never coalesce.
    private sealed record WriteIdentity(string Bucket, string Key, long Size, DateTime Modified,
        ObjectIntegrityState? Expected, string ETag, string ContentType, string Checksums)
    {
        public static WriteIdentity From(ObjectIntegrityWrite write) => new(write.BucketName, write.Key,
            write.Size, write.DataLastModified, write.Expected, write.ETag, write.ContentType,
            System.Text.Json.JsonSerializer.Serialize(write.Checksums.OrderBy(x => x.Key, StringComparer.Ordinal)));
    }

    public void Complete()
    {
        lock (_sync)
        {
            _completed = true;
            _channel.Writer.TryComplete();
        }
    }
}
