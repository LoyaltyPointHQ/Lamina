using System.Diagnostics;
using System.Diagnostics.Metrics;
using Lamina.Storage.Core;
using Lamina.Storage.Filesystem.Configuration;
using Microsoft.Extensions.Options;

namespace Lamina.Storage.Filesystem;

/// <summary>Bounds actual directory scans, including uncached fallbacks and maintenance.</summary>
public sealed class FilesystemScanCoordinator
{
    internal static FilesystemScanCoordinator Shared { get; } = new(Options.Create(new FilesystemScanSettings()));
    private static readonly Meter Meter = new("Lamina.Storage.Listing");
    private static readonly UpDownCounter<long> Active = Meter.CreateUpDownCounter<long>("listing.scan.active");
    private static readonly UpDownCounter<long> Waiting = Meter.CreateUpDownCounter<long>("listing.scan.waiting");
    private static readonly Counter<long> Rejected = Meter.CreateCounter<long>("listing.scan.rejected");
    private static readonly Histogram<double> WaitTime = Meter.CreateHistogram<double>("listing.scan.wait", "ms");
    private readonly object _sync = new();
    private readonly FilesystemScanSettings _settings;
    private readonly LinkedList<Waiter> _foreground = new();
    private readonly LinkedList<Waiter> _background = new();
    private int _active;
    private int _activeBackground;

    public FilesystemScanCoordinator(IOptions<FilesystemScanSettings> settings)
    {
        settings.Value.Validate();
        _settings = settings.Value;
    }

    public int ActiveScans { get { lock (_sync) return _active; } }
    public int WaitingScans { get { lock (_sync) return _foreground.Count + _background.Count; } }
    internal int QueueCapacity => _settings.QueueCapacity;
    /// <summary>All waiting slots are occupied; this is queue saturation, not a storage latency probe.</summary>
    public bool IsSaturated => WaitingScans >= _settings.QueueCapacity;
    public ValueTask<IDisposable> AcquireBackgroundAsync(CancellationToken cancellationToken = default) => AcquireAsync(cancellationToken, true);

    public async ValueTask<IDisposable> AcquireAsync(CancellationToken cancellationToken = default, bool background = false)
    {
        cancellationToken.ThrowIfCancellationRequested();
        var started = Stopwatch.GetTimestamp();
        Waiter waiter;
        lock (_sync)
        {
            if (_active < _settings.MaxConcurrency && (!background || (_activeBackground < _settings.MaxBackgroundConcurrency && _foreground.Count == 0)))
                return Grant(background);
            if (_foreground.Count + _background.Count >= _settings.QueueCapacity)
            {
                Rejected.Add(1);
                throw new StorageOverloadedException("Filesystem scan queue is full.");
            }
            waiter = new Waiter(background);
            waiter.Node = (background ? _background : _foreground).AddLast(waiter);
            Waiting.Add(1);
        }
        using var registration = cancellationToken.Register(() =>
        {
            lock (_sync)
            {
                if (waiter.Node!.List is not { } list) return;
                list.Remove(waiter.Node);
                Waiting.Add(-1);
                waiter.Completion.TrySetCanceled(cancellationToken);
            }
        });
        try { return await waiter.Completion.Task.ConfigureAwait(false); }
        finally { WaitTime.Record(Stopwatch.GetElapsedTime(started).TotalMilliseconds); }
    }

    private IDisposable Grant(bool background)
    {
        _active++;
        if (background) _activeBackground++;
        Active.Add(1);
        return new Lease(this, background);
    }

    private void Release(bool background)
    {
        lock (_sync)
        {
            _active--;
            if (background) _activeBackground--;
            Active.Add(-1);
            while (_active < _settings.MaxConcurrency)
            {
                var node = _foreground.First ?? (_activeBackground < _settings.MaxBackgroundConcurrency ? _background.First : null);
                if (node == null) break;
                node.List!.Remove(node);
                Waiting.Add(-1);
                node.Value.Completion.SetResult(Grant(node.Value.Background));
            }
        }
    }

    private sealed class Waiter(bool background)
    {
        public bool Background { get; } = background;
        public LinkedListNode<Waiter>? Node;
        public TaskCompletionSource<IDisposable> Completion { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
    }

    private sealed class Lease(FilesystemScanCoordinator owner, bool background) : IDisposable
    {
        private FilesystemScanCoordinator? _owner = owner;
        public void Dispose() => Interlocked.Exchange(ref _owner, null)?.Release(background);
    }
}
