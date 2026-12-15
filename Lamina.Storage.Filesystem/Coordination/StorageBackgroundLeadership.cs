using System.Text;
using Lamina.Storage.Core.Coordination;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;

namespace Lamina.Storage.Filesystem.Coordination;

/// <summary>
/// Leadership leases kept as files on the shared storage itself: created exclusively, renewed by
/// rewriting them, taken over once their modification time is older than the TTL. Times are compared
/// as the storage server records them (a probe file), never against a replica's own clock. Needs no
/// byte-range locks and no service besides the storage.
/// </summary>
/// <remarks>
/// A holder that stalls past the TTL can still finish a write in progress after another replica has
/// taken over; it learns the loss at its next renewal. Use it for idempotent background work.
/// </remarks>
public sealed class StorageBackgroundLeadership : IBackgroundLeadership
{
    /// <summary>Directory under the data directory; never listed as a bucket.</summary>
    public const string DirectoryName = ".lamina-coordination";

    private readonly string _directory;
    private readonly TimeSpan _ttl;
    private readonly TimeSpan _renewInterval;
    private readonly string _owner;
    private readonly ILogger _logger;
    private int _pruned;

    public StorageBackgroundLeadership(string directory, TimeSpan ttl, TimeSpan? renewInterval = null, string? owner = null,
        ILogger<StorageBackgroundLeadership>? logger = null)
    {
        if (ttl <= TimeSpan.Zero) throw new ArgumentOutOfRangeException(nameof(ttl));
        _directory = directory;
        _ttl = ttl;
        _renewInterval = renewInterval ?? ttl / 3;
        _owner = owner ?? $"{Environment.MachineName}-{Environment.ProcessId}-{Guid.NewGuid():N}";
        _logger = (ILogger?)logger ?? NullLogger.Instance;
    }

    public ValueTask<ILeadershipLease?> TryAcquireAsync(string task, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        Directory.CreateDirectory(_directory);
        if (Interlocked.Exchange(ref _pruned, 1) == 0) PruneLeftovers();
        var path = Path.Combine(_directory, FileName(task) + ".lease");
        if (TryCreate(path) || TryTakeOver(path) && TryCreate(path))
            return ValueTask.FromResult<ILeadershipLease?>(new Lease(this, path));
        return ValueTask.FromResult<ILeadershipLease?>(null);
    }

    private bool TryCreate(string path)
    {
        try
        {
            using var stream = new FileStream(path, FileMode.CreateNew, FileAccess.Write, FileShare.Read);
            stream.Write(Encoding.UTF8.GetBytes(Content));
            return true;
        }
        catch (IOException) when (File.Exists(path)) { return false; }
    }

    /// <summary>Removes an expired lease; only one replica can move it away.</summary>
    private bool TryTakeOver(string path)
    {
        DateTime written;
        try { written = File.GetLastWriteTimeUtc(path); }
        catch (FileNotFoundException) { return true; }
        if (!File.Exists(path)) return true;
        // The holder's own TTL decides, as it renews at its own pace.
        if (StorageNow() - written <= HolderTtl(path)) return false;

        var stale = $"{path}.stale-{Guid.NewGuid():N}";
        try { File.Move(path, stale); }
        catch (FileNotFoundException) { return false; } // Another replica took it over first.
        try
        {
            // Renewed between the check and the move: give it back.
            if (StorageNow() - File.GetLastWriteTimeUtc(stale) <= HolderTtl(stale))
            {
                try { File.Move(stale, path); } catch (IOException) { }
                return false;
            }
            _logger.LogInformation("Took over the expired background lease {Lease}", Path.GetFileName(path));
            return true;
        }
        finally
        {
            try { File.Delete(stale); } catch (IOException) { }
        }
    }

    /// <summary>Clock probes of replicas that are gone and takeovers interrupted by a crash.</summary>
    private void PruneLeftovers()
    {
        var cutoff = StorageNow() - TimeSpan.FromHours(1);
        foreach (var leftover in Directory.EnumerateFiles(_directory, ".clock-*").Concat(Directory.EnumerateFiles(_directory, "*.stale-*")))
        {
            try { if (File.GetLastWriteTimeUtc(leftover) < cutoff) File.Delete(leftover); }
            catch (IOException) { }
        }
    }

    /// <summary>The storage server's current time, as it records modification times.</summary>
    private DateTime StorageNow()
    {
        var probe = Path.Combine(_directory, $".clock-{FileName(_owner)}");
        File.WriteAllText(probe, string.Empty);
        return File.GetLastWriteTimeUtc(probe);
    }

    /// <summary>A lease records its holder and the holder's TTL.</summary>
    private string Content => $"{_owner}\n{(long)_ttl.TotalMilliseconds}";

    private TimeSpan HolderTtl(string path)
    {
        try
        {
            var lines = File.ReadAllText(path).Split('\n');
            return lines.Length == 2 && long.TryParse(lines[1], out var milliseconds) && milliseconds > 0
                ? TimeSpan.FromMilliseconds(milliseconds) : _ttl;
        }
        catch (Exception ex) when (ex is FileNotFoundException or DirectoryNotFoundException) { return TimeSpan.Zero; }
    }

    private bool StillOwned(string path)
    {
        try { return File.ReadAllText(path).Split('\n')[0] == _owner; }
        catch (Exception ex) when (ex is FileNotFoundException or DirectoryNotFoundException) { return false; }
    }

    private static string FileName(string name) =>
        new(name.Select(c => char.IsAsciiLetterOrDigit(c) || c is '-' or '_' or '.' ? c : '_').ToArray());

    private sealed class Lease : ILeadershipLease
    {
        private readonly StorageBackgroundLeadership _owner;
        private readonly string _path;
        private readonly CancellationTokenSource _lost = new();
        private readonly CancellationTokenSource _stop = new();
        private readonly Task _renewal;
        private int _disposed;

        public Lease(StorageBackgroundLeadership owner, string path)
        {
            _owner = owner;
            _path = path;
            _renewal = RenewAsync();
        }

        public CancellationToken Lost => _lost.Token;

        private async Task RenewAsync()
        {
            try
            {
                while (true)
                {
                    await Task.Delay(_owner._renewInterval, _stop.Token);
                    try
                    {
                        if (!_owner.StillOwned(_path))
                        {
                            _owner._logger.LogWarning("Background lease {Lease} was taken over", Path.GetFileName(_path));
                            await _lost.CancelAsync();
                            return;
                        }
                        // Rewriting sets the modification time on the storage server.
                        await File.WriteAllTextAsync(_path, _owner.Content, _stop.Token);
                    }
                    catch (IOException ex)
                    {
                        _owner._logger.LogWarning(ex, "Could not renew background lease {Lease}", Path.GetFileName(_path));
                    }
                }
            }
            catch (OperationCanceledException) when (_stop.IsCancellationRequested) { }
        }

        public async ValueTask DisposeAsync()
        {
            if (Interlocked.Exchange(ref _disposed, 1) != 0) return;
            await _stop.CancelAsync();
            await _renewal;
            try
            {
                if (!_lost.IsCancellationRequested && _owner.StillOwned(_path)) File.Delete(_path);
            }
            catch (IOException ex)
            {
                _owner._logger.LogDebug(ex, "Could not release background lease {Lease}; it will expire", Path.GetFileName(_path));
            }
            _stop.Dispose();
            _lost.Dispose();
        }
    }
}
