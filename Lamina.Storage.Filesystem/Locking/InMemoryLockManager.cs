using System.Collections.Concurrent;
using Lamina.Storage.Core.Diagnostics;
using Nito.AsyncEx;

namespace Lamina.Storage.Filesystem.Locking;

public class InMemoryLockManager : IFileSystemLockManager
{
    private class LockInfo : IDisposable
    {
        private readonly string _filePath;
        private readonly InMemoryLockManager _manager;
        public AsyncReaderWriterLock Lock { get; }
        private int _referenceCount;

        public LockInfo(string filePath, InMemoryLockManager manager)
        {
            _filePath = filePath;
            _manager = manager;
            Lock = new AsyncReaderWriterLock();
        }

        public void Acquire() => Interlocked.Increment(ref _referenceCount);

        public void Dispose()
        {
            lock (_manager._acquireLock)
            {
                if (Interlocked.Decrement(ref _referenceCount) > 0)
                    return;
                _manager._locks.TryRemove(_filePath, out _);
            }
        }
    }

    private readonly ConcurrentDictionary<string, LockInfo> _locks = new();
    private readonly object _acquireLock = new();
    public async Task<T?> ReadFileAsync<T>(string filePath, Func<string, Task<T>> readOperation, CancellationToken cancellationToken = default)
    {
        var lockKey = GetNormalizedPath(filePath);
        using var lockInfo = AcquireLockInfo(lockKey);

        using var readLock = await StorageMetrics.ObserveLockAsync("metadata_read", async () => await lockInfo.Lock.ReaderLockAsync(cancellationToken));

        var content = await StorageMetrics.ObserveIoAsync<string?>("metadata_read", async () =>
        {
            try { return await File.ReadAllTextAsync(filePath, cancellationToken); }
            catch (FileNotFoundException) { return null; }
            catch (DirectoryNotFoundException) { return null; }
        });
        if (string.IsNullOrWhiteSpace(content))
        {
            return default;
        }
        return await readOperation(content);
    }

    public async Task WriteFileAsync(string filePath, string content, CancellationToken cancellationToken = default)
    {
        var lockKey = GetNormalizedPath(filePath);
        using var lockInfo = AcquireLockInfo(lockKey);

        using var writeLock = await StorageMetrics.ObserveLockAsync("metadata_write", async () => await lockInfo.Lock.WriterLockAsync(cancellationToken));
        cancellationToken.ThrowIfCancellationRequested();

        await WriteAtomicAsync(filePath, content, cancellationToken);
    }

    public async Task<bool> UpdateFileAsync(string filePath, Func<string?, Task<string?>> transform, CancellationToken cancellationToken = default)
    {
        var lockKey = GetNormalizedPath(filePath);
        using var lockInfo = AcquireLockInfo(lockKey);

        using var writeLock = await StorageMetrics.ObserveLockAsync("metadata_write", async () => await lockInfo.Lock.WriterLockAsync(cancellationToken));
        cancellationToken.ThrowIfCancellationRequested();

        string? current = null;
        if (File.Exists(filePath))
        {
            current = await StorageMetrics.ObserveIoAsync("metadata_read", () => File.ReadAllTextAsync(filePath, cancellationToken));
        }

        var updated = await transform(current);
        if (updated == null)
        {
            return false;
        }

        await WriteAtomicAsync(filePath, updated, cancellationToken);

        return true;
    }

    public async Task<bool> DeleteFile(string filePath, CancellationToken cancellationToken = default)
    {
        var lockKey = GetNormalizedPath(filePath);
        using var lockInfo = AcquireLockInfo(lockKey);

        using var writeLock = await StorageMetrics.ObserveLockAsync("metadata_write", async () => await lockInfo.Lock.WriterLockAsync(cancellationToken));
        cancellationToken.ThrowIfCancellationRequested();

        if (File.Exists(filePath))
        {
            File.Delete(filePath);
            return true;
        }

        return false;
    }

    private static Task WriteAtomicAsync(string filePath, string content, CancellationToken cancellationToken) =>
        StorageMetrics.ObserveIoAsync("metadata_commit", async () =>
        {
            // Ensure directory exists
            var directory = Path.GetDirectoryName(filePath);
            if (!string.IsNullOrEmpty(directory))
            {
                Directory.CreateDirectory(directory);
            }

            // Atomic write: write to temp file, then rename
            var tempPath = Path.Combine(directory ?? ".", $".lamina-tmp-{Guid.NewGuid():N}");
            try
            {
                await File.WriteAllTextAsync(tempPath, content, cancellationToken);
                File.Move(tempPath, filePath, overwrite: true);
            }
            catch
            {
                try { File.Delete(tempPath); } catch { /* ignore cleanup errors */ }
                throw;
            }
        });

    private LockInfo AcquireLockInfo(string lockKey)
    {
        lock (_acquireLock)
        {
            var lockInfo = _locks.GetOrAdd(lockKey, k => new LockInfo(k, this));
            lockInfo.Acquire();

            return lockInfo;
        }
    }

    private string GetNormalizedPath(string path)
    {
        try
        {
            // Normalize path to handle different representations of the same path
            return Path.GetFullPath(path).ToLowerInvariant();
        }
        catch
        {
            // If path normalization fails, use as-is
            return path.ToLowerInvariant();
        }
    }
}