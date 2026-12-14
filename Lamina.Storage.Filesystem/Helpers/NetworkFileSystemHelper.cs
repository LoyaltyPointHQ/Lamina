using System.Runtime.InteropServices;
using Lamina.Storage.Core.Diagnostics;
using Lamina.Storage.Filesystem.Configuration;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Polly;
using Polly.Retry;

namespace Lamina.Storage.Filesystem.Helpers;

public class NetworkFileSystemHelper
{
    private readonly NetworkFileSystemMode _mode;
    private readonly ILogger<NetworkFileSystemHelper> _logger;
    private readonly ResiliencePipeline? _resiliencePipeline;

    public NetworkFileSystemHelper(
        IOptions<FilesystemStorageSettings> settingsOptions,
        ILogger<NetworkFileSystemHelper> logger)
    {
        var settings = settingsOptions.Value;
        _mode = settings.NetworkMode;
        _logger = logger;

        // Only create pipeline for network filesystems
        if (_mode != NetworkFileSystemMode.None)
        {
            _resiliencePipeline = BuildResiliencePipeline(settings);
        }
    }

    private ResiliencePipeline BuildResiliencePipeline(FilesystemStorageSettings settings)
    {
        var retryOptions = new RetryStrategyOptions
        {
            MaxRetryAttempts = settings.RetryCount,
            BackoffType = DelayBackoffType.Exponential,
            UseJitter = true,
            Delay = TimeSpan.FromMilliseconds(settings.RetryDelayMs),

            // Custom exception filtering using existing ShouldRetry logic
            ShouldHandle = new PredicateBuilder().Handle<IOException>(ex => ShouldRetry(ex))
                .Handle<UnauthorizedAccessException>(_ => _mode == NetworkFileSystemMode.CIFS),

            // Logging on retry attempts
            OnRetry = args =>
            {
                StorageMetrics.CountRetry(args.Outcome.Exception);
                var attemptNumber = args.AttemptNumber + 1; // Polly uses 0-based attempt numbers
                var totalAttempts = settings.RetryCount + 1;

                _logger.LogWarning(
                    args.Outcome.Exception,
                    "Network filesystem operation failed: {Message}. Retrying (attempt {Attempt}/{MaxAttempts}) after {Delay}ms.",
                    args.Outcome.Exception?.Message,
                    attemptNumber,
                    totalAttempts,
                    args.RetryDelay.TotalMilliseconds);

                return ValueTask.CompletedTask;
            }
        };

        // Build pipeline with retry strategy
        // Note: Telemetry is handled through OnRetry callback and logging
        return new ResiliencePipelineBuilder()
            .AddRetry(retryOptions)
            .Build();
    }

    public async Task<T> ExecuteWithRetryAsync<T>(Func<Task<T>> operation, string operationName, CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        if (_resiliencePipeline == null)
        {
            // No network mode, execute directly
            return await operation();
        }

        try
        {
            return await _resiliencePipeline.ExecuteAsync(async ct => { ct.ThrowIfCancellationRequested(); return await operation(); }, cancellationToken);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested) { throw; }
        catch (Exception ex)
        {
            _logger.LogError(ex, "Network filesystem operation {OperationName} failed after all retries", operationName);
            throw;
        }
    }

    public async Task ExecuteWithRetryAsync(Func<Task> operation, string operationName, CancellationToken cancellationToken = default)
    {
        await ExecuteWithRetryAsync(async () =>
        {
            await operation();
            return true;
        }, operationName, cancellationToken);
    }

    /// <summary>
    /// Ensures a directory exists, creating it if necessary.
    /// Validates that no file exists at the path. Synchronous version for use in constructors.
    /// </summary>
    /// <param name="directoryPath">The path to the directory to create.</param>
    /// <exception cref="InvalidOperationException">Thrown when a file exists at the directory path.</exception>
    public void EnsureDirectoryExists(string directoryPath)
    {
        // Fast path: directory already exists
        if (Directory.Exists(directoryPath))
        {
            return;
        }

        // Check if a FILE exists with this name (conflict scenario)
        if (File.Exists(directoryPath))
        {
            throw new InvalidOperationException(
                $"Cannot create directory at '{directoryPath}' because a file already exists at that path. " +
                "Please remove the file or configure a different directory path.");
        }

        // Create the directory
        Directory.CreateDirectory(directoryPath);
    }

    /// <summary>
    /// Ensures a directory exists, creating it if necessary.
    /// Validates that no file exists at the path and handles network filesystem transient errors.
    /// Async version with retry logic for use in runtime operations.
    /// </summary>
    /// <param name="directoryPath">The path to the directory to create.</param>
    /// <param name="operationName">Optional operation name for logging (defaults to "EnsureDirectory").</param>
    /// <exception cref="InvalidOperationException">Thrown when a file exists at the directory path.</exception>
    public Task EnsureDirectoryExistsAsync(string directoryPath, string operationName = "EnsureDirectory", CancellationToken cancellationToken = default) =>
        EnsureDirectoryExistsAsync(directoryPath, operationName, cancellationToken, null);

    internal async Task EnsureDirectoryExistsAsync(string directoryPath, string operationName, CancellationToken cancellationToken, Action? onCreated)
    {
        await ExecuteWithRetryAsync(() =>
        {
            // Fast path: directory already exists
            if (Directory.Exists(directoryPath))
            {
                return Task.CompletedTask;
            }

            // Check if a FILE exists with this name (conflict scenario)
            // This must be checked before Directory.CreateDirectory, which would throw a generic IOException
            if (File.Exists(directoryPath))
            {
                throw new InvalidOperationException(
                    $"Cannot create directory at '{directoryPath}' because a file already exists at that path. " +
                    "Please remove the file or configure a different directory path.");
            }

            // Create the directory
            // This is safe even if the directory was created by another process between our checks
            Directory.CreateDirectory(directoryPath);
            onCreated?.Invoke();

            return Task.CompletedTask;
        }, operationName, cancellationToken);
    }

    public async Task<bool> AtomicMoveAsync(string sourcePath, string destPath, bool overwrite = false)
    {
        if (_mode == NetworkFileSystemMode.CIFS && overwrite && File.Exists(destPath))
        {
            // For CIFS with overwrite, use a two-step approach to be safer
            var tempBackup = $"{destPath}.backup_{Guid.NewGuid():N}";

            try
            {
                // First, rename existing file to backup
                await ExecuteWithRetryAsync(() =>
                {
                    File.Move(destPath, tempBackup);
                    return Task.CompletedTask;
                }, "BackupExistingFile");

                try
                {
                    // Then move new file to destination
                    await ExecuteWithRetryAsync(() =>
                    {
                        File.Move(sourcePath, destPath);
                        return Task.CompletedTask;
                    }, "MoveNewFile");

                    // Finally, delete backup
                    try
                    {
                        File.Delete(tempBackup);
                    }
                    catch (Exception ex)
                    {
                        _logger.LogWarning(ex, "Failed to delete backup file {BackupPath}", tempBackup);
                    }

                    return true;
                }
                catch
                {
                    // If move fails, restore backup
                    try
                    {
                        if (!File.Exists(destPath) && File.Exists(tempBackup))
                        {
                            File.Move(tempBackup, destPath);
                        }
                    }
                    catch (Exception ex)
                    {
                        _logger.LogError(ex, "Failed to restore backup file {BackupPath} to {DestPath}", tempBackup, destPath);
                    }
                    throw;
                }
            }
            catch
            {
                // Clean up backup if initial rename failed
                if (File.Exists(tempBackup))
                {
                    try { File.Delete(tempBackup); } catch { }
                }
                throw;
            }
        }
        else
        {
            // For NFS or non-overwrite scenarios, use standard atomic move
            await ExecuteWithRetryAsync(() =>
            {
                File.Move(sourcePath, destPath, overwrite);
                return Task.CompletedTask;
            }, "AtomicMove");
            return true;
        }
    }

    public Task<bool> DeleteDirectoryIfEmptyAsync(string directoryPath, string? stopAtDirectory = null, CancellationToken cancellationToken = default) =>
        DeleteDirectoryIfEmptyAsync(directoryPath, stopAtDirectory, cancellationToken, null);

    internal async Task<bool> DeleteDirectoryIfEmptyAsync(string directoryPath, string? stopAtDirectory, CancellationToken cancellationToken, Action? onDeleted)
    {
        cancellationToken.ThrowIfCancellationRequested();
        if (!Directory.Exists(directoryPath))
        {
            return false;
        }

        return await ExecuteWithRetryAsync(() =>
        {
            var directory = directoryPath;

            while (!string.IsNullOrEmpty(directory) &&
                   directory != stopAtDirectory)
            {
                try
                {
                    cancellationToken.ThrowIfCancellationRequested();
                    if (!TryDeleteEmptyDirectory(directory))
                        break;

                    onDeleted?.Invoke();
                    directory = Path.GetDirectoryName(directory);
                }
                catch (DirectoryNotFoundException)
                {
                    // Another process may already have deleted this hierarchy.
                    break;
                }
            }

            return Task.FromResult(true);
        }, "DirectoryCleanup", cancellationToken);
    }

    /// <summary>
    /// Deletes a tree containing only ordinary directories. Files and links prevent
    /// cleanup; unlike parent cleanup, the entire tree is checked before any deletion.
    /// </summary>
    public Task<bool> DeleteDirectoryTreeIfEmptyAsync(string directoryPath, CancellationToken cancellationToken = default)
    {
        return ExecuteWithRetryAsync(() =>
        {
            var pending = new Stack<string>();
            var directories = new List<string>();
            pending.Push(directoryPath);

            while (pending.TryPop(out var directory))
            {
                cancellationToken.ThrowIfCancellationRequested();
                if ((File.GetAttributes(directory) & FileAttributes.ReparsePoint) != 0)
                    return Task.FromResult(false);

                directories.Add(directory);
                // Use shallow, unfiltered enumeration: even hidden/internal-looking
                // files must block deletion, and links must never be traversed.
                foreach (var entry in new DirectoryInfo(directory).EnumerateFileSystemInfos())
                {
                    cancellationToken.ThrowIfCancellationRequested();
                    var attributes = entry.Attributes;
                    if ((attributes & FileAttributes.ReparsePoint) != 0 ||
                        (attributes & FileAttributes.Directory) == 0)
                        return Task.FromResult(false);

                    pending.Push(entry.FullName);
                }
            }

            for (var i = directories.Count - 1; i >= 0; i--)
            {
                cancellationToken.ThrowIfCancellationRequested();
                var directory = directories[i];
                try
                {
                    cancellationToken.ThrowIfCancellationRequested();
                    if (!TryDeleteEmptyDirectory(directory))
                        return Task.FromResult(false);
                }
                catch (IOException) when (Directory.Exists(directory) && Directory.EnumerateFileSystemEntries(directory).Any())
                {
                    // A new entry can appear between the emptiness check and deletion.
                    return Task.FromResult(false);
                }
            }

            return Task.FromResult(true);
        }, "DirectoryTreeCleanup", cancellationToken);
    }

    private static bool TryDeleteEmptyDirectory(string directory)
    {
        if (!Directory.Exists(directory) ||
            (File.GetAttributes(directory) & FileAttributes.ReparsePoint) != 0 ||
            Directory.EnumerateFileSystemEntries(directory).Any())
            return false;

        // Never recursively delete here: a concurrently created file must survive.
        // Network filesystem errors are handled by the caller's retry policy.
        Directory.Delete(directory, recursive: false);
        return true;
    }

    private bool ShouldRetry(IOException ex)
    {
        if (_mode == NetworkFileSystemMode.None)
        {
            return false;
        }

        // Check for ESTALE error on NFS (Unix/Linux)
        if (_mode == NetworkFileSystemMode.NFS && RuntimeInformation.IsOSPlatform(OSPlatform.Linux))
        {
            // ESTALE has errno 116 on Linux
            const int ESTALE = 116;
            var hResult = ex.HResult;

            // On Unix, HResult encodes errno in lower 16 bits
            if ((hResult & 0xFFFF) == ESTALE)
            {
                _logger.LogWarning("Detected ESTALE error on NFS, will retry");
                return true;
            }
        }

        // Common retryable patterns
        var message = ex.Message.ToLowerInvariant();

        var retryablePatterns = _mode switch
        {
            NetworkFileSystemMode.CIFS => new[]
            {
                "being used by another process",
                "network path was not found",
                "access is denied",
                "the process cannot access",
                "sharing violation",
                "specified network name is no longer available",
                "directory not empty",
                "the directory is not empty"
            },
            NetworkFileSystemMode.NFS => new[]
            {
                "stale file handle",
                "stale nfs file handle",
                "input/output error",
                "no such file or directory" // Can happen with stale handles
            },
            _ => Array.Empty<string>()
        };

        return retryablePatterns.Any(pattern => message.Contains(pattern));
    }
}
