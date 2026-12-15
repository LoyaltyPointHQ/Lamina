using System.Runtime.CompilerServices;
using System.IO.Enumeration;
using Lamina.Storage.Core.Coordination;
using Lamina.Storage.Filesystem.Helpers;
using Lamina.Storage.Filesystem.Configuration;
using Microsoft.Extensions.Options;

namespace Lamina.WebApi.Services;

public class TempFileCleanupService : BackgroundService
{
    private readonly IBackgroundLeadership? _leadership;
    private readonly ILogger<TempFileCleanupService> _logger;
    private readonly TimeSpan _cleanupInterval;
    private readonly TimeSpan _tempFileAge;
    private readonly int _batchSize;
    private readonly List<string> _directoriesToScan = new();
    private readonly string? _tempFilePrefix;
    private readonly IStorageCoordinator _coordinator;

    public TempFileCleanupService(
        ILogger<TempFileCleanupService> logger,
        IConfiguration configuration,
        IStorageCoordinator coordinator,
        IOptions<FilesystemStorageSettings>? filesystemSettings = null,
        IBackgroundLeadership? leadership = null)
    {
        _leadership = leadership;
        _logger = logger;
        _coordinator = coordinator;

        // Load configuration with defaults
        _cleanupInterval = TimeSpan.FromMinutes(configuration.GetValue("TempFileCleanup:CleanupIntervalMinutes", 60));
        _tempFileAge = TimeSpan.FromMinutes(configuration.GetValue("TempFileCleanup:TempFileAgeMinutes", 30));
        _batchSize = configuration.GetValue("TempFileCleanup:BatchSize", 100);

        // Get filesystem settings if available
        if (filesystemSettings?.Value != null)
        {
            _tempFilePrefix = filesystemSettings.Value.TempFilePrefix;

            if (!string.IsNullOrEmpty(filesystemSettings.Value.DataDirectory))
            {
                _directoriesToScan.Add(filesystemSettings.Value.DataDirectory);
            }

            // In SeparateDirectory mode, also scan the metadata directory for temp files from atomic writes
            if (filesystemSettings.Value.MetadataMode == MetadataStorageMode.SeparateDirectory
                && !string.IsNullOrEmpty(filesystemSettings.Value.MetadataDirectory)
                && !string.Equals(filesystemSettings.Value.MetadataDirectory, filesystemSettings.Value.DataDirectory, StringComparison.OrdinalIgnoreCase))
            {
                _directoriesToScan.Add(filesystemSettings.Value.MetadataDirectory);
            }
        }
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        // Only run if we have filesystem storage configured
        if (_directoriesToScan.Count == 0 || string.IsNullOrEmpty(_tempFilePrefix))
        {
            _logger.LogInformation("Temp file cleanup service disabled - not using filesystem storage");
            return;
        }

        _logger.LogInformation("Temp file cleanup service started. Cleanup interval: {Interval}, Temp file age threshold: {Age}, Batch size: {BatchSize}",
            _cleanupInterval, _tempFileAge, _batchSize);

        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                await Task.Delay(_cleanupInterval, stoppingToken);

                if (stoppingToken.IsCancellationRequested)
                    break;

                await _leadership.RunIfLeaderAsync("temp-file-cleanup", CleanupStaleTempFilesAsync, _logger, stoppingToken);
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                // Expected when cancellation is requested
                break;
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Error during temp file cleanup");
            }
        }

        _logger.LogInformation("Temp file cleanup service stopped");
    }

    private async Task CleanupStaleTempFilesAsync(CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        using var metrics = new CleanupMetrics("temp");
        var totalCleaned = 0;
        var totalProcessed = 0;
        var batch = new List<string>();
        var cutoffTime = DateTime.UtcNow - _tempFileAge;

        foreach (var directory in _directoriesToScan)
        {
            if (!Directory.Exists(directory))
            {
                _logger.LogWarning("Directory does not exist: {Directory}", directory);
                continue;
            }

            _logger.LogDebug("Starting cleanup of stale temporary files in {Directory}", directory);

            try
            {
                await foreach (var path in EnumerateFilesRecursivelyAsync(directory, $"{_tempFilePrefix}*", cancellationToken))
                {
                    batch.Add(path);
                    totalProcessed++;
                    metrics.Item("processed");
                    if (batch.Count < _batchSize) continue;
                    var cleaned = ProcessTempFileBatchAsync(batch, cutoffTime, cancellationToken);
                    totalCleaned += cleaned;
                    metrics.Item("deleted", cleaned);
                    batch.Clear();
                }
                var remaining = ProcessTempFileBatchAsync(batch, cutoffTime, cancellationToken);
                totalCleaned += remaining;
                metrics.Item("deleted", remaining);
                batch.Clear();
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested) { metrics.Outcome = "cancelled"; throw; }
            catch (Exception ex)
            {
                metrics.Outcome = "error";
                batch.Clear();
                _logger.LogError(ex, "Failed to perform temp file cleanup in {Directory}", directory);
            }
        }

        if (totalCleaned > 0)
        {
            _logger.LogInformation("Cleaned up {CleanedCount} stale temp files out of {TotalCount} processed",
                totalCleaned, totalProcessed);
        }
        else
        {
            _logger.LogDebug("No stale temp files found. Processed {TotalCount} files", totalProcessed);
        }
    }

    private async IAsyncEnumerable<string> EnumerateFilesRecursivelyAsync(string directory, string searchPattern,
        [EnumeratorCancellation] CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        // One shallow enumeration per directory. Never follow directory links outside the storage root.
        IEnumerator<FileSystemInfo> iterator;
        using (var admission = await _coordinator.AcquireScanAsync(cancellationToken, background: true))
        {
            try { iterator = new DirectoryInfo(directory).EnumerateFileSystemInfos().GetEnumerator(); }
            catch (DirectoryNotFoundException) { yield break; }
        }
        using (var entries = iterator)
        {
            var counted = false;
            while (true)
            {
                cancellationToken.ThrowIfCancellationRequested();
                FileSystemInfo entry;
                bool isDirectory;
                using (var admission = await _coordinator.AcquireScanAsync(cancellationToken, background: true))
                {
                    if (!counted) { CleanupMetrics.RecordScan("temp"); counted = true; }
                    try
                    {
                        if (!entries.MoveNext()) break;
                        entry = entries.Current;
                        if ((entry.Attributes & FileAttributes.ReparsePoint) != 0) continue;
                        isDirectory = (entry.Attributes & FileAttributes.Directory) != 0;
                    }
                    catch (DirectoryNotFoundException) { break; }
                    catch (FileNotFoundException) { continue; }
                }
                // Descend immediately without retaining siblings. Parent enumerators form an
                // O(depth) stack; the admission lease is released before descent or processing.
                if (isDirectory)
                {
                    await foreach (var file in EnumerateFilesRecursivelyAsync(entry.FullName, searchPattern, cancellationToken))
                        yield return file;
                }
                else if (FileSystemName.MatchesSimpleExpression(searchPattern, entry.Name, OperatingSystem.IsWindows()))
                    yield return entry.FullName;
            }
        }
    }

    private int ProcessTempFileBatchAsync(
        List<string> batch,
        DateTime cutoffTime,
        CancellationToken cancellationToken)
    {
        var cleanedCount = 0;

        foreach (var filePath in batch)
        {
            cancellationToken.ThrowIfCancellationRequested();

            try
            {
                var fileInfo = new FileInfo(filePath);
                if (!fileInfo.Exists)
                {
                    // File was already deleted or moved
                    continue;
                }

                // Check if file is older than the cutoff time
                if (fileInfo.LastWriteTimeUtc < cutoffTime)
                {
                    _logger.LogDebug("Deleting stale temp file: {FilePath} (last modified: {LastModified})",
                        filePath, fileInfo.LastWriteTimeUtc);

                    File.Delete(filePath);
                    cleanedCount++;

                    _logger.LogDebug("Successfully deleted stale temp file: {FilePath}", filePath);
                }
                else
                {
                    _logger.LogDebug("Temp file is not stale, keeping: {FilePath} (last modified: {LastModified})",
                        filePath, fileInfo.LastWriteTimeUtc);
                }
            }
            catch (IOException ex)
            {
                _logger.LogWarning(ex, "IO error processing temp file (file may be in use): {FilePath}", filePath);
            }
            catch (UnauthorizedAccessException ex)
            {
                _logger.LogWarning(ex, "Access denied to temp file: {FilePath}", filePath);
            }
            catch (Exception ex)
            {
                _logger.LogWarning(ex, "Error processing temp file: {FilePath}", filePath);
            }
        }

        return cleanedCount;
    }
}
