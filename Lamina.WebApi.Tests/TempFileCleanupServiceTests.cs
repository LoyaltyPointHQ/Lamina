using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Lamina.Storage.Core.Coordination;
using Lamina.Storage.Filesystem;
using Lamina.Storage.Filesystem.Coordination;
using Lamina.Storage.Filesystem.Configuration;
using Lamina.WebApi.Services;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Moq;
using Xunit;

namespace Lamina.WebApi.Tests.Services;

public class TempFileCleanupServiceTests : IDisposable
{
    private readonly Mock<ILogger<TempFileCleanupService>> _mockLogger;
    private readonly IConfiguration _configuration;
    private readonly string _testDataDirectory;
    private readonly string _tempFilePrefix = ".lamina-tmp-";
    private readonly FilesystemStorageSettings _filesystemSettings;

    private static IStorageCoordinator CreateCoordinator(FilesystemScanCoordinator? scans = null) =>
        new StorageCoordinator(() => new InMemoryStorageCoordinationDriver(), scans);

    public TempFileCleanupServiceTests()
    {
        _mockLogger = new Mock<ILogger<TempFileCleanupService>>();

        // Create temporary test directory
        _testDataDirectory = Path.Combine(Path.GetTempPath(), $"lamina-test-{Guid.NewGuid():N}");
        Directory.CreateDirectory(_testDataDirectory);

        // Setup filesystem settings
        _filesystemSettings = new FilesystemStorageSettings
        {
            DataDirectory = _testDataDirectory,
            TempFilePrefix = _tempFilePrefix
        };

        // Setup configuration with fast intervals for testing
        var configValues = new Dictionary<string, string>
        {
            ["TempFileCleanup:CleanupIntervalMinutes"] = "1", // 1 minute for faster testing
            ["TempFileCleanup:TempFileAgeMinutes"] = "1", // 1 minute age threshold
            ["TempFileCleanup:BatchSize"] = "2" // Small batch size for testing
        };
        _configuration = new ConfigurationBuilder()
            .AddInMemoryCollection(configValues!)
            .Build();
    }

    public void Dispose()
    {
        if (Directory.Exists(_testDataDirectory))
        {
            Directory.Delete(_testDataDirectory, true);
        }
    }

    [Fact]
    public async Task Enumeration_DescendsBeforeReadingSiblingDirectoryBacklog()
    {
        for (var i = 0; i < 128; i++)
        {
            var child = Directory.CreateDirectory(Path.Combine(_testDataDirectory, $"child-{i}"));
            await File.WriteAllTextAsync(Path.Combine(child.FullName, ".lamina-tmp-old"), "old");
        }
        var coordinator = new Lamina.Storage.Filesystem.FilesystemScanCoordinator(Options.Create(new FilesystemScanSettings()));
        using var service = new TempFileCleanupService(_mockLogger.Object, _configuration, CreateCoordinator(coordinator), Options.Create(_filesystemSettings));
        // Count admission only in this test's execution context, not concurrent test classes.
        var measuring = new AsyncLocal<bool> { Value = true };
        var admissions = 0;
        using var listener = new System.Diagnostics.Metrics.MeterListener();
        listener.InstrumentPublished = (instrument, meterListener) =>
        {
            if (instrument.Meter.Name == "Lamina.Storage.Listing" && instrument.Name == "listing.scan.active")
                meterListener.EnableMeasurementEvents(instrument);
        };
        listener.SetMeasurementEventCallback<long>((_, value, _, _) =>
        {
            if (measuring.Value && value == 1) admissions++;
        });
        listener.Start();
        var method = typeof(TempFileCleanupService).GetMethod("EnumerateFilesRecursivelyAsync",
            System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Instance)!;
        var files = (IAsyncEnumerable<string>)method.Invoke(service,
            new object[] { _testDataDirectory, ".lamina-tmp-*", CancellationToken.None })!;
        await using var iterator = files.GetAsyncEnumerator();
        Assert.True(await iterator.MoveNextAsync());
        // Root constructor + first entry, then child constructor + first file.
        Assert.Equal(4, admissions);
        Assert.Equal(0, coordinator.ActiveScans);
        measuring.Value = false;
    }

    [Fact]
    public async Task Cleanup_PreCancelled_DoesNotStartStorageWork()
    {
        using var service = new TempFileCleanupService(_mockLogger.Object, _configuration, CreateCoordinator(), Options.Create(_filesystemSettings));
        var method = typeof(TempFileCleanupService).GetMethod("CleanupStaleTempFilesAsync",
            System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Instance)!;
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => (Task)method.Invoke(service,
            new object[] { new CancellationToken(true) })!);
    }

    [Fact]
    public async Task Cleanup_WaitsForSharedScanAdmission_AndCancelsWithoutDeleting()
    {
        var path = Path.Combine(_testDataDirectory, ".lamina-tmp-old");
        await File.WriteAllTextAsync(path, "old");
        File.SetLastWriteTimeUtc(path, DateTime.UtcNow.AddHours(-2));
        var coordinator = new Lamina.Storage.Filesystem.FilesystemScanCoordinator(Options.Create(
            new FilesystemScanSettings { MaxConcurrency = 1, MaxBackgroundConcurrency = 1 }));
        using var occupied = await coordinator.AcquireAsync();
        var service = new TempFileCleanupService(_mockLogger.Object, _configuration, CreateCoordinator(coordinator), Options.Create(_filesystemSettings));
        using var cancellation = new CancellationTokenSource();
        var method = typeof(TempFileCleanupService).GetMethod("CleanupStaleTempFilesAsync",
            System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Instance)!;
        var cleanup = (Task)method.Invoke(service, new object[] { cancellation.Token })!;
        Assert.False(cleanup.IsCompleted);
        cancellation.Cancel();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => cleanup.WaitAsync(TimeSpan.FromSeconds(2)));
        Assert.True(File.Exists(path));
    }

    [Fact]
    public async Task Cleanup_DoesNotFollowDirectorySymlinks()
    {
        if (OperatingSystem.IsWindows()) return;
        var outside = Path.Combine(Path.GetTempPath(), $"lamina-outside-{Guid.NewGuid():N}");
        Directory.CreateDirectory(outside);
        try
        {
            var path = Path.Combine(outside, ".lamina-tmp-old");
            await File.WriteAllTextAsync(path, "preserve");
            File.SetLastWriteTimeUtc(path, DateTime.UtcNow.AddHours(-2));
            Directory.CreateSymbolicLink(Path.Combine(_testDataDirectory, "link"), outside);
            var service = new TempFileCleanupService(_mockLogger.Object, _configuration, CreateCoordinator(), Options.Create(_filesystemSettings));
            var method = typeof(TempFileCleanupService).GetMethod("CleanupStaleTempFilesAsync",
                System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Instance)!;
            await (Task)method.Invoke(service, new object[] { CancellationToken.None })!;
            Assert.True(File.Exists(path));
        }
        finally { Directory.Delete(outside, true); }
    }

    [Fact]
    public async Task Enumeration_DirectoryDeletedBeforeMoveNext_IsSkipped()
    {
        var service = new TempFileCleanupService(_mockLogger.Object, _configuration, CreateCoordinator(), Options.Create(_filesystemSettings));
        var method = typeof(TempFileCleanupService).GetMethod("EnumerateFilesRecursivelyAsync",
            System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Instance)!;
        var files = (IAsyncEnumerable<string>)method.Invoke(service,
            new object[] { _testDataDirectory, ".lamina-tmp-*", CancellationToken.None })!;
        Directory.Delete(_testDataDirectory, true);
        await foreach (var file in files) Assert.Fail($"Unexpected file: {file}");
    }

    [Fact]
    public async Task Enumeration_DeletedCurrentDirectory_ContinuesOtherSubdirectories()
    {
        var first = Path.Combine(_testDataDirectory, "one");
        var second = Path.Combine(_testDataDirectory, "two");
        Directory.CreateDirectory(first);
        Directory.CreateDirectory(second);
        File.WriteAllText(Path.Combine(first, ".lamina-tmp-one"), "");
        File.WriteAllText(Path.Combine(second, ".lamina-tmp-two"), "");
        var service = new TempFileCleanupService(_mockLogger.Object, _configuration, CreateCoordinator(), Options.Create(_filesystemSettings));
        var method = typeof(TempFileCleanupService).GetMethod("EnumerateFilesRecursivelyAsync",
            System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Instance)!;
        var files = (IAsyncEnumerable<string>)method.Invoke(service,
            new object[] { _testDataDirectory, ".lamina-tmp-*", CancellationToken.None })!;
        var count = 0;
        await foreach (var file in files)
        {
            count++;
            Directory.Delete(Path.GetDirectoryName(file)!, true);
        }
        Assert.Equal(2, count);
    }

    [Fact]
    public async Task CleanupStaleTempFilesAsync_RemovesOldTempFiles()
    {
        // Arrange
        var oldTempFile = Path.Combine(_testDataDirectory, $"{_tempFilePrefix}old-file");
        var recentTempFile = Path.Combine(_testDataDirectory, $"{_tempFilePrefix}recent-file");
        var regularFile = Path.Combine(_testDataDirectory, "regular-file.txt");

        // Create test files
        await File.WriteAllTextAsync(oldTempFile, "old temp content");
        await File.WriteAllTextAsync(recentTempFile, "recent temp content");
        await File.WriteAllTextAsync(regularFile, "regular content");

        // Make the old temp file appear old by setting its last write time
        File.SetLastWriteTimeUtc(oldTempFile, DateTime.UtcNow.AddMinutes(-5));

        var options = Options.Create(_filesystemSettings);
        var service = new TempFileCleanupService(_mockLogger.Object, _configuration, CreateCoordinator(), options);

        // Act - Use reflection to call the private method
        var method = typeof(TempFileCleanupService).GetMethod("CleanupStaleTempFilesAsync",
            System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Instance);
        await (Task)method!.Invoke(service, new object[] { CancellationToken.None })!;

        // Assert
        Assert.False(File.Exists(oldTempFile), "Old temp file should be deleted");
        Assert.True(File.Exists(recentTempFile), "Recent temp file should be preserved");
        Assert.True(File.Exists(regularFile), "Regular file should be preserved");
    }

    [Fact]
    public async Task CleanupStaleTempFilesAsync_HandlesSubdirectories()
    {
        // Arrange
        var subDir = Path.Combine(_testDataDirectory, "bucket1", "path", "to");
        Directory.CreateDirectory(subDir);

        var oldTempFile = Path.Combine(subDir, $"{_tempFilePrefix}old-file");
        var recentTempFile = Path.Combine(subDir, $"{_tempFilePrefix}recent-file");

        await File.WriteAllTextAsync(oldTempFile, "old temp content");
        await File.WriteAllTextAsync(recentTempFile, "recent temp content");

        File.SetLastWriteTimeUtc(oldTempFile, DateTime.UtcNow.AddMinutes(-5));

        var options = Options.Create(_filesystemSettings);
        var service = new TempFileCleanupService(_mockLogger.Object, _configuration, CreateCoordinator(), options);

        // Act
        var method = typeof(TempFileCleanupService).GetMethod("CleanupStaleTempFilesAsync",
            System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Instance);
        await (Task)method!.Invoke(service, new object[] { CancellationToken.None })!;

        // Assert
        Assert.False(File.Exists(oldTempFile), "Old temp file in subdirectory should be deleted");
        Assert.True(File.Exists(recentTempFile), "Recent temp file in subdirectory should be preserved");
    }

    [Fact]
    public async Task CleanupStaleTempFilesAsync_HandlesNonExistentDirectory()
    {
        // Arrange
        var nonExistentDir = Path.Combine(Path.GetTempPath(), $"non-existent-{Guid.NewGuid():N}");
        var badSettings = new FilesystemStorageSettings
        {
            DataDirectory = nonExistentDir,
            TempFilePrefix = _tempFilePrefix
        };

        var options = Options.Create(badSettings);
        var service = new TempFileCleanupService(_mockLogger.Object, _configuration, CreateCoordinator(), options);

        // Act - Should not throw
        var method = typeof(TempFileCleanupService).GetMethod("CleanupStaleTempFilesAsync",
            System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Instance);
        await (Task)method!.Invoke(service, new object[] { CancellationToken.None })!;

        // Assert - Should log warning about non-existent directory
        _mockLogger.Verify(
            x => x.Log(
                LogLevel.Warning,
                It.IsAny<EventId>(),
                It.Is<It.IsAnyType>((v, t) => v != null && (v.ToString() ?? string.Empty).Contains("does not exist")),
                It.IsAny<Exception>(),
                It.IsAny<Func<It.IsAnyType, Exception?, string>>()),
            Times.Once);
    }

    [Fact]
    public async Task CleanupStaleTempFilesAsync_HandlesBatchProcessing()
    {
        // Arrange - Create more files than batch size
        var oldFiles = new List<string>();
        for (int i = 0; i < 5; i++)
        {
            var filePath = Path.Combine(_testDataDirectory, $"{_tempFilePrefix}old-file-{i}");
            await File.WriteAllTextAsync(filePath, $"old content {i}");
            File.SetLastWriteTimeUtc(filePath, DateTime.UtcNow.AddMinutes(-5));
            oldFiles.Add(filePath);
        }

        var options = Options.Create(_filesystemSettings);
        var service = new TempFileCleanupService(_mockLogger.Object, _configuration, CreateCoordinator(), options);

        // Act
        var method = typeof(TempFileCleanupService).GetMethod("CleanupStaleTempFilesAsync",
            System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Instance);
        await (Task)method!.Invoke(service, new object[] { CancellationToken.None })!;

        // Assert
        foreach (var filePath in oldFiles)
        {
            Assert.False(File.Exists(filePath), $"Old temp file should be deleted: {filePath}");
        }
    }

    [Fact]
    public async Task CleanupStaleTempFilesAsync_HandlesDirectoryAccessError()
    {
        // Arrange - Create a directory we don't have access to
        var restrictedDir = Path.Combine(_testDataDirectory, "restricted");
        Directory.CreateDirectory(restrictedDir);

        // Create a temp file in the restricted directory
        var tempFile = Path.Combine(restrictedDir, $"{_tempFilePrefix}file");
        await File.WriteAllTextAsync(tempFile, "content");
        File.SetLastWriteTimeUtc(tempFile, DateTime.UtcNow.AddMinutes(-5));

        // Remove read permissions from the directory to trigger access error
        var dirInfo = new DirectoryInfo(restrictedDir);
        var originalAttributes = dirInfo.Attributes;

        try
        {
            // On Linux, set directory to not readable/executable to simulate access error
            if (Environment.OSVersion.Platform == PlatformID.Unix)
            {
                // This might not work on all systems, so we'll make this test conditional
                try
                {
                    var process = Process.Start("chmod", $"000 \"{restrictedDir}\"");
                    process?.WaitForExit();
                    if (process?.ExitCode != 0)
                    {
                        // Skip this test if we can't change permissions
                        return;
                    }
                }
                catch
                {
                    // Skip this test if chmod is not available
                    return;
                }
            }

            var options = Options.Create(_filesystemSettings);
            var service = new TempFileCleanupService(_mockLogger.Object, _configuration, CreateCoordinator(), options);

            // Act
            var method = typeof(TempFileCleanupService).GetMethod("CleanupStaleTempFilesAsync",
                System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Instance);
            await (Task)method!.Invoke(service, new object[] { CancellationToken.None })!;

            // Assert - Should report an incomplete cleanup on access failure, not silently skip it
            _mockLogger.Verify(
                x => x.Log(
                    LogLevel.Error,
                    It.IsAny<EventId>(),
                    It.Is<It.IsAnyType>((v, t) => v != null && (v.ToString() ?? string.Empty).Contains("Failed to perform temp file cleanup")),
                    It.IsAny<Exception>(),
                    It.IsAny<Func<It.IsAnyType, Exception?, string>>()),
                Times.AtLeastOnce);
        }
        finally
        {
            // Restore permissions for cleanup
            if (Environment.OSVersion.Platform == PlatformID.Unix)
            {
                try
                {
                    var process = Process.Start("chmod", $"755 \"{restrictedDir}\"");
                    process?.WaitForExit();
                }
                catch
                {
                    // Ignore errors during cleanup
                }
            }
            else
            {
                dirInfo.Attributes = originalAttributes;
            }
        }
    }

    [Fact]
    public async Task ExecuteAsync_DisabledWhenNoFilesystemSettings()
    {
        // Arrange
        var service = new TempFileCleanupService(_mockLogger.Object, _configuration, CreateCoordinator(), null);

        // Act - start and wait for ExecuteAsync to actually complete before asserting
        await service.StartAsync(CancellationToken.None);
        if (service.ExecuteTask != null)
            await service.ExecuteTask;
        await service.StopAsync(CancellationToken.None);

        // Assert - Should log that service is disabled
        _mockLogger.Verify(
            x => x.Log(
                LogLevel.Information,
                It.IsAny<EventId>(),
                It.Is<It.IsAnyType>((v, t) => v != null && (v.ToString() ?? string.Empty).Contains("Temp file cleanup service disabled")),
                It.IsAny<Exception>(),
                It.IsAny<Func<It.IsAnyType, Exception?, string>>()),
            Times.Once);
    }

    [Fact]
    public async Task CleanupStaleTempFilesAsync_IgnoresNonTempFiles()
    {
        // Arrange
        var regularFile = Path.Combine(_testDataDirectory, "not-a-temp-file.txt");
        var tempLikeFile = Path.Combine(_testDataDirectory, "temp-but-wrong-prefix.tmp");
        var validTempFile = Path.Combine(_testDataDirectory, $"{_tempFilePrefix}valid-temp");

        await File.WriteAllTextAsync(regularFile, "regular content");
        await File.WriteAllTextAsync(tempLikeFile, "temp-like content");
        await File.WriteAllTextAsync(validTempFile, "valid temp content");

        // Make all files old
        File.SetLastWriteTimeUtc(regularFile, DateTime.UtcNow.AddMinutes(-5));
        File.SetLastWriteTimeUtc(tempLikeFile, DateTime.UtcNow.AddMinutes(-5));
        File.SetLastWriteTimeUtc(validTempFile, DateTime.UtcNow.AddMinutes(-5));

        var options = Options.Create(_filesystemSettings);
        var service = new TempFileCleanupService(_mockLogger.Object, _configuration, CreateCoordinator(), options);

        // Act
        var method = typeof(TempFileCleanupService).GetMethod("CleanupStaleTempFilesAsync",
            System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Instance);
        await (Task)method!.Invoke(service, new object[] { CancellationToken.None })!;

        // Assert
        Assert.True(File.Exists(regularFile), "Regular file should be preserved");
        Assert.True(File.Exists(tempLikeFile), "Temp-like file with wrong prefix should be preserved");
        Assert.False(File.Exists(validTempFile), "Valid temp file should be deleted");
    }

    [Fact]
    public async Task CleanupStaleTempFilesAsync_SeparateDirectoryMode_ScansMetadataDirectory()
    {
        // Arrange - create a separate metadata directory with stale temp files
        var metadataDirectory = Path.Combine(Path.GetTempPath(), $"lamina-meta-test-{Guid.NewGuid():N}");
        Directory.CreateDirectory(metadataDirectory);

        try
        {
            var settings = new FilesystemStorageSettings
            {
                DataDirectory = _testDataDirectory,
                MetadataDirectory = metadataDirectory,
                MetadataMode = MetadataStorageMode.SeparateDirectory,
                TempFilePrefix = _tempFilePrefix
            };

            // Create stale temp file in metadata directory
            var metaTempFile = Path.Combine(metadataDirectory, "bucket", $"{_tempFilePrefix}stale-meta");
            Directory.CreateDirectory(Path.GetDirectoryName(metaTempFile)!);
            await File.WriteAllTextAsync(metaTempFile, "stale metadata temp");
            File.SetLastWriteTimeUtc(metaTempFile, DateTime.UtcNow.AddMinutes(-5));

            // Create stale temp file in data directory
            var dataTempFile = Path.Combine(_testDataDirectory, $"{_tempFilePrefix}stale-data");
            await File.WriteAllTextAsync(dataTempFile, "stale data temp");
            File.SetLastWriteTimeUtc(dataTempFile, DateTime.UtcNow.AddMinutes(-5));

            var options = Options.Create(settings);
            var service = new TempFileCleanupService(_mockLogger.Object, _configuration, CreateCoordinator(), options);

            // Act
            var method = typeof(TempFileCleanupService).GetMethod("CleanupStaleTempFilesAsync",
                System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Instance);
            await (Task)method!.Invoke(service, new object[] { CancellationToken.None })!;

            // Assert - both temp files should be cleaned up
            Assert.False(File.Exists(dataTempFile), "Stale temp file in data directory should be deleted");
            Assert.False(File.Exists(metaTempFile), "Stale temp file in metadata directory should be deleted");
        }
        finally
        {
            if (Directory.Exists(metadataDirectory))
                Directory.Delete(metadataDirectory, true);
        }
    }

    [Fact]
    public async Task CleanupStaleTempFilesAsync_InlineMode_ScansInlineMetadataSubdirectories()
    {
        // Arrange - inline mode stores metadata in .lamina-meta/ subdirectories within DataDirectory
        var settings = new FilesystemStorageSettings
        {
            DataDirectory = _testDataDirectory,
            MetadataMode = MetadataStorageMode.Inline,
            InlineMetadataDirectoryName = ".lamina-meta",
            TempFilePrefix = _tempFilePrefix
        };

        // Create stale temp file in .lamina-meta/ subdirectory
        var inlineMetaDir = Path.Combine(_testDataDirectory, "bucket", ".lamina-meta");
        Directory.CreateDirectory(inlineMetaDir);
        var inlineMetaTempFile = Path.Combine(inlineMetaDir, $"{_tempFilePrefix}stale-inline-meta");
        await File.WriteAllTextAsync(inlineMetaTempFile, "stale inline metadata temp");
        File.SetLastWriteTimeUtc(inlineMetaTempFile, DateTime.UtcNow.AddMinutes(-5));

        var options = Options.Create(settings);
        var service = new TempFileCleanupService(_mockLogger.Object, _configuration, CreateCoordinator(), options);

        // Act
        var method = typeof(TempFileCleanupService).GetMethod("CleanupStaleTempFilesAsync",
            System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Instance);
        await (Task)method!.Invoke(service, new object[] { CancellationToken.None })!;

        // Assert - temp file in .lamina-meta/ should be cleaned up (already scanned as part of DataDirectory)
        Assert.False(File.Exists(inlineMetaTempFile), "Stale temp file in inline metadata directory should be deleted");
    }

    [Fact]
    public async Task CleanupStaleTempFilesAsync_SeparateDirectoryMode_DoesNotDuplicateScan_WhenSameAsDataDirectory()
    {
        // Arrange - metadata directory same as data directory (no duplicate scan needed)
        var settings = new FilesystemStorageSettings
        {
            DataDirectory = _testDataDirectory,
            MetadataDirectory = _testDataDirectory, // Same as DataDirectory
            MetadataMode = MetadataStorageMode.SeparateDirectory,
            TempFilePrefix = _tempFilePrefix
        };

        var tempFile = Path.Combine(_testDataDirectory, $"{_tempFilePrefix}stale");
        await File.WriteAllTextAsync(tempFile, "stale temp");
        File.SetLastWriteTimeUtc(tempFile, DateTime.UtcNow.AddMinutes(-5));

        var options = Options.Create(settings);
        var service = new TempFileCleanupService(_mockLogger.Object, _configuration, CreateCoordinator(), options);

        // Act
        var method = typeof(TempFileCleanupService).GetMethod("CleanupStaleTempFilesAsync",
            System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Instance);
        await (Task)method!.Invoke(service, new object[] { CancellationToken.None })!;

        // Assert - file should be cleaned up (scanned once, not twice)
        Assert.False(File.Exists(tempFile), "Stale temp file should be deleted");
    }
}
