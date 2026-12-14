using System.Collections.Concurrent;
using System.Diagnostics;
using System.Diagnostics.Metrics;
using System.IO.Pipelines;
using Lamina.Storage.Core.Abstract;
using Lamina.Storage.Core.Diagnostics;
using Lamina.Storage.Core.Integrity;
using Lamina.Storage.Filesystem.Configuration;
using Lamina.Storage.Filesystem.Helpers;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using Xunit;

namespace Lamina.Storage.Filesystem.Tests;

public sealed class StorageMetricsTests : IDisposable
{
    private readonly string _root = Path.Combine(Path.GetTempPath(), $"lamina-storage-metrics-{Guid.NewGuid():N}");

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task MultipartAssemblyCountsActualBytesInEachDirection(bool preferKernel)
    {
        var settings = Options.Create(new FilesystemStorageSettings { DataDirectory = _root, UseZeroCopyCompleteMultipart = preferKernel });
        var network = new NetworkFileSystemHelper(settings, NullLogger<NetworkFileSystemHelper>.Instance);
        var parts = new FilesystemMultipartUploadDataStorage(settings, network, NullLogger<FilesystemMultipartUploadDataStorage>.Instance);
        var objects = new FilesystemObjectDataStorage(settings, network, new LinuxZeroCopyHelper(NullLogger<LinuxZeroCopyHelper>.Instance),
            NullLogger<FilesystemObjectDataStorage>.Instance, TestCoordination.Local());
        const string upload = "upload-id";
        var sizes = new[] { 7777, 3009 };
        var completed = new List<Lamina.Core.Models.CompletedPart>();
        using var measurements = new MeasurementLog();

        for (var index = 0; index < sizes.Length; index++)
        {
            var number = index + 1;
            await using var staging = await parts.BeginPartWriteAsync("bucket", "object", upload, number);
            await staging.Stream.WriteAsync(new byte[sizes[index]]);
            using var prepared = await staging.SealAsync();
            await parts.CommitPreparedPartAsync("bucket", "object", upload, number, prepared);
            completed.Add(new() { PartNumber = number, ETag = "unused" });
        }
        var total = sizes.Sum();
        Assert.Equal(0L, measurements.Sum("storage.io.bytes", "direction", "read"));
        Assert.Equal((long)total, measurements.Sum("storage.io.bytes", "direction", "write"));

        PreparedData? assembled;
        if (preferKernel)
        {
            Assert.True(parts.TryGetPartFilePaths("bucket", "object", upload, completed, out var paths));
            assembled = await objects.PrepareMultipartDataFromFilesAsync("bucket", "object", paths);
        }
        else
        {
            var readers = await parts.GetPartReadersAsync("bucket", "object", upload, completed);
            assembled = await objects.PrepareMultipartDataAsync("bucket", "object", readers);
        }
        using (assembled)
        {
            Assert.NotNull(assembled);
            Assert.Equal((long)total, assembled.Size);
        }
        Assert.Equal((long)total, measurements.Sum("storage.io.bytes", "direction", "read"));
        Assert.Equal(2L * total, measurements.Sum("storage.io.bytes", "direction", "write"));
        Assert.Equal(0L, measurements.Sum("storage.io.active", "operation", "read_stream"));
        Assert.Equal(0L, measurements.Sum("storage.io.active", "operation", "write_stream"));
        Assert.Equal(0L, measurements.Sum("storage.io.active", "operation", "copy"));
    }

    [Fact]
    public async Task RangeReadCountsOnlyBytesActuallyRead()
    {
        var settings = Options.Create(new FilesystemStorageSettings { DataDirectory = _root });
        var objects = new FilesystemObjectDataStorage(settings,
            new NetworkFileSystemHelper(settings, NullLogger<NetworkFileSystemHelper>.Instance),
            new LinuxZeroCopyHelper(NullLogger<LinuxZeroCopyHelper>.Instance), NullLogger<FilesystemObjectDataStorage>.Instance, TestCoordination.Local());

        await using (var staged = await objects.BeginWriteAsync("bucket", "object"))
        {
            await staged.Stream.WriteAsync(new byte[64]);
            using var prepared = await staged.SealAsync();
            await objects.CommitPreparedDataAsync(prepared);
        }

        using var measurements = new MeasurementLog();
        var pipe = new Pipe();
        Assert.True(await objects.WriteDataToPipeAsync("bucket", "object", pipe.Writer, 11, 30));
        var result = await pipe.Reader.ReadAsync();
        Assert.Equal(20L, result.Buffer.Length);
        pipe.Reader.AdvanceTo(result.Buffer.End);
        await pipe.Reader.CompleteAsync();
        Assert.Equal(20L, measurements.Sum("storage.io.bytes", "direction", "read"));
        Assert.Equal(0L, measurements.Sum("storage.io.bytes", "direction", "write"));
        Assert.Equal(0L, measurements.Sum("storage.io.active", "operation", "read_stream"));
    }

    [Fact]
    public async Task CancelledLockWaitReturnsGaugeToZero()
    {
        using var measurements = new MeasurementLog();
        var locks = TestCoordination.Local();
        await using var held = await locks.AcquireObjectPublicationAsync("bucket", "private-key");
        using var cancellation = new CancellationTokenSource();
        var pending = locks.AcquireObjectPublicationAsync("bucket", "private-key", cancellation.Token).AsTask();
        Assert.Equal(1L, measurements.Sum("storage.lock.waiting", "kind", "publication"));
        await cancellation.CancelAsync();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => pending);
        Assert.Equal(0L, measurements.Sum("storage.lock.waiting", "kind", "publication"));
        Assert.Equal(1L, measurements.Sum("storage.lock.results", "outcome", "cancelled"));
        Assert.DoesNotContain(measurements.Measurements.SelectMany(x => x.Labels.Values), label => label == "private-key");
    }

    [Theory]
    [InlineData(unchecked((int)0x80070070), "no_space")]
    [InlineData(unchecked((int)0x800705B4), "timeout")]
    [InlineData(unchecked((int)0x80070005), "permission")]
    [InlineData(unchecked((int)0x8007001F), "io")]
    [InlineData(28, "no_space")] // ENOSPC
    [InlineData(110, "timeout")] // Linux ETIMEDOUT
    public void StorageClassificationIsBounded(int hresult, string reason) =>
        Assert.Equal(reason, StorageMetrics.ErrorReason(new IOException("Call-specific message", hresult)));

    [Fact]
    public void KernelCopyRetainsErrnoOnFailure()
    {
        if (!OperatingSystem.IsLinux()) return;

        Directory.CreateDirectory(_root);
        var path = Path.Combine(_root, "source");
        File.WriteAllBytes(path, [1]);
        using var source = File.OpenHandle(path, FileMode.Open, FileAccess.Read);
        using var readOnlyDestination = File.OpenHandle(path, FileMode.Open, FileAccess.Read);
        var helper = new LinuxZeroCopyHelper(NullLogger<LinuxZeroCopyHelper>.Instance);

        var error = Assert.Throws<IOException>(() => helper.TryCopyFileRange(source, readOnlyDestination, 1));
        Assert.Equal(9, error.HResult); // EBADF: destination is not open for writing
    }

    [Fact]
    public void FailedXattrWriteReportsIoErrorWhileReturningFalse()
    {
        if (!OperatingSystem.IsLinux()) return;

        var helper = new XattrHelper("user.lamina", NullLogger<XattrHelper>.Instance);
        using var measurements = new MeasurementLog();

        // ENOENT is a failed write, not a successful commit.
        Assert.False(helper.SetAttribute(Path.Combine(_root, "missing"), "etag", "value"));
        Assert.Equal(1L, measurements.Sum("storage.io.errors", "operation", "metadata_commit"));
        Assert.Equal(1L, measurements.Sum("storage.io.errors", "reason", "io"));
    }

    [Theory]
    [InlineData("stat")]
    [InlineData("metadata_stat")]
    public void StatRecordsUnexpectedIoErrorsButNotMissingFiles(string operation)
    {
        if (!OperatingSystem.IsLinux()) return;

        Directory.CreateDirectory(_root);
        using var measurements = new MeasurementLog();

        Assert.Null(FilesystemStorageHelper.StatFile(Path.Combine(_root, "missing"), operation));
        Assert.Null(FilesystemStorageHelper.StatFile(_root, operation));
        Assert.Equal(0L, measurements.Sum("storage.io.errors", "operation", operation));

        Assert.Throws<PathTooLongException>(() => FilesystemStorageHelper.StatFile(Path.Combine(_root, new string('x', 4096)), operation));
        Assert.Equal(1L, measurements.Sum("storage.io.errors", "operation", operation));
    }

    private sealed class MeasurementLog : IDisposable
    {
        private readonly MeterListener _listener = new();
        private readonly Activity _activity = new Activity("lamina-storage-metrics-test").Start();
        public ConcurrentQueue<(string Name, long Value, Dictionary<string, string?> Labels)> Measurements { get; } = new();

        public MeasurementLog()
        {
            _listener.InstrumentPublished = (instrument, listener) =>
            {
                if (instrument.Meter.Name == "Lamina.Storage.Operations") listener.EnableMeasurementEvents(instrument);
            };
            _listener.SetMeasurementEventCallback<long>((instrument, value, tags, _) =>
            {
                if (Activity.Current?.Id == _activity.Id)
                    Measurements.Enqueue((instrument.Name, value, tags.ToArray().ToDictionary(x => x.Key, x => x.Value as string)));
            });
            _listener.Start();
        }

        public long Sum(string instrument, string label, string value) =>
            Measurements.Where(x => x.Name == instrument && x.Labels.GetValueOrDefault(label) == value).Sum(x => x.Value);

        public void Dispose()
        {
            _listener.Dispose();
            _activity.Dispose();
        }
    }

    public void Dispose()
    {
        if (Directory.Exists(_root)) Directory.Delete(_root, recursive: true);
    }
}
