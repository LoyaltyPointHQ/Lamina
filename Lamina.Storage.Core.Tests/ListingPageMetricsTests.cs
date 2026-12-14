using System.Diagnostics.Metrics;
using Lamina.Core.Models;
using Lamina.Storage.Core.Abstract;
using Lamina.Storage.Core.Listing;
using Microsoft.Extensions.Logging.Abstractions;
using Moq;

namespace Lamina.Storage.Core.Tests;

// MeterListener observes every facade instance in the process.
[CollectionDefinition("LIST page metrics", DisableParallelization = true)]
public sealed class ListingPageMetricsCollection { }

[Collection("LIST page metrics")]
public class ListingPageMetricsTests
{
    [Theory]
    [InlineData("hit", "index_hit", 0L)]
    [InlineData("build", "index_build", 100_000L)]
    [InlineData("shared_build", "shared_build", 0L)]
    [InlineData("fallback_budget", "fallback_budget", 149L)]
    [InlineData("fallback_budget_exhausted", "fallback_budget_exhausted", 149L)]
    [InlineData("fallback_write_race", "fallback_write_race", 8L)]
    [InlineData("fallback_absolute_ttl", "fallback_absolute_ttl", 42L)]
    [InlineData("fallback_hidden_key", "fallback_hidden_key", 2L)]
    [InlineData("fallback_symlink", "fallback_symlink", 9L)]
    [InlineData("fallback_build_saturation", "fallback_build_saturation", 78L)]
    [InlineData("fallback_arbitrary-object-key", "unresolved", null)]
    [InlineData("fallback_saturation", "fallback_build_saturation", 78L)]
    [InlineData("fallback_disabled", "fallback_disabled", 4L)]
    [InlineData("fallback_invalidated", "fallback_other", 81L)]
    [InlineData("not_used", "not_used", null)]
    [InlineData("unrecognized backend string", "unresolved", null)]
    public async Task Records_page_path_and_only_known_filesystem_work(
        string indexOutcome, string expectedPath, long? expectedEntries)
    {
        var data = new Mock<IObjectDataStorage>();
        data.Setup(x => x.ListDataCandidatesAsync("test-bucket", It.IsAny<ListingQuery>(), default))
            .ReturnsAsync(new ListingCandidates([], new ListingStatistics
            {
                IndexOutcome = indexOutcome, ScannedEntries = expectedEntries ?? 99
            }));
        var facade = CreateFacade(data.Object);
        using var metrics = new PageMetrics();

        var result = await facade.ListObjectsAsync("test-bucket", new ListObjectsRequest { ListType = 2 });

        Assert.True(result.IsSuccess);
        AssertDuration(metrics, expectedPath, "completed", "ListObjectsV2");
        if (expectedEntries is { } entries)
        {
            var measurement = Assert.Single(metrics.Entries);
            Assert.Equal(entries, measurement.Value);
            Assert.Equal(expectedPath, measurement.Tags["path"]);
            Assert.Equal("ListObjectsV2", measurement.Tags["operation"]);
            Assert.Equal(2, measurement.Tags.Count);
        }
        else
            Assert.Empty(metrics.Entries);
    }

    [Fact]
    public async Task Zero_keys_skips_scan_and_does_not_observe_scanned_entries()
    {
        var data = new Mock<IObjectDataStorage>(MockBehavior.Strict);
        var facade = CreateFacade(data.Object);
        using var metrics = new PageMetrics();

        Assert.True((await facade.ListObjectsAsync("test-bucket", new ListObjectsRequest { MaxKeys = 0 })).IsSuccess);

        AssertDuration(metrics, "not_used", "completed", "ListObjects");
        Assert.Empty(metrics.Entries);
    }

    [Fact]
    public async Task Validation_and_cancellation_before_lookup_do_not_claim_an_index_path()
    {
        var bucket = new Mock<IBucketStorageFacade>(MockBehavior.Strict);
        var data = new Mock<IObjectDataStorage>(MockBehavior.Strict);
        var facade = CreateFacade(data.Object, bucket.Object);
        using var metrics = new PageMetrics();

        Assert.False((await facade.ListObjectsAsync("test-bucket", new ListObjectsRequest { MaxKeys = -1 })).IsSuccess);

        AssertDuration(metrics, "unresolved", "error", "ListObjects");
        metrics.Durations.Clear();
        var canceled = new CancellationToken(canceled: true);
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
            facade.ListObjectsAsync("test-bucket", new ListObjectsRequest { ListType = 2 }, canceled));

        AssertDuration(metrics, "unresolved", "cancelled", "ListObjectsV2");
        Assert.Empty(metrics.Entries);
    }

    [Fact]
    public async Task Exceptions_before_candidates_and_after_page_selection_keep_distinct_paths()
    {
        var data = new Mock<IObjectDataStorage>();
        var metadata = new Mock<IObjectMetadataStorage>();
        var failure = new IOException("storage unavailable");
        data.SetupSequence(x => x.ListDataCandidatesAsync("test-bucket", It.IsAny<ListingQuery>(), default))
            .ThrowsAsync(failure)
            .ReturnsAsync(new ListingCandidates([new ListingEntry("key", false)],
                new ListingStatistics { IndexOutcome = "build", ScannedEntries = 100 }));
        metadata.Setup(x => x.GetMetadataAsync("test-bucket", "key", default)).ThrowsAsync(failure);
        var facade = CreateFacade(data.Object, metadata: metadata.Object);
        using var metrics = new PageMetrics();

        Assert.Same(failure, await Assert.ThrowsAsync<IOException>(() => facade.ListObjectsAsync("test-bucket")));
        AssertDuration(metrics, "unresolved", "error", "ListObjects");
        metrics.Durations.Clear();

        Assert.Same(failure, await Assert.ThrowsAsync<IOException>(() => facade.ListObjectsAsync("test-bucket")));
        AssertDuration(metrics, "index_build", "error", "ListObjects");
        Assert.Empty(metrics.Entries);
    }

    private static ObjectStorageFacade CreateFacade(IObjectDataStorage data, IBucketStorageFacade? bucket = null,
        IObjectMetadataStorage? metadata = null) =>
        new(data, metadata ?? Mock.Of<IObjectMetadataStorage>(), bucket ?? Mock.Of<IBucketStorageFacade>(),
            Mock.Of<IMultipartUploadStorageFacade>(), NullLogger<ObjectStorageFacade>.Instance, Mock.Of<IContentTypeDetector>(), TestStorageCoordinator.Create());

    private static void AssertDuration(PageMetrics metrics, string path, string outcome, string operation)
    {
        var measurement = Assert.Single(metrics.Durations);
        Assert.True(measurement.Value >= 0);
        Assert.Equal(path, measurement.Tags["path"]);
        Assert.Equal(outcome, measurement.Tags["outcome"]);
        Assert.Equal(operation, measurement.Tags["operation"]);
        Assert.Equal(3, measurement.Tags.Count);
    }

    private sealed class PageMetrics : IDisposable
    {
        private readonly MeterListener _listener = new();
        public List<(double Value, Dictionary<string, object?> Tags)> Durations { get; } = [];
        public List<(long Value, Dictionary<string, object?> Tags)> Entries { get; } = [];

        public PageMetrics()
        {
            _listener.InstrumentPublished = (instrument, listener) =>
            {
                if (instrument.Meter.Name == "Lamina.Storage.Listing" &&
                    instrument.Name is "listing.page.duration" or "listing.page.entries_scanned")
                    listener.EnableMeasurementEvents(instrument);
            };
            _listener.SetMeasurementEventCallback<double>((_, value, tags, _) =>
                Durations.Add((value, tags.ToArray().ToDictionary(t => t.Key, t => t.Value))));
            _listener.SetMeasurementEventCallback<long>((_, value, tags, _) =>
                Entries.Add((value, tags.ToArray().ToDictionary(t => t.Key, t => t.Value))));
            _listener.Start();
        }

        public void Dispose() => _listener.Dispose();
    }
}
