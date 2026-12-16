using System.Collections.Concurrent;
using System.Diagnostics;
using System.Diagnostics.Metrics;
using Lamina.Core.Models;
using Lamina.Storage.Core;
using Lamina.Storage.Core.Listing;
using Lamina.Storage.Filesystem.Configuration;
using Lamina.Storage.Filesystem.Helpers;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;

namespace Lamina.Storage.Filesystem.Tests;

public sealed class FilesystemListingIndexTests : IDisposable
{
    private readonly string _root = Path.Combine(Path.GetTempPath(), "lamina-index-" + Guid.NewGuid().ToString("N"));

    [Fact]
    public void DefaultSettings_EnableIndex()
    {
        using var index = new FilesystemListingIndex(Options.Create(new FilesystemListingIndexSettings()));
        Assert.True(index.Enabled);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task DiscardedBuild_IdenticalWaitersReuseDetachedBoundedFallback(bool symlinks)
    {
        using var measurements = new ListingMeasurements();
        await using var index = NewIndex(sizeLimit: symlinks ? 128 * 1024 * 1024 : 1024);
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var scans = 0;
        (ListingCandidates, bool) Scan(ListingEntryObserver? observer, CancellationToken token)
        {
            Interlocked.Increment(ref scans);
            entered.TrySetResult();
            release.Task.GetAwaiter().GetResult();
            observer?.Invoke(new string('x', 1024), false); // Exceed cache budget only after waiters join.
            return (new ListingCandidates(new List<ListingEntry> { new("x", false) }, new ListingStatistics { ScannedEntries = 7 }), symlinks);
        }
        Task<ListingCandidates> Read() => index.GetAsync("bucket", new ListingQuery(BucketType.GeneralPurpose, "x", maxKeys: 1),
            Scan, _ => true, CancellationToken.None);
        var first = Read();
        Task<ListingCandidates>[] reads;
        try
        {
            await entered.Task.WaitAsync(TimeSpan.FromSeconds(5));
            reads = [first, Read(), Read(), Read(), Read()];
        }
        finally { release.TrySetResult(); }
        var results = await Task.WhenAll(reads);
        Assert.Equal(1, scans);

        var fallback = symlinks ? "symlink" : "budget_exhausted";
        Assert.Equal((1L, fallback, "building"), Assert.Single(measurements.Removals));
        Assert.Equal(reads.LongLength, measurements.Fallbacks.Sum(x => x.Value));
        Assert.All(measurements.Fallbacks, sample => Assert.Equal(fallback, sample.Reason));
        Assert.All(results, result => Assert.Equal("fallback_" + fallback, result.Statistics.IndexOutcome));
        Assert.Equal(7, results.Sum(result => result.Statistics.ScannedEntries));
        for (var i = 1; i < results.Length; i++)
        {
            Assert.Equal(results[0].Entries, results[i].Entries);
            Assert.NotSame(results[0], results[i]);
            Assert.NotSame(results[0].Entries, results[i].Entries);
            Assert.NotSame(results[0].Statistics, results[i].Statistics);
        }
        results[0].Statistics.ScannedEntries = 99;
        Assert.All(results.Skip(1), result => Assert.Equal(0, result.Statistics.ScannedEntries));
    }

    [Fact]
    public async Task UnretainableCompleteBuild_ServesWaitersFromItsSnapshotIncludingJournaledWrites()
    {
        using var measurements = new ListingMeasurements();
        await using var index = NewIndex();
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var scans = 0;
        (ListingCandidates, bool) Scan(ListingEntryObserver? observer, CancellationToken token)
        {
            Interlocked.Increment(ref scans);
            observer?.Invoke("a", false);
            observer?.Invoke("b", false);
            entered.TrySetResult();
            release.Task.GetAwaiter().GetResult();
            return (new ListingCandidates([new("a", false)], new() { ScannedEntries = 7 }), true); // symlink
        }
        var first = index.GetAsync("bucket", new ListingQuery(BucketType.GeneralPurpose, maxKeys: 1), Scan,
            entry => entry.Name != "b", CancellationToken.None);
        await entered.Task.WaitAsync(TimeSpan.FromSeconds(5));
        var next = index.GetAsync("bucket", new ListingQuery(BucketType.GeneralPurpose,
            after: new ListingPosition(ListingOrder.Lexicographical, "a")),
            (_, _) => throw new InvalidOperationException("A waiter must not scan."), _ => true, CancellationToken.None);
        index.Changed("bucket", "b"); // Deleted during the scan: the snapshot replays it.
        index.Changed("bucket", "c"); // Created during the scan.
        release.SetResult();
        Assert.Equal("a", Assert.Single((await first).Entries).Name);
        Assert.Equal("fallback_symlink", (await first).Statistics.IndexOutcome);
        Assert.Equal(new[] { "c" }, (await next).Entries.Select(x => x.Name));
        Assert.Equal("snapshot", (await next).Statistics.IndexOutcome);
        Assert.Equal(1, scans);
        Assert.Equal((1L, "symlink", "building"), Assert.Single(measurements.Removals));
    }

    [Fact]
    public async Task InvalidatedBuild_RejectsWaitersOfAnotherPage()
    {
        await using var index = NewIndex();
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var first = index.GetAsync("bucket", new ListingQuery(BucketType.GeneralPurpose), (observer, _) =>
        {
            observer?.Invoke("a", false);
            entered.TrySetResult();
            release.Task.GetAwaiter().GetResult();
            return (new ListingCandidates([new("a", false)], new()), false);
        }, _ => true, CancellationToken.None);
        await entered.Task.WaitAsync(TimeSpan.FromSeconds(5));
        var same = index.GetAsync("bucket", new ListingQuery(BucketType.GeneralPurpose),
            (_, _) => throw new InvalidOperationException("A waiter must not scan."), _ => true, CancellationToken.None);
        var other = index.GetAsync("bucket", new ListingQuery(BucketType.GeneralPurpose, maxKeys: 1),
            (_, _) => throw new InvalidOperationException("A waiter must not scan."), _ => true, CancellationToken.None);
        index.InvalidateBucket("bucket");
        release.SetResult();
        Assert.Equal("a", Assert.Single((await first).Entries).Name);
        Assert.Equal("a", Assert.Single((await same).Entries).Name);
        await Assert.ThrowsAsync<StorageOverloadedException>(() => other);
    }

    [Fact]
    public async Task OversizedScope_RejectsWaitersAndIsRememberedAsUnbuildableForTheIndexLifetime()
    {
        using var measurements = new ListingMeasurements();
        var time = new ManualClock();
        await using var index = NewIndex(sizeLimit: 1024, time: time);
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var builds = 0;
        (ListingCandidates, bool) Build(ListingEntryObserver? observer, CancellationToken token)
        {
            Assert.NotNull(observer);
            Interlocked.Increment(ref builds);
            entered.TrySetResult();
            release.Task.GetAwaiter().GetResult();
            observer!(new string('x', 1024), false);
            return (new ListingCandidates([new("x", false)], new()), false);
        }
        var owner = index.GetAsync("bucket", new ListingQuery(BucketType.GeneralPurpose), Build, _ => true, CancellationToken.None);
        await entered.Task.WaitAsync(TimeSpan.FromSeconds(5));
        var waiter = index.GetAsync("bucket", new ListingQuery(BucketType.GeneralPurpose, maxKeys: 1),
            (_, _) => throw new InvalidOperationException("A waiter must not scan."), _ => true, CancellationToken.None);
        release.SetResult();
        Assert.Equal("fallback_budget_exhausted", (await owner).Statistics.IndexOutcome);
        await Assert.ThrowsAsync<StorageOverloadedException>(() => waiter);

        // Meanwhile the scope is rejected: never listed without an index. Rejections do not
        // extend the marker, so clients retrying cannot keep the scope unbuildable.
        for (var i = 0; i < 3; i++)
        {
            time.Advance(9);
            await Assert.ThrowsAsync<StorageOverloadedException>(() => index.GetAsync("bucket",
                new ListingQuery(BucketType.GeneralPurpose),
                (_, _) => throw new InvalidOperationException("An unbuildable scope must not be scanned."), _ => true, CancellationToken.None));
        }
        Assert.Equal(1, builds);
        Assert.Equal(4, measurements.Rejections.Count(x => x.Reason == "budget_exhausted"));

        time.Advance(4); // 31 seconds after the build failed: building is attempted again.
        var retried = await index.GetAsync("bucket", new ListingQuery(BucketType.GeneralPurpose), (observer, _) =>
        {
            Assert.NotNull(observer);
            return (new ListingCandidates([], new()), false);
        }, _ => true, CancellationToken.None);
        Assert.Equal("build", retried.Statistics.IndexOutcome);
    }

    [Fact]
    public async Task ReplayedJournal_ReleasesItsBudget()
    {
        await using var plain = NewIndex();
        await using var journaled = NewIndex();
        ListingCandidates Names(ListingEntryObserver? observer)
        {
            observer?.Invoke("a", false);
            return new ListingCandidates([], new());
        }
        await plain.GetAsync("bucket", new ListingQuery(BucketType.GeneralPurpose), (observer, _) => (Names(observer), false),
            entry => entry.Name == "a", CancellationToken.None);
        await journaled.GetAsync("bucket", new ListingQuery(BucketType.GeneralPurpose), (observer, _) =>
        {
            for (var i = 0; i < 1000; i++) journaled.Changed("bucket", $"missing-{i}");
            return (Names(observer), false);
        }, entry => entry.Name == "a", CancellationToken.None);
        Assert.Equal(plain.EstimatedBytes, journaled.EstimatedBytes);
    }

    [Fact]
    public async Task ConcurrentPartialPrefixes_ShareOneAdmittedDirectoryScan()
    {
        var gate = new FilesystemScanCoordinator(Options.Create(new FilesystemScanSettings { MaxConcurrency = 1 }));
        await using var index = new FilesystemListingIndex(Options.Create(new FilesystemListingIndexSettings()), scans: gate);
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var scans = 0;
        (ListingCandidates, bool) Scan(ListingEntryObserver? observer, CancellationToken token)
        {
            Interlocked.Increment(ref scans);
            observer?.Invoke("xa", false);
            observer?.Invoke("ya", false);
            entered.TrySetResult();
            release.Task.GetAwaiter().GetResult();
            return (new ListingCandidates([], new() { ScannedEntries = 7 }), false);
        }
        var canonical = new ListingQuery(BucketType.GeneralPurpose);
        var first = index.GetAsync("bucket", new ListingQuery(BucketType.GeneralPurpose, "x"), Scan,
            _ => true, CancellationToken.None, canonical, Scan);
        await entered.Task.WaitAsync(TimeSpan.FromSeconds(5));
        var second = index.GetAsync("bucket", new ListingQuery(BucketType.GeneralPurpose, "y"), Scan,
            _ => true, CancellationToken.None, canonical, Scan);
        try
        {
            Assert.Equal(1, scans);
            Assert.Equal(1, gate.ActiveScans);
            Assert.Equal(0, gate.WaitingScans);
        }
        finally { release.SetResult(); }
        Assert.Equal("xa", Assert.Single((await first).Entries).Name);
        Assert.Equal("ya", Assert.Single((await second).Entries).Name);
        Assert.Equal(7, (await first).Statistics.ScannedEntries);
        Assert.Equal(0, (await second).Statistics.ScannedEntries);
    }

    [Fact]
    public async Task OversizedSharedPrefixIndex_SelectsOwnerFallbackWithoutSecondScan()
    {
        Directory.CreateDirectory(Path.Combine(_root, "bucket"));
        foreach (var key in new[] { "xa", "xb", "ya" })
            File.WriteAllText(Path.Combine(_root, "bucket", key), key);
        using var activity = new System.Diagnostics.Activity("oversized-prefix-test").Start();
        var scans = 0;
        using var listener = new System.Diagnostics.Metrics.MeterListener();
        listener.InstrumentPublished = (instrument, meterListener) =>
        {
            if (instrument.Name == "listing.scan.duration") meterListener.EnableMeasurementEvents(instrument);
        };
        listener.SetMeasurementEventCallback<double>((_, _, _, _) =>
        {
            if (System.Diagnostics.Activity.Current?.Id == activity.Id) Interlocked.Increment(ref scans);
        });
        listener.Start();
        var storage = CreateStorage(sizeLimit: 1);
        var result = await storage.ListDataCandidatesAsync("bucket", new ListingQuery(BucketType.GeneralPurpose, "x", maxKeys: 1));
        Assert.Equal(new[] { "xa", "xb" }, result.Entries.Select(x => x.Name));
        Assert.Equal("fallback_budget_exhausted", result.Statistics.IndexOutcome);
        Assert.Equal(1, scans);
    }

    [Theory]
    [InlineData("target")]
    [InlineData("")]
    public async Task OverBudget_PrunesAlreadyOpenSubtreeAndLaterSiblings(string prefix)
    {
        var bucket = Path.Combine(_root, "bucket");
        for (var i = 0; i < 10; i++)
        {
            var other = Path.Combine(bucket, $"other{i:D2}");
            Directory.CreateDirectory(other);
            for (var j = 0; j < 30; j++)
                File.WriteAllText(Path.Combine(other, $"object{j:D2}"), "");
        }
        var target = Path.Combine(bucket, "target");
        Directory.CreateDirectory(target);
        foreach (var name in new[] { "a", "b", "c", "d" })
            File.WriteAllText(Path.Combine(target, name), "");

        var query = new ListingQuery(BucketType.GeneralPurpose, prefix,
            after: new ListingPosition(ListingOrder.Lexicographical, "target/a"), maxKeys: 2);
        var fullBuild = await CreateStorage().ListDataCandidatesAsync("bucket", query);
        var fallback = await CreateStorage(sizeLimit: 4096).ListDataCandidatesAsync("bucket", query);
        var directScan = await CreateStorage(enabled: false).ListDataCandidatesAsync("bucket", query);

        Assert.Equal("build", fullBuild.Statistics.IndexOutcome);
        Assert.Equal("fallback_budget_exhausted", fallback.Statistics.IndexOutcome);
        Assert.Equal(new[] { "target/b", "target/c", "target/d" }, fallback.Entries.Select(x => x.Name));
        Assert.Equal(directScan.Entries, fallback.Entries);
        Assert.Equal(fullBuild.Entries, fallback.Entries);
        // The four target files fit in the index, but no whole other directory does.
        // Even if target is visited first, do not finish the open irrelevant directory.
        Assert.Equal(315, fullBuild.Statistics.ScannedEntries);
        Assert.InRange(fallback.Statistics.ScannedEntries, 16, 35);
        Assert.Equal(15, directScan.Statistics.ScannedEntries);
    }

    [Fact]
    public async Task LastCancelledWaiter_CancelsSharedScan()
    {
        await using var index = NewIndex();
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var cancelled = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        using var cancellation = new CancellationTokenSource();
        var read = index.GetAsync("bucket", new ListingQuery(BucketType.GeneralPurpose), (_, token) =>
        {
            entered.SetResult();
            token.WaitHandle.WaitOne();
            cancelled.SetResult();
            token.ThrowIfCancellationRequested();
            return (new ListingCandidates([], new()), false);
        }, _ => true, cancellation.Token);
        await entered.Task.WaitAsync(TimeSpan.FromSeconds(5));
        cancellation.Cancel();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => read);
        await cancelled.Task.WaitAsync(TimeSpan.FromSeconds(5));
    }

    [Fact]
    public async Task ContinueAbandonedBuilds_CompletesBuildAfterLastWaiterLeavesAndServesIt()
    {
        using var measurements = new ListingMeasurements();
        await using var index = NewIndex(continueAbandoned: true);
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var finished = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        var scans = 0;
        (ListingCandidates, bool) Scan(ListingEntryObserver? observer, CancellationToken token)
        {
            Interlocked.Increment(ref scans);
            entered.TrySetResult();
            release.Task.GetAwaiter().GetResult();
            observer?.Invoke("a", false);
            finished.TrySetResult(token.IsCancellationRequested);
            return (new ListingCandidates([new("a", false)], new()), false);
        }
        using var cancellation = new CancellationTokenSource();
        var read = index.GetAsync("bucket", new ListingQuery(BucketType.GeneralPurpose), Scan, _ => true, cancellation.Token);
        await entered.Task.WaitAsync(TimeSpan.FromSeconds(5));
        cancellation.Cancel();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => read);
        release.SetResult();
        Assert.False(await finished.Task.WaitAsync(TimeSpan.FromSeconds(5)));

        var next = await index.GetAsync("bucket", new ListingQuery(BucketType.GeneralPurpose), Scan, _ => true, CancellationToken.None);
        Assert.Contains(next.Statistics.IndexOutcome, new[] { "hit", "shared_build" });
        Assert.Equal("a", Assert.Single(next.Entries).Name);
        Assert.Equal("hit", (await index.GetAsync("bucket", new ListingQuery(BucketType.GeneralPurpose), Scan, _ => true,
            CancellationToken.None)).Statistics.IndexOutcome);
        Assert.Equal(1, scans);
        Assert.Empty(measurements.Removals);
    }

    [Fact]
    public async Task ContinueAbandonedBuilds_ShutdownStillCancelsAbandonedBuild()
    {
        var index = NewIndex(continueAbandoned: true);
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var cancelled = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        using var cancellation = new CancellationTokenSource();
        var read = index.GetAsync("bucket", new ListingQuery(BucketType.GeneralPurpose), (_, token) =>
        {
            entered.SetResult();
            token.WaitHandle.WaitOne();
            cancelled.SetResult();
            token.ThrowIfCancellationRequested();
            return (new ListingCandidates([], new()), false);
        }, _ => true, cancellation.Token);
        await entered.Task.WaitAsync(TimeSpan.FromSeconds(5));
        cancellation.Cancel();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => read);
        Assert.False(cancelled.Task.IsCompleted);
        await index.DisposeAsync();
        await cancelled.Task.WaitAsync(TimeSpan.FromSeconds(5));
    }

    [Theory]
    [InlineData(30)]
    [InlineData(30 * 60)]
    public async Task ServeStale_ExpiredIndexServesImmediatelyAndIsReplacedByBackgroundRebuild(int elapsed)
    {
        using var measurements = new ListingMeasurements();
        var time = new ManualClock();
        await using var index = NewIndex(time: time, serveStale: true);
        var disk = new ConcurrentDictionary<string, bool>(new[] { KeyValuePair.Create("a", true) });
        var scans = 0;
        Task<ListingCandidates> Read() => index.GetAsync("bucket", new ListingQuery(BucketType.GeneralPurpose),
            (observer, _) => { Interlocked.Increment(ref scans); return ScanNames(disk, observer); }, _ => true, CancellationToken.None);

        Assert.Equal("build", (await Read()).Statistics.IndexOutcome);
        disk["b"] = true; // Changed outside Lamina: observed only by a rescan.
        time.Advance(elapsed);
        var stale = await Read();
        Assert.Equal("stale", stale.Statistics.IndexOutcome);
        Assert.Equal(new[] { "a" }, stale.Entries.Select(x => x.Name));

        var fresh = await UntilOutcomeAsync(Read, "hit");
        Assert.Equal(new[] { "a", "b" }, fresh.Entries.Select(x => x.Name));
        Assert.Equal(2, scans);
        Assert.Equal((1L, "refreshed", "ready"), Assert.Single(measurements.Removals));
        // The replacement has a new lifetime.
        time.Advance(29);
        Assert.Equal("hit", (await Read()).Statistics.IndexOutcome);
    }

    [Theory]
    [InlineData(30)]
    [InlineData(30 * 60)]
    public async Task ServeStale_ExpiredIndexIsMaintainedByWritesLikeAnActiveOne(int elapsed)
    {
        var time = new ManualClock();
        await using var index = NewIndex(time: time, serveStale: true);
        var disk = new ConcurrentDictionary<string, bool>(new[] { KeyValuePair.Create("a", true), KeyValuePair.Create("b", true) });
        var gate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var scans = 0;
        Task<ListingCandidates> Read() => index.GetAsync("bucket", new ListingQuery(BucketType.GeneralPurpose),
            (observer, _) =>
            {
                if (Interlocked.Increment(ref scans) > 1) gate.Task.GetAwaiter().GetResult();
                return ScanNames(disk, observer);
            }, entry => disk.ContainsKey(entry.Name), CancellationToken.None);

        await Read();
        time.Advance(elapsed);
        // Writes to the expired index before any read (no refresh is running yet).
        disk["c"] = true;
        index.Changed("bucket", "c");
        disk.TryRemove("a", out _);
        index.Changed("bucket", "a");
        var stale = await Read();
        Assert.Equal("stale", stale.Statistics.IndexOutcome);
        Assert.Equal(new[] { "b", "c" }, stale.Entries.Select(x => x.Name));
        gate.SetResult();
        Assert.Equal(new[] { "b", "c" }, (await UntilOutcomeAsync(Read, "hit")).Entries.Select(x => x.Name));
    }

    [Fact]
    public async Task ServeStale_ConcurrentStaleReadsStartOneRefresh()
    {
        var time = new ManualClock();
        await using var index = NewIndex(time: time, serveStale: true);
        var disk = new ConcurrentDictionary<string, bool>(new[] { KeyValuePair.Create("a", true) });
        var gate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var scans = 0;
        Task<ListingCandidates> Read() => index.GetAsync("bucket", new ListingQuery(BucketType.GeneralPurpose),
            (observer, _) =>
            {
                if (Interlocked.Increment(ref scans) > 1) gate.Task.GetAwaiter().GetResult();
                return ScanNames(disk, observer);
            }, _ => true, CancellationToken.None);

        await Read();
        time.Advance(30);
        var reads = await Task.WhenAll(Enumerable.Range(0, 8).Select(_ => Read()));
        Assert.All(reads, read => Assert.Equal("stale", read.Statistics.IndexOutcome));
        gate.SetResult();
        await UntilOutcomeAsync(Read, "hit");
        Assert.Equal(2, scans);
    }

    [Fact]
    public async Task ServeStale_WritesDuringRefreshReachBothTheExpiredAndTheReplacementIndex()
    {
        var time = new ManualClock();
        await using var index = NewIndex(time: time, serveStale: true);
        var disk = new ConcurrentDictionary<string, bool>(new[] { KeyValuePair.Create("a", true) });
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var gate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var scans = 0;
        Task<ListingCandidates> Read() => index.GetAsync("bucket", new ListingQuery(BucketType.GeneralPurpose),
            (observer, _) =>
            {
                if (Interlocked.Increment(ref scans) == 1) return ScanNames(disk, observer);
                // The rebuild's scan has passed "c" before it was written.
                var page = ScanNames(disk, observer);
                entered.SetResult();
                gate.Task.GetAwaiter().GetResult();
                return page;
            }, entry => disk.ContainsKey(entry.Name), CancellationToken.None);

        await Read();
        time.Advance(30);
        await Read();
        await entered.Task.WaitAsync(TimeSpan.FromSeconds(5));
        disk["c"] = true;
        index.Changed("bucket", "c");
        Assert.Equal(new[] { "a", "c" }, (await Read()).Entries.Select(x => x.Name));
        gate.SetResult();
        var fresh = await UntilOutcomeAsync(Read, "hit");
        Assert.Equal(new[] { "a", "c" }, fresh.Entries.Select(x => x.Name));
    }

    [Fact]
    public async Task ServeStale_FailedRefreshKeepsServingAndTheNextReadRetries()
    {
        using var measurements = new ListingMeasurements();
        var time = new ManualClock();
        await using var index = NewIndex(time: time, serveStale: true);
        var disk = new ConcurrentDictionary<string, bool>(new[] { KeyValuePair.Create("a", true) });
        var scans = 0;
        Task<ListingCandidates> Read() => index.GetAsync("bucket", new ListingQuery(BucketType.GeneralPurpose),
            (observer, _) =>
            {
                if (Interlocked.Increment(ref scans) == 2) throw new IOException("transient");
                return ScanNames(disk, observer);
            }, _ => true, CancellationToken.None);

        await Read();
        time.Advance(30);
        Assert.Equal("stale", (await Read()).Statistics.IndexOutcome);
        await WaitUntilAsync(() => measurements.Removals.Any(x => x.Reason == "scan_error"));
        disk["b"] = true;
        Assert.Equal("stale", (await Read()).Statistics.IndexOutcome);
        var fresh = await UntilOutcomeAsync(Read, "hit");
        Assert.Equal(new[] { "a", "b" }, fresh.Entries.Select(x => x.Name));
        Assert.Equal(3, scans);
    }

    [Fact]
    public async Task ServeStale_BucketInvalidationDuringRefreshDiscardsBothIndexes()
    {
        var time = new ManualClock();
        await using var index = NewIndex(time: time, serveStale: true);
        var disk = new ConcurrentDictionary<string, bool>(new[] { KeyValuePair.Create("a", true) });
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var gate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var scans = 0;
        Task<ListingCandidates> Read() => index.GetAsync("bucket", new ListingQuery(BucketType.GeneralPurpose),
            (observer, _) =>
            {
                if (Interlocked.Increment(ref scans) == 2)
                {
                    entered.SetResult();
                    gate.Task.GetAwaiter().GetResult();
                }
                return ScanNames(disk, observer);
            }, _ => true, CancellationToken.None);

        await Read();
        time.Advance(30);
        await Read();
        await entered.Task.WaitAsync(TimeSpan.FromSeconds(5));
        index.InvalidateBucket("bucket");
        gate.SetResult();
        Assert.Equal("build", (await Read()).Statistics.IndexOutcome);
        Assert.Equal(3, scans);
    }

    [Fact]
    public async Task ServeStale_RebuildEvictsItsOwnExpiredIndexLastInsteadOfExhaustingTheBudget()
    {
        using var measurements = new ListingMeasurements();
        var time = new ManualClock();
        // One copy of the scope fits, two do not.
        await using var index = NewIndex(sizeLimit: 1200, time: time, serveStale: true);
        var disk = new ConcurrentDictionary<string, bool>(new[] { KeyValuePair.Create("a", true) });
        Task<ListingCandidates> Read() => index.GetAsync("bucket", new ListingQuery(BucketType.GeneralPurpose),
            (observer, _) => ScanNames(disk, observer), _ => true, CancellationToken.None);

        await Read();
        time.Advance(30);
        await Read();
        var fresh = await UntilOutcomeAsync(Read, "hit");
        Assert.Equal("a", Assert.Single(fresh.Entries).Name);
        Assert.Contains((1L, "budget_eviction", "ready"), measurements.Removals);
        Assert.DoesNotContain(measurements.Removals, x => x.Reason == "budget_exhausted");
    }

    [Fact]
    public async Task ServeStale_RefreshQueuesWithBackgroundPriority()
    {
        var scans = new FilesystemScanCoordinator(Options.Create(new FilesystemScanSettings
        {
            MaxConcurrency = 1, MaxBackgroundConcurrency = 1, QueueCapacity = 8
        }));
        var time = new ManualClock();
        await using var index = NewIndex(time: time, serveStale: true, scans: scans);
        var disk = new ConcurrentDictionary<string, bool>(new[] { KeyValuePair.Create("a", true) });
        var refreshed = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var count = 0;
        Task<ListingCandidates> Read() => index.GetAsync("bucket", new ListingQuery(BucketType.GeneralPurpose),
            (observer, _) =>
            {
                if (Interlocked.Increment(ref count) == 2) refreshed.SetResult();
                return ScanNames(disk, observer);
            }, _ => true, CancellationToken.None);

        await Read();
        time.Advance(30);
        var held = await scans.AcquireAsync();
        Assert.Equal("stale", (await Read()).Statistics.IndexOutcome);
        await WaitUntilAsync(() => scans.WaitingScans == 1);
        var foreground = scans.AcquireAsync().AsTask();
        held.Dispose();
        // The foreground request is admitted before the queued refresh.
        using (await foreground.WaitAsync(TimeSpan.FromSeconds(5)))
        {
            Assert.False(refreshed.Task.IsCompleted);
            Assert.Equal(1, scans.WaitingScans);
        }
        await refreshed.Task.WaitAsync(TimeSpan.FromSeconds(5));
    }

    private static (ListingCandidates, bool) ScanNames(ConcurrentDictionary<string, bool> names, ListingEntryObserver? observer)
    {
        var sorted = names.Keys.Order(StringComparer.Ordinal).ToArray();
        foreach (var name in sorted) observer?.Invoke(name, false);
        return (new ListingCandidates(sorted.Select(name => new ListingEntry(name, false)).ToList(), new()), false);
    }

    private static async Task<ListingCandidates> UntilOutcomeAsync(Func<Task<ListingCandidates>> read, string outcome)
    {
        for (var attempt = 0; attempt < 200; attempt++)
        {
            var result = await read();
            if (result.Statistics.IndexOutcome == outcome) return result;
            await Task.Delay(25);
        }
        throw new TimeoutException($"The index never reported {outcome}.");
    }

    private static async Task WaitUntilAsync(Func<bool> condition)
    {
        for (var attempt = 0; attempt < 200 && !condition(); attempt++) await Task.Delay(25);
        Assert.True(condition());
    }

    [Fact]
    public async Task ConsecutivePages_ScanOnlyOnce()
    {
        Directory.CreateDirectory(Path.Combine(_root, "bucket"));
        foreach (var key in new[] { "a", "b", "c" })
            File.WriteAllText(Path.Combine(_root, "bucket", key), key);
        var storage = CreateStorage();
        var first = await storage.ListDataCandidatesAsync("bucket", new ListingQuery(BucketType.GeneralPurpose, maxKeys: 1));
        var second = await storage.ListDataCandidatesAsync("bucket", new ListingQuery(BucketType.GeneralPurpose,
            after: new ListingPosition(ListingOrder.Lexicographical, "a"), maxKeys: 1));
        Assert.Equal(new[] { "b", "c" }, second.Entries.Select(x => x.Name));
        Assert.True(first.Statistics.ScannedEntries > 0);
        Assert.Equal(0, second.Statistics.ScannedEntries);
    }

    [Fact]
    public async Task IndexBuildFromCursor_StillIncludesSubtreesBeforeCursor()
    {
        var bucket = Path.Combine(_root, "bucket");
        Directory.CreateDirectory(Path.Combine(bucket, "a"));
        Directory.CreateDirectory(Path.Combine(bucket, "b"));
        File.WriteAllText(Path.Combine(bucket, "a", "one"), "");
        File.WriteAllText(Path.Combine(bucket, "b", "two"), "");
        var storage = CreateStorage();

        var later = await storage.ListDataCandidatesAsync("bucket", new ListingQuery(BucketType.GeneralPurpose,
            after: new ListingPosition(ListingOrder.Lexicographical, "b/one")));
        var full = await storage.ListDataCandidatesAsync("bucket", new ListingQuery(BucketType.GeneralPurpose));

        Assert.Equal("b/two", Assert.Single(later.Entries).Name);
        Assert.Equal(4, later.Statistics.ScannedEntries);
        Assert.Equal(new[] { "a/one", "b/two" }, full.Entries.Select(x => x.Name));
        Assert.Equal(0, full.Statistics.ScannedEntries);
    }

    [Theory]
    [InlineData(BucketType.GeneralPurpose)]
    [InlineData(BucketType.Directory)]
    public async Task CachedPages_MatchScannerWithUnicodePrefixesAndEmptyDirectories(BucketType type)
    {
        Directory.CreateDirectory(Path.Combine(_root, "bucket", "empty"));
        foreach (var key in new[] { "a", "z", "é", "😀", "" })
            File.WriteAllText(Path.Combine(_root, "bucket", key), key);
        var indexed = CreateStorage();
        var scanner = CreateStorage(enabled: false);
        foreach (var delimiter in new string?[] { null, "/", "é" })
        {
            ListingPosition? cursor = null;
            do
            {
                var query = new ListingQuery(type, delimiter: delimiter, after: cursor, maxKeys: 2);
                var expected = await scanner.ListDataCandidatesAsync("bucket", query);
                var actual = await indexed.ListDataCandidatesAsync("bucket", query);
                Assert.Equal(expected.Entries, actual.Entries);
                cursor = actual.Entries.Count > 2 ? new ListingPosition(query.Order, actual.Entries[1].Name) : null;
            } while (cursor != null);
        }
    }

    [Fact]
    public async Task LocalPublicationAndDeletion_UpdateCachedNamesAndPrefixes()
    {
        Directory.CreateDirectory(Path.Combine(_root, "bucket"));
        var storage = CreateStorage();
        var query = new ListingQuery(BucketType.GeneralPurpose);
        var prefixes = new ListingQuery(BucketType.GeneralPurpose, delimiter: "/");
        await storage.ListDataCandidatesAsync("bucket", query);
        await storage.ListDataCandidatesAsync("bucket", prefixes);
        await using (var write = await storage.BeginWriteAsync("bucket", "nested/key"))
        {
            await write.Stream.WriteAsync(new byte[] { 1 });
            using var prepared = await write.SealAsync();
            await storage.CommitPreparedDataAsync(prepared);
        }
        var objects = await storage.ListDataCandidatesAsync("bucket", query);
        Assert.Equal("nested/key", Assert.Single(objects.Entries).Name);
        Assert.Equal(0, objects.Statistics.ScannedEntries);
        var dirs = await storage.ListDataCandidatesAsync("bucket", prefixes);
        Assert.Equal(new ListingEntry("nested/", true), Assert.Single(dirs.Entries));
        Assert.Equal(0, dirs.Statistics.ScannedEntries);
        await storage.DeleteDataAsync("bucket", "nested/key");
        Assert.Empty((await storage.ListDataCandidatesAsync("bucket", query)).Entries);
        Assert.Empty((await storage.ListDataCandidatesAsync("bucket", prefixes)).Entries);
    }

    [Fact]
    public async Task SlidingExpiration_IsExtendedByReadsButAbsoluteExpirationIsNot()
    {
        using var measurements = new ListingMeasurements();
        var time = new ManualClock();
        await using var index = NewIndex(time: time);
        var scans = 0;
        Task<ListingCandidates> Read() => index.GetAsync("bucket", new ListingQuery(BucketType.GeneralPurpose),
            (observer, _) =>
            {
                if (++scans == 1) time.Advance(15 * 60);
                observer?.Invoke("a", false);
                return (new ListingCandidates([], new()), false);
            },
            _ => true, CancellationToken.None);
        Assert.Equal("build", (await Read()).Statistics.IndexOutcome);
        // Keep the 15-minute build hot until one second before its absolute deadline.
        for (var elapsed = 15 * 60; elapsed < 30 * 60 - 20; elapsed += 20)
        {
            time.Advance(20);
            await Read();
        }
        time.Advance(19);
        Assert.Equal("hit", (await Read()).Statistics.IndexOutcome);
        Assert.Equal(1, scans);
        Assert.Empty(measurements.Removals);
        time.Advance(1);
        await Read();
        Assert.Equal(2, scans);
        Assert.Equal((1L, "absolute_ttl", "ready"), Assert.Single(measurements.Removals));
        time.Advance(29);
        Assert.Equal("hit", (await Read()).Statistics.IndexOutcome);
        time.Advance(30);
        await Read();
        Assert.Equal(3, scans);
        Assert.Collection(measurements.Removals,
            sample => Assert.Equal((1L, "absolute_ttl", "ready"), sample),
            sample => Assert.Equal((1L, "idle_ttl", "ready"), sample));
        Assert.Empty(measurements.Fallbacks);
    }

    [Fact]
    public async Task BuildThatReachesAbsoluteExpiration_FallsBackWithRemovalReason()
    {
        using var measurements = new ListingMeasurements();
        var time = new ManualClock();
        await using var index = NewIndex(time: time);
        var result = await index.GetAsync("bucket", new ListingQuery(BucketType.GeneralPurpose),
            (_, _) =>
            {
                time.Advance(30 * 60);
                return (new ListingCandidates([new("a", false)], new()), false);
            }, _ => true, CancellationToken.None);

        Assert.Equal("a", Assert.Single(result.Entries).Name);
        Assert.Equal("fallback_absolute_ttl", result.Statistics.IndexOutcome);
        Assert.Equal((1L, "absolute_ttl", "building"), Assert.Single(measurements.Removals));
        Assert.Equal((1L, "absolute_ttl"), Assert.Single(measurements.Fallbacks));
    }

    [Fact]
    public async Task IndexThatExpiresAfterPublication_FallsBackWithReadyRemovalReason()
    {
        using var measurements = new ListingMeasurements();
        var time = new ManualClock();
        await using var index = NewIndex(time: time);
        var releaseScan = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var continuation = new ParkedContinuation();
        var previous = SynchronizationContext.Current;
        Task<ListingCandidates> read;
        try
        {
            SynchronizationContext.SetSynchronizationContext(continuation);
            read = index.GetAsync("bucket", new ListingQuery(BucketType.GeneralPurpose),
                (observer, _) =>
                {
                    releaseScan.Task.GetAwaiter().GetResult();
                    observer?.Invoke("a", false);
                    return (new ListingCandidates([new("a", false)], new()), false);
                }, _ => true, CancellationToken.None);
        }
        finally
        {
            SynchronizationContext.SetSynchronizationContext(previous);
            releaseScan.TrySetResult();
        }

        // The build has completed publication; the waiter has not resumed yet.
        var resume = await continuation.Posted.Task.WaitAsync(TimeSpan.FromSeconds(5));
        time.Advance(30);
        resume();
        var result = await read.WaitAsync(TimeSpan.FromSeconds(5));

        Assert.Equal("a", Assert.Single(result.Entries).Name);
        Assert.Equal("fallback_idle_ttl", result.Statistics.IndexOutcome);
        Assert.Equal((1L, "idle_ttl", "ready"), Assert.Single(measurements.Removals));
        Assert.Equal((1L, "idle_ttl"), Assert.Single(measurements.Fallbacks));
    }

    [Fact]
    public async Task OverBudget_OwnerGetsBoundedPageFromSameScanThenScopeIsRejected()
    {
        var index = NewIndex(sizeLimit: 600);
        var scans = 0;
        var query = new ListingQuery(BucketType.GeneralPurpose, maxKeys: 1);
        (ListingCandidates, bool) Scan(ListingEntryObserver? observer, CancellationToken token)
        {
            scans++;
            var selector = new ListingPageSelector(query, observer: observer);
            foreach (var key in new[] { "c", "a", "b" }) selector.ConsiderKey(key);
            return (selector.Finish(), false);
        }
        var result = await index.GetAsync("bucket", query, Scan, _ => true, CancellationToken.None);
        Assert.Equal(new[] { "a", "b" }, result.Entries.Select(x => x.Name));
        // A LIST is never served without the index: the unbuildable scope is rejected.
        await Assert.ThrowsAsync<StorageOverloadedException>(() => index.GetAsync("bucket", query, Scan, _ => true, CancellationToken.None));
        Assert.Equal(1, scans);
    }

    [Fact]
    public async Task MutationDuringBuild_IsReconciledBeforePublishing()
    {
        var index = NewIndex();
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var read = index.GetAsync("bucket", new ListingQuery(BucketType.GeneralPurpose), (observer, _) =>
        {
            observer?.Invoke("a", false);
            entered.SetResult();
            release.Task.GetAwaiter().GetResult();
            return (new ListingCandidates([], new()), false);
        }, entry => entry.Name == "b", CancellationToken.None);
        await entered.Task.WaitAsync(TimeSpan.FromSeconds(5));
        index.Changed("bucket", "a");
        index.Changed("bucket", "b");
        release.SetResult();
        Assert.Equal("b", Assert.Single((await read).Entries).Name);
    }

    [Fact]
    public async Task ContinuousWritesDuringBuild_AreJournaledInsteadOfDiscardingTheBuild()
    {
        using var measurements = new ListingMeasurements();
        await using var index = NewIndex();
        var writes = 0;
        var result = await index.GetAsync("bucket", new ListingQuery(BucketType.GeneralPurpose),
            (_, _) =>
            {
                index.Changed("bucket", "a");
                return (new ListingCandidates([new("a", false)], new()), false);
            }, _ =>
            {
                // Writers keep changing the name while the journal is being applied.
                if (Interlocked.Increment(ref writes) <= 5) index.Changed("bucket", "a");
                return true;
            }, CancellationToken.None);

        Assert.Equal("a", Assert.Single(result.Entries).Name);
        Assert.Equal("build", result.Statistics.IndexOutcome);
        Assert.Empty(measurements.Removals);
        Assert.Empty(measurements.Fallbacks);
        var cached = await index.GetAsync("bucket", new ListingQuery(BucketType.GeneralPurpose),
            (_, _) => throw new InvalidOperationException("The journaled index must be reused."), _ => true, CancellationToken.None);
        Assert.Equal("hit", cached.Statistics.IndexOutcome);
    }

    [Fact]
    public async Task ReadDuringJournalReplay_WaitsAndSeesTheJournaledWrite()
    {
        await using var index = NewIndex();
        var probing = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var first = index.GetAsync("bucket", new ListingQuery(BucketType.GeneralPurpose), (observer, _) =>
        {
            observer?.Invoke("a", false);
            index.Changed("bucket", "b");
            return (new ListingCandidates([], new()), false);
        }, entry =>
        {
            probing.TrySetResult();
            release.Task.GetAwaiter().GetResult();
            return true;
        }, CancellationToken.None);
        Task<ListingCandidates> second;
        try
        {
            await probing.Task.WaitAsync(TimeSpan.FromSeconds(5));
            second = index.GetAsync("bucket", new ListingQuery(BucketType.GeneralPurpose),
                (_, _) => throw new InvalidOperationException("The replaying build must be joined."), _ => true, CancellationToken.None);
            await Task.Delay(50);
            Assert.False(second.IsCompleted);
        }
        finally { release.TrySetResult(); }
        Assert.Equal(new[] { "a", "b" }, (await first).Entries.Select(x => x.Name));
        Assert.Equal(new[] { "a", "b" }, (await second).Entries.Select(x => x.Name));
    }

    [Fact]
    public async Task ConcurrentQueries_ShareBuildAndCancelledWaiterDoesNotCancelOthers()
    {
        var index = NewIndex();
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var scans = 0;
        (ListingCandidates, bool) Scan(ListingEntryObserver? observer, CancellationToken token)
        {
            Interlocked.Increment(ref scans);
            observer?.Invoke("a", false);
            observer?.Invoke("b", false);
            entered.SetResult();
            release.Task.GetAwaiter().GetResult();
            return (new ListingCandidates([], new()), false);
        }
        using var cancellation = new CancellationTokenSource();
        var first = index.GetAsync("bucket", new ListingQuery(BucketType.GeneralPurpose), Scan, _ => true, cancellation.Token);
        await entered.Task.WaitAsync(TimeSpan.FromSeconds(5));
        var second = index.GetAsync("bucket", new ListingQuery(BucketType.GeneralPurpose,
            after: new ListingPosition(ListingOrder.Lexicographical, "a")), Scan, _ => true, CancellationToken.None);
        cancellation.Cancel();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => first);
        release.SetResult();
        Assert.Equal("b", Assert.Single((await second).Entries).Name);
        Assert.Equal(1, scans);
    }

    [Fact]
    public async Task BatchDataInfo_ReturnsFreshStatsAndMissingKeys()
    {
        Directory.CreateDirectory(Path.Combine(_root, "bucket"));
        File.WriteAllText(Path.Combine(_root, "bucket", "a"), "abc");
        var batch = Assert.IsAssignableFrom<Lamina.Storage.Core.Abstract.IBatchObjectDataInfoStorage>(CreateStorage());
        var result = await batch.GetDataInfoBatchAsync("bucket", ["a", "missing"]);
        Assert.Equal(3, result["a"]!.Value.size);
        Assert.Null(result["missing"]);
        File.WriteAllText(Path.Combine(_root, "bucket", "a"), "longer");
        Assert.Equal(6, (await batch.GetDataInfoBatchAsync("bucket", ["a"]))["a"]!.Value.size);
    }

    [Fact]
    public async Task PrefixBelowDirectorySymlink_DoesNotCacheAliasedNamespace()
    {
        if (OperatingSystem.IsWindows()) return;
        Directory.CreateDirectory(Path.Combine(_root, "bucket", "real", "nested"));
        File.WriteAllText(Path.Combine(_root, "bucket", "real", "nested", "a"), "a");
        Directory.CreateSymbolicLink(Path.Combine(_root, "bucket", "alias"), Path.Combine(_root, "bucket", "real"));
        var storage = CreateStorage();
        var query = new ListingQuery(BucketType.GeneralPurpose, prefix: "alias/nested/");
        await storage.ListDataCandidatesAsync("bucket", query);
        File.WriteAllText(Path.Combine(_root, "bucket", "real", "nested", "b"), "b");
        var page = await storage.ListDataCandidatesAsync("bucket", query);
        Assert.Equal(2, page.Entries.Count);
        Assert.True(page.Statistics.ScannedEntries > 0);
    }

    [Fact]
    public async Task Shutdown_CancelsManagedBuildAndAwaitsExit()
    {
        var index = NewIndex();
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var read = index.GetAsync("bucket", new ListingQuery(BucketType.GeneralPurpose), (_, token) =>
        {
            entered.SetResult();
            token.WaitHandle.WaitOne();
            token.ThrowIfCancellationRequested();
            return (new ListingCandidates([], new()), false);
        }, _ => true, CancellationToken.None);
        await entered.Task.WaitAsync(TimeSpan.FromSeconds(5));
        await index.DisposeAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(5));
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => read);
    }

    [Fact]
    public async Task SaturatedScans_QueueBuildInsteadOfScanningWithoutIndex()
    {
        using var measurements = new ListingMeasurements();
        await using var index = NewIndex();
        var entered = new SemaphoreSlim(0);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        (ListingCandidates, bool) Block(ListingEntryObserver? observer, CancellationToken token)
        {
            Assert.NotNull(observer);
            entered.Release();
            release.Task.GetAwaiter().GetResult();
            return (new ListingCandidates([], new()), false);
        }
        var first = index.GetAsync("a", new ListingQuery(BucketType.GeneralPurpose), Block, _ => true, CancellationToken.None);
        var second = index.GetAsync("b", new ListingQuery(BucketType.GeneralPurpose), Block, _ => true, CancellationToken.None);
        await entered.WaitAsync(TimeSpan.FromSeconds(5));
        await entered.WaitAsync(TimeSpan.FromSeconds(5));
        var scans = 0;
        Task<ListingCandidates>? third = null, fourth = null;
        try
        {
            (ListingCandidates, bool) Build(ListingEntryObserver? observer, CancellationToken _)
            {
                Assert.NotNull(observer);
                Interlocked.Increment(ref scans);
                observer!("c/x".AsSpan(), false);
                return (new ListingCandidates([], new()), false);
            }
            third = index.GetAsync("c", new ListingQuery(BucketType.GeneralPurpose), Build, _ => true, CancellationToken.None);
            fourth = index.GetAsync("c", new ListingQuery(BucketType.GeneralPurpose, maxKeys: 1), Build, _ => true, CancellationToken.None);
            Assert.False(third.IsCompleted);
            Assert.False(fourth.IsCompleted);
        }
        finally { release.SetResult(); }
        await Task.WhenAll(first, second);
        Assert.Equal("build", (await third!).Statistics.IndexOutcome);
        Assert.Equal("shared_build", (await fourth!).Statistics.IndexOutcome);
        Assert.Equal(1, scans);
        Assert.Equal("c/x", Assert.Single((await fourth).Entries).Name);
        Assert.Empty(measurements.Fallbacks);
        Assert.Empty(measurements.Removals);
    }

    [Fact]
    public async Task BuildRejectedByFullScanQueue_RecordsRemovalWithoutFallback()
    {
        using var measurements = new ListingMeasurements();
        var gate = new FilesystemScanCoordinator(Options.Create(new FilesystemScanSettings
        {
            MaxConcurrency = 1,
            QueueCapacity = 1
        }));
        await using var index = new FilesystemListingIndex(Options.Create(new FilesystemListingIndexSettings()), scans: gate);
        var active = await gate.AcquireAsync();
        var queued = gate.AcquireAsync().AsTask();
        try
        {
            Assert.True(gate.IsSaturated);
            await Assert.ThrowsAsync<StorageOverloadedException>(() => index.GetAsync("bucket",
                new ListingQuery(BucketType.GeneralPurpose), (_, _) => throw new InvalidOperationException("Scan was not admitted."),
                _ => true, CancellationToken.None));

            Assert.Equal((1L, "scan_admission_rejected", "building"), Assert.Single(measurements.Removals));
            Assert.Empty(measurements.Fallbacks);
        }
        finally
        {
            active.Dispose();
            (await queued).Dispose();
        }
    }

    [Theory]
    [InlineData(BucketType.GeneralPurpose, null)]
    [InlineData(BucketType.Directory, null)]
    [InlineData(BucketType.GeneralPurpose, "/")]
    public async Task DifferentPartialPrefixes_ShareDirectoryScan(BucketType type, string? delimiter)
    {
        Directory.CreateDirectory(Path.Combine(_root, "bucket", "repo"));
        foreach (var key in new[] { "xa", "xb", "ya" })
            File.WriteAllText(Path.Combine(_root, "bucket", "repo", key), key);
        var storage = CreateStorage();
        await storage.ListDataCandidatesAsync("bucket", new ListingQuery(type, "repo/x", delimiter));
        var next = await storage.ListDataCandidatesAsync("bucket", new ListingQuery(type, "repo/y", delimiter));
        Assert.Equal("repo/ya", Assert.Single(next.Entries).Name);
        Assert.Equal(0, next.Statistics.ScannedEntries);
    }

    [Fact]
    public async Task SlowMutationProbe_DoesNotBlockUnrelatedCachedPage()
    {
        await using var index = NewIndex();
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        (ListingCandidates, bool) Scan(ListingEntryObserver? observer, CancellationToken token)
        {
            observer?.Invoke("key", false);
            return (new ListingCandidates([], new()), false);
        }
        await index.GetAsync("slow", new ListingQuery(BucketType.GeneralPurpose), Scan, _ =>
        {
            entered.SetResult();
            release.Task.GetAwaiter().GetResult();
            return true;
        }, CancellationToken.None);
        await index.GetAsync("fast", new ListingQuery(BucketType.GeneralPurpose), Scan, _ => true, CancellationToken.None);
        var change = Task.Run(() => index.Changed("slow", "key"));
        await entered.Task.WaitAsync(TimeSpan.FromSeconds(5));
        try
        {
            var read = Task.Run(() => index.GetAsync("fast", new ListingQuery(BucketType.GeneralPurpose), Scan, _ => true, CancellationToken.None));
            Assert.Single((await read.WaitAsync(TimeSpan.FromSeconds(2))).Entries);
        }
        finally { release.SetResult(); }
        await change;
    }

    [Fact]
    public async Task ConcurrentWritesToDifferentReadyEntries_KeepBothWithoutRebuilding()
    {
        using var measurements = new ListingMeasurements();
        await using var index = NewIndex(time: new ManualClock());
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        Task<ListingCandidates> Read() => index.GetAsync("bucket", new ListingQuery(BucketType.GeneralPurpose),
            (observer, _) =>
            {
                observer?.Invoke("a", false);
                return (new ListingCandidates([], new()), false);
            }, entry =>
            {
                if (entry.Name == "c")
                {
                    entered.TrySetResult();
                    release.Task.GetAwaiter().GetResult();
                }
                return true;
            }, CancellationToken.None);

        Assert.Equal("build", (await Read()).Statistics.IndexOutcome);
        var first = Task.Run(() => index.Changed("bucket", "c"));
        try
        {
            await entered.Task.WaitAsync(TimeSpan.FromSeconds(5));
            await Task.Run(() => index.Changed("bucket", "d")).WaitAsync(TimeSpan.FromSeconds(5));
            var during = await Task.Run(Read).WaitAsync(TimeSpan.FromSeconds(5));
            Assert.Equal("hit", during.Statistics.IndexOutcome);
            Assert.Equal(["a", "d"], during.Entries.Select(entry => entry.Name));
        }
        finally { release.TrySetResult(); }
        await first.WaitAsync(TimeSpan.FromSeconds(5));

        var after = await Read();
        Assert.Equal("hit", after.Statistics.IndexOutcome);
        Assert.Equal(["a", "c", "d"], after.Entries.Select(entry => entry.Name));
        Assert.Empty(measurements.Removals);
        Assert.Empty(measurements.Fallbacks);
    }

    [Theory]
    [InlineData(null, "c", "c", "c", false)]
    [InlineData("/", "c/old", "c/new", "c/", false)]
    [InlineData(null, "c", "c", "c", true)]
    public async Task ConcurrentChangesToSameReadyEntry_IgnoreOlderProbe(
        string? delimiter, string oldKey, string newKey, string indexedName, bool throwFromOldProbe)
    {
        using var measurements = new ListingMeasurements();
        await using var index = NewIndex(time: new ManualClock());
        var observed = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var oldError = new IOException("Old probe failed");
        var probes = 0;
        var query = new ListingQuery(BucketType.GeneralPurpose, delimiter: delimiter);
        Task<ListingCandidates> Read() => index.GetAsync("bucket", query, (observer, _) =>
        {
            observer?.Invoke(indexedName, delimiter != null);
            return (new ListingCandidates([], new()), false);
        }, entry =>
        {
            Assert.Equal(new ListingEntry(indexedName, delimiter != null), entry);
            if (Interlocked.Increment(ref probes) != 1) return false;
            observed.SetResult();
            release.Task.GetAwaiter().GetResult();
            if (throwFromOldProbe) throw oldError;
            return true;
        }, CancellationToken.None);

        Assert.Equal(indexedName, Assert.Single((await Read()).Entries).Name);
        // For a CommonPrefix, deleting the first child leaves the prefix present;
        // deleting the final child must remove it even if the first probe finishes last.
        var firstChange = Task.Run(() => index.Changed("bucket", oldKey));
        try
        {
            await observed.Task.WaitAsync(TimeSpan.FromSeconds(5));
            await Task.Run(() => index.Changed("bucket", newKey)).WaitAsync(TimeSpan.FromSeconds(5));
            var afterDelete = await Task.Run(Read).WaitAsync(TimeSpan.FromSeconds(5));
            Assert.Equal("hit", afterDelete.Statistics.IndexOutcome);
            Assert.Empty(afterDelete.Entries);
        }
        finally { release.TrySetResult(); }
        if (throwFromOldProbe)
            Assert.Same(oldError, await Assert.ThrowsAsync<IOException>(() => firstChange.WaitAsync(TimeSpan.FromSeconds(5))));
        else
            await firstChange.WaitAsync(TimeSpan.FromSeconds(5));

        var afterOldProbeReturned = await Read();
        Assert.Equal("hit", afterOldProbeReturned.Statistics.IndexOutcome);
        Assert.Empty(afterOldProbeReturned.Entries);
        Assert.Empty(measurements.Removals);
        Assert.Empty(measurements.Fallbacks);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task CaseAliasedCommonPrefix_RebuildsWithOnlyTheOnDiskSpelling(bool overlappingProbes)
    {
        using var measurements = new ListingMeasurements();
        await using var index = NewIndex(time: new ManualClock());
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var query = new ListingQuery(BucketType.GeneralPurpose, delimiter: "/");
        var directoryOnDisk = "logs/";
        Task<ListingCandidates> Read() => index.GetAsync("bucket", query, (observer, _) =>
        {
            observer?.Invoke(directoryOnDisk, true);
            return (new ListingCandidates([], new()), false);
        }, entry =>
        {
            if (entry.Name == "logs/")
            {
                entered.SetResult();
                release.Task.GetAwaiter().GetResult();
            }
            // A probe resolves either spelling; enumeration returns only the real name.
            return entry.Name.Equals(directoryOnDisk, StringComparison.OrdinalIgnoreCase);
        }, CancellationToken.None);

        Assert.Equal(new ListingEntry("logs/", true), Assert.Single((await Read()).Entries));
        var delete = Task.Run(() => index.Changed("bucket", "logs/old"));
        try
        {
            await entered.Task.WaitAsync(TimeSpan.FromSeconds(5));
            directoryOnDisk = "Logs/";
            if (overlappingProbes)
                await Task.Run(() => index.Changed("bucket", "Logs/new")).WaitAsync(TimeSpan.FromSeconds(5));
        }
        finally { release.TrySetResult(); }
        await delete.WaitAsync(TimeSpan.FromSeconds(5));
        if (!overlappingProbes) index.Changed("bucket", "Logs/new");

        var after = await Read();
        Assert.Equal("build", after.Statistics.IndexOutcome);
        Assert.Equal(new ListingEntry("Logs/", true), Assert.Single(after.Entries));
        Assert.Equal((1L, "directory_alias", "ready"), Assert.Single(measurements.Removals));
    }

    [Fact]
    public async Task CaseAliasedObject_InvalidatesEvenTheIndexWhoseProbeHasNotStarted()
    {
        using var measurements = new ListingMeasurements();
        await using var index = NewIndex(time: new ManualClock());
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var nameOnDisk = "report";
        Task<ListingCandidates> Read(string? delimiter) => index.GetAsync("bucket", new ListingQuery(BucketType.GeneralPurpose, delimiter: delimiter),
            (observer, _) =>
            {
                observer?.Invoke(nameOnDisk, false);
                return (new ListingCandidates([], new()), false);
            }, entry =>
            {
                if (entry.Name == "report" && entered.TrySetResult())
                    release.Task.GetAwaiter().GetResult();
                return entry.Name.Equals(nameOnDisk, StringComparison.OrdinalIgnoreCase);
            }, CancellationToken.None);

        Assert.Equal("report", Assert.Single((await Read("/")).Entries).Name);
        Assert.Equal("report", Assert.Single((await Read(null)).Entries).Name);
        var delete = Task.Run(() => index.Changed("bucket", "report"));
        try
        {
            await entered.Task.WaitAsync(TimeSpan.FromSeconds(5));
            nameOnDisk = "Report";
            await Task.Run(() => index.Changed("bucket", "Report")).WaitAsync(TimeSpan.FromSeconds(5));
        }
        finally { release.TrySetResult(); }
        await delete.WaitAsync(TimeSpan.FromSeconds(5));

        Assert.Equal("Report", Assert.Single((await Read("/")).Entries).Name);
        Assert.Equal("Report", Assert.Single((await Read(null)).Entries).Name);
        Assert.Equal(2, measurements.Removals.Count);
        Assert.All(measurements.Removals, sample => Assert.Equal((1L, "directory_alias", "ready"), sample));
    }

    [Fact]
    public async Task MutationUsingDifferentCasing_InvalidatesAliasedDirectoryScope()
    {
        using var measurements = new ListingMeasurements();
        await using var index = NewIndex(time: new ManualClock());
        var query = new ListingQuery(BucketType.GeneralPurpose, prefix: "logs/");
        var name = "logs/old";
        Task<ListingCandidates> Read() => index.GetAsync("bucket", query, (observer, _) =>
        {
            observer?.Invoke(name, false);
            return (new ListingCandidates([], new()), false);
        }, _ => true, CancellationToken.None);

        Assert.Equal("logs/old", Assert.Single((await Read()).Entries).Name);
        name = "logs/new";
        index.Changed("bucket", "Logs/new");

        Assert.Equal("logs/new", Assert.Single((await Read()).Entries).Name);
        Assert.Equal((1L, "directory_alias", "ready"), Assert.Single(measurements.Removals));
    }

    [Fact]
    public async Task ReadyProbesOnSameEntry_MakeProgressWithoutRetry()
    {
        await using var index = NewIndex(time: new ManualClock());
        var oldEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var newEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseOld = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseNew = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var probes = 0;
        Task<ListingCandidates> Read() => index.GetAsync("bucket", new ListingQuery(BucketType.GeneralPurpose),
            (_, _) => (new ListingCandidates([], new()), false),
            _ =>
            {
                switch (Interlocked.Increment(ref probes))
                {
                    case 1:
                        oldEntered.SetResult();
                        releaseOld.Task.GetAwaiter().GetResult();
                        break;
                    case 2:
                        newEntered.SetResult();
                        releaseNew.Task.GetAwaiter().GetResult();
                        break;
                }
                return true;
            }, CancellationToken.None);

        Assert.Empty((await Read()).Entries);
        var older = Task.Run(() => index.Changed("bucket", "c"));
        Task? newer = null;
        try
        {
            await oldEntered.Task.WaitAsync(TimeSpan.FromSeconds(5));
            newer = Task.Run(() => index.Changed("bucket", "c"));
            await newEntered.Task.WaitAsync(TimeSpan.FromSeconds(5));
            releaseOld.SetResult();
            await older.WaitAsync(TimeSpan.FromSeconds(5));

            var during = await Task.Run(Read).WaitAsync(TimeSpan.FromSeconds(5));
            Assert.False(newer.IsCompleted);
            Assert.Equal(2, Volatile.Read(ref probes));
            Assert.Equal("hit", during.Statistics.IndexOutcome);
            Assert.Equal("c", Assert.Single(during.Entries).Name);
        }
        finally
        {
            releaseOld.TrySetResult();
            releaseNew.TrySetResult();
        }

        await newer!.WaitAsync(TimeSpan.FromSeconds(5));
        var after = await Read();
        Assert.Equal("hit", after.Statistics.IndexOutcome);
        Assert.Equal("c", Assert.Single(after.Entries).Name);
    }

    [Fact]
    public async Task CurrentReadyProbeFailure_DiscardsOnlyFailedIndexAndReconcilesOthers()
    {
        using var measurements = new ListingMeasurements();
        await using var index = NewIndex(time: new ManualClock());
        var rootQuery = new ListingQuery(BucketType.GeneralPurpose);
        var prefixQuery = new ListingQuery(BucketType.GeneralPurpose, prefix: "c");
        var error = new IOException("Probe failed");
        ListingQuery? failedQuery = null;
        var probes = 0;
        var published = false;
        Task<ListingCandidates> Read(ListingQuery query) => index.GetAsync("bucket", query, (observer, _) =>
        {
            if (published) observer?.Invoke("c", false);
            return (new ListingCandidates([], new()), false);
        }, _ =>
        {
            if (++probes != 1) return published;
            failedQuery = query;
            throw error;
        }, CancellationToken.None);

        Assert.Empty((await Read(rootQuery)).Entries);
        Assert.Empty((await Read(prefixQuery)).Entries);
        published = true;
        Assert.Same(error, Assert.Throws<IOException>(() => index.Changed("bucket", "c")));
        Assert.Equal(2, probes);
        Assert.Equal((1L, "mutation_probe_error", "ready"), Assert.Single(measurements.Removals));

        var healthy = await Read(failedQuery == rootQuery ? prefixQuery : rootQuery);
        Assert.Equal("hit", healthy.Statistics.IndexOutcome);
        Assert.Equal("c", Assert.Single(healthy.Entries).Name);
        var rebuilt = await Read(failedQuery!);
        Assert.Equal("build", rebuilt.Statistics.IndexOutcome);
        Assert.Equal("c", Assert.Single(rebuilt.Entries).Name);
    }

    [Theory]
    [InlineData(null, "repo/next/new")]
    [InlineData("/", "repo/next/")]
    public async Task PostPublicationProbePermissionError_InvalidatesInsteadOfTreatingNameAsMissing(
        string? delimiter, string expectedName)
    {
        if (OperatingSystem.IsWindows()) return;
        const string bucket = "bucket";
        const string newKey = "repo/next/new";
        var parent = Path.Combine(_root, bucket, "repo");
        var existing = Path.Combine(parent, "existing");
        Directory.CreateDirectory(parent);
        File.WriteAllText(existing, "old");
        var originalMode = File.GetUnixFileMode(parent);
        File.SetUnixFileMode(parent, UnixFileMode.None);
        try { if (File.Exists(existing)) return; } // A privileged runner may bypass search permissions.
        finally { File.SetUnixFileMode(parent, originalMode); }

        using var measurements = new ListingMeasurements();
        var activityId = Activity.Current!.Id;
        var storage = CreateStorage();
        var query = new ListingQuery(BucketType.GeneralPurpose, "repo/", delimiter);
        Assert.Equal("repo/existing", Assert.Single((await storage.ListDataCandidatesAsync(bucket, query)).Entries).Name);
        await using var write = await storage.BeginWriteAsync(bucket, newKey);
        await write.Stream.WriteAsync(new byte[] { 1 });
        using var prepared = await write.SealAsync();

        // Change access after the atomic move, not while opening or writing the data.
        using var listener = new MeterListener();
        listener.InstrumentPublished = (instrument, sink) =>
        {
            if (instrument.Meter.Name == "Lamina.Storage.Operations" && instrument.Name == "storage.io.duration")
                sink.EnableMeasurementEvents(instrument);
        };
        listener.SetMeasurementEventCallback<double>((_, _, tags, _) =>
        {
            if (!OperatingSystem.IsWindows() && Activity.Current?.Id == activityId && tags[0].Value is "commit_data")
                File.SetUnixFileMode(parent, UnixFileMode.None);
        });
        listener.Start();
        try { await storage.CommitPreparedDataAsync(prepared); }
        finally { File.SetUnixFileMode(parent, originalMode); }

        var after = await storage.ListDataCandidatesAsync(bucket, query);
        Assert.Equal("build", after.Statistics.IndexOutcome);
        Assert.Equal(["repo/existing", expectedName], after.Entries.Select(entry => entry.Name));
        Assert.Equal((1L, "mutation_probe_error", "ready"), Assert.Single(measurements.Removals));
    }

    [Fact]
    public async Task MutationWithManyWarmScopes_DoesNotAllocateProjectedNamesBeforeFirstProbe()
    {
        await using var index = NewIndex(time: new ManualClock());
        const int scopes = 250;
        var key = string.Concat(Enumerable.Repeat("dir/", scopes)) + "object";
        long start = 0, beforeFirstProbe = 0;
        var probes = 0;
        bool Exists(ListingEntry _)
        {
            if (++probes == 1) beforeFirstProbe = GC.GetAllocatedBytesForCurrentThread() - start;
            return false;
        }

        for (var i = 0; i < scopes; i++)
        {
            var query = new ListingQuery(BucketType.GeneralPurpose, key[..(i * 4)], "/");
            var ready = await index.GetAsync("bucket", query, (_, _) => (new ListingCandidates([], new()), false),
                Exists, CancellationToken.None);
            Assert.Equal("build", ready.Statistics.IndexOutcome);
        }

        start = GC.GetAllocatedBytesForCurrentThread();
        index.Changed("bucket", key);

        Assert.Equal(scopes, probes);
        // One scope snapshot and one projected name, not hundreds of long strings.
        Assert.InRange(beforeFirstProbe, 0, 64 * 1024);
    }

    [Fact]
    public async Task OverwritesAndDeletionOfReadyEntry_WorkEvenAtExactBudget()
    {
        using var measurements = new ListingMeasurements();
        // Exactly the state for "bucket" (524 bytes) plus one one-letter name (260 bytes).
        await using var index = NewIndex(sizeLimit: 784, time: new ManualClock());
        var probes = 0;
        var exists = true;
        Task<ListingCandidates> Read() => index.GetAsync("bucket", new ListingQuery(BucketType.GeneralPurpose),
            (observer, _) =>
            {
                if (exists) observer?.Invoke("c", false);
                return (new ListingCandidates([], new()), false);
            }, _ => { probes++; return exists; }, CancellationToken.None);

        Assert.Equal("build", (await Read()).Statistics.IndexOutcome);
        for (var i = 0; i < 10; i++) index.Changed("bucket", "c");

        var after = await Read();
        Assert.Equal("hit", after.Statistics.IndexOutcome);
        Assert.Equal("c", Assert.Single(after.Entries).Name);

        exists = false;
        index.Changed("bucket", "c");
        var afterDelete = await Read();
        Assert.Equal("hit", afterDelete.Statistics.IndexOutcome);
        Assert.Empty(afterDelete.Entries);
        Assert.Equal(11, probes);
        Assert.Empty(measurements.Removals);
    }

    [Fact]
    public async Task ReadyProbeFromResetIndex_DoesNotChangeReplacementIndex()
    {
        using var measurements = new ListingMeasurements();
        await using var index = NewIndex(time: new ManualClock());
        var observed = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var query = new ListingQuery(BucketType.GeneralPurpose);
        Task<ListingCandidates> Read(string name) => index.GetAsync("bucket", query, (observer, _) =>
        {
            observer?.Invoke(name, false);
            return (new ListingCandidates([], new()), false);
        }, _ =>
        {
            observed.TrySetResult();
            release.Task.GetAwaiter().GetResult();
            return true;
        }, CancellationToken.None);

        Assert.Equal("a", Assert.Single((await Read("a")).Entries).Name);
        var put = Task.Run(() => index.Changed("bucket", "c"));
        try
        {
            await observed.Task.WaitAsync(TimeSpan.FromSeconds(5));
            await Task.Run(() => index.InvalidateBucket("bucket")).WaitAsync(TimeSpan.FromSeconds(5));
            var rebuilt = await Read("d").WaitAsync(TimeSpan.FromSeconds(5));
            Assert.Equal("build", rebuilt.Statistics.IndexOutcome);
            Assert.Equal("d", Assert.Single(rebuilt.Entries).Name);
        }
        finally { release.TrySetResult(); }
        await put.WaitAsync(TimeSpan.FromSeconds(5));
        var after = await Read("d");
        Assert.Equal("hit", after.Statistics.IndexOutcome);
        Assert.Equal("d", Assert.Single(after.Entries).Name);
        Assert.Equal((1L, "explicit_bucket_reset", "ready"), Assert.Single(measurements.Removals));
    }

    [Fact]
    public async Task BucketInvalidationAndUnusualDelimiterMutation_ForceRebuild()
    {
        await using var index = NewIndex();
        var scans = 0;
        Task<ListingCandidates> Read() => index.GetAsync("bucket", new ListingQuery(BucketType.GeneralPurpose, delimiter: "-"),
            (observer, _) => { scans++; observer?.Invoke("a-", true); return (new ListingCandidates([], new()), false); },
            _ => true, CancellationToken.None);
        await Read();
        await Read();
        Assert.Equal(1, scans);
        index.Changed("bucket", "a-key");
        await Read();
        Assert.Equal(2, scans);
        index.InvalidateBucket("bucket");
        await Read();
        Assert.Equal(3, scans);
    }

    [Theory]
    [InlineData("unusual_delimiter")]
    [InlineData("explicit_bucket_reset")]
    [InlineData("explicit_global_reset")]
    public async Task SharedBuild_InvalidationsPreserveFirstRemovalReason(string firstReason)
    {
        using var measurements = new ListingMeasurements();
        await using var index = NewIndex();
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        Task<ListingCandidates> Read() => index.GetAsync("bucket", new ListingQuery(BucketType.GeneralPurpose, delimiter: "-"),
            (_, _) =>
            {
                entered.TrySetResult();
                release.Task.GetAwaiter().GetResult();
                return (new ListingCandidates([new("a-", true)], new()), false);
            }, _ => true, CancellationToken.None);
        var invalidations = new Dictionary<string, Action>
        {
            ["unusual_delimiter"] = () => index.Changed("bucket", "a-key"),
            ["explicit_bucket_reset"] = () => index.InvalidateBucket("bucket"),
            ["explicit_global_reset"] = index.InvalidateAll,
        };
        var owner = Read();
        Task<ListingCandidates> waiter;
        try
        {
            await entered.Task.WaitAsync(TimeSpan.FromSeconds(5));
            waiter = Read();
            invalidations[firstReason]();
            foreach (var (reason, invalidate) in invalidations)
                if (reason != firstReason) invalidate();
        }
        finally { release.TrySetResult(); }

        var results = await Task.WhenAll(owner, waiter).WaitAsync(TimeSpan.FromSeconds(5));
        Assert.All(results, result => Assert.Equal("fallback_" + firstReason, result.Statistics.IndexOutcome));
        Assert.Equal((1L, firstReason, "building"), Assert.Single(measurements.Removals));
        Assert.Equal(2L, measurements.Fallbacks.Sum(sample => sample.Value));
        Assert.All(measurements.Fallbacks, sample => Assert.Equal(firstReason, sample.Reason));
    }

    [Fact]
    public async Task MemoryPressure_EvictsLeastRecentlyUsedIndex()
    {
        using var measurements = new ListingMeasurements();
        var time = new ManualClock();
        await using var index = NewIndex(sizeLimit: 1700, time: time);
        var scans = new Dictionary<string, int>();
        Task<ListingCandidates> Read(string bucket) => index.GetAsync(bucket, new ListingQuery(BucketType.GeneralPurpose),
            (observer, _) =>
            {
                scans[bucket] = scans.GetValueOrDefault(bucket) + 1;
                observer?.Invoke("key", false);
                return (new ListingCandidates([], new()), false);
            }, _ => true, CancellationToken.None);
        await Read("a");
        time.Advance(1);
        await Read("b");
        time.Advance(1);
        await Read("a");
        Assert.Empty(measurements.Removals);
        await Read("c");
        await Read("a");
        Assert.Equal(1, scans["a"]);
        Assert.Equal((1L, "budget_eviction", "ready"), Assert.Single(measurements.Removals));
        Assert.Empty(measurements.Fallbacks);
        await Read("b");
        Assert.Equal(2, scans["b"]);
    }

    [Theory]
    [InlineData(BucketType.GeneralPurpose)]
    [InlineData(BucketType.Directory)]
    public async Task HundredThousandNames_HundredPages_EnumerateOnce(BucketType type)
    {
        await using var index = NewIndex();
        var scans = 0;
        var names = new HashSet<string>(StringComparer.Ordinal);
        ListingPosition? cursor = null;
        var pages = 0;
        do
        {
            var query = new ListingQuery(type, prefix: "wal_005/", after: cursor, maxKeys: 1000);
            var result = await index.GetAsync("bucket", query, (observer, token) =>
            {
                scans++;
                var selector = new ListingPageSelector(query, observer: observer);
                for (var n = 0; n < 100_000; n++) selector.ConsiderKey($"wal_005/{n:D8}");
                return (selector.Finish(), false);
            }, _ => true, CancellationToken.None);
            foreach (var entry in result.Entries.Take(1000)) Assert.True(names.Add(entry.Name));
            cursor = result.Entries.Count > 1000 ? new ListingPosition(query.Order, result.Entries[999].Name) : null;
            pages++;
        } while (cursor != null);
        Assert.Equal(100, pages);
        Assert.Equal(100_000, names.Count);
        Assert.Equal(1, scans);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task MutationThroughDirectoryAlias_InvalidatesCachedTargetPrefix(bool anotherBucket)
    {
        if (OperatingSystem.IsWindows()) return;
        using var measurements = new ListingMeasurements();
        var targetBucket = anotherBucket ? "target" : "bucket";
        Directory.CreateDirectory(Path.Combine(_root, "bucket"));
        Directory.CreateDirectory(Path.Combine(_root, targetBucket, "real"));
        File.WriteAllText(Path.Combine(_root, targetBucket, "real", "existing"), "a");
        Directory.CreateSymbolicLink(Path.Combine(_root, "bucket", "alias"), Path.Combine(_root, targetBucket, "real"));
        var storage = CreateStorage();
        var query = new ListingQuery(BucketType.GeneralPurpose, prefix: "real/");
        await storage.ListDataCandidatesAsync(targetBucket, query);
        await using (var write = await storage.BeginWriteAsync("bucket", "alias/new"))
        {
            await write.Stream.WriteAsync(new byte[] { 1 });
            using var prepared = await write.SealAsync();
            await storage.CommitPreparedDataAsync(prepared);
        }
        var afterWrite = await storage.ListDataCandidatesAsync(targetBucket, query);
        Assert.Equal(new[] { "real/existing", "real/new" }, afterWrite.Entries.Select(x => x.Name));
        Assert.True(afterWrite.Statistics.ScannedEntries > 0);
        await storage.DeleteDataAsync("bucket", "alias/new");
        var afterDelete = await storage.ListDataCandidatesAsync(targetBucket, query);
        Assert.Equal("real/existing", Assert.Single(afterDelete.Entries).Name);
        Assert.True(afterDelete.Statistics.ScannedEntries > 0);
        Assert.Collection(measurements.Removals,
            sample => Assert.Equal((1L, "directory_alias", "ready"), sample),
            sample => Assert.Equal((1L, "directory_alias", "ready"), sample));
    }

    [Theory]
    [InlineData(".lamina-meta/file", null)]
    [InlineData(".lamina-meta/file", "/")]
    [InlineData("visible/.lamina-meta/file", null)]
    [InlineData("visible/.lamina-meta/file", "/")]
    public async Task HiddenNameMutation_MatchesColdScannerIncludingVisibleParent(string key, string? delimiter)
    {
        using var measurements = new ListingMeasurements();
        Directory.CreateDirectory(Path.Combine(_root, "bucket"));
        var indexed = CreateStorage(metadataMode: MetadataStorageMode.SeparateDirectory);
        var scanner = CreateStorage(enabled: false, metadataMode: MetadataStorageMode.SeparateDirectory);
        var query = new ListingQuery(BucketType.GeneralPurpose, delimiter: delimiter);
        await indexed.ListDataCandidatesAsync("bucket", query);
        await using (var write = await indexed.BeginWriteAsync("bucket", key))
        {
            await write.Stream.WriteAsync(new byte[] { 1 });
            using var prepared = await write.SealAsync();
            await indexed.CommitPreparedDataAsync(prepared);
        }
        var actual = await indexed.ListDataCandidatesAsync("bucket", query);
        var expected = await scanner.ListDataCandidatesAsync("bucket", query);
        Assert.Equal(expected.Entries, actual.Entries);
        Assert.Equal("hit", actual.Statistics.IndexOutcome);
        await indexed.DeleteDataAsync("bucket", key);
        var afterDelete = await indexed.ListDataCandidatesAsync("bucket", query);
        Assert.Equal((await scanner.ListDataCandidatesAsync("bucket", query)).Entries, afterDelete.Entries);
        Assert.Equal("hit", afterDelete.Statistics.IndexOutcome);
        Assert.Empty(measurements.Removals);
    }

    [Theory]
    [InlineData(MetadataStorageMode.SeparateDirectory, "staged/deeper/file")]
    [InlineData(MetadataStorageMode.Inline, "staged/deeper/file")]
    [InlineData(MetadataStorageMode.SeparateDirectory, "staged/file")]
    [InlineData(MetadataStorageMode.Inline, "staged/file")]
    public async Task AbandonedUploadDirectories_MatchColdScanner(MetadataStorageMode mode, string key)
    {
        Directory.CreateDirectory(Path.Combine(_root, "bucket"));
        var indexed = CreateStorage(metadataMode: mode);
        var scanner = CreateStorage(enabled: false, metadataMode: mode);
        var query = new ListingQuery(BucketType.GeneralPurpose, delimiter: "/");
        await indexed.ListDataCandidatesAsync("bucket", query);
        await using (var write = await indexed.BeginWriteAsync("bucket", key))
            await write.Stream.WriteAsync(new byte[] { 1 });
        var actual = await indexed.ListDataCandidatesAsync("bucket", query);
        Assert.Equal((await scanner.ListDataCandidatesAsync("bucket", query)).Entries, actual.Entries);
        Assert.Equal("hit", actual.Statistics.IndexOutcome);
    }

    [Theory]
    [InlineData("", "-", 1)]
    [InlineData("", "-", 1000)]
    [InlineData("dir/a", "-", 2)]
    [InlineData("dir/", "--", 1)]
    [InlineData("", "r/", 3)]
    public async Task UnusualDelimiter_RollsUpSharedFullKeyIndexLikeColdScanner(string prefix, string delimiter, int maxKeys)
    {
        using var measurements = new ListingMeasurements();
        foreach (var key in new[] { "a-1", "a-2", "a--3", "b", "b-x", "dir/a-1", "dir/a-2/x", "dir/ab", "dir/a--b", "dir/a--c-d", "dir/sub/a-1", "z-" })
        {
            Directory.CreateDirectory(Path.GetDirectoryName(Path.Combine(_root, "bucket", key))!);
            File.WriteAllText(Path.Combine(_root, "bucket", key), "x");
        }
        var indexed = CreateStorage(metadataMode: MetadataStorageMode.SeparateDirectory);
        var scanner = CreateStorage(enabled: false, metadataMode: MetadataStorageMode.SeparateDirectory);

        async Task<(List<ListingEntry> Entries, List<string> Outcomes)> ListAll(FilesystemObjectDataStorage storage)
        {
            var entries = new List<ListingEntry>();
            var outcomes = new List<string>();
            ListingPosition? after = null;
            while (true)
            {
                var page = await storage.ListDataCandidatesAsync("bucket",
                    new ListingQuery(BucketType.GeneralPurpose, prefix, delimiter, after, maxKeys));
                outcomes.Add(page.Statistics.IndexOutcome!);
                entries.AddRange(page.Entries.Take(maxKeys));
                if (page.Entries.Count <= maxKeys) return (entries, outcomes);
                after = new ListingPosition(ListingOrder.Lexicographical, page.Entries[maxKeys - 1].Name);
            }
        }

        var expected = (await ListAll(scanner)).Entries;
        var first = await ListAll(indexed);
        Assert.Equal(expected, first.Entries);
        Assert.Equal("build", first.Outcomes[0]);
        Assert.All(first.Outcomes.Skip(1), outcome => Assert.Equal("hit", outcome));

        await using (var write = await indexed.BeginWriteAsync("bucket", prefix + "new" + delimiter + "x"))
        {
            await write.Stream.WriteAsync(new byte[] { 1 });
            using var prepared = await write.SealAsync();
            await indexed.CommitPreparedDataAsync(prepared);
        }
        var afterWrite = await ListAll(indexed);
        Assert.Equal((await ListAll(scanner)).Entries, afterWrite.Entries);
        Assert.All(afterWrite.Outcomes, outcome => Assert.Equal("hit", outcome));
        Assert.Empty(measurements.Removals);

        // The rolled-up scope shares the full-key index of listings without a delimiter.
        var plain = await indexed.ListDataCandidatesAsync("bucket", new ListingQuery(BucketType.GeneralPurpose, prefix));
        Assert.Equal("hit", plain.Statistics.IndexOutcome);
    }

    [Fact]
    public async Task OversizedDelimiter_IsChargedEvenForEmptyIndex()
    {
        await using var index = NewIndex(sizeLimit: 1024);
        var query = new ListingQuery(BucketType.GeneralPurpose, delimiter: new string('x', 5000));
        var scans = 0;
        Task<ListingCandidates> Read() => index.GetAsync("bucket", query, (_, _) =>
        {
            scans++;
            return (new ListingCandidates([], new()), false);
        }, _ => true, CancellationToken.None);
        Assert.Equal("fallback_budget_exhausted", (await Read()).Statistics.IndexOutcome);
        await Assert.ThrowsAsync<StorageOverloadedException>(Read);
        Assert.Equal(1, scans);
    }

    private sealed class ListingMeasurements : IDisposable
    {
        private readonly MeterListener _listener = new();
        private readonly Activity _activity = new Activity("lamina-listing-index-test").Start();

        public ConcurrentQueue<(long Value, string? Reason, string? State)> Removals { get; } = new();
        public ConcurrentQueue<(long Value, string? Reason)> Fallbacks { get; } = new();
        public ConcurrentQueue<(long Value, string? Reason)> Rejections { get; } = new();

        public ListingMeasurements()
        {
            _listener.InstrumentPublished = (instrument, listener) =>
            {
                if (instrument.Meter.Name == "Lamina.Storage.Listing" &&
                    instrument.Name is "listing.index.removals" or "listing.index.fallbacks" or "listing.index.rejections")
                    listener.EnableMeasurementEvents(instrument);
            };
            _listener.SetMeasurementEventCallback<long>((instrument, value, tags, _) =>
            {
                if (Activity.Current?.Id != _activity.Id) return;
                var labels = tags.ToArray().ToDictionary(x => x.Key, x => x.Value as string);
                if (instrument.Name == "listing.index.removals")
                    Removals.Enqueue((value, labels.GetValueOrDefault("reason"), labels.GetValueOrDefault("state")));
                else if (instrument.Name == "listing.index.rejections")
                    Rejections.Enqueue((value, labels.GetValueOrDefault("reason")));
                else
                    Fallbacks.Enqueue((value, labels.GetValueOrDefault("reason")));
            });
            _listener.Start();
        }

        public void Dispose()
        {
            _listener.Dispose();
            _activity.Dispose();
        }
    }

    private sealed class ParkedContinuation : SynchronizationContext
    {
        public TaskCompletionSource<Action> Posted { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public override void Post(SendOrPostCallback callback, object? state) =>
            Posted.SetResult(() => callback(state));
    }

    private sealed class ManualClock : TimeProvider
    {
        private long _ticks;
        public override long TimestampFrequency => TimeSpan.TicksPerSecond;
        public override long GetTimestamp() => _ticks;
        public void Advance(int seconds) => _ticks += TimeSpan.FromSeconds(seconds).Ticks;
    }

    private static FilesystemListingIndex NewIndex(long sizeLimit = 128 * 1024 * 1024, TimeProvider? time = null,
        bool continueAbandoned = false, bool serveStale = false, FilesystemScanCoordinator? scans = null) =>
        new(Options.Create(new FilesystemListingIndexSettings
        {
            Enabled = true, SizeLimit = sizeLimit, ContinueAbandonedBuilds = continueAbandoned, ServeStaleWhileRebuilding = serveStale
        }), time, scans);

    private FilesystemObjectDataStorage CreateStorage(bool enabled = true, MetadataStorageMode metadataMode = MetadataStorageMode.Inline, long sizeLimit = 128 * 1024 * 1024)
    {
        var settings = Options.Create(new FilesystemStorageSettings { DataDirectory = _root, MetadataMode = metadataMode });
        return new FilesystemObjectDataStorage(settings,
            new NetworkFileSystemHelper(settings, NullLogger<NetworkFileSystemHelper>.Instance),
            new LinuxZeroCopyHelper(NullLogger<LinuxZeroCopyHelper>.Instance),
            NullLogger<FilesystemObjectDataStorage>.Instance,
            TestCoordination.Local(new FilesystemListingIndex(Options.Create(new FilesystemListingIndexSettings { Enabled = enabled, SizeLimit = sizeLimit }))));
    }

    public void Dispose() { if (Directory.Exists(_root)) Directory.Delete(_root, true); }
}
