using System.Diagnostics.Metrics;
using System.Text;
using Lamina.Monitoring;

namespace Lamina.WebApi.Tests;

// Meters and listeners are process-wide; isolate the synthetic upstream measurements.
[CollectionDefinition("Prometheus contract", DisableParallelization = true)]
public sealed class PrometheusContractCollection { }

[Collection("Prometheus contract")]
public sealed class PrometheusContractTests
{
    [Fact]
    public async Task Private_registry_exports_only_allowed_series_and_converts_milliseconds()
    {
        using var export = new LaminaMetricRegistry();
        using var source = new Meter("Lamina.Storage.Listing");
        var wait = source.CreateHistogram<double>("listing.phase.duration", "ms");
        var started = source.CreateCounter<long>("listing.index.builds");
        var active = source.CreateUpDownCounter<long>("listing.scan.active");
        source.CreateCounter<long>("unreviewed.metric").Add(17);
        active.Add(2);
        active.Add(-1);
        for (int i = 0; i < 2000; i++)
        {
            wait.Record(125, new("phase", "scan"), new("outcome", "completed"),
                new("object_key", $"never-export-this-{i}"));
            started.Add(1);
        }
        var a = await ScrapeAsync(export);
        Assert.Contains("# TYPE lamina_listing_phase_duration_seconds histogram", a);
        Assert.Contains("lamina_listing_phase_duration_seconds_sum{phase=\"scan\",outcome=\"completed\"} 250", a);
        Assert.Contains("lamina_listing_phase_duration_seconds_count{phase=\"scan\",outcome=\"completed\"} 2000", a);
        Assert.Contains("# TYPE lamina_listing_index_builds_total counter", a);
        Assert.Contains("lamina_listing_index_builds_total 2000", a);
        Assert.Contains("lamina_listing_scan_active 1", a);
        Assert.Contains("lamina_build_info{", a);
        Assert.DoesNotContain("object_key", a);
        Assert.DoesNotContain("never-export-this", a);
        Assert.DoesNotContain("unreviewed", a);
        Assert.DoesNotContain("process_cpu", a);
        Assert.Single(a.Split('\n'), x => x.StartsWith("lamina_listing_phase_duration_seconds_count{", StringComparison.Ordinal));
        // A second scrape never resets the counters.
        Assert.Contains("lamina_listing_index_builds_total 2000", await ScrapeAsync(export));
    }

    [Fact]
    public async Task Scrape_observes_live_gauges_without_triggering_storage()
    {
        using var export = new LaminaMetricRegistry();
        using var source = new Meter("Lamina.S3");
        var age = 5d;
        source.CreateObservableGauge("s3.requests.oldest", () => new Measurement<double>(age,
            new KeyValuePair<string, object?>("operation", "ContractProbe"), new KeyValuePair<string, object?>("phase", "before_headers")), "s");
        Assert.Contains("operation=\"ContractProbe\",phase=\"before_headers\"} 5", await ScrapeAsync(export));
        age = 0;
        Assert.Contains("operation=\"ContractProbe\",phase=\"before_headers\"} 0", await ScrapeAsync(export));
    }

    private static async Task<string> ScrapeAsync(LaminaMetricRegistry export)
    {
        using var bytes = new MemoryStream();
        await export.Registry.CollectAndExportAsTextAsync(bytes);
        return Encoding.UTF8.GetString(bytes.ToArray());
    }
}
