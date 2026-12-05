using System.Collections.Concurrent;
using System.Diagnostics.Metrics;
using System.Reflection;
using Prometheus;

namespace Lamina.Monitoring;

/// <summary>A private pull registry; does not import arbitrary framework instruments or tags.</summary>
public sealed class LaminaMetricRegistry : IDisposable
{
    private readonly MeterListener _listener = new();
    public CollectorRegistry Registry { get; } = Metrics.NewCustomRegistry();

    public LaminaMetricRegistry()
    {
        var factory = Metrics.WithCustomRegistry(Registry);
        factory.ExemplarBehavior = ExemplarBehavior.NoExemplars(); // No trace/span IDs in OpenMetrics, either.
        var assembly = typeof(Program).Assembly;
        factory.CreateGauge("lamina_build_info", "Lamina build serving this endpoint.", "version", "revision")
            .WithLabels(assembly.GetCustomAttribute<AssemblyInformationalVersionAttribute>()?.InformationalVersion ?? "unknown",
                assembly.GetCustomAttributes<AssemblyMetadataAttribute>().FirstOrDefault(a => a.Key == "GitCommit")?.Value ?? "unknown").Set(1);

        _listener.InstrumentPublished = (instrument, listener) =>
        {
            if (MetricCatalog.Instruments.TryGetValue((instrument.Meter.Name, instrument.Name), out var spec)
                && Bind(factory, instrument, spec) is { } sink)
                listener.EnableMeasurementEvents(instrument, sink);
        };
        _listener.SetMeasurementEventCallback<long>((_, value, tags, state) => ((Sink)state!).Record(value, tags));
        _listener.SetMeasurementEventCallback<double>((_, value, tags, state) => ((Sink)state!).Record(value, tags));
        _listener.Start();
        Registry.AddBeforeCollectCallback(_listener.RecordObservableInstruments);
    }

    // Cache the Prometheus child by the bounded dimensions, not by an object key.
    // Once a series exists, a streamed chunk must not allocate a label array or
    // reacquire the collector's child-creation lock.
    private readonly record struct Series(string? First, string? Second, string? Third)
    {
        public string[] Values => Third != null ? [First!, Second!, Third]
            : Second != null ? [First!, Second] : First != null ? [First] : [];
    }

    private sealed class Sink(string[] names, Func<Series, Action<double>> bindSeries, double scale)
    {
        private readonly ConcurrentDictionary<Series, Action<double>> _children = new();

        public void Record(double value, ReadOnlySpan<KeyValuePair<string, object?>> tags)
        {
            var key = new Series(
                names.Length > 0 ? Label(tags, names[0]) : null,
                names.Length > 1 ? Label(tags, names[1]) : null,
                names.Length > 2 ? Label(tags, names[2]) : null);
            _children.GetOrAdd(key, bindSeries)(value * scale);
        }

        private static string Label(ReadOnlySpan<KeyValuePair<string, object?>> tags, string name)
        {
            foreach (var tag in tags)
                if (tag.Key == name && tag.Value is string text) return text;
            return "unknown";
        }
    }

    private static Sink? Bind(IMetricFactory factory, Instrument instrument, MetricSpec spec)
    {
        var name = "lamina_" + instrument.Name.Replace('.', '_');
        switch (instrument)
        {
            case Counter<long>:
                var c = factory.CreateCounter(name + "_total", spec.Help, spec.Labels);
                return new(spec.Labels, key => { var child = c.WithLabels(key.Values); return v => child.Inc(v); }, 1);
            case UpDownCounter<long>:
                var g = factory.CreateGauge(name, spec.Help, spec.Labels);
                return new(spec.Labels, key => { var child = g.WithLabels(key.Values); return v => child.Inc(v); }, 1);
            case ObservableGauge<long>:
            case ObservableGauge<double>:
                var gauge = factory.CreateGauge(name + (instrument.Unit == "s" ? "_seconds" : ""), spec.Help, spec.Labels);
                return new(spec.Labels, key => gauge.WithLabels(key.Values).Set, 1);
            case Histogram<double>:
            case Histogram<long>:
                bool time = instrument.Unit is "s" or "ms";
                var h = factory.CreateHistogram(time ? name + "_seconds" : name, spec.Help,
                    new HistogramConfiguration { LabelNames = spec.Labels, Buckets = spec.Buckets ?? MetricCatalog.SecondsBuckets });
                return new(spec.Labels, key => { var child = h.WithLabels(key.Values); return v => child.Observe(v); }, instrument.Unit == "ms" ? 0.001 : 1);
            default:
                return null;
        }
    }

    public void Dispose() => _listener.Dispose();
}
