using Prometheus;

namespace Lamina.Monitoring;

// The monitoring port has its own pipeline: S3 auth/routing are unchanged and
// an S3 Route/Ingress cannot accidentally expose the scrape endpoint.
internal sealed class MetricsEndpoint(LaminaMetricRegistry metrics, IConfiguration configuration) : IHostedService, IDisposable
{
    private KestrelMetricServer? _server;

    public Task StartAsync(CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        var port = configuration.GetValue("Metrics:Port", 9464);
        if (port is < 1 or > 65535)
            throw new InvalidOperationException("Metrics:Port must be in the range 1..65535.");

        _server = new KestrelMetricServer(port: port, registry: metrics.Registry);
        _server.Start();
        return Task.CompletedTask;
    }

    public Task StopAsync(CancellationToken cancellationToken) => _server?.StopAsync() ?? Task.CompletedTask;
    public void Dispose() => _server?.Dispose();
}
