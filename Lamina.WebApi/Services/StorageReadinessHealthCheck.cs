using Lamina.Storage.Core.Integrity;
using Lamina.Storage.Filesystem;
using Microsoft.Extensions.Diagnostics.HealthChecks;

namespace Lamina.WebApi.Services;

/// <summary>Cheap admission-capacity check; deliberately performs no filesystem or Redis I/O.</summary>
public sealed class StorageReadinessHealthCheck(
    IntegrityHashCoordinator hashes, FilesystemScanCoordinator? scans = null) : IHealthCheck
{
    public Task<HealthCheckResult> CheckHealthAsync(HealthCheckContext context, CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        return Task.FromResult(scans?.IsSaturated == true || hashes.IsSaturated
            ? HealthCheckResult.Degraded("Storage work admission is saturated.")
            : HealthCheckResult.Healthy("Storage work admission has capacity; dependency availability is not probed."));
    }
}
