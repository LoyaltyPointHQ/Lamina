using Microsoft.AspNetCore.Mvc.Testing;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.Hosting;

namespace Lamina.WebApi.Tests;

// ConfigureHostConfiguration is passed to the minimal-host entry point as
// arguments, before Program selects storage and registers hosted services.
internal sealed class ConfiguredLaminaFactory(IReadOnlyDictionary<string, string?> settings)
    : WebApplicationFactory<global::Program>
{
    protected override IHost CreateHost(IHostBuilder builder)
    {
        builder.ConfigureHostConfiguration(configuration => configuration.AddInMemoryCollection(settings));
        return base.CreateHost(builder);
    }
}
