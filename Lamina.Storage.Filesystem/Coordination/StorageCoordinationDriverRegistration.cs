using Lamina.Storage.Core.Coordination;
using Microsoft.Extensions.DependencyInjection;

namespace Lamina.Storage.Filesystem.Coordination;

/// <param name="ProvidesListingIndex">
/// The driver supplies an <see cref="IFilesystemListingStrategy"/> whenever the listing index is enabled.
/// A driver that does not cannot be selected with the index enabled: a LIST is never served without it.
/// </param>
public sealed record StorageCoordinationDriverRegistration(string Key, bool RequiresSharedListingValidation,
    Action<IServiceProvider>? Validate, bool ProvidesListingIndex = false);

public static class StorageCoordinationDriverExtensions
{
    public static IServiceCollection AddStorageCoordinatorDriver<TDriver>(this IServiceCollection services, string name,
        Func<IServiceProvider, TDriver>? factory = null, bool requiresSharedListingValidation = false, Action<IServiceProvider>? validate = null,
        bool providesListingIndex = false)
        where TDriver : class, IStorageCoordinationDriver
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(name);
        var key = name.Trim().ToUpperInvariant();
        if (services.Any(service => service.ServiceType == typeof(IStorageCoordinationDriver) &&
            service.ServiceKey is string registered && string.Equals(registered, key, StringComparison.OrdinalIgnoreCase)))
            throw new InvalidOperationException($"Storage coordination driver '{name}' is already registered.");

        if (factory == null)
            services.AddKeyedSingleton<IStorageCoordinationDriver, TDriver>(key);
        else
            services.AddKeyedSingleton<IStorageCoordinationDriver>(key, (provider, _) => factory(provider));
        services.AddSingleton(new StorageCoordinationDriverRegistration(key, requiresSharedListingValidation, validate, providesListingIndex));
        return services;
    }

    public static StorageCoordinationDriverRegistration ResolveStorageCoordinatorDriver(this IServiceCollection services, string name)
    {
        var key = name.Trim().ToUpperInvariant();
        var metadata = services.Where(service => service.ServiceType == typeof(StorageCoordinationDriverRegistration))
            .Select(service => service.ImplementationInstance).OfType<StorageCoordinationDriverRegistration>()
            .SingleOrDefault(registration => registration.Key == key)
            ?? throw new InvalidOperationException($"Storage coordination driver '{name}' is not registered.");
        var registrations = services.Where(service => service.ServiceType == typeof(IStorageCoordinationDriver)
            && service.ServiceKey is string registered && string.Equals(registered, key, StringComparison.OrdinalIgnoreCase)).ToArray();
        if (registrations.Length != 1 || registrations[0].Lifetime != ServiceLifetime.Singleton
            || !Equals(registrations[0].ServiceKey, key))
            throw new InvalidOperationException($"Storage coordination driver '{name}' must have exactly one keyed singleton registration.");
        return metadata;
    }
}
