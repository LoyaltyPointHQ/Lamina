using Lamina.Storage.Filesystem.Configuration;

namespace Lamina.WebApi.Services;

public static class ConfigurationValidator
{
    public static void ValidateConfiguration(IConfiguration configuration, bool requiresSharedListingValidation = false)
    {
        var storageType = configuration["StorageType"] ?? "InMemory";
        var storageCoordinator = configuration["StorageCoordinator:Driver"] ?? "InMemory";
        if (ContainsSetting(configuration, "LockManager"))
            throw new InvalidOperationException("Configuration error: LockManager has been replaced by StorageCoordinator:Driver. Remove the old setting.");
        if (ContainsScalar(configuration, "StorageCoordinator"))
            throw new InvalidOperationException("Configuration error: StorageCoordinator must be an object; move its old scalar value to StorageCoordinator:Driver.");
        foreach (var legacy in new[] { "Redis", "ListingIndex", "FilesystemScans", "FilesystemListingReads" })
            if (ContainsSetting(configuration, legacy))
                throw new InvalidOperationException($"Configuration error: {legacy} has moved under StorageCoordinator. Remove the old section.");
        if (ContainsSetting(configuration, "StorageCoordinator:Drivers:Redis:ListingIndexSizeLimit"))
            throw new InvalidOperationException("Configuration error: StorageCoordinator:Drivers:Redis:ListingIndexSizeLimit has been removed; the Redis LIST index uses StorageCoordinator:ListingIndex:SizeLimit. Remove the old setting.");
        if (string.IsNullOrWhiteSpace(storageCoordinator) || storageCoordinator != storageCoordinator.Trim())
            throw new InvalidOperationException("Configuration error: StorageCoordinator:Driver must be a nonempty driver name without surrounding whitespace.");

        if (storageType.Equals("Filesystem", StringComparison.OrdinalIgnoreCase))
        {
            var sharedListing = requiresSharedListingValidation
                && configuration.GetValue("StorageCoordinator:ListingIndex:Enabled", true);
            if (sharedListing)
            {
                var filesystem = configuration.GetSection("FilesystemStorage").Get<FilesystemStorageSettings>()
                    ?? new FilesystemStorageSettings();
                if (!IsFilesystemSegment(filesystem.TempFilePrefix) || filesystem.TempFilePrefix.IndexOfAny(['*', '?']) >= 0)
                    throw new InvalidOperationException("Configuration error: The Redis filesystem LIST index requires a nonempty FilesystemStorage:TempFilePrefix without path separators or wildcards.");
                if (!IsFilesystemSegment(filesystem.InlineMetadataDirectoryName) || filesystem.InlineMetadataDirectoryName is "." or "..")
                    throw new InvalidOperationException("Configuration error: The Redis filesystem LIST index requires FilesystemStorage:InlineMetadataDirectoryName to be a single directory name other than '.' or '..'.");
            }

            var dataDirectory = configuration["FilesystemStorage:DataDirectory"];
            var metadataDirectory = configuration["FilesystemStorage:MetadataDirectory"];
            var metadataMode = configuration["FilesystemStorage:MetadataMode"] ?? "SeparateDirectory";
            var inlineMetadataDirectoryName = configuration["FilesystemStorage:InlineMetadataDirectoryName"] ?? ".lamina-meta";

            if (string.IsNullOrWhiteSpace(dataDirectory))
            {
                throw new InvalidOperationException(
                    "Configuration error: FilesystemStorage:DataDirectory is required when StorageType is 'Filesystem'. " +
                    "Please configure it in appsettings.json or through environment variables.");
            }

            // Only require MetadataDirectory in SeparateDirectory mode
            if (metadataMode.Equals("SeparateDirectory", StringComparison.OrdinalIgnoreCase))
            {
                if (string.IsNullOrWhiteSpace(metadataDirectory))
                {
                    throw new InvalidOperationException(
                        "Configuration error: FilesystemStorage:MetadataDirectory is required when using SeparateDirectory metadata mode. " +
                        "Please configure it in appsettings.json or through environment variables.");
                }

                // Validate paths are not the same
                if (dataDirectory.Equals(metadataDirectory, StringComparison.OrdinalIgnoreCase))
                {
                    throw new InvalidOperationException(
                        "Configuration error: FilesystemStorage:DataDirectory and FilesystemStorage:MetadataDirectory must be different paths.");
                }

                // The data backend also stages multipart parts in MetadataDirectory,
                // regardless of where object metadata itself is stored.
                if (sharedListing && (ContainsPath(dataDirectory, metadataDirectory) || ContainsPath(metadataDirectory, dataDirectory)))
                    throw new InvalidOperationException("Configuration error: The Redis filesystem LIST index requires disjoint FilesystemStorage:DataDirectory and FilesystemStorage:MetadataDirectory in SeparateDirectory mode.");

                // Log the configuration
                Console.WriteLine($"Filesystem Storage Configuration:");
                Console.WriteLine($"  Mode: SeparateDirectory");
                Console.WriteLine($"  Data Directory: {dataDirectory}");
                Console.WriteLine($"  Metadata Directory: {metadataDirectory}");
            }
            else if (metadataMode.Equals("Inline", StringComparison.OrdinalIgnoreCase))
            {
                if (sharedListing) ValidateHiddenMetadataRoot(dataDirectory, inlineMetadataDirectoryName);
                // Log the configuration for inline mode
                Console.WriteLine($"Filesystem Storage Configuration:");
                Console.WriteLine($"  Mode: Inline");
                Console.WriteLine($"  Data Directory: {dataDirectory}");
                Console.WriteLine($"  Inline Metadata Directory Name: {inlineMetadataDirectoryName}");
            }
            else if (metadataMode.Equals("Xattr", StringComparison.OrdinalIgnoreCase))
            {
                if (sharedListing) ValidateHiddenMetadataRoot(dataDirectory, inlineMetadataDirectoryName);
                var xattrPrefix = configuration["FilesystemStorage:XattrPrefix"] ?? "user.lamina";

                // Check platform compatibility
                var isLinuxOrMacOS = OperatingSystem.IsLinux() || OperatingSystem.IsMacOS();
                if (!isLinuxOrMacOS)
                {
                    throw new InvalidOperationException(
                        "Configuration error: Xattr metadata mode is only supported on Linux and macOS platforms. " +
                        "Windows does not support POSIX extended attributes.");
                }

                // Log the configuration for xattr mode
                Console.WriteLine($"Filesystem Storage Configuration:");
                Console.WriteLine($"  Mode: Xattr (POSIX Extended Attributes)");
                Console.WriteLine($"  Data Directory: {dataDirectory}");
                Console.WriteLine($"  Xattr Prefix: {xattrPrefix}");
                Console.WriteLine($"  Platform: {Environment.OSVersion.Platform}");
            }
            else
            {
                throw new InvalidOperationException(
                    $"Configuration error: Invalid MetadataMode '{metadataMode}'. Valid values are 'SeparateDirectory', 'Inline', or 'Xattr'.");
            }
        }
        else if (!storageType.Equals("InMemory", StringComparison.OrdinalIgnoreCase))
        {
            throw new InvalidOperationException(
                $"Configuration error: Invalid StorageType '{storageType}'. Valid values are 'InMemory' or 'Filesystem'.");
        }

        // Validate authentication configuration if enabled
        var authEnabled = configuration.GetValue<bool>("Authentication:Enabled", false);
        if (authEnabled)
        {
            var users = configuration.GetSection("Authentication:Users").GetChildren().ToList();
            if (!users.Any())
            {
                throw new InvalidOperationException(
                    "Configuration error: Authentication is enabled but no users are configured. " +
                    "Please configure users in Authentication:Users section.");
            }

            foreach (var user in users)
            {
                var accessKeyId = user["AccessKeyId"];
                var secretAccessKey = user["SecretAccessKey"];

                if (string.IsNullOrWhiteSpace(accessKeyId))
                {
                    throw new InvalidOperationException(
                        "Configuration error: User configured without AccessKeyId in Authentication:Users.");
                }

                if (string.IsNullOrWhiteSpace(secretAccessKey))
                {
                    throw new InvalidOperationException(
                        $"Configuration error: User '{accessKeyId}' configured without SecretAccessKey in Authentication:Users.");
                }
            }

            Console.WriteLine($"Authentication enabled with {users.Count} user(s) configured");
        }

        // Validate multipart cleanup configuration
        var cleanupEnabled = configuration.GetValue<bool>("MultipartUploadCleanup:Enabled", true);
        if (cleanupEnabled)
        {
            var cleanupInterval = configuration.GetValue<int>("MultipartUploadCleanup:CleanupIntervalMinutes", 60);
            var uploadTimeout = configuration.GetValue<int>("MultipartUploadCleanup:UploadTimeoutHours", 24);

            if (cleanupInterval <= 0)
            {
                throw new InvalidOperationException(
                    "Configuration error: MultipartUploadCleanup:CleanupIntervalMinutes must be greater than 0.");
            }

            if (uploadTimeout <= 0)
            {
                throw new InvalidOperationException(
                    "Configuration error: MultipartUploadCleanup:UploadTimeoutHours must be greater than 0.");
            }

            Console.WriteLine($"Multipart Cleanup Configuration:");
            Console.WriteLine($"  Cleanup Interval: {cleanupInterval} minutes");
            Console.WriteLine($"  Upload Timeout: {uploadTimeout} hours");
        }
    }

    private static bool ContainsSetting(IConfiguration configuration, string key) =>
        configuration.GetSection(key).Exists()
        || configuration is IConfigurationRoot root && root.Providers.Any(provider => provider.TryGet(key, out _));

    private static bool ContainsScalar(IConfiguration configuration, string key)
    {
        // Host configuration can serialize an object parent as an empty command-line
        // value alongside its children. A real, nonempty old scalar must still fail,
        // even if another provider also supplied the new child keys.
        if (!string.IsNullOrEmpty(configuration[key])) return true;
        if (configuration is IConfigurationRoot root && root.Providers.Any(provider =>
                provider.TryGet(key, out var value) && !string.IsNullOrEmpty(value))) return true;
        return configuration[key] == string.Empty && !configuration.GetSection(key).GetChildren().Any();
    }

    private static bool ContainsPath(string directory, string path)
    {
        var root = Path.TrimEndingDirectorySeparator(Path.GetFullPath(directory));
        var candidate = Path.TrimEndingDirectorySeparator(Path.GetFullPath(path));
        return root.Equals(candidate, StringComparison.OrdinalIgnoreCase)
            || candidate.StartsWith(Path.EndsInDirectorySeparator(root) ? root : root + Path.DirectorySeparatorChar,
                StringComparison.OrdinalIgnoreCase);
    }

    private static bool IsFilesystemSegment(string? value) =>
        !string.IsNullOrWhiteSpace(value)
        && value.IndexOfAny(['/', '\\']) < 0
        && value.IndexOfAny(Path.GetInvalidFileNameChars()) < 0;

    private static void ValidateHiddenMetadataRoot(string dataDirectory, string metadataDirectoryName)
    {
        var root = Path.Combine(dataDirectory, metadataDirectoryName);
        // The layout is assumed stable after startup. Do not descend into an
        // operator-owned volume just to discover initialized multipart uploads.
        if (new DirectoryInfo(root).LinkTarget != null ||
            new DirectoryInfo(Path.Combine(root, "_buckets")).LinkTarget != null ||
            new DirectoryInfo(Path.Combine(root, "_multipart_uploads")).LinkTarget != null)
            throw new InvalidOperationException("Configuration error: The Redis filesystem LIST index requires the internal metadata tree (FilesystemStorage:InlineMetadataDirectoryName) not to be a directory alias.");
    }
}
