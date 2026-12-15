using Lamina.Storage.Core.Diagnostics;
using Lamina.Storage.Filesystem.Configuration;

namespace Lamina.Storage.Filesystem;

public static class FilesystemStorageHelper
{
    internal static bool HasDirectoryAlias(string directoryPath)
    {
        for (var directory = new DirectoryInfo(directoryPath); directory != null; directory = directory.Parent)
            if (directory.LinkTarget != null) return true;
        return false;
    }

    internal static bool IsOutsideBucket(string bucketPath, string path)
    {
        var relative = Path.GetRelativePath(bucketPath, path);
        return Path.IsPathRooted(relative) || relative == ".."
            || relative.StartsWith(".." + Path.DirectorySeparatorChar, StringComparison.Ordinal);
    }

    /// <summary>
    /// True when the LIST entry still exists as the same kind: a file for an object, a directory
    /// for a common prefix. Access and I/O failures propagate; only absence or a type mismatch is
    /// evidence that the entry should be removed.
    /// </summary>
    internal static bool ProbeListingEntry(string bucketPath, Lamina.Storage.Core.Listing.ListingEntry entry)
    {
        try
        {
            var path = Path.TrimEndingDirectorySeparator(Path.Combine(bucketPath, entry.Name));
            var attributes = File.GetAttributes(path);
            return ((attributes & FileAttributes.Directory) != 0) == entry.IsCommonPrefix;
        }
        catch (FileNotFoundException) { return false; }
        catch (DirectoryNotFoundException) { return false; }
    }

    internal static (long Size, DateTime LastModified)? StatFile(string path, string operation) =>
        StorageMetrics.ObserveIo<(long, DateTime)?>(operation, () =>
        {
            try
            {
                var file = new FileInfo(path);
                // Length loads the stat snapshot, but unlike Exists it surfaces unexpected I/O errors.
                // LastWriteTimeUtc then reads from the same cached snapshot.
                return (file.Length, file.LastWriteTimeUtc);
            }
            catch (FileNotFoundException) { return null; }
            catch (DirectoryNotFoundException) { return null; }
        });

    public static bool IsInternalListingSegment(ReadOnlySpan<char> name, string metadataDirectoryName, string tempPrefix) =>
        !name.IsEmpty && (name.Equals(".lamina-meta", StringComparison.Ordinal)
        || name.Equals(metadataDirectoryName, StringComparison.Ordinal)
        || (!string.IsNullOrEmpty(tempPrefix) && name.StartsWith(tempPrefix, StringComparison.OrdinalIgnoreCase)));

    public static bool HasInternalListingSegment(ReadOnlySpan<char> path, string metadataDirectoryName, string tempPrefix)
    {
        foreach (var segment in path.Split('/'))
        {
            if (IsInternalListingSegment(path[segment], metadataDirectoryName, tempPrefix))
                return true;
            if (OperatingSystem.IsWindows())
                foreach (var part in path[segment].Split('\\'))
                    if (IsInternalListingSegment(path[segment][part], metadataDirectoryName, tempPrefix))
                        return true;
        }
        return false;
    }

    public static bool IsMetadataPath(string path, MetadataStorageMode mode, string inlineMetadataDirectoryName)
    {
        if (mode != MetadataStorageMode.Inline)
        {
            return false;
        }

        // Normalize path to use forward slashes for consistent checking
        var normalizedPath = path.Replace('\\', '/');

        // Check if the path contains or starts with the metadata directory component
        var metaDirPattern = $"/{inlineMetadataDirectoryName}/";
        var metaDirStart = $"{inlineMetadataDirectoryName}/";
        var metaDirEnd = $"/{inlineMetadataDirectoryName}";

        return normalizedPath.Contains(metaDirPattern) ||
               normalizedPath.StartsWith(metaDirStart) ||
               normalizedPath.EndsWith(metaDirEnd) ||
               normalizedPath == inlineMetadataDirectoryName;
    }

    public static bool ShouldExcludeFromListing(string path, MetadataStorageMode mode, string inlineMetadataDirectoryName)
    {
        return IsMetadataPath(path, mode, inlineMetadataDirectoryName);
    }

    public static bool IsTemporaryFile(string fileName, string tempFilePrefix)
    {
        if (string.IsNullOrEmpty(fileName) || string.IsNullOrEmpty(tempFilePrefix))
        {
            return false;
        }

        return fileName.StartsWith(tempFilePrefix, StringComparison.OrdinalIgnoreCase);
    }

    public static bool IsKeyForbidden(string key, string tempFilePrefix, MetadataStorageMode mode, string inlineMetadataDirectoryName)
    {
        if (string.IsNullOrEmpty(key))
        {
            return false;
        }

        // Check if the key would conflict with temporary files
        var keyParts = key.Split('/');
        foreach (var part in keyParts)
        {
            if (IsTemporaryFile(part, tempFilePrefix))
            {
                return true;
            }
        }

        // Also check existing metadata path restrictions
        return IsMetadataPath(key, mode, inlineMetadataDirectoryName);
    }
}
