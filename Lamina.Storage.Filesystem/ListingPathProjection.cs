using Lamina.Storage.Core.Listing;

namespace Lamina.Storage.Filesystem;

/// <summary>
/// Maps a changed bucket-relative path to the single name a canonical index scan of a scope
/// would emit for it. Mirrors <see cref="FilesystemListingWalker"/>: with the '/' delimiter the
/// walker emits the direct children of the scope directory (files as objects, directories as
/// common prefixes); without a delimiter it emits files recursively; internal segments are
/// excluded together with their subtrees.
/// </summary>
internal static class ListingPathProjection
{
    /// <summary>The directory a scope walks: its prefix up to and including the last '/'.</summary>
    internal static string ScopeDirectory(string scopePrefix) => scopePrefix[..(scopePrefix.LastIndexOf('/') + 1)];

    /// <summary>
    /// Returns the entry whose existence a change of <paramref name="relativePath"/> may have
    /// altered in the scope, or null when the scope cannot contain such an entry.
    /// </summary>
    internal static ListingEntry? Project(string scopePrefix, string? delimiter, string relativePath, bool isDirectory,
        string metadataDirectoryName, string tempPrefix)
    {
        if (relativePath.EndsWith('/'))
        {
            relativePath = relativePath.TrimEnd('/');
            isDirectory = true;
        }
        var directory = ScopeDirectory(scopePrefix);
        if (relativePath.Length <= directory.Length || !relativePath.StartsWith(directory, StringComparison.Ordinal))
            return null;
        // The walker never enters an internal start directory.
        if (FilesystemStorageHelper.HasInternalListingSegment(directory, metadataDirectoryName, tempPrefix))
            return null;

        var rest = relativePath.AsSpan(directory.Length);
        var slash = rest.IndexOf('/');
        if (delimiter == "/")
        {
            var segment = slash < 0 ? rest : rest[..slash];
            if (segment.IsEmpty || FilesystemStorageHelper.IsInternalListingSegment(segment, metadataDirectoryName, tempPrefix))
                return null;
            var name = directory + segment.ToString();
            return slash < 0 && !isDirectory ? new ListingEntry(name, false) : new ListingEntry(name + "/", true);
        }
        if (delimiter != null || isDirectory)
            return null;

        // Without a delimiter only files are emitted, and only below subtrees the walker visits.
        var offset = directory.Length;
        while (true)
        {
            var next = relativePath.IndexOf('/', offset);
            var segment = relativePath.AsSpan(offset, (next < 0 ? relativePath.Length : next) - offset);
            if (segment.IsEmpty || FilesystemStorageHelper.IsInternalListingSegment(segment, metadataDirectoryName, tempPrefix))
                return null;
            if (next < 0) return new ListingEntry(relativePath, false);
            var childPrefix = relativePath[..(next + 1)];
            if (!childPrefix.StartsWith(scopePrefix, StringComparison.Ordinal)
                && !scopePrefix.StartsWith(childPrefix, StringComparison.Ordinal))
                return null;
            offset = next + 1;
        }
    }

    /// <summary>Whether the path lies in the scope directory only under another spelling.</summary>
    internal static bool IsCaseAlias(string scopePrefix, string relativePath)
    {
        var directory = ScopeDirectory(scopePrefix);
        return !relativePath.StartsWith(directory, StringComparison.Ordinal)
            && relativePath.StartsWith(directory, StringComparison.OrdinalIgnoreCase);
    }

    /// <summary>Whether the path lies in the scope directory under any spelling.</summary>
    internal static bool IsUnderScope(string scopePrefix, string relativePath) =>
        relativePath.StartsWith(ScopeDirectory(scopePrefix), StringComparison.OrdinalIgnoreCase);

    /// <summary>
    /// The directories whose scopes a change of <paramref name="relativePath"/> may affect: the
    /// bucket root and every prefix ending with '/'. Writers consult only the scopes registered
    /// under these (folded) directories.
    /// </summary>
    internal static IEnumerable<string> AncestorDirectories(string relativePath)
    {
        yield return string.Empty;
        for (var slash = relativePath.IndexOf('/'); slash >= 0; slash = relativePath.IndexOf('/', slash + 1))
            yield return relativePath[..(slash + 1)];
    }

    /// <summary>Case folding used to detect common prefixes that alias on case-insensitive volumes.</summary>
    internal static string Fold(string name) => name.ToUpperInvariant();
}
