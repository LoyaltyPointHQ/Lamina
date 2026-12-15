using Lamina.Storage.Core.Listing;

namespace Lamina.Storage.Filesystem.Tests;

public sealed class ListingPathProjectionTests
{
    private const string Meta = ".lamina-meta";
    private const string Temp = ".lamina-tmp-";

    [Theory]
    [InlineData("", "a/b/c", false, "a/", true)]
    [InlineData("a/", "a/b/c", false, "a/b/", true)]
    [InlineData("a/b/", "a/b/c", false, "a/b/c", false)]
    [InlineData("a/b/", "a/b/c", true, "a/b/c/", true)]
    [InlineData("a/b/", "a/b/c/", false, "a/b/c/", true)]
    [InlineData("", "top", false, "top", false)]
    [InlineData("", "a/.lamina-meta/object.json", false, "a/", true)]
    [InlineData("a/", "a/.lamina-meta/object.json", false, null, false)]
    [InlineData("a/", "a/.lamina-tmp-123", false, null, false)]
    [InlineData("x/", "a/b/c", false, null, false)]
    [InlineData("a/b/", "a/b", true, null, false)]
    [InlineData("a/bc", "a/zz/q", false, "a/zz/", true)]
    public void DelimitedScopeProjectsTheDirectChild(string scope, string path, bool directory, string? name, bool prefix)
    {
        var entry = ListingPathProjection.Project(scope, "/", path, directory, Meta, Temp);
        Assert.Equal(name is null ? null : new ListingEntry(name, prefix), entry);
    }

    [Theory]
    [InlineData("", "a/b/c", false, "a/b/c")]
    [InlineData("a/", "a/b/c", false, "a/b/c")]
    [InlineData("", "a/b/c", true, null)]
    [InlineData("", "a/.lamina-meta/object.json", false, null)]
    [InlineData("", ".lamina-tmp-1/object", false, null)]
    [InlineData("b/", "a/b/c", false, null)]
    // A directory-bucket scope with a partial last segment visits only matching subtrees,
    // but reports every file of its own directory.
    [InlineData("a/bc", "a/x", false, "a/x")]
    [InlineData("a/bc", "a/bcd/q", false, "a/bcd/q")]
    [InlineData("a/bc", "a/zz/q", false, null)]
    public void UndelimitedScopeProjectsFilesInVisitedSubtrees(string scope, string path, bool directory, string? name)
    {
        var entry = ListingPathProjection.Project(scope, null, path, directory, Meta, Temp);
        Assert.Equal(name is null ? null : new ListingEntry(name, false), entry);
    }

    [Fact]
    public void ScopesUnderAnInternalDirectoryHaveNoEntries()
    {
        Assert.Null(ListingPathProjection.Project(".lamina-meta/", "/", ".lamina-meta/x", false, Meta, Temp));
        Assert.Null(ListingPathProjection.Project("", "/", "", true, Meta, Temp));
    }

    [Theory]
    [InlineData("a/b", true)]
    [InlineData("a/b/", true)]
    [InlineData("a//b", false)]
    [InlineData("a/./b", false)]
    [InlineData("x/../a/b", false)]
    [InlineData("/a", false)]
    public void OnlyKeysNamingTheirOwnFileAreIncrementalChanges(string key, bool incremental)
    {
        var bucketPath = Path.Combine(Path.GetTempPath(), "bucket");
        var mutation = new Lamina.Storage.Core.Coordination.FilesystemMutation("bucket", bucketPath, key,
            Path: Path.Combine(bucketPath, key));
        Assert.Equal(incremental, Coordination.SharedListingStrategy.ChangedPath(mutation) is not null);
    }

    [Theory]
    [InlineData("Dir/", "dir/x", true)]
    [InlineData("dir/", "dir/x", false)]
    [InlineData("other/", "dir/x", false)]
    [InlineData("", "dir/x", false)]
    public void DetectsPathsUnderAScopeOnlyByAnotherSpelling(string scope, string path, bool alias) =>
        Assert.Equal(alias, ListingPathProjection.IsCaseAlias(scope, path));

    [Theory]
    [InlineData("top", new[] { "" })]
    [InlineData("a/b/c", new[] { "", "a/", "a/b/" })]
    [InlineData("a/b/", new[] { "", "a/", "a/b/" })]
    public void AncestorDirectoriesEndAtEverySlash(string path, string[] expected) =>
        Assert.Equal(expected, ListingPathProjection.AncestorDirectories(path));

    // Writers consult only the scopes registered under the (folded) ancestor directories of
    // the changed path, so every scope a change can affect must have its directory there.
    [Fact]
    public void EveryScopeAChangeCanAffectHasAnAncestorDirectory()
    {
        string[] scopes = ["", "a", "a/", "A/", "a/b", "a/b/", "a/B/c", "a/b/c/", "a/bc", "x/", "a/b/c/d/"];
        string[] paths = ["a", "a/", "a/b", "a/b/", "a/b/c", "A/B/C", "a/b/c/", "a/bcd/q", "x/y", "a/.lamina-meta/o"];
        foreach (var scope in scopes)
        foreach (var path in paths)
        foreach (var directory in new[] { false, true })
        foreach (var delimiter in new[] { null, "/" })
        {
            var affected = ListingPathProjection.Project(scope, delimiter, path, directory, Meta, Temp) is not null
                           || ListingPathProjection.IsUnderScope(scope, path);
            if (!affected) continue;
            var ancestors = ListingPathProjection.AncestorDirectories(ListingPathProjection.Fold(path));
            Assert.Contains(ListingPathProjection.Fold(ListingPathProjection.ScopeDirectory(scope)), ancestors);
        }
    }
}
