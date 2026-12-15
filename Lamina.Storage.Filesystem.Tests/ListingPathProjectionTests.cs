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
    [InlineData("Dir/", "dir/x", true)]
    [InlineData("dir/", "dir/x", false)]
    [InlineData("other/", "dir/x", false)]
    [InlineData("", "dir/x", false)]
    public void DetectsPathsUnderAScopeOnlyByAnotherSpelling(string scope, string path, bool alias) =>
        Assert.Equal(alias, ListingPathProjection.IsCaseAlias(scope, path));
}
