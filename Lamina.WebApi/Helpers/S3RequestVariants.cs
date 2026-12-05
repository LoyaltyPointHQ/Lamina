using System.ComponentModel;
using System.Globalization;

namespace Lamina.WebApi.Helpers;

internal static class S3RequestVariants
{
    private const string CopySourceHeader = "x-amz-copy-source";
    internal const string ListTypeQuery = "list-type";
    private static readonly Int32Converter ListTypeConverter = new();

    internal static bool IsListV2(int? listType) => listType == 2;

    internal static bool IsListV2(IQueryCollection query)
    {
        // Match MVC's nullable int query binding: first value, invariant culture,
        // empty/invalid input does not bind to V2.
        if (!query.TryGetValue(ListTypeQuery, out var values) || values.Count == 0
            || values[0] is not { } value || string.IsNullOrWhiteSpace(value)) return false;
        if (value == "2") return true;

        try { return ListTypeConverter.ConvertFrom(null, CultureInfo.InvariantCulture, value) is int type && IsListV2(type); }
        catch (ArgumentException) { return false; }
    }

    // The existing PUT paths intentionally differ for an explicitly empty copy source.
    internal static string? GetCopyObjectSource(IHeaderDictionary headers)
    {
        if (!headers.TryGetValue(CopySourceHeader, out var values)) return null;
        var source = values.ToString();
        return source.Length != 0 ? source : null;
    }

    internal static bool IsUploadPartCopy(IHeaderDictionary headers) => headers.ContainsKey(CopySourceHeader);
}
