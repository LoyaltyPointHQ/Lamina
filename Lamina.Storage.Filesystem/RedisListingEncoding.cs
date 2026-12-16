using System.Buffers.Binary;
using System.Text;
using Lamina.Storage.Core.Listing;
using StackExchange.Redis;

namespace Lamina.Storage.Filesystem;

internal static class RedisListingEncoding
{
    private static readonly UTF8Encoding Utf8 = new(false, true);

    // Redis lex ranges compare equal-score members as bytes. The NUL separator
    // sorts before any following name byte, preserving the order of prefix pairs.
    internal static int MemberLength(ReadOnlySpan<char> name, ListingOrder order)
    {
        if (name.Contains('\0')) throw new EncoderFallbackException("A filesystem name cannot contain NUL.");
        return Utf8.GetByteCount(name) + 2 + HashLength(order);
    }

    internal static byte[] Member(ReadOnlySpan<char> name, byte kind, ListingOrder order, int length)
    {
        var bytes = new byte[length];
        var hashLength = HashLength(order);
        if (hashLength != 0) BinaryPrimitives.WriteUInt32BigEndian(bytes, ListingNameComparer.DirectoryHash(name));
        Utf8.GetBytes(name, bytes.AsSpan(hashLength));
        bytes[^1] = kind;
        return bytes;
    }

    internal static ListingEntry Decode(byte[] member, ListingOrder order)
    {
        var offset = HashLength(order);
        if (member.Length <= offset + 2 || member[^2] != 0 || member[^1] > 1)
            throw new FormatException("Invalid Redis listing index member.");
        return new(Utf8.GetString(member.AsSpan(offset, member.Length - offset - 2)), member[^1] == 1);
    }

    internal static (RedisValue Lower, RedisValue Upper) Bounds(ListingQuery query)
    {
        if (query.Prefix.Contains('\0')) throw new EncoderFallbackException("A filesystem prefix cannot contain NUL.");
        RedisValue lower = "-", upper = "+";
        // Even when the prefix is part of the scope identity rather than a range
        // bound, malformed UTF-16 must not alias a valid replacement character.
        if (query.Order == ListingOrder.DirectoryHashV1) _ = Utf8.GetByteCount(query.Prefix);
        if (query.Order == ListingOrder.Lexicographical && query.Prefix.Length != 0)
        {
            var prefix = Utf8.GetBytes(query.Prefix);
            lower = Bound((byte)'[', prefix);
            // Valid UTF-8 bytes are always below FF; the upper bound need not be UTF-8.
            prefix[^1]++;
            upper = Bound((byte)'(', prefix);
        }
        if (query.After is { } position && (query.Order == ListingOrder.DirectoryHashV1 ||
            ListingNameComparer.Compare(position.Name, query.Prefix) >= 0))
        {
            // No filesystem name contains NUL: the names after "x\0..." are those after "x".
            var nul = position.Name.IndexOf('\0');
            var after = nul < 0 ? position : new ListingPosition(position.Order, position.Name[..nul]);
            if (RollUpDelimiter(query) is { } delimiter && after.Name.StartsWith(query.Prefix, StringComparison.Ordinal)
                && after.Name.AsSpan(query.Prefix.Length).IndexOf(delimiter, StringComparison.Ordinal) >= 0)
            {
                // A rolled-up cursor is a common prefix: continue after all of its keys.
                var bytes = Utf8.GetBytes(after.Name);
                bytes[^1]++;
                lower = Bound((byte)'[', bytes);
            }
            else
            {
                // Exclude the cursor name in either entry kind, but retain longer names.
                lower = Bound((byte)'(', Member(after.Name, byte.MaxValue, query.Order, MemberLength(after.Name, query.Order)));
            }
        }
        return (lower, upper);
    }

    /// <summary>
    /// A delimiter that the shared full-key scope does not group by, applied when a page is
    /// read; null for '/' and no delimiter. A NUL delimiter never matches a filesystem name.
    /// </summary>
    internal static string? RollUpDelimiter(ListingQuery query) =>
        query.Order == ListingOrder.Lexicographical && query.Delimiter is { } delimiter && delimiter != "/"
            && !delimiter.Contains('\0') ? delimiter : null;

    /// <summary>The roll-up delimiter and query prefix length in UTF-8, as the lookup script expects them.</summary>
    internal static (RedisValue Delimiter, int PrefixBytes) RollUp(ListingQuery query) =>
        RollUpDelimiter(query) is { } delimiter
            ? (Utf8.GetBytes(delimiter), Utf8.GetByteCount(query.Prefix))
            : (RedisValue.EmptyString, 0);

    private static byte[] Bound(byte kind, ReadOnlySpan<byte> bytes)
    {
        var bound = new byte[bytes.Length + 1];
        bound[0] = kind;
        bytes.CopyTo(bound.AsSpan(1));
        return bound;
    }

    private static int HashLength(ListingOrder order) => order == ListingOrder.DirectoryHashV1 ? sizeof(uint) : 0;
}
