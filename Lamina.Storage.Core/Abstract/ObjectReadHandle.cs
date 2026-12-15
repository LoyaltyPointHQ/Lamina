using Lamina.Core.Models;

namespace Lamina.Storage.Core.Abstract;

/// <summary>
/// An object's resolved metadata together with an open stream of the same data version. The
/// caller owns the stream: dispose the handle when the body has been sent or is no longer needed.
/// </summary>
public sealed class ObjectReadHandle(S3ObjectInfo info, Stream content) : IAsyncDisposable
{
    public S3ObjectInfo Info { get; } = info;
    public Stream Content { get; } = content;

    public ValueTask DisposeAsync() => Content.DisposeAsync();
}
