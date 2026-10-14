namespace Lamina.Storage.Core.Integrity;

/// <summary>A size/mtime observation changed during integrity calculation; not a generic storage I/O failure.</summary>
public sealed class ObjectDataVersionChangedException(string message) : IOException(message);
