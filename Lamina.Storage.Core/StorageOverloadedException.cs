namespace Lamina.Storage.Core;

/// <summary>The bounded storage work queue cannot admit another operation.</summary>
public sealed class StorageOverloadedException(string message) : Exception(message);
