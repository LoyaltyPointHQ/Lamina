using Lamina.Storage.Core.Integrity;

namespace Lamina.Storage.Filesystem.Locking;

/// <summary>One selected provider for storage locks and optional filesystem LIST coordination.</summary>
public interface IStorageCoordinator
{
    IFileSystemLockManager FileLocks { get; }
    IObjectPublicationLock PublicationLocks { get; }
    FilesystemListingIndex? LocalListingIndex { get; }
    ISharedFilesystemListingIndex? SharedListingIndex { get; }
}

public sealed record StorageCoordinator(
    IFileSystemLockManager FileLocks,
    IObjectPublicationLock PublicationLocks,
    FilesystemListingIndex? LocalListingIndex = null,
    ISharedFilesystemListingIndex? SharedListingIndex = null) : IStorageCoordinator;
