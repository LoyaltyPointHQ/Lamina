using Lamina.Storage.Core.Coordination;
using Lamina.Storage.Filesystem.Coordination;
using Moq;

namespace Lamina.Storage.Core.Tests;

internal static class TestStorageCoordinator
{
    internal static IStorageCoordinator Create(Func<string, string, CancellationToken, ValueTask<IAsyncDisposable>>? acquire = null)
    {
        // Named locks really exclude each other (in process), as every driver guarantees.
        var locks = new InMemoryStorageCoordinationDriver();
        var coordinator = new Mock<IStorageCoordinator>(MockBehavior.Strict);
        coordinator.Setup(x => x.AcquireObjectPublicationAsync(It.IsAny<string>(), It.IsAny<string>(), It.IsAny<CancellationToken>()))
            .Returns(acquire ?? ((bucket, key, cancellationToken) =>
                locks.AcquireAsync(CoordinationLock.ForObjectPublication(bucket, key), LockMode.Exclusive, cancellationToken)));
        coordinator.Setup(x => x.AcquireAsync(It.IsAny<CoordinationLock>(), It.IsAny<LockMode>(), It.IsAny<CancellationToken>()))
            .Returns((CoordinationLock target, LockMode mode, CancellationToken cancellationToken) =>
                locks.AcquireAsync(target, mode, cancellationToken));
        return coordinator.Object;
    }
}
