using Lamina.Storage.Core.Coordination;
using Moq;

namespace Lamina.Storage.Core.Tests;

internal static class TestStorageCoordinator
{
    internal static IStorageCoordinator Create(Func<string, string, CancellationToken, ValueTask<IAsyncDisposable>>? acquire = null)
    {
        var coordinator = new Mock<IStorageCoordinator>(MockBehavior.Strict);
        coordinator.Setup(x => x.AcquireObjectPublicationAsync(It.IsAny<string>(), It.IsAny<string>(), It.IsAny<CancellationToken>()))
            .Returns(acquire ?? ((_, _, cancellationToken) =>
            {
                cancellationToken.ThrowIfCancellationRequested();
                return ValueTask.FromResult<IAsyncDisposable>(Mock.Of<IAsyncDisposable>());
            }));
        return coordinator.Object;
    }
}
