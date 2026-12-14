using Lamina.Storage.Filesystem.Configuration;
using Lamina.Storage.Filesystem.Helpers;
using Lamina.Storage.Filesystem.Coordination;
using Lamina.Storage.Core.Coordination;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using Xunit;

namespace Lamina.Storage.Filesystem.Tests.Helpers;

public class CancellationRegressionTests
{
    [Theory]
    [InlineData("delete")]
    [InlineData("write")]
    [InlineData("update")]
    public async Task Mutation_CancelledWhileWaiting_DoesNotChangeFile(string operation)
    {
        var path = Path.GetTempFileName();
        var manager = TestCoordination.Local();
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        await File.WriteAllTextAsync(path, "original");
        var reader = manager.ReadFileAsync(path, async content => { entered.SetResult(); await release.Task; return content; });
        try
        {
            await entered.Task;
            using var cancellation = new CancellationTokenSource();
            Task deletion = operation switch
            {
                "write" => manager.WriteFileAsync(path, "replacement", cancellation.Token),
                "update" => manager.UpdateFileAsync(path, _ => Task.FromResult<string?>("replacement"), cancellation.Token),
                _ => manager.DeleteFileAsync(path, cancellation.Token)
            };
            cancellation.Cancel();
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => deletion.WaitAsync(TimeSpan.FromSeconds(2)));
            Assert.Equal("original", await File.ReadAllTextAsync(path));
        }
        finally { release.TrySetResult(); await reader; File.Delete(path); }
    }

    [Theory]
    [InlineData(NetworkFileSystemMode.None)]
    [InlineData(NetworkFileSystemMode.CIFS)]
    public async Task Retry_PreCancelled_DoesNotInvokeOperation(NetworkFileSystemMode mode)
    {
        var helper = new NetworkFileSystemHelper(Options.Create(new FilesystemStorageSettings { NetworkMode = mode }), NullLogger<NetworkFileSystemHelper>.Instance);
        var invoked = false;
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => helper.ExecuteWithRetryAsync(() => { invoked = true; return Task.CompletedTask; }, "test", new CancellationToken(true)));
        Assert.False(invoked);
    }

    [Fact]
    public async Task Retry_CancellationDuringRetryDelay_StopsFurtherAttempts()
    {
        var helper = new NetworkFileSystemHelper(Options.Create(new FilesystemStorageSettings { NetworkMode = NetworkFileSystemMode.CIFS, RetryCount = 3, RetryDelayMs = 10000 }), NullLogger<NetworkFileSystemHelper>.Instance);
        using var cancellation = new CancellationTokenSource();
        var attempts = 0;
        var operation = helper.ExecuteWithRetryAsync(() => { attempts++; throw new IOException("sharing violation"); }, "test", cancellation.Token);
        cancellation.Cancel();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => operation.WaitAsync(TimeSpan.FromSeconds(2)));
        Assert.Equal(1, attempts);
    }
}
