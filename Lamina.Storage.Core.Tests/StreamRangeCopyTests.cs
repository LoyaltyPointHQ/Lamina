using System.Buffers;
using System.IO.Pipelines;
using System.Text;
using Lamina.Storage.Core.Helpers;

namespace Lamina.Storage.Core.Tests;

public sealed class StreamRangeCopyTests
{
    [Theory]
    [InlineData(null, null, "0123456789")]
    [InlineData(2L, 5L, "2345")]
    [InlineData(7L, 9L, "789")]
    [InlineData(0L, 0L, "0")]
    public async Task CopiesTheRequestedInclusiveRange(long? start, long? end, string expected)
    {
        var pipe = new Pipe();
        await StreamRangeCopy.CopyAsync(new MemoryStream("0123456789"u8.ToArray()), pipe.Writer, start, end, CancellationToken.None);
        await pipe.Writer.CompleteAsync();
        var read = await pipe.Reader.ReadAtLeastAsync(int.MaxValue);
        Assert.Equal(expected, Encoding.ASCII.GetString(read.Buffer));
    }

    [Fact]
    public async Task CopiesMoreThanOneBuffer()
    {
        var data = Enumerable.Range(0, 300_000).Select(i => (byte)i).ToArray();
        var pipe = new Pipe(new PipeOptions(pauseWriterThreshold: 0));
        await StreamRangeCopy.CopyAsync(new MemoryStream(data), pipe.Writer, 1, 299_998, CancellationToken.None);
        await pipe.Writer.CompleteAsync();
        var read = await pipe.Reader.ReadAtLeastAsync(int.MaxValue);
        Assert.Equal(data[1..299_999], read.Buffer.ToArray());
    }
}
