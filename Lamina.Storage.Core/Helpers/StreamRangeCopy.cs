using System.IO.Pipelines;

namespace Lamina.Storage.Core.Helpers;

public static class StreamRangeCopy
{
    private const int BufferSize = 81920;

    /// <summary>Copies the inclusive byte range (the whole stream when unbounded) to the writer; does not complete it.</summary>
    public static async Task CopyAsync(Stream source, PipeWriter writer, long? start, long? end, CancellationToken cancellationToken)
    {
        var offset = start ?? 0;
        if (offset > 0) source.Seek(offset, SeekOrigin.Begin);
        var remaining = end.HasValue ? end.Value - offset + 1 : long.MaxValue;
        while (remaining > 0)
        {
            var memory = writer.GetMemory((int)Math.Min(BufferSize, remaining));
            var read = await source.ReadAsync(memory[..(int)Math.Min(memory.Length, remaining)], cancellationToken);
            if (read == 0) break;
            writer.Advance(read);
            remaining -= read;
            var flushed = await writer.FlushAsync(cancellationToken);
            if (flushed.IsCompleted) break;
        }
    }
}
