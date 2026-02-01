using System.Buffers.Binary;
using Mq.Core;

namespace Mq.Storage;

public sealed class LogWriter : IAsyncDisposable
{
    private readonly FileStream _fs;
    private readonly OffsetIndex _index;

    // len + crc + ts + offset + payloadLen
    private readonly byte[] _header = new byte[4 + 4 + 8 + 8 + 4];

    private long _nextOffset;
    private const int IndexEvery = 256;

    public LogWriter(string path)
    {
        Directory.CreateDirectory(Path.GetDirectoryName(path)!);

        _fs = new FileStream(
            path,
            FileMode.OpenOrCreate,
            FileAccess.ReadWrite,
            FileShare.Read,
            bufferSize: 64 * 1024,
            options: FileOptions.Asynchronous | FileOptions.SequentialScan);

        var offPath = Path.ChangeExtension(path, ".off");
        _index = new OffsetIndex(offPath);

        _nextOffset = ComputeNextOffsetByScan(_fs);

        _fs.Seek(0, SeekOrigin.End);
    }

    public async ValueTask<long> AppendAsync(
        ReadOnlyMemory<byte> payload,
        long timestampUtcMs,
        CancellationToken ct = default)
    {
        long offset = _nextOffset++;

        // Position BEFORE writing the record (points to length field)
        long recordPos = _fs.Position;

        // body = ts(8) + offset(8) + payloadLen(4) + payload
        int bodyLen = 8 + 8 + 4 + payload.Length;
        // lengthAfterLen = crc(4) + body
        int lengthAfterLen = 4 + bodyLen;

        BinaryPrimitives.WriteInt32LittleEndian(_header.AsSpan(0, 4), lengthAfterLen);
        // crc placeholder at [4..8)
        BinaryPrimitives.WriteInt64LittleEndian(_header.AsSpan(8, 8), timestampUtcMs);
        BinaryPrimitives.WriteInt64LittleEndian(_header.AsSpan(16, 8), offset);
        BinaryPrimitives.WriteInt32LittleEndian(_header.AsSpan(24, 4), payload.Length);

        // CRC over ts + offset + payloadLen + payload
        // (simple version; we’ll optimize allocations later)
        byte[] temp = new byte[bodyLen];
        BinaryPrimitives.WriteInt64LittleEndian(temp.AsSpan(0, 8), timestampUtcMs);
        BinaryPrimitives.WriteInt64LittleEndian(temp.AsSpan(8, 8), offset);
        BinaryPrimitives.WriteInt32LittleEndian(temp.AsSpan(16, 4), payload.Length);
        payload.Span.CopyTo(temp.AsSpan(20));

        uint crc = Crc32Util.Compute(temp);
        BinaryPrimitives.WriteUInt32LittleEndian(_header.AsSpan(4, 4), crc);

        await _fs.WriteAsync(_header, ct);
        await _fs.WriteAsync(payload, ct);

        // Sparse index entry every N offsets
        if (offset % IndexEvery == 0)
            await _index.AppendAsync(offset, recordPos, ct);

        return offset;
    }

    public ValueTask FlushAsync(CancellationToken ct = default)
        => new ValueTask(_fs.FlushAsync(ct));

    public async ValueTask DisposeAsync()
    {
        await _fs.FlushAsync();
        await _index.DisposeAsync();
        await _fs.DisposeAsync();
    }

    private static long ComputeNextOffsetByScan(FileStream fs)
    {
        fs.Seek(0, SeekOrigin.Begin);

        Span<byte> header = stackalloc byte[4 + 4 + 8 + 8 + 4];
        long lastOffset = -1;

        while (true)
        {
            int read = ReadExact(fs, header);
            if (read == 0) break;               // EOF
            if (read < header.Length) break;    // truncated tail -> stop

            int lengthAfterLen = BinaryPrimitives.ReadInt32LittleEndian(header.Slice(0, 4));
            long offset = BinaryPrimitives.ReadInt64LittleEndian(header.Slice(16, 8));
            int payloadLen = BinaryPrimitives.ReadInt32LittleEndian(header.Slice(24, 4));

            // basic validation to avoid looping on corruption
            if (payloadLen < 0 || payloadLen > 64 * 1024 * 1024) break;
            int expectedLenAfterLen = 4 + (8 + 8 + 4 + payloadLen);
            if (lengthAfterLen != expectedLenAfterLen) break;

            // skip payload
            fs.Seek(payloadLen, SeekOrigin.Current);
            lastOffset = offset;
        }

        fs.Seek(0, SeekOrigin.End);
        return lastOffset + 1;
    }

    private static int ReadExact(FileStream fs, Span<byte> buf)
    {
        int total = 0;
        while (total < buf.Length)
        {
            int n = fs.Read(buf.Slice(total));
            if (n == 0) break;
            total += n;
        }
        return total;
    }
}
