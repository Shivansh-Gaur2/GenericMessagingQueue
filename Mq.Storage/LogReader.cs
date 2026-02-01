using System.Buffers.Binary;
using Mq.Core;

namespace Mq.Storage;

public sealed class LogReader : IAsyncDisposable
{
    private readonly FileStream _fs;
    private readonly OffsetIndex _index;

    // len + crc + ts + offset + payloadLen
    private readonly byte[] _header = new byte[4 + 4 + 8 + 8 + 4];

    public LogReader(string path)
    {
        Directory.CreateDirectory(Path.GetDirectoryName(path)!);

        _fs = new FileStream(
            path,
            FileMode.OpenOrCreate,
            FileAccess.Read,
            FileShare.ReadWrite,
            bufferSize: 64 * 1024,
            options: FileOptions.Asynchronous | FileOptions.SequentialScan);

        var offPath = Path.ChangeExtension(path, ".off");
        _index = new OffsetIndex(offPath);
    }

    public async IAsyncEnumerable<Record> ReadAllAsync(
        [System.Runtime.CompilerServices.EnumeratorCancellation] CancellationToken ct = default)
    {
        _fs.Seek(0, SeekOrigin.Begin);
        await foreach (var r in ReadFromCurrentPositionAsync(ct))
            yield return r;
    }

    public async IAsyncEnumerable<Record> ReadFromOffsetAsync(
        long fromOffset,
        [System.Runtime.CompilerServices.EnumeratorCancellation] CancellationToken ct = default)
    {
        // Seek near the desired offset using sparse index
        var pos = await _index.FindFloorPositionAsync(fromOffset, ct);
        if (pos is null) _fs.Seek(0, SeekOrigin.Begin);
        else _fs.Seek(pos.Value, SeekOrigin.Begin);

        await foreach (var r in ReadFromCurrentPositionAsync(ct))
        {
            if (r.Offset >= fromOffset)
                yield return r;
        }
    }

    private async IAsyncEnumerable<Record> ReadFromCurrentPositionAsync(
        [System.Runtime.CompilerServices.EnumeratorCancellation] CancellationToken ct)
    {
        while (true)
        {
            int read = await ReadExactAsync(_header, ct);
            if (read == 0) yield break;

            // If file ends mid-header (crash), treat as EOF
            if (read < _header.Length) yield break;

            int lengthAfterLen = BinaryPrimitives.ReadInt32LittleEndian(_header.AsSpan(0, 4));
            uint expectedCrc = BinaryPrimitives.ReadUInt32LittleEndian(_header.AsSpan(4, 4));
            long ts = BinaryPrimitives.ReadInt64LittleEndian(_header.AsSpan(8, 8));
            long offset = BinaryPrimitives.ReadInt64LittleEndian(_header.AsSpan(16, 8));
            int payloadLen = BinaryPrimitives.ReadInt32LittleEndian(_header.AsSpan(24, 4));

            if (payloadLen < 0 || payloadLen > 64 * 1024 * 1024)
                throw new InvalidDataException($"Invalid payload length: {payloadLen}");

            int expectedLenAfterLen = 4 + (8 + 8 + 4 + payloadLen);
            if (lengthAfterLen != expectedLenAfterLen)
                throw new InvalidDataException($"Invalid record length: {lengthAfterLen} expected {expectedLenAfterLen}");

            byte[] payload = new byte[payloadLen];
            bool ok = await ReadExactOrEofAsync(payload, ct);
            if (!ok) yield break; // EOF mid-payload -> treat as clean end

            // Verify CRC over ts + offset + payloadLen + payload
            byte[] temp = new byte[8 + 8 + 4 + payloadLen];
            BinaryPrimitives.WriteInt64LittleEndian(temp.AsSpan(0, 8), ts);
            BinaryPrimitives.WriteInt64LittleEndian(temp.AsSpan(8, 8), offset);
            BinaryPrimitives.WriteInt32LittleEndian(temp.AsSpan(16, 4), payloadLen);
            payload.CopyTo(temp.AsSpan(20));

            uint actual = Crc32Util.Compute(temp);
            if (actual != expectedCrc)
                throw new InvalidDataException($"CRC mismatch. expected={expectedCrc} actual={actual}");

            yield return new Record(ts, offset, payload);
        }
    }

    private async Task<int> ReadExactAsync(byte[] buffer, CancellationToken ct)
    {
        int total = 0;
        while (total < buffer.Length)
        {
            int n = await _fs.ReadAsync(buffer.AsMemory(total), ct);
            if (n == 0) break;
            total += n;
        }
        return total;
    }

    private async Task<bool> ReadExactOrEofAsync(byte[] buffer, CancellationToken ct)
    {
        int total = 0;
        while (total < buffer.Length)
        {
            int n = await _fs.ReadAsync(buffer.AsMemory(total), ct);
            if (n == 0) return false;
            total += n;
        }
        return true;
    }

    public async ValueTask DisposeAsync()
    {
        await _index.DisposeAsync();
        await _fs.DisposeAsync();
    }
}
