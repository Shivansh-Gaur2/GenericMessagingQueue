using System.Buffers.Binary;
using Mq.Core;

namespace Mq.Storage;

public sealed class LogReader : IAsyncDisposable
{
    private readonly FileStream _fs;
    private readonly byte[] _fixedHeader = new byte[4 + 4 + 8 + 4]; // len + crc + ts + payloadLen

    public LogReader(string path)
    {
        _fs = new FileStream(
            path,
            FileMode.Open,
            FileAccess.Read,
            FileShare.ReadWrite,
            bufferSize: 64 * 1024,
            options: FileOptions.Asynchronous | FileOptions.SequentialScan);
    }

    public async IAsyncEnumerable<Record> ReadAllAsync([System.Runtime.CompilerServices.EnumeratorCancellation] CancellationToken ct = default)
    {
        while (true)
        {
            int read = await ReadExactAsync(_fixedHeader, ct);
            if (read == 0) yield break; // EOF cleanly
            if (read < _fixedHeader.Length) throw new InvalidDataException("Truncated header.");

            int lengthAfterLen = BinaryPrimitives.ReadInt32LittleEndian(_fixedHeader.AsSpan(0, 4));
            uint expectedCrc = BinaryPrimitives.ReadUInt32LittleEndian(_fixedHeader.AsSpan(4, 4));
            long ts = BinaryPrimitives.ReadInt64LittleEndian(_fixedHeader.AsSpan(8, 8));
            int payloadLen = BinaryPrimitives.ReadInt32LittleEndian(_fixedHeader.AsSpan(16, 4));

            if (payloadLen < 0 || payloadLen > 64 * 1024 * 1024)
                throw new InvalidDataException($"Invalid payload length: {payloadLen}");

            // lengthAfterLen should be 4(crc)+8(ts)+4(payloadLen)+payloadLen
            int expectedLenAfterLen = 4 + 8 + 4 + payloadLen;
            if (lengthAfterLen != expectedLenAfterLen)
                throw new InvalidDataException($"Invalid record length: {lengthAfterLen} expected {expectedLenAfterLen}");

            byte[] payload = new byte[payloadLen];
            await ReadExactOrThrowAsync(payload, ct);

            // Verify CRC over ts+payloadLen+payload
            byte[] temp = new byte[8 + 4 + payloadLen];
            BinaryPrimitives.WriteInt64LittleEndian(temp.AsSpan(0, 8), ts);
            BinaryPrimitives.WriteInt32LittleEndian(temp.AsSpan(8, 4), payloadLen);
            payload.CopyTo(temp.AsSpan(12));

            uint actual = Crc32Util.Compute(temp);
            if (actual != expectedCrc)
                throw new InvalidDataException($"CRC mismatch. expected={expectedCrc} actual={actual}");

            yield return new Record(ts, payload);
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

    private async Task ReadExactOrThrowAsync(byte[] buffer, CancellationToken ct)
    {
        int total = 0;
        while (total < buffer.Length)
        {
            int n = await _fs.ReadAsync(buffer.AsMemory(total), ct);
            if (n == 0) throw new InvalidDataException("Unexpected EOF.");
            total += n;
        }
    }

    public ValueTask DisposeAsync() => _fs.DisposeAsync();
}
