using System.Buffers.Binary;
using Mq.Core;

namespace Mq.Storage;

//┌──────────┬──────────┬─────────────────┬─────────────────┬──────────────────┐
//│  Length  │   CRC32  │  TimestampUtcMs │  Payload Length │     Payload      │
//│  4 bytes │  4 bytes │     8 bytes     │     4 bytes     │   N bytes        │
//└──────────┴──────────┴─────────────────┴─────────────────┴──────────────────┘
//     │           │              └──────────────────┬──────────────────┘
//     │           │                                 │
//     │           └── CRC covers this portion ──────┘
//     │
//     └── Value = 4 (CRC) + 8 (ts) + 4 (payloadLen) + N (payload)
// This would be the ideal structure for me to store the log records
public sealed class LogWriter : IAsyncDisposable
{
    private readonly FileStream _fs;
    private readonly byte[] _header = new byte[4 + 4 + 8 + 4]; // len + crc + ts + payloadLen

    public LogWriter(string path)
    {
        Directory.CreateDirectory(Path.GetDirectoryName(path)!);

        _fs = new FileStream(
            path,
            FileMode.OpenOrCreate,
            FileAccess.Write,
            FileShare.Read,
            bufferSize: 64 * 1024,
            options: FileOptions.Asynchronous | FileOptions.SequentialScan);

        _fs.Seek(0, SeekOrigin.End);
    }

    public async ValueTask AppendAsync(Record record, CancellationToken ct = default)
    {
        var payload = record.Payload.Span;

        // record body = ts(8) + payloadLen(4) + payload
        int bodyLen = 8 + 4 + payload.Length;

        // length field excludes itself but includes crc+body
        int lengthAfterLen = 4 + bodyLen;

        BinaryPrimitives.WriteInt32LittleEndian(_header.AsSpan(0, 4), lengthAfterLen);
        // crc placeholder for now
        BinaryPrimitives.WriteInt64LittleEndian(_header.AsSpan(8, 8), record.TimestampUtcMs);
        BinaryPrimitives.WriteInt32LittleEndian(_header.AsSpan(16, 4), payload.Length);

        // Compute CRC over: ts + payloadLen + payload
        // (not including len and not including crc field)
        byte[] temp = new byte[bodyLen];
        BinaryPrimitives.WriteInt64LittleEndian(temp.AsSpan(0, 8), record.TimestampUtcMs);
        BinaryPrimitives.WriteInt32LittleEndian(temp.AsSpan(8, 4), payload.Length);
        payload.CopyTo(temp.AsSpan(12));

        uint crc = Crc32Util.Compute(temp);
        BinaryPrimitives.WriteUInt32LittleEndian(_header.AsSpan(4, 4), crc);

        await _fs.WriteAsync(_header, ct);
        await _fs.WriteAsync(record.Payload, ct);
    }

    public ValueTask FlushAsync(CancellationToken ct = default)
        => new ValueTask(_fs.FlushAsync(ct));

    public async ValueTask DisposeAsync()
    {
        await _fs.FlushAsync();
        await _fs.DisposeAsync();
    }
}
