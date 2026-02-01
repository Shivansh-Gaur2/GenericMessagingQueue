using System;
using System.Buffers.Binary;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.Threading.Tasks;

namespace Mq.Storage
{
    public sealed class OffsetIndex : IAsyncDisposable
    {
        private readonly FileStream _fs;
        private const int EntrySize = 16;

        public OffsetIndex(string path)
        {
            Directory.CreateDirectory(Path.GetDirectoryName(path)!);
            _fs = new FileStream(
                path,
                FileMode.OpenOrCreate,
                FileAccess.ReadWrite,
                FileShare.Read,
                bufferSize: 16 * 1024,
                options: FileOptions.Asynchronous | FileOptions.RandomAccess);
        }

        public async ValueTask AppendAsync(long offset, long filePosition, CancellationToken ct = default)
        {
            Span<byte> buf = stackalloc byte[EntrySize];
            BinaryPrimitives.WriteInt64LittleEndian(buf.Slice(0, 8), offset);
            BinaryPrimitives.WriteInt64LittleEndian(buf.Slice(8, 8), filePosition);

            _fs.Seek(0, SeekOrigin.End);
            await _fs.WriteAsync(buf.ToArray(), ct);

        }

        public async ValueTask<long?> FindFloorPositionAsync(long targetOffset, CancellationToken ct = default)
        {
            long length = _fs.Length;
            if (length < EntrySize) return null;
            long count = length / EntrySize;

            long lo = 0, hi = count - 1;
            long bestPos = -1;

            byte[] entry = new byte[EntrySize];

            while(lo <= hi)
            {
                long mid = (lo + hi) / 2;
                _fs.Seek(mid * EntrySize, SeekOrigin.Begin);

                int read = await _fs.ReadAsync(entry, ct);

                if (read < EntrySize) break;

                long off = BinaryPrimitives.ReadInt64LittleEndian(entry.AsSpan(0, 8));
                long pos = BinaryPrimitives.ReadInt64LittleEndian(entry.AsSpan(8, 8));

                if(off <= targetOffset)
                {
                    bestPos = pos;
                    lo = mid + 1;
                }
                else
                {
                    hi = mid - 1;

                }
            }
            return bestPos >= 0 ? bestPos : null;
        }

        public async ValueTask DisposeAsync()
        {
            await _fs.FlushAsync();
            await _fs.DisposeAsync();
        }
    }
}
