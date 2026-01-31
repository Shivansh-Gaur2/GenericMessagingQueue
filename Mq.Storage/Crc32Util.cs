using System.IO.Hashing;

namespace Mq.Storage;

internal static class Crc32Util
{
    //creating a cyclic redundancy check to make sure that we can 
    //check whether the data got corrupted or not? 
    public static uint Compute(ReadOnlySpan<byte> data)
        => Crc32.HashToUInt32(data);
}
