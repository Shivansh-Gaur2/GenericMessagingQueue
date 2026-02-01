using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.Threading.Tasks;

namespace Mq.Core
{
    //I am using record because i want that if i have same values they are considered equal
    //so wise decision for me would be to use record struct
    public readonly record struct Record(long TimestampUtcMs, long Offset, ReadOnlyMemory<byte> Payload);
}
