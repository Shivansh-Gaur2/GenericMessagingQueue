using System.Text;
using Mq.Storage;

var path = Path.Combine(AppContext.BaseDirectory, "data", "test.log");

await using (var writer = new LogWriter(path))
{
    for (int i = 1; i <= 5; i++)
    {
        var payload = Encoding.UTF8.GetBytes($"msg-{i} @ {DateTimeOffset.UtcNow:O}");
        var off = await writer.AppendAsync(payload, DateTimeOffset.UtcNow.ToUnixTimeMilliseconds());
        Console.WriteLine($"Wrote offset={off}");
    }
    await writer.FlushAsync();
}

Console.WriteLine();
Console.WriteLine("Read from offset 0:");

await using (var reader = new LogReader(path))
{
    await foreach (var rec in reader.ReadFromOffsetAsync(0))
    {
        Console.WriteLine($"{rec.Offset} :: {Encoding.UTF8.GetString(rec.Payload.Span)}");
    }

    Console.WriteLine();
    Console.WriteLine("Replay from offset 3:");

    await foreach (var rec in reader.ReadFromOffsetAsync(3))
    {
        Console.WriteLine($"{rec.Offset} :: {Encoding.UTF8.GetString(rec.Payload.Span)}");
    }
}
