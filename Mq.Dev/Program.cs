// See https://aka.ms/new-console-template for more information

using Mq.Core;
using Mq.Storage;
using System.Text;

var path = Path.Combine(AppContext.BaseDirectory, "data", "test.log");

await using ( var writer = new LogWriter(path))
{
    for(int i = 1; i <= 3; i++)
    {
        var payload = Encoding.UTF8.GetBytes($"hello-{i} @ {DateTimeOffset.UtcNow:O}");
        var record = new Record(DateTimeOffset.UtcNow.ToUnixTimeMilliseconds(), payload);
        await writer.AppendAsync(record);
    }
    await writer.FlushAsync();

    Console.WriteLine("Reading back: ");

    await using ( var reader = new LogReader(path))
    {
        await foreach (var rec in reader.ReadAllAsync())
        {
            Console.WriteLine($"{rec.TimestampUtcMs} :: {Encoding.UTF8.GetString(rec.Payload.Span)}");
        }
    }
}