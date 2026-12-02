using RabbitMQ.Stream.Client;
using RabbitMQ.Stream.Client.Reliable;
using System.Collections.Concurrent;
using System.Text;

public class Program
{
    const string _streamName = "stream-offset-tracking-dotnet";
    const string _consumerName = "offset-tracking-tutorial";

    public static async Task Main(string[] args)
    {
        Console.WriteLine("Start Consuming...!");

        await Consume();
    }

    private static async Task Consume()
    {
        StreamSystem streamSystem = await StreamSystem.Create(new StreamSystemConfig());

        await streamSystem.CreateStream(new StreamSpec(_streamName));

        IOffsetType offsetSpecification;
        try
        {
            ulong storedOffset = await streamSystem.QueryOffset(_consumerName, _streamName).ConfigureAwait(false);
            offsetSpecification = new OffsetTypeOffset(storedOffset + 1);
        }
        catch (OffsetNotFoundException)
        {
            offsetSpecification = new OffsetTypeFirst();
        }

        int messageCount = 0;
        ulong initialValue = UInt64.MaxValue;
        ulong firstOffset = initialValue;        
        ulong lastOffset = initialValue;

        using CountdownEvent countdownEvent = new(1);

        Consumer consumer = await Consumer.Create(new ConsumerConfig(streamSystem, _streamName)
        {
            OffsetSpec = offsetSpecification,
            Reference = _consumerName,
            MessageHandler = async (_, consumer, context, message) =>
            {
                string body = Encoding.UTF8.GetString(message.Data.Contents);
                Console.WriteLine($"[Offset {context.Offset}] Received: {body}");

                if (Interlocked.CompareExchange(ref firstOffset, context.Offset, initialValue) == initialValue)
                {
                    Console.WriteLine("First message received.");
                }

                if (Interlocked.Increment(ref messageCount) % 10 == 0) 
                {
                    await consumer.StoreOffset(context.Offset).ConfigureAwait(false);
                }

                if ("marker".Equals(Encoding.UTF8.GetString(message.Data.Contents)))
                {
                    Interlocked.Exchange(ref lastOffset, context.Offset);

                    await consumer.StoreOffset(context.Offset).ConfigureAwait(false);

                    countdownEvent.Signal();
                }        

                await Task.CompletedTask;
            }
        });

        countdownEvent.Wait();

        if (!countdownEvent.Wait(TimeSpan.FromSeconds(30)))
        {
            Console.WriteLine($"Done consuming, first offset {firstOffset}, last offset {lastOffset}");
        }
        else
        {
            Console.WriteLine("Messages consumed.");
        }

        await consumer.Close();
        await streamSystem.Close();
    }
}