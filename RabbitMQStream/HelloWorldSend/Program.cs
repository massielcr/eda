using RabbitMQ.Stream.Client;
using RabbitMQ.Stream.Client.Reliable;
using System.Collections.Concurrent;
using System.Text;

public class Program
{
    public static async Task Main(string[] args)
    {
        Console.WriteLine("Start Producing...!");

        string message = args.Length > 0 ? string.Join(" ", args) : "Hello World";

        await Produce(message);

        Console.ReadLine();
    }

    private static async Task Produce(string message)
    {
        StreamSystem? streamSystem = await StreamSystem.Create(new StreamSystemConfig());

        await streamSystem.CreateStream(new StreamSpec("hello-stream")
        {
            MaxLengthBytes = 5_000_000_000
        });

        Producer? producer = await Producer.Create(new ProducerConfig(streamSystem, "hello-stream"));

        try
        {
            while (true)
            {
                string currentMessage = $"{message} - {DateTime.Now.ToLongTimeString()}";

                await producer.Send(new Message(Encoding.UTF8.GetBytes(currentMessage)));

                Console.WriteLine($"[x] Sent {currentMessage}");

                await Task.Delay(1000);
            }
        }
        finally
        {
            await producer.Close();
            await streamSystem.Close();
        }
    }
}


