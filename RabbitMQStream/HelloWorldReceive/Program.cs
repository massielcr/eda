using RabbitMQ.Stream.Client;
using RabbitMQ.Stream.Client.Reliable;
using System.Text;

public class Program
{
    public static async Task Main(string[] args)
    {
        Console.WriteLine("Start Consuming...!");

        await Consume();
    }

    private static async Task Consume()
    {
        StreamSystem? streamSystem = await StreamSystem.Create(new StreamSystemConfig());

        await streamSystem.CreateStream(new StreamSpec("hello-stream")
        {
            MaxLengthBytes = 5_000_000_000
        });

        Consumer? consumer = await Consumer.Create(new ConsumerConfig(streamSystem, "hello-stream")
        {
            OffsetSpec = new OffsetTypeFirst(),
            MessageHandler = async (stream, _, _, message) =>
            {
                Console.WriteLine($"Stream: {stream} - " +
                                  $"Received message: {Encoding.UTF8.GetString(message.Data.Contents)}");

                await Task.CompletedTask;
            }
        });

        Console.ReadLine();

        await consumer.Close();
        await streamSystem.Close();
    }
}


