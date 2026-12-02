using RabbitMQ.Stream.Client;
using RabbitMQ.Stream.Client.Reliable;
using System.Text;

public class Program
{
    const int _messageCount = 100;
    const string _streamName = "stream-offset-tracking-dotnet";

    public static async Task Main(string[] args)
    {
        Console.WriteLine($"Start Producing {_messageCount} messages...");

        string message = args.Length > 0 ? string.Join(" ", args) : "Hello World";

        await Produce(message);
    }

    private static async Task Produce(string message)
    {
        StreamSystem? streamSystem = await StreamSystem.Create(new StreamSystemConfig());

        await streamSystem.CreateStream(new StreamSpec(_streamName));

        using CountdownEvent countdownEvent = new(_messageCount);

        Producer producer = await Producer.Create(new ProducerConfig(streamSystem, _streamName)
        {
            ConfirmationHandler = async confirmation =>
            {
                if (confirmation.Status == ConfirmationStatus.Confirmed)
                {
                    countdownEvent.Signal();
                }
                await Task.CompletedTask.ConfigureAwait(false);
            }
        });

        for(int i = 0; i < _messageCount; i++)
        {
            string body = i == (_messageCount - 1) ? "marker" : $"{message} - {i}";

            await producer.Send(new Message(Encoding.UTF8.GetBytes(body)));
        }

        if (!countdownEvent.Wait(TimeSpan.FromSeconds(30)))
        {
            Console.WriteLine("Timed out waiting for all message confirmations.");
        }
        else
        {
            Console.WriteLine("Messages confirmed.");
        }

        await producer.Close();
        await streamSystem.Close();
    }
}
