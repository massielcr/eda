using Confluent.Kafka;

public class Program
{
    const string _topicName = "purchases";
    const string _groupId = "kafka-dotnet-getting-started";

    public static async Task Main(string[] args)
    {
        ConsumerConfig config = new()
        {
            BootstrapServers = Environment.GetEnvironmentVariable("KAFKA_BOOTSTRAP_SERVERS"),
            SaslUsername = Environment.GetEnvironmentVariable("KAFKA_API_KEY"),
            SaslPassword = Environment.GetEnvironmentVariable("KAFKA_API_SECRET"),

            SecurityProtocol = SecurityProtocol.SaslSsl,
            SaslMechanism = SaslMechanism.Plain,
            GroupId = _groupId,
            AutoOffsetReset = AutoOffsetReset.Earliest
        };

        CancellationTokenSource cts = new CancellationTokenSource();
        Console.CancelKeyPress += (_, e) =>
        {
            e.Cancel = true;
            cts.Cancel();
        };

        using IConsumer<string, string> consumer = new ConsumerBuilder<string, string>(config).Build();

        consumer.Subscribe(_topicName);

        try
        {
            while (true)
            {
                ConsumeResult<string,string> consumeResult = consumer.Consume(cts.Token);

                Console.WriteLine($"Consumed event from topic {_topicName}: key = {consumeResult.Message.Key,-10} value = {consumeResult.Message.Value}");
            }
        }
        finally
        {
            consumer.Close();
        }

    }
}
