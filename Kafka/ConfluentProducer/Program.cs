using Confluent.Kafka;

//https://developer.confluent.io/get-started/dotnet/#introduction
public class Program
{
    const string _topicName = "purchases";
    const int _numMessages = 10;

    public static async Task Main(string[] args)
    {
        string[] users = ["eabara", "jsmith", "sgarcia", "jbernard", "htanaka", "awalther"];
        string[] items = ["book", "alarm clock", "t-shirts", "gift card", "batteries"];

        ProducerConfig config = new()
        {
            BootstrapServers = Environment.GetEnvironmentVariable("KAFKA_BOOTSTRAP_SERVERS"),
            SaslUsername = Environment.GetEnvironmentVariable("KAFKA_API_KEY"),
            SaslPassword = Environment.GetEnvironmentVariable("KAFKA_API_SECRET"),

            SecurityProtocol = SecurityProtocol.SaslSsl,
            SaslMechanism = SaslMechanism.Plain,
            Acks = Acks.All
        };

        using IProducer<string, string> producer = new ProducerBuilder<string, string>(config).Build();

        int numProduced = 0;
        for (int i = 0; i < _numMessages; i++)
        {
            var user = users[Random.Shared.Next(users.Length)];
            var item = items[Random.Shared.Next(items.Length)];

            producer.Produce(_topicName, new Message<string, string> { Key = user, Value = item },
                (deliveryReport) =>
                {
                    if (deliveryReport.Error.Code != ErrorCode.NoError)
                    {
                        Console.WriteLine($"Failed to delivery message {deliveryReport.Error.Reason}");
                    }
                    else
                    {
                        Console.WriteLine($"Produced event to topic {_topicName}: key = {user,-10} value = {item}");
                        numProduced++;
                    }
                });           
        }

        producer.Flush(TimeSpan.FromSeconds(10));

        Console.WriteLine($"{numProduced} messages were produced to topic {_topicName}");
    }
}
