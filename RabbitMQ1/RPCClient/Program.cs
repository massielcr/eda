using RabbitMQ.AMQP.Client;
using RabbitMQ.AMQP.Client.Impl;
using System.Text;

public class Program
{
    const string _brokerUri = "amqp://guest:guest@localhost:5672/%2f";
    const string _replyQueueName = "rpc_queue";


    public static async Task Main(string[] args)
    {
        Console.WriteLine("Producing...");

        string input = args.Length > 0 ? string.Join(" ", args) : "30";

        int.TryParse(input, out int message);

        await Produce(message);

        Console.ReadLine();
    }

    private static async Task Produce(int message)
    {
        ConnectionSettings settings = ConnectionSettingsBuilder.Create()
            .Uri(new Uri(_brokerUri))
            .ContainerId("tutorial-rpcclient")
            .Build();

        IEnvironment environment = AmqpEnvironment.Create(settings);

        IConnection connection = await environment.CreateConnectionAsync();

        try
        {
            IRequester requester = await connection.RequesterBuilder()
                .RequestAddress()
                .Queue(_replyQueueName)
                .Requester()
                .BuildAsync();


            try
            {
                string requestMessage = message.ToString();                

                IMessage request = new AmqpMessage(Encoding.UTF8.GetBytes(requestMessage));
                IMessage reply = await requester.PublishAsync(request);

                string response = reply.BodyAsString();

                Console.WriteLine($"Fib of {requestMessage} is {response}");
            }
            finally
            {
                await requester.CloseAsync();
            }

        }
        finally
        {
            await connection.CloseAsync();
            await environment.CloseAsync();
        }
    }
}


