using RabbitMQ.AMQP.Client;
using RabbitMQ.AMQP.Client.Impl;
using System.Text;

public class Program
{
    const string _brokerUri = "amqp://guest:guest@localhost:5672/%2f";
    const string _replyQueueName = "rpc_queue";

    public static async Task Main(string[] args)
    {
        Console.WriteLine("Consuming...");

        await Consume();

        Console.ReadLine();
    }

    private static async Task Consume()
    {
        ConnectionSettings settings = ConnectionSettingsBuilder.Create()
            .Uri(new Uri(_brokerUri))
            .ContainerId("tutorial-rpcserver")
            .Build();

        IEnvironment environment = AmqpEnvironment.Create(settings);
        IConnection connection = await environment.CreateConnectionAsync();

        try
        {
            IManagement management = connection.Management();

            IQueueSpecification queueSpecification = management.Queue(_replyQueueName).Type(QueueType.QUORUM);
            await queueSpecification.DeclareAsync();
            await queueSpecification.PurgeAsync();

            IResponder responder = await connection.ResponderBuilder()
                .RequestQueue(_replyQueueName)
                .Handler((ctx, request) =>
                {
                    string response = "";

                    try
                    {
                        string message = request.BodyAsString();
                        int.TryParse(message, out int input);

                        Console.WriteLine($"Receive {input}");

                        int output = Fib(input);
                        response = output.ToString();
                    }
                    catch (Exception e)
                    {
                        Console.WriteLine($" [.] {e.Message}");
                    }

                    return Task.FromResult(ctx.Message(Encoding.UTF8.GetBytes(response)));
                })
                .BuildAsync();

            try
            {
                using var cts = new CancellationTokenSource();
                Console.CancelKeyPress += (_, e) =>
                {
                    e.Cancel = true;
                    cts.Cancel();
                };
                await Task.Delay(Timeout.Infinite, cts.Token);
            }
            catch(OperationCanceledException)
            {

            }
            finally
            {
                await responder.CloseAsync();
            }
        }
        finally
        {
            await connection.CloseAsync();
            await environment.CloseAsync();
        }

    }

    private static int Fib(int n)
    {
        int a = 0;
        int b = 1;

        for (int i = 0; i < n; i++)
        {
            (a, b) = (b, a + b);
        }

        return a;
    }
}
    
    
    
