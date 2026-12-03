using KafkaConsumer.Services;
using Microsoft.Extensions.Hosting;

namespace KafkaConsumer.Workers
{
    public class ConsumerWorker(ConsumerService consumerService) : BackgroundService
    {
        protected override Task ExecuteAsync(CancellationToken stoppingToken)
        {
            return Task.Run(() =>
            {
                try
                {
                    while (!stoppingToken.IsCancellationRequested)
                    {
                        consumerService.Consume(stoppingToken);
                    }                    
                }
                catch (OperationCanceledException)
                {
                    Console.WriteLine("Kafka consumer service is stopping.");
                }
                finally
                {
                    consumerService.Close();
                }

            }, stoppingToken);
        }
    }
}
