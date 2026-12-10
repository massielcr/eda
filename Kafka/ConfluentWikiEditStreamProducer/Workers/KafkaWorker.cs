using Confluent.Kafka;
using ConfluentWikiEditStreamProducer.Services;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

namespace ConfluentWikiEditStreamProducer.Workers
{
    public class KafkaWorker(IWikiStreamService wikiStreamService, IProducer<string, string> producer, ILogger<KafkaWorker> logger) : BackgroundService
    {
        const string TOPIC_NAME = "recent_changes";

        protected override async Task ExecuteAsync(CancellationToken stoppingToken)
        {

            logger.LogInformation("Producer starting...");

            try
            {
                await foreach ((string uri, string jsonData) item in wikiStreamService.GetWikieditStream(stoppingToken))
                {
                    await ProduceAsync(item.uri, item.jsonData, stoppingToken);
                }
            }
            finally
            {

                logger.LogInformation("Flushing messages");

                producer.Flush(stoppingToken);
            }
        }

        private async Task ProduceAsync(string key, string value, CancellationToken stoppingToken)
        {
            while (!stoppingToken.IsCancellationRequested)
            {
                try
                {
                    producer.Produce(TOPIC_NAME, new Message<string, string>{ Key = key,  Value = value},
                        deliveryReport =>
                        {
                            if (deliveryReport.Error.IsError)
                            {
                                logger.LogError($"Delivery Error key: {key}");
                            } 
                            else
                            {
                                Console.WriteLine($"Produced {key} message to: {deliveryReport.TopicPartitionOffset}");
                            }
                        });
                }
                catch(Exception ex)
                {
                    logger.LogWarning(ex, "Error Producing");
                }
            }
        }
    }
}
