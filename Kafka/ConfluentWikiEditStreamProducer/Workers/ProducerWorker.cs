using Confluent.Kafka;
using ConfluentWikiEditStreamProducer.Models;
using ConfluentWikiEditStreamProducer.Services;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

namespace ConfluentWikiEditStreamProducer.Workers
{
    public class ProducerWorker(IProducer<string, WikiChange> producer, IWikiStreamService wikiStreamService, ILogger<ProducerWorker> logger) : BackgroundService
    {
        private const string TopicName = "wikimedia-recentchange";

        protected override async Task ExecuteAsync(CancellationToken stoppingToken)
        {
            logger.LogInformation("Kafka producer starting...");

            try
            {
                await foreach ((string uri, WikiChange change) item in wikiStreamService.GetWikieditStream(stoppingToken))
                {
                    if (stoppingToken.IsCancellationRequested)
                    {
                        break;
                    }

                    await ProduceAsync(item.uri, item.change, stoppingToken);
                }
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                logger.LogInformation("Producer cancelled");
            }
            catch (Exception ex)
            {
                logger.LogError(ex, "Unexpected error in producer");
            }
            finally
            {
                logger.LogInformation("Flushing remaining messages");
                producer.Flush(stoppingToken);
                logger.LogInformation("Producer stopped");
            }
        }

        private async Task ProduceAsync(string key, WikiChange value, CancellationToken stoppingToken)
        {
            var tcs = new TaskCompletionSource<DeliveryResult<string, WikiChange>>();

            try
            {
                DeliveryResult<string, WikiChange> deliveryResult = await producer.ProduceAsync(TopicName,
                                                                            new Message<string, WikiChange> { Key = key, Value = value },
                                                                            stoppingToken);

                logger.LogDebug(
                    "Delivered '{Key}' to {Topic} [{Partition}] @ {Offset}",
                    key,
                    deliveryResult.Topic,
                    deliveryResult.Partition.Value,
                    deliveryResult.Offset.Value);
            }
            catch (Exception ex)
            {
                logger.LogError(ex, "Error producing message for key {Key}", key);
                tcs.SetException(ex);
            }
        }
    }
}
