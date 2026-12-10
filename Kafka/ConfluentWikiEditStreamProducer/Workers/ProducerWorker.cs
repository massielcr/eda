using Confluent.Kafka;
using ConfluentWikiEditStreamProducer.Services;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

namespace ConfluentWikiEditStreamProducer.Workers
{
    public class ProducerWorker(IWikiStreamService wikiStreamService, IProducer<string, string> producer, ILogger<ProducerWorker> logger) : BackgroundService
    {
        private const string TopicName = "wikimedia-recentchange";

        protected override async Task ExecuteAsync(CancellationToken stoppingToken)
        {
            logger.LogInformation("Kafka producer starting...");

            try
            {
                await foreach ((string uri, string jsonData) item in wikiStreamService.GetWikieditStream(stoppingToken))
                {
                    if (stoppingToken.IsCancellationRequested)
                    {
                        break;
                    }

                    await ProduceAsync(item.uri, item.jsonData, stoppingToken);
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

        private Task ProduceAsync(string key, string value, CancellationToken cancellationToken)
        {
            var tcs = new TaskCompletionSource<DeliveryResult<string, string>>();

            try
            {
                producer.Produce(TopicName, new Message<string, string> { Key = key, Value = value },
                    deliveryReport =>
                    {
                        if (deliveryReport.Error.IsError)
                        {
                            logger.LogError("Delivery failed for key {Key}: {ErrorCode} - {ErrorReason}",
                                key, deliveryReport.Error.Code, deliveryReport.Error.Reason);
                            tcs.SetException(new KafkaException(deliveryReport.Error));
                        }
                        else
                        {
                            logger.LogDebug("Message delivered to {Topic}[{Partition}] at offset {Offset}",
                                deliveryReport.Topic, deliveryReport.TopicPartition.Partition, deliveryReport.Offset);
                            tcs.SetResult(deliveryReport);
                        }
                    });
            }
            catch (Exception ex)
            {
                logger.LogError(ex, "Error producing message for key {Key}", key);
                tcs.SetException(ex);
            }

            return tcs.Task;
        }
    }
}
