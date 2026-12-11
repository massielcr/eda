using Confluent.Kafka;
using ConfluentWikiEditStreamConsumer.Configuration;
using ConfluentWikiEditStreamProducer.Models;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using System.Text.Json;

namespace ConfluentWikiEditStreamConsumer.Workers
{
    public class ConsumerWorker(IConsumer<string, WikiChange> consumer, IOptions<KafkaOptions> options, ILogger<ConsumerWorker> logger) : BackgroundService
    {
        private const string TopicName = "wikimedia-recentchange";

        protected override async Task ExecuteAsync(CancellationToken stoppingToken)
        {
            await Task.Yield();

            consumer.Subscribe(TopicName);            

            try
            {
                while (!stoppingToken.IsCancellationRequested)
                {
                    try
                    {
                        ConsumeResult<string, WikiChange> consumeResult = consumer.Consume(stoppingToken);
                        if (consumeResult?.Message is null) { continue; }

                        Display(consumeResult.Message.Key, consumeResult.Message.Value);

                        if (!options.Value.EnableAutoCommit)
                        {
                            consumer.Commit(consumeResult);
                        }                        
                    }
                    catch (ConsumeException ex)
                    {
                        logger.LogError(ex, "Kafka consume error: {Reason}", ex.Error.Reason);
                    }
                    catch (KafkaException ex)
                    {
                        logger.LogError(ex, "Kafka error: {Reason}", ex.Error.Reason);
                    }
                }
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                logger.LogInformation("Consumer cancelled");
            }            
            finally
            {
                consumer.Close();
            }           
        }

        private void Display(string key, WikiChange change)
        {
            try
            {
                Console.WriteLine($"Consume {key}");
                Console.WriteLine($" title: {change.Title}");
                Console.WriteLine($" title_url: {change.TitleUrl}");
                Console.WriteLine($" comment: {change.Comment}");
                Console.WriteLine($" topic: {change.Meta?.Topic}");
                Console.WriteLine($" partition: {change.Meta?.Partition}");
                Console.WriteLine($" offset: {change.Meta?.OffSet}");
                Console.WriteLine("------");
            }
            catch (JsonException ex)
            {
                logger.LogWarning(ex, "Skipping malformed JSON message: {Key}", key);
            }
        }
    }
}
