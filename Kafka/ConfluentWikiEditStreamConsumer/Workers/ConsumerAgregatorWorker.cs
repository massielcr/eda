using Confluent.Kafka;
using ConfluentWikiEditStreamConsumer.Configuration;
using ConfluentWikiEditStreamConsumer.Models;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace ConfluentWikiEditStreamConsumer.Workers
{
    public class ConsumerAgregatorWorker(IConsumer<string, WikiChangeDomainCount> consumer, IOptions<KafkaOptions> options, ILogger<ConsumerAgregatorWorker> logger) : BackgroundService
    {
        private const string TopicName = "wikimedia-domain-counts";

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
                        ConsumeResult<string, WikiChangeDomainCount> consumeResult = consumer.Consume();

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
            catch(OperationCanceledException ex) when (stoppingToken.IsCancellationRequested)
            {
                logger.LogInformation("Consumer cancelled");
            }
            finally
            {
                consumer.Close();
            }
        }

        private void Display(string key, WikiChangeDomainCount domainCount)
        {
            Console.WriteLine($" domain: {key}");
            Console.WriteLine($" count: {domainCount.Count}");
            Console.WriteLine("------");
        }
    }
}
