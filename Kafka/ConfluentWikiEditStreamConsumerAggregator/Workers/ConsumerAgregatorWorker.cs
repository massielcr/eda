using Confluent.Kafka;
using ConfluentWikiEditStreamConsumer.Models;
using ConfluentWikiEditStreamConsumerAggregator.Configuration;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace ConfluentWikiEditStreamConsumer.Workers
{
    public class ConsumerAgregatorWorker(IConsumer<string, WikiChangeDomainCount> consumer, IOptions<KafkaOptions> options, ILogger<ConsumerAgregatorWorker> logger) : BackgroundService
    {
        private const string TopicName = "wikimedia-recentchange-counter";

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
                        ConsumeResult<string, WikiChangeDomainCount> consumeResult = consumer.Consume(stoppingToken);

                        Display(consumeResult.Message.Value);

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
                logger.LogInformation(ex, "Consumer cancelled");
            }
            finally
            {
                consumer.Close();
            }
        }

        private void Display(WikiChangeDomainCount changesCounter)
        {
            var start = DateTimeOffset.FromUnixTimeMilliseconds(changesCounter.WindowStart).UtcDateTime.ToString("yyyy-MM-dd HH:mm:ss");
            var end = DateTimeOffset.FromUnixTimeMilliseconds(changesCounter.WindowEnd).UtcDateTime.ToString("yyyy-MM-dd HH:mm:ss");

            Console.WriteLine($" {"Domains:",-38} | Changes:");

            foreach (var entry in changesCounter.Domains.OrderByDescending(x => x.DomainCount))
            {
                Console.WriteLine($" {entry.Domain,-38} | {entry.DomainCount}");
            }

            Console.WriteLine();
            Console.WriteLine($" Total Domains: {changesCounter.Domains.Count} | Start (UTC): {start} | End (UTC): {end}");
            Console.WriteLine("------");


        }
    }
}
