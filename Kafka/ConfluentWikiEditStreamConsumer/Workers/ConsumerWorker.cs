using Confluent.Kafka;
using ConfluentWikiEditStreamConsumer.Configuration;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using System.Text.Json;

namespace ConfluentWikiEditStreamConsumer.Workers
{
    public class ConsumerWorker(IConsumer<string, string> consumer, IOptions<KafkaOptions> options, ILogger<ConsumerWorker> logger) : BackgroundService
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
                        ConsumeResult<string, string> consumeResult = consumer.Consume(stoppingToken);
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

        private void Display(string key, string jsonData)
        {
            try
            {
                using JsonDocument jsonDocument = JsonDocument.Parse(jsonData);
                JsonElement jsonElement = jsonDocument.RootElement;

                if (jsonElement.ValueKind != JsonValueKind.Object)
                {
                    logger.LogWarning("Skipping Kafka message with a non-object JSON root: {Key}", key);
                    return;
                }

                string title = ReadString(jsonElement, "title");
                string titleUrl = ReadString(jsonElement, "title_url");
                string comment = ReadString(jsonElement, "comment");

                string topic = "";
                int partition = 0;
                long offset = 0;

                if (jsonElement.TryGetProperty("meta", out JsonElement meta) &&
                    meta.ValueKind == JsonValueKind.Object)
                {
                    topic = ReadString(meta, "topic");

                    if (meta.TryGetProperty("partition", out JsonElement partitionProp))
                        partitionProp.TryGetInt32(out partition);

                    if (meta.TryGetProperty("offset", out JsonElement offsetProp))
                        offsetProp.TryGetInt64(out offset);
                }

                Console.WriteLine($"Consume {key}");
                Console.WriteLine($" title: {title}");
                Console.WriteLine($" title_url: {titleUrl}");
                Console.WriteLine($" comment: {comment}");
                Console.WriteLine($" topic: {topic}");
                Console.WriteLine($" partition: {partition}");
                Console.WriteLine($" offset: {offset}");
                Console.WriteLine("------");
            }
            catch (JsonException ex)
            {
                logger.LogWarning(ex, "Skipping malformed JSON message: {Key}", key);
            }
        }

        private static string ReadString(JsonElement element, string propertyName)
        {
            return element.TryGetProperty(propertyName, out JsonElement value) &&
                   value.ValueKind == JsonValueKind.String
                ? value.GetString() ?? ""
                : "";
        }
    }
}
