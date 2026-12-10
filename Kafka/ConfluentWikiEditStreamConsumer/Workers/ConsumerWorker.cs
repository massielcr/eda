using Confluent.Kafka;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using System.Text.Json;

namespace ConfluentWikiEditStreamConsumer.Workers
{
    public class ConsumerWorker(IConsumer<string, string> consumer, ILogger<ConsumerWorker> logger) : BackgroundService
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
                    }
                    catch (ConsumeException ex)
                    {
                        logger.LogError(ex, "Kafka consume error: {Reason}", ex.Error.Reason);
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
            string title = "";
            string title_url = "";
            string comment = "";

            string topic = "";
            int partition = 0;
            long offset = 0;            

            try
            {
                using JsonDocument jsonDocument = JsonDocument.Parse(jsonData);
                JsonElement jsonElement = jsonDocument.RootElement;

                if (jsonElement.TryGetProperty("title", out JsonElement titleProp))
                {
                    title = titleProp.GetString() ?? "";
                }
                if (jsonElement.TryGetProperty("title_url", out JsonElement title_urlProp))
                {
                    title_url = title_urlProp.GetString() ?? "";
                }
                if (jsonElement.TryGetProperty("comment", out JsonElement commentProp))
                {
                    comment = commentProp.GetString() ?? "";
                }

                if (jsonElement.TryGetProperty("meta", out JsonElement mettaProp))
                {
                    if (mettaProp.TryGetProperty("topic", out JsonElement topicProp))
                    {
                        topic = topicProp.GetString() ?? "";
                    }
                    if (mettaProp.TryGetProperty("partition", out JsonElement partitionProp))
                    {
                        partition = partitionProp.GetInt32();
                    }
                    if (mettaProp.TryGetProperty("offset", out JsonElement offsetProp))
                    {
                        offset = offsetProp.GetInt64();
                    }
                }
                
            }
            catch(JsonException ex)
            {
                logger.LogWarning(ex, "Json Error");
            }

            Console.WriteLine($"Consume {key}");
            Console.WriteLine($" title: {title}");
            Console.WriteLine($" title_url: {title_url}");
            Console.WriteLine($" comment: {comment}");
            Console.WriteLine($" topic: {topic}");
            Console.WriteLine($" partition: {partition}");
            Console.WriteLine($" offset: {offset}");
            Console.WriteLine("------");
        }
    }
}
