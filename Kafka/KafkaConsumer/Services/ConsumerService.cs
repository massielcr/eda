using Confluent.Kafka;
using KafkaConsumer.Configuration;
using KafkaConsumer.Models;
using Microsoft.Extensions.Options;
using System.Text.Json;

namespace KafkaConsumer.Services
{
    public class ConsumerService
    {
        const string GROUPID = "movie-consumer-group";

        private readonly IConsumer<string, byte[]> _consumer;
        public readonly KafkaConfiguration _kafkaConfigs;

        public ConsumerService(IOptions<KafkaConfiguration> kafkaConfigsOptions)
        {
            _kafkaConfigs = kafkaConfigsOptions.Value;

            ConsumerConfig consumerConfig = new()
            {
                BootstrapServers = _kafkaConfigs.BootstrapServers,
                GroupId = GROUPID,
                AutoOffsetReset = AutoOffsetReset.Earliest
            };

            _consumer = new ConsumerBuilder<string, byte[]>(consumerConfig)
                .Build();

            _consumer.Subscribe(_kafkaConfigs.TopicName);

            Console.WriteLine("Waiting for movie events...");
            Console.WriteLine();
        }

        public void Consume(CancellationToken cancellationToken)
        {
            try
            {
                ConsumeResult<string, byte[]> consumeResult = _consumer.Consume(cancellationToken);

                Movie? movie = JsonSerializer.Deserialize<Movie>(consumeResult.Message.Value);

                if (movie is not null)
                {
                    Console.WriteLine("Movie received:");
                    Console.WriteLine($" Title: {movie.Title}");
                    Console.WriteLine($" Director: {movie.Director}");
                    Console.WriteLine($" Release Year: {movie.ReleaseYear}");
                    Console.WriteLine($" Genre: {movie.Genre}");
                    Console.WriteLine($" Rating: {movie.Rating}");
                    Console.WriteLine(new string('-', 50));
                }
            }
            catch(ConsumeException e)
            {
                Console.WriteLine($"Error occurred while consuming message: {e.Error.Reason}");
            }
        }

        public void Close()
        {
            _consumer.Close();
            Console.WriteLine("Kafka consumer closed.");
        }
    }
}
