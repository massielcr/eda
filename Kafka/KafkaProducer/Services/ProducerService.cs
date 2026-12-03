using Confluent.Kafka;
using KafkaProducer.Configuration;
using KafkaProducer.SerDes;

namespace KafkaProducer.Services
{
    public class ProducerService<T> where T : class
    {
        private readonly IProducer<string, T> _producer;

        public ProducerService(KafkaConfiguration kafkaConfiguration)
        {
            ProducerConfig producerConfig = new()
            {
                BootstrapServers = kafkaConfiguration.BootstrapServers,
                Acks = Acks.All
            };

            _producer = new ProducerBuilder<string, T>(producerConfig)
                .SetValueSerializer(new KafkaJsonSerializer<T>())
                .Build();
        }

        public async Task ProduceMessageAsync(string topic, string key, T value, IEnumerable<Header>? headers = null)
        {
            try
            {
                Message<string, T> message = new()
                {
                    Key = key,
                    Value = value
                };

                if (headers != null)
                {
                    message.Headers = [.. headers];
                }

                DeliveryResult<string,T> deliveryResult = await _producer.ProduceAsync(topic, message);

                Console.WriteLine($"Message delivered to {deliveryResult.TopicPartitionOffset}");
            }
            catch(ProduceException<string, T> e)
            {
                Console.WriteLine($"Delivery failed: {e.Error.Reason}");
            }
        }
    }
}
