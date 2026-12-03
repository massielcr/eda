using Confluent.Kafka;
using System.Text.Json;

namespace KafkaProducer.SerDes
{
    public class KafkaJsonSerializer<T> : ISerializer<T>
    {
        public byte[] Serialize(T data, SerializationContext context)
        {
            if (data == null)
            {
                return null!;
            }

            return JsonSerializer.SerializeToUtf8Bytes(data);
        }
    }
}
