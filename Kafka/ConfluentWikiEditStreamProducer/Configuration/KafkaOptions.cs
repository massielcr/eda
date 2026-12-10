using Confluent.Kafka;
using System.ComponentModel.DataAnnotations;

namespace ConfluentWikiEditStreamProducer.Configuration
{
    public class KafkaOptions
    {        
        public const string SectionName = "Kafka";

        [Required]
        public string BootstrapServers { get; set; } = string.Empty;

        public string SaslUsername { get; set; } = string.Empty;

        public string SaslPassword { get; set; } = string.Empty;

        public Acks Acks { get; set; } = Acks.All;

        public bool EnableIdempotence { get; set; } = true;

        public ProducerConfig ToProducerConfig()
        {
            var config = new ProducerConfig()
            {
                BootstrapServers = BootstrapServers,
                Acks = Acks,
                EnableIdempotence = EnableIdempotence
            };

            if (!string.IsNullOrWhiteSpace(SaslUsername) && !string.IsNullOrWhiteSpace(SaslPassword))
            {
                config.SecurityProtocol = SecurityProtocol.SaslSsl;
                config.SaslMechanism = SaslMechanism.Plain;
                config.SaslUsername = SaslUsername;
                config.SaslPassword = SaslPassword;
            }

            return config;
        }
    }
}
