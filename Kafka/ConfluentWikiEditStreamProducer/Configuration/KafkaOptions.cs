using Confluent.Kafka;
using System.ComponentModel.DataAnnotations;

namespace ConfluentWikiEditStreamProducer.Configuration
{
    public class KafkaOptions
    {        
        public const string SectionName = "Kafka";

        [Required]
        public string BootstrapServers { get; set; } = string.Empty;

        public SecurityProtocol SecurityProtocol { get; set; } = SecurityProtocol.SaslSsl;

        public SaslMechanism SaslMechanism { get; set; } = SaslMechanism.Plain;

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

            if (SecurityProtocol == SecurityProtocol.SaslSsl)
            {
                config.SecurityProtocol = SecurityProtocol;
                config.SaslMechanism = SaslMechanism;
                config.SaslUsername = SaslUsername;
                config.SaslPassword = SaslPassword;
            }

            return config;
        }
    }
}
