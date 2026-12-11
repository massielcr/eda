using Confluent.Kafka;
using System.ComponentModel.DataAnnotations;

namespace ConfluentWikiEditStreamConsumer.Configuration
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

        public AutoOffsetReset AutoOffsetReset { get; set; } = AutoOffsetReset.Earliest;

        public bool EnableAutoCommit { get; set; } = true;

        public string GroupId { get; set; } = string.Empty;

        public ConsumerConfig ToConsumerConfig(string groupIdSuffix = "")
        {
            var config = new ConsumerConfig()
            {
                BootstrapServers = BootstrapServers,
                AutoOffsetReset = AutoOffsetReset,
                EnableAutoCommit = EnableAutoCommit,
                GroupId = !string.IsNullOrWhiteSpace(groupIdSuffix) ? $"{GroupId}-{groupIdSuffix}" : GroupId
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
