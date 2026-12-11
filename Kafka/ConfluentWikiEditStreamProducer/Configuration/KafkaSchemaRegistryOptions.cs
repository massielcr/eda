using Confluent.SchemaRegistry;

namespace ConfluentWikiEditStreamProducer.Configuration
{
    public class KafkaSchemaRegistryOptions
    {
        public const string SectionName = "KafkaSchemaRegistry";

        public string Url { get; set; } = string.Empty;

        public string BasicAuthUserInfo { get; set; } = string.Empty;

        public SchemaRegistryConfig ToSchemaRegistryConfig()
        {
            var config = new SchemaRegistryConfig()
            {
                 Url = Url,
                 BasicAuthCredentialsSource = AuthCredentialsSource.UserInfo,
                 BasicAuthUserInfo = BasicAuthUserInfo
            };

            return config;
        }
    }
}
