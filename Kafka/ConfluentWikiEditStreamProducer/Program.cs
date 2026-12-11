using Confluent.Kafka;
using Confluent.SchemaRegistry;
using Confluent.SchemaRegistry.Serdes;
using ConfluentWikiEditStreamProducer.Configuration;
using ConfluentWikiEditStreamProducer.Models;
using ConfluentWikiEditStreamProducer.Services;
using ConfluentWikiEditStreamProducer.Workers;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Options;
using Newtonsoft.Json;
using NJsonSchema.Generation;
using NJsonSchema.NewtonsoftJson.Generation;


var builder = Host.CreateApplicationBuilder(args);


builder.Services.AddOptions<WikiOptions>()
    .Bind(builder.Configuration.GetSection(WikiOptions.SectionName))
    .Validate(o => Uri.TryCreate(o.BaseUrl, UriKind.Absolute, out _), "Wiki:BaseUrl must be a valid URL.")
    .Validate(o => !String.IsNullOrWhiteSpace(o.UserAgent), "Wiki:UserAgent is required.")
    .ValidateOnStart();


builder.Services.AddOptions<KafkaOptions>()
    .Bind(builder.Configuration.GetSection(KafkaOptions.SectionName))
    .Validate(o => !string.IsNullOrWhiteSpace(o.BootstrapServers), "Kafka:BootstrapServers is required.")
    .Validate(o => !string.IsNullOrWhiteSpace(o.SaslUsername), "Kafka:SaslUsername is required.")
    .Validate(o => !string.IsNullOrWhiteSpace(o.SaslPassword), "Kafka:SaslPassword is required.")
    .ValidateOnStart();

builder.Services.AddOptions<KafkaSchemaRegistryOptions>()
    .Bind(builder.Configuration.GetSection(KafkaSchemaRegistryOptions.SectionName))
    .Validate(o => Uri.TryCreate(o.Url, UriKind.Absolute, out _), "KafkaSchemaRegistry:Url is required.")
    .Validate(o => !string.IsNullOrWhiteSpace(o.BasicAuthUserInfo), "KafkaSchemaRegistry:BasicAuthUserInfo is required.")
    .ValidateOnStart();


builder.Services.AddHttpClient<IWikiStreamService, WikiStreamService>((sp, client) =>
{
    var options = sp.GetRequiredService<IOptions<WikiOptions>>().Value;

    client.BaseAddress = new Uri(options.BaseUrl);
    client.Timeout = Timeout.InfiniteTimeSpan;
    client.DefaultRequestHeaders.UserAgent.ParseAdd(options.UserAgent);
});


builder.Services.AddSingleton<ISchemaRegistryClient>(sp =>
{
    var options = sp.GetRequiredService<IOptions<KafkaSchemaRegistryOptions>>().Value;
    return new CachedSchemaRegistryClient(options.ToSchemaRegistryConfig());
});

builder.Services.AddSingleton<IProducer<string, WikiChange>>(sp =>
{
    var options = sp.GetRequiredService<IOptions<KafkaOptions>>().Value;
    var schemaRegistry = sp.GetRequiredService<ISchemaRegistryClient>();

    var serializerConfig = new JsonSerializerConfig
    {
        AutoRegisterSchemas = false,
        UseLatestVersion = true
    };

    var generatorSettings = new NewtonsoftJsonSchemaGeneratorSettings
    {
        SerializerSettings = new JsonSerializerSettings
        {
            NullValueHandling = NullValueHandling.Ignore
        }
    };

    return new ProducerBuilder<string, WikiChange>(options.ToProducerConfig())
            .SetValueSerializer(new JsonSerializer<WikiChange>(schemaRegistry, serializerConfig, generatorSettings))
            .Build();
});


builder.Services.AddHostedService<ProducerWorker>();


using IHost host = builder.Build();

await host.RunAsync();