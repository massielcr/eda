using Confluent.Kafka;
using Confluent.Kafka.SyncOverAsync;
using Confluent.SchemaRegistry;
using Confluent.SchemaRegistry.Serdes;
using ConfluentWikiEditStreamConsumer.Configuration;
using ConfluentWikiEditStreamConsumer.Models;
using ConfluentWikiEditStreamConsumer.Workers;
using ConfluentWikiEditStreamProducer.Models;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Options;

var builder = Host.CreateApplicationBuilder(args);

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

builder.Services.AddSingleton<ISchemaRegistryClient>(sp =>
{
    var options = sp.GetRequiredService<IOptions<KafkaSchemaRegistryOptions>>().Value;

    return new CachedSchemaRegistryClient(options.ToSchemaRegistryConfig());
});

builder.Services.AddSingleton<IConsumer<string, WikiChange>>(sp =>
{
    var options = sp.GetRequiredService<IOptions<KafkaOptions>>().Value;
    var schemaRegistry = sp.GetRequiredService<ISchemaRegistryClient>();

    return new ConsumerBuilder<string, WikiChange>(options.ToConsumerConfig())
                .SetValueDeserializer(new JsonDeserializer<WikiChange>(schemaRegistry).AsSyncOverAsync())
                .Build();
});

builder.Services.AddSingleton<IConsumer<string, WikiChangeDomainCount>>(sp =>
{
    var options = sp.GetRequiredService<IOptions<KafkaOptions>>().Value;

    return new ConsumerBuilder<string, WikiChangeDomainCount>(options.ToConsumerConfig("domain-counts"))
                .SetValueDeserializer(new JsonDeserializer<WikiChangeDomainCount>().AsSyncOverAsync())
                .Build();
});

builder.Services.AddHostedService<ConsumerWorker>();
builder.Services.AddHostedService<ConsumerAgregatorWorker>();

using IHost host = builder.Build();

await host.RunAsync();