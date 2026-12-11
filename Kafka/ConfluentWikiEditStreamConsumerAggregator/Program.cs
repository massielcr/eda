using Confluent.Kafka;
using Confluent.Kafka.SyncOverAsync;
using Confluent.SchemaRegistry.Serdes;
using ConfluentWikiEditStreamConsumer.Models;
using ConfluentWikiEditStreamConsumer.Workers;
using ConfluentWikiEditStreamConsumerAggregator.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Options;

var builder = Host.CreateApplicationBuilder();

builder.Services.AddOptions<KafkaOptions>()
    .Bind(builder.Configuration.GetSection(KafkaOptions.SectionName))
    .Validate(o => !string.IsNullOrWhiteSpace(o.BootstrapServers), "Kafka:BootstrapServers is required.")
    .Validate(o => !string.IsNullOrWhiteSpace(o.SaslUsername), "Kafka:SaslUsername is required.")
    .Validate(o => !string.IsNullOrWhiteSpace(o.SaslPassword), "Kafka:SaslPassword is required.")
    .Validate(o => !string.IsNullOrWhiteSpace(o.GroupId), "Kafka:GroupId is required.")
    .ValidateOnStart();

builder.Services.AddSingleton<IConsumer<string, WikiChangeDomainCount>>(sp =>
{
    var options = sp.GetRequiredService<IOptions<KafkaOptions>>().Value;

    return new ConsumerBuilder<string, WikiChangeDomainCount>(options.ToConsumerConfig())
                .SetValueDeserializer(new JsonDeserializer<WikiChangeDomainCount>().AsSyncOverAsync())
                .Build();
});

builder.Services.AddHostedService<ConsumerAgregatorWorker>();

using IHost host = builder.Build();

await host.RunAsync();
