using Confluent.Kafka;
using ConfluentWikiEditStreamConsumer.Configuration;
using ConfluentWikiEditStreamConsumer.Workers;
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

builder.Services.AddSingleton<IConsumer<string, string>>(sp =>
{
    var options = sp.GetRequiredService<IOptions<KafkaOptions>>().Value;

    return new ConsumerBuilder<string, string>(options.ToConsumerConfig()).Build();
});

builder.Services.AddHostedService<ConsumerWorker>();

using IHost host = builder.Build();

await host.RunAsync();