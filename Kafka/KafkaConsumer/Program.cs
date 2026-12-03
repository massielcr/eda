using KafkaConsumer.Configuration;
using KafkaConsumer.Services;
using KafkaConsumer.Workers;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;

IConfiguration configuration = new ConfigurationBuilder()
    .AddJsonFile("appsettings.json")
    .AddEnvironmentVariables()
    .Build();

IHost host = Host.CreateDefaultBuilder(args)
    .ConfigureServices(services =>
    {
        services.Configure<KafkaConfiguration>(configuration.GetSection("KafkaConfiguration"));
        services.AddHostedService<ConsumerWorker>();
        services.AddSingleton<ConsumerService>();
    })
    .Build();

host.Run();