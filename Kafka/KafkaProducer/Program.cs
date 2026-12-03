using KafkaProducer.Configuration;
using KafkaProducer.Models;
using KafkaProducer.Services;
using Microsoft.Extensions.Configuration;


public class Program
{
    public static async Task Main(string[] args)
    {
        KafkaConfiguration kafkaConfig = GetKafkaConfiguration();

        ProducerService<Movie> producerService = new(kafkaConfig);

        Movie movie = new Movie
        {
            Id = 1,
            Title = "A Separation",
            Director = "Asghar Farhadi",
            ReleaseYear = 2011,
            Genre = "Drama",
            Rating = 8.3
        };

        await producerService.ProduceMessageAsync(kafkaConfig.TopicName, movie.Id.ToString(), movie);
    }

    static KafkaConfiguration GetKafkaConfiguration()
    {
        IConfiguration configuration = new ConfigurationBuilder()
            .AddJsonFile("appsettings.json")
            .AddEnvironmentVariables()
            .Build();

        KafkaConfiguration kafkaConfiguration = new();

        configuration.GetSection("KafkaConfiguration").Bind(kafkaConfiguration);

        return kafkaConfiguration;
    }
}