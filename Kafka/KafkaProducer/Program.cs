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

        List<Movie> movies = GetMovies();

        foreach(Movie movie in movies)
        {
            await producerService.ProduceMessageAsync(kafkaConfig.TopicName, movie.Id.ToString(), movie);

            Console.WriteLine($"Published {movie.Title} successfully.");

            await Task.Delay(1000);
        }        

        Console.WriteLine("All movie events have been published.");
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

    static List<Movie> GetMovies()
    {
        return
        [
            new Movie
            {
                Id = 1,
                Title = "Fight Club",
                Director = "David Fincher",
                ReleaseYear = 1999,
                Genre = "Drama",
                Rating = 8.8
            },

            new Movie
            {
                Id = 2,
                Title = "Memento",
                Director = "Christopher Nolan",
                ReleaseYear = 2000,
                Genre = "Mystery",
                Rating = 8.4
            },

            new Movie
            {
                Id = 3,
                Title = "The Sixth Sense",
                Director = "M. Night Shyamalan",
                ReleaseYear = 1999,
                Genre = "Psychological Thriller",
                Rating = 8.2
            },

            new Movie
            {
                Id = 4,
                Title = "Eternal Sunshine of the Spotless Mind",
                Director = "Michel Gondry",
                ReleaseYear = 2004,
                Genre = "Science Fiction / Romance",
                Rating = 8.3
            },

            new Movie
            {
                Id = 5,
                Title = "Children of Heaven",
                Director = "Majid Majidi",
                ReleaseYear = 1997,
                Genre = "Drama",
                Rating = 8.2
            }
        ];
    }
}