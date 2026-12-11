using System.Text.Json.Serialization;

namespace ConfluentWikiEditStreamConsumer.Models
{
    public class WikiChangeDomainCount
    {
        [JsonPropertyName("count")]
        public int Count { get; set; }
    }
}
