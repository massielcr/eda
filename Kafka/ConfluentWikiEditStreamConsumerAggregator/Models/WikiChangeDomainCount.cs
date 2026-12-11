using Newtonsoft.Json;

namespace ConfluentWikiEditStreamConsumer.Models
{
    public class WikiChangeDomainCount
    {
        [JsonProperty("window_start")]
        public long WindowStart { get; set; }

        [JsonProperty("window_end")]
        public long WindowEnd { get; set; }

        [JsonProperty("domains")]
        public List<DomainCountItem> Domains { get; set; } = [];


        [JsonIgnore]
        public DateTime WindowStartUtc => DateTimeOffset.FromUnixTimeMilliseconds(WindowStart).UtcDateTime;
        [JsonIgnore]
        public DateTime WindowEndUtc => DateTimeOffset.FromUnixTimeMilliseconds(WindowEnd).UtcDateTime;
    }

    public class DomainCountItem
    {
        [JsonProperty("domain")]
        public string Domain { get; set; } = string.Empty;

        [JsonProperty("domain_count")]
        public long DomainCount { get; set; }
    }
}
