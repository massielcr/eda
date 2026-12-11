using System.Text.Json.Serialization;

namespace ConfluentWikiEditStreamProducer.Models
{
    public class WikiChange
    {
        [JsonPropertyName("$schema")]
        public string? Schema { get; set; }       

        [JsonPropertyName("bot")]
        public bool? Bot { get; set; }

        [JsonPropertyName("comment")]
        public string? Comment { get; set; }

        [JsonPropertyName("id")]
        public long? Id { get; set; }

        [JsonPropertyName("length")]
        public WikiChangeRange? Length { get; set; }

        [JsonPropertyName("meta")]
        public WikiChangeMeta? Meta { get; set; }

        [JsonPropertyName("minor")]
        public bool? Minor { get; set; }

        [JsonPropertyName("namespace")]
        public long? Namespace { get; set; }

        [JsonPropertyName("notify_url")]
        public string? NotifyUrl { get; set; }

        [JsonPropertyName("parsedcomment")]
        public string? ParsedComment { get; set; }

        [JsonPropertyName("patrolled")]
        public bool? Patrolled { get; set; }

        [JsonPropertyName("revision")]
        public WikiChangeRange? Revision { get; set; }

        [JsonPropertyName("server_name")]
        public string? ServerName { get; set; }

        [JsonPropertyName("server_script_path")]
        public string? ServerScriptPath { get; set; }

        [JsonPropertyName("server_url")]
        public string? ServerUrl { get; set; }

        [JsonPropertyName("timestamp")]
        public long? Timestamp { get; set; }

        [JsonPropertyName("title")]
        public string? Title { get; set; }

        [JsonPropertyName("title_url")]
        public string? TitleUrl { get; set; }

        [JsonPropertyName("type")]
        public string? Type { get; set; }

        [JsonPropertyName("user")]
        public string? User { get; set; }

        [JsonPropertyName("wiki")]
        public string? Wiki { get; set; }
    }

    public class WikiChangeRange
    {
        [JsonPropertyName("new")]
        public long? New { get; set; }

        [JsonPropertyName("old")]
        public long? Old { get; set; }
    }

    public class WikiChangeMeta
    {
        [JsonPropertyName("domain")]
        public string? Domain { get; set; }

        [JsonPropertyName("dt")]
        public string? DT { get; set; }

        [JsonPropertyName("id")]
        public string? Id { get; set; }

        [JsonPropertyName("offset")]
        public long? OffSet { get; set; }

        [JsonPropertyName("partition")]
        public int? Partition { get; set; }

        [JsonPropertyName("request_id")]
        public string? RequestId { get; set; }

        [JsonPropertyName("stream")]
        public string? Stream { get; set; }

        [JsonPropertyName("topic")]
        public string? Topic { get; set; }

        [JsonPropertyName("uri")]
        public string? Uri { get; set; }

    }
}
