using Newtonsoft.Json;
using System.Text.Json.Serialization;

namespace ConfluentWikiEditStreamProducer.Models
{
    public class WikiChange
    {
        [JsonProperty("$schema")]
        [JsonPropertyName("$schema")]
        public string? Schema { get; set; }

        [JsonProperty("bot")]
        [JsonPropertyName("bot")]
        public bool? Bot { get; set; }

        [JsonProperty("comment")]
        [JsonPropertyName("comment")]
        public string? Comment { get; set; }

        [JsonProperty("id")]
        [JsonPropertyName("id")]
        public long? Id { get; set; }

        [JsonProperty("length")]
        [JsonPropertyName("length")]
        public WikiChangeRange? Length { get; set; }

        [JsonProperty("meta")]
        [JsonPropertyName("meta")]
        public WikiChangeMeta? Meta { get; set; }

        [JsonProperty("minor")]
        [JsonPropertyName("minor")]
        public bool? Minor { get; set; }

        [JsonProperty("namespace")]
        [JsonPropertyName("namespace")]
        public long? Namespace { get; set; }

        [JsonProperty("notify_url")]
        [JsonPropertyName("notify_url")]
        public string? NotifyUrl { get; set; }

        [JsonProperty("parsedcomment")]
        [JsonPropertyName("parsedcomment")]
        public string? ParsedComment { get; set; }

        [JsonProperty("patrolled")]
        [JsonPropertyName("patrolled")]
        public bool? Patrolled { get; set; }

        [JsonProperty("revision")]
        [JsonPropertyName("revision")]
        public WikiChangeRange? Revision { get; set; }

        [JsonProperty("server_name")]
        [JsonPropertyName("server_name")]
        public string? ServerName { get; set; }

        [JsonProperty("server_script_path")]
        [JsonPropertyName("server_script_path")]
        public string? ServerScriptPath { get; set; }

        [JsonProperty("server_url")]
        [JsonPropertyName("server_url")]
        public string? ServerUrl { get; set; }

        [JsonProperty("timestamp")]
        [JsonPropertyName("timestamp")]
        public long? Timestamp { get; set; }

        [JsonProperty("title")]
        [JsonPropertyName("title")]
        public string? Title { get; set; }

        [JsonProperty("title_url")]
        [JsonPropertyName("title_url")]
        public string? TitleUrl { get; set; }

        [JsonProperty("type")]
        [JsonPropertyName("type")]
        public string? Type { get; set; }

        [JsonProperty("user")]
        [JsonPropertyName("user")]
        public string? User { get; set; }

        [JsonProperty("wiki")]
        [JsonPropertyName("wiki")]
        public string? Wiki { get; set; }
    }

    public class WikiChangeRange
    {
        [JsonProperty("new")]
        [JsonPropertyName("new")]
        public long? New { get; set; }

        [JsonProperty("old")]
        [JsonPropertyName("old")]
        public long? Old { get; set; }
    }

    public class WikiChangeMeta
    {
        [JsonProperty("domain")]
        [JsonPropertyName("domain")]
        public string? Domain { get; set; }

        [JsonProperty("dt")]
        [JsonPropertyName("dt")]
        public string? DT { get; set; }

        [JsonProperty("id")]
        [JsonPropertyName("id")]
        public string? Id { get; set; }

        [JsonProperty("offset")]
        [JsonPropertyName("offset")]
        public long? OffSet { get; set; }

        [JsonProperty("partition")]
        [JsonPropertyName("partition")]
        public int? Partition { get; set; }

        [JsonProperty("request_id")]
        [JsonPropertyName("request_id")]
        public string? RequestId { get; set; }

        [JsonProperty("stream")]
        [JsonPropertyName("stream")]
        public string? Stream { get; set; }

        [JsonProperty("topic")]
        [JsonPropertyName("topic")]
        public string? Topic { get; set; }

        [JsonProperty("uri")]
        [JsonPropertyName("uri")]
        public string? Uri { get; set; }
    }
}
