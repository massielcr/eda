namespace ConfluentWikiEditStreamProducer.Configuration
{
    public class WikiOptions
    {
        public const string SectionName = "Wiki";

        public string BaseUrl { get; set; } = string.Empty;

        public string Uri { get; set; } = string.Empty;

        public string UserAgent { get; set; } = string.Empty;

        public int RetryDelay { get; set; }
    }
}
