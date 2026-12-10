namespace ConfluentWikiEditStreamProducer.Services
{
    public interface IWikiStreamService
    {
        IAsyncEnumerable<(string uri, string jsonData)> GetWikieditStream(CancellationToken cancellationToken = default);
    }
}
