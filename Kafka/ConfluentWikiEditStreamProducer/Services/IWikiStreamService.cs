using ConfluentWikiEditStreamProducer.Models;

namespace ConfluentWikiEditStreamProducer.Services
{
    public interface IWikiStreamService
    {
        IAsyncEnumerable<(string uri, WikiChange change)> GetWikieditStream(CancellationToken cancellationToken = default);
    }
}
