using ConfluentWikiEditStreamProducer.Configuration;
using ConfluentWikiEditStreamProducer.Models;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using System.Runtime.CompilerServices;
using System.Text.Json;

namespace ConfluentWikiEditStreamProducer.Services
{
    public class WikiStreamService(IOptions<WikiOptions> options, HttpClient httpClient, ILogger<WikiStreamService> logger) : IWikiStreamService
    {
        public async IAsyncEnumerable<(string uri, WikiChange change)> GetWikieditStream([EnumeratorCancellation] CancellationToken cancellationToken = default)
        {
            while (!cancellationToken.IsCancellationRequested)
            {
                Stream? response = null;
                StreamReader? reader = null;

                try
                {
                    response = await httpClient.GetStreamAsync(options.Value.Uri, cancellationToken);
                    reader = new(response);
                }
                catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
                {
                    logger.LogInformation("Stream cancelled");
                    yield break;
                }
                catch (HttpRequestException ex)
                {
                    logger.LogWarning(ex, "Network error while connecting to Wikipedia stream");
                }
                catch (Exception ex)
                {
                    logger.LogError(ex, "Unexpected error in stream processing");
                }

                try
                {
                    while (reader is not null && !cancellationToken.IsCancellationRequested)
                    {
                        (string uri, WikiChange change)? item = null;

                        try
                        {
                            var line = await reader.ReadLineAsync(cancellationToken);

                            if (line is null) { break; }

                            if (!line.StartsWith("data:", StringComparison.OrdinalIgnoreCase)) { continue; }

                            int openBraceIndex = line.IndexOf('{');
                            if (openBraceIndex < 0) { continue; }

                            string jsonData = line[openBraceIndex..];
                            WikiChange? wikiChange = JsonSerializer.Deserialize<WikiChange>(jsonData);

                            if (wikiChange is not null && wikiChange.Meta is not null && !string.IsNullOrWhiteSpace(wikiChange.Meta.Uri))
                            {
                                item = (wikiChange.Meta.Uri, wikiChange);
                            }                            
                        }
                        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
                        {
                            yield break;
                        }
                        catch (JsonException ex)
                        {
                            logger.LogWarning(ex, "Json Error");
                        }
                        catch (Exception ex)
                        {
                            logger.LogWarning(ex, "Error ocurred");
                            break;
                        }

                        if (item is not null)
                        {
                            yield return item.Value;
                        }
                    }
                }
                finally
                {
                    reader?.Dispose();
                    if (response is not null) { await response.DisposeAsync();  }
                }


                try
                {
                    await Task.Delay(TimeSpan.FromSeconds(options.Value.RetryDelay), cancellationToken);
                }
                catch (OperationCanceledException)
                {
                    yield break;
                }                
            }
        }

        private bool TryGetUri(string jsonData, out string uri)
        {
            uri = string.Empty;

            try
            {
                using JsonDocument jsonDocument = JsonDocument.Parse(jsonData);

                if (jsonDocument.RootElement.TryGetProperty("meta", out JsonElement meta) && 
                    meta.TryGetProperty("uri", out JsonElement uriElement))
                {
                    uri = uriElement.GetString() ?? "unknown";
                    return true;
                }
            }
            catch(JsonException ex)
            {
                logger.LogWarning(ex, "Json Error");
            }

            return false;
        }
    }
}
