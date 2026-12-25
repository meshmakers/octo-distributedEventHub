using Meshmakers.Octo.Common.DistributionEventHub.Messaging;
using Microsoft.Extensions.Logging;

namespace Meshmakers.Octo.Common.DistributionEventHub.Services;

/// <summary>
///     Implements the <see cref="ICommandClient{TRequest}" /> interface.
/// </summary>
/// <typeparam name="TRequest"></typeparam>
internal class CommandClient<TRequest> : ICommandClient<TRequest> where TRequest : class
{
    private readonly ICommandRequestClient _requestClient;
    private readonly ILogger<CommandClient<TRequest>> _logger;
    private readonly string _exchangeName;

    /// <summary>
    ///     Configures the request client
    /// </summary>
    /// <param name="requestClient"></param>
    /// <param name="logger"></param>
    /// <param name="exchangeName">The prefixed command exchange</param>
    public CommandClient(ICommandRequestClient requestClient, ILogger<CommandClient<TRequest>> logger,
        string exchangeName)
    {
        _requestClient = requestClient;
        _logger = logger;
        _exchangeName = exchangeName;
    }

    public async Task<TResponse> GetResponse<TResponse>(TRequest message, CancellationToken cancellationToken = default,
        TimeSpan? timeout = default) where TResponse : class
    {
        var requestTimeout = timeout ?? CommandDefaults.RequestTimeout;
        try
        {
            return await _requestClient.RequestAsync<TRequest, TResponse>(CommandTarget.Classic(_exchangeName), message,
                new CommandRequestOptions(requestTimeout), cancellationToken).ConfigureAwait(false);
        }
        catch (CommandTimedOutException e)
        {
            throw DistributionTimeoutException.Create(typeof(TRequest).Name, requestTimeout, e);
        }
        catch (Exception e)
        {
            throw DistributedOperationFailedException.CreateCommandFailed(typeof(TRequest).Name, e);
        }
    }

    public async Task<TResponse> GetResponseWithRetry<TResponse>(TRequest message, int retryCount = 5,
        TimeSpan? retryWaitTime = null, CancellationToken cancellationToken = default,
        TimeSpan? timeout = default) where TResponse : class
    {
        for (int i = 0; i < retryCount; i++)
        {
            try
            {
                return await GetResponse<TResponse>(message, cancellationToken, timeout).ConfigureAwait(false);
            }
            catch (DistributionTimeoutException)
            {
                _logger.LogWarning("Request timeout for {RequestType}. Retrying {Retry} of {RetryCount} times",
                    typeof(TRequest).Name, i, retryCount);
            }
        }

        throw new DistributedOperationFailedException(
            $"Request {typeof(TRequest).Name} failed after {retryCount} retries");
    }
}