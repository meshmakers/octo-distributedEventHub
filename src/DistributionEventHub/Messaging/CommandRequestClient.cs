using System.Collections.Concurrent;
using System.Diagnostics;
using Meshmakers.Octo.Common.DistributionEventHub.Configuration;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;

namespace Meshmakers.Octo.Common.DistributionEventHub.Messaging;

/// <summary>The command request exchange and how it is declared (it must match what the receiving side declares).</summary>
/// <param name="ExchangeName">Name of the exchange the request is published to.</param>
/// <param name="Durable">Durable exchange (the shared command send exchange) or the temporary one of the classic topology.</param>
internal sealed record CommandTarget(string ExchangeName, bool Durable)
{
    /// <summary>Classic exclusive command: <c>exchange:name?temporary=true</c>, not durable, auto-delete.</summary>
    public static CommandTarget Classic(string exchangeName) => new(exchangeName, false);

    /// <summary>Shared command send exchange: durable, not auto-delete, so a mandatory send is returned instead of a 404.</summary>
    public static CommandTarget Shared(string sendExchangeName) => new(sendExchangeName, true);
}

/// <summary>What the caller wants of one request.</summary>
internal sealed record CommandRequestOptions(TimeSpan Timeout, bool Mandatory = false, TimeSpan? TimeToLive = null,
    bool Persistent = true);

/// <summary>The consumer of the request faulted (the response is a MassTransit <c>Fault&lt;T&gt;</c>).</summary>
internal sealed class CommandFaultedException(string requestType, IReadOnlyList<string> messages)
    : Exception($"The {requestType} request faulted: {string.Join("; ", messages)}");

/// <summary>No response arrived within the timeout.</summary>
internal sealed class CommandTimedOutException(string requestType, TimeSpan timeout)
    : Exception($"Timeout waiting for response to {requestType} after {timeout}");

/// <summary>Sends a command request and waits for its response (the seam of the command clients, replaceable in tests).</summary>
internal interface ICommandRequestClient
{
    Task<TResponse> RequestAsync<TRequest, TResponse>(CommandTarget target, TRequest request,
        CommandRequestOptions options, CancellationToken cancellationToken)
        where TRequest : class where TResponse : class;
}

/// <summary>
///     Sends a command and waits for the response, in the MassTransit envelope: the request carries its request id and the
///     address of the reply exchange of this process, the response (or the fault) comes back on that exchange with the
///     same request id. Requests and responses of MassTransit 8.5.12 and of this library are interchangeable.
/// </summary>
internal sealed class CommandRequestClient : ICommandRequestClient, IDisposable, IAsyncDisposable
{
    private readonly IOptions<BrokerTransportOptions> _transportOptions;
    private readonly ILogger<CommandRequestClient> _logger;
    private readonly ConcurrentDictionary<string, TaskCompletionSource<IncomingEnvelope>> _pending = new();
    private readonly SemaphoreSlim _gate = new(1, 1);
    private readonly ConcurrentDictionary<string, byte> _declared = new();
    private readonly string _replyName = "octo-eventhub-reply-" + Guid.NewGuid().ToString("N");

    private IConnection? _connection;
    private IChannel? _channel;

    public CommandRequestClient(IOptions<BrokerTransportOptions> transportOptions,
        ILogger<CommandRequestClient> logger)
    {
        _transportOptions = transportOptions;
        _logger = logger;
    }

    private string ReplyAddress
    {
        get
        {
            var o = _transportOptions.Value;
            return MassTransitEnvelopeCodec.BuildAddress(o.Host, o.Port, o.VHost, o.UseSsl, _replyName, true);
        }
    }

    public async Task<TResponse> RequestAsync<TRequest, TResponse>(CommandTarget target, TRequest request,
        CommandRequestOptions options, CancellationToken cancellationToken)
        where TRequest : class where TResponse : class
    {
        var requestId = Guid.NewGuid().ToString();
        var pending = new TaskCompletionSource<IncomingEnvelope>(TaskCreationOptions.RunContinuationsAsynchronously);
        _pending[requestId] = pending;
        try
        {
            // The send span ends with the publish; the trace context of it travels in the envelope and the AMQP headers
            // (the form of MassTransit 8.5.12), so the process span of the receiver is its child.
            using (var send = CommandDiagnostics.StartSend(target.ExchangeName))
            {
                var (traceParent, traceState) = CommandDiagnostics.Context(send);
                var body = MassTransitEnvelopeCodec.WriteRequest(request, requestId, ReplyAddress,
                    MassTransitEnvelopeCodec.BuildAddress(_transportOptions.Value.Host, _transportOptions.Value.Port,
                        _transportOptions.Value.VHost, _transportOptions.Value.UseSsl, target.ExchangeName, false),
                    options.TimeToLive, Guid.NewGuid(), traceParent, traceState);
                var properties = MassTransitEnvelopeCodec.Properties(options.Persistent, options.TimeToLive);
                CommandDiagnostics.WriteAmqpHeaders(properties, traceParent, traceState);

                try
                {
                    await PublishAsync(target, body, properties, options.Mandatory, cancellationToken)
                        .ConfigureAwait(false);
                }
                catch (Exception e) when (e is not OutOfMemoryException)
                {
                    send?.SetStatus(ActivityStatusCode.Error, e.Message);
                    throw;
                }
            }

            IncomingEnvelope response;
            try
            {
                response = await pending.Task.WaitAsync(options.Timeout, cancellationToken).ConfigureAwait(false);
            }
            catch (TimeoutException)
            {
                throw new CommandTimedOutException(typeof(TRequest).Name, options.Timeout);
            }

            return Read<TRequest, TResponse>(response);
        }
        finally
        {
            _pending.TryRemove(requestId, out _);
        }
    }

    private static TResponse Read<TRequest, TResponse>(IncomingEnvelope response)
        where TRequest : class where TResponse : class
    {
        if (response.MessageTypes.Any(t => t.StartsWith(MassTransitEnvelopeCodec.FaultUrnPrefix, StringComparison.Ordinal)))
        {
            throw new CommandFaultedException(typeof(TRequest).Name,
                MassTransitEnvelopeCodec.FaultMessages(response.Message));
        }

        if (!response.MessageTypes.Contains(MassTransitEnvelopeCodec.Urn(typeof(TResponse))) ||
            response.Message is not { } message ||
            MassTransitEnvelopeCodec.Deserialize(message, typeof(TResponse)) is not TResponse result)
        {
            throw new InvalidOperationException(
                $"The response to {typeof(TRequest).Name} is not a {typeof(TResponse).Name} (message types: " +
                $"{string.Join(", ", response.MessageTypes)}).");
        }

        return result;
    }

    private async Task PublishAsync(CommandTarget target, byte[] body, BasicProperties properties, bool mandatory,
        CancellationToken cancellationToken)
    {
        await _gate.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            var channel = await EnsureChannelAsync(cancellationToken).ConfigureAwait(false);
            if (_declared.TryAdd("exchange:" + target.ExchangeName, 0))
            {
                try
                {
                    await channel.ExchangeDeclareAsync(target.ExchangeName, "fanout", target.Durable,
                        !target.Durable, cancellationToken: cancellationToken).ConfigureAwait(false);
                }
                catch
                {
                    _declared.TryRemove("exchange:" + target.ExchangeName, out _);
                    throw;
                }
            }

            await channel.BasicPublishAsync(target.ExchangeName, string.Empty, mandatory, properties, body,
                cancellationToken).ConfigureAwait(false);
        }
        catch (Exception e) when (e is RabbitMQ.Client.Exceptions.AlreadyClosedException
                                  or RabbitMQ.Client.Exceptions.OperationInterruptedException)
        {
            // The channel died (a refused declare or a lost connection): the next request opens a new one.
            await DropAsync().ConfigureAwait(false);
            throw;
        }
        finally
        {
            _gate.Release();
        }
    }

    private async Task<IChannel> EnsureChannelAsync(CancellationToken cancellationToken)
    {
        if (_channel is { IsOpen: true })
        {
            return _channel;
        }

        await DropAsync().ConfigureAwait(false);
        var factory = BrokerConnectionFactory.Create(_transportOptions.Value, "octo-eventhub-commands");
        // No background reconnect: a refused login or a broker outage must not cost a login every few seconds from here
        // (AB#11052). The next request opens a new connection, declares the reply queue again and goes on.
        factory.AutomaticRecoveryEnabled = false;
        factory.TopologyRecoveryEnabled = false;
        var connection = await factory.CreateConnectionAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            var channel = await connection.CreateChannelAsync(new CreateChannelOptions(true, true),
                cancellationToken).ConfigureAwait(false);
            await channel.ExchangeDeclareAsync(_replyName, "fanout", false, true, cancellationToken: cancellationToken)
                .ConfigureAwait(false);
            await channel.QueueDeclareAsync(_replyName, false, true, true, cancellationToken: cancellationToken)
                .ConfigureAwait(false);
            await channel.QueueBindAsync(_replyName, _replyName, string.Empty, cancellationToken: cancellationToken)
                .ConfigureAwait(false);
            var consumer = new AsyncEventingBasicConsumer(channel);
            consumer.ReceivedAsync += OnReplyAsync;
            await channel.BasicConsumeAsync(_replyName, true, consumer, cancellationToken).ConfigureAwait(false);
            _connection = connection;
            _channel = channel;
            _declared.Clear();
            return channel;
        }
        catch
        {
            await connection.DisposeAsync().ConfigureAwait(false);
            throw;
        }
    }

    private Task OnReplyAsync(object sender, BasicDeliverEventArgs args)
    {
        var envelope = MassTransitEnvelopeCodec.TryRead(args.Body.Span);
        if (envelope?.RequestId is { } requestId && _pending.TryGetValue(requestId, out var pending))
        {
            pending.TrySetResult(envelope);
        }
        else
        {
            _logger.LogDebug("A reply without a waiting request was dropped (request id {RequestId})",
                envelope?.RequestId);
        }

        return Task.CompletedTask;
    }

    private async Task DropAsync()
    {
        var connection = _connection;
        _connection = null;
        _channel = null;
        if (connection != null)
        {
            try
            {
                await connection.DisposeAsync().ConfigureAwait(false);
            }
            catch (Exception e) when (e is not OutOfMemoryException)
            {
                _logger.LogDebug(e, "Closing the command connection failed");
            }
        }
    }

    /// <summary>Synchronous disposal of a service provider (see <see cref="CommandConsumerHost" />).</summary>
    public void Dispose() => Task.Run(async () => await DisposeAsync().ConfigureAwait(false)).GetAwaiter().GetResult();

    public async ValueTask DisposeAsync()
    {
        await DropAsync().ConfigureAwait(false);
    }
}
