using System.Collections.Concurrent;
using System.Text;
using System.Text.Json.Nodes;
using Meshmakers.Octo.Common.DistributionEventHub.Configuration;
using Meshmakers.Octo.Common.DistributionEventHub.Messaging;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using RabbitMQ.Client;
using RabbitMQ.Client.Exceptions;

namespace Meshmakers.Octo.Common.DistributionEventHub.Scheduling;

/// <summary>
///     Publishes ready-made envelopes on a connection of its own: the scheduling commands of a client and the scheduled
///     messages a Hangfire job sends when their time has come. One connection and one channel of the process, opened on
///     demand and opened again after a failure.
/// </summary>
internal sealed class ScheduledMessagePublisher : IDisposable, IAsyncDisposable
{
    private readonly IOptions<BrokerTransportOptions> _options;
    private readonly ILogger<ScheduledMessagePublisher> _logger;
    private readonly SemaphoreSlim _gate = new(1, 1);
    private readonly ConcurrentDictionary<string, byte> _exchanges = new();
    private IConnection? _connection;
    private IChannel? _channel;
    private bool _disposed;

    public ScheduledMessagePublisher(IOptions<BrokerTransportOptions> options, ILogger<ScheduledMessagePublisher> logger)
    {
        _options = options;
        _logger = logger;
    }

    /// <summary>Publishes <paramref name="body" /> to the durable fanout exchange <paramref name="exchange" />.</summary>
    internal async Task PublishAsync(string exchange, byte[] body, BasicProperties properties,
        CancellationToken cancellationToken)
    {
        await _gate.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            ObjectDisposedException.ThrowIf(_disposed, this);
            var channel = await EnsureChannelAsync(cancellationToken).ConfigureAwait(false);
            await EnsureExchangeAsync(exchange, cancellationToken).ConfigureAwait(false);
            await channel.BasicPublishAsync(exchange, string.Empty, false, properties, body, cancellationToken)
                .ConfigureAwait(false);
        }
        catch (Exception e) when (e is AlreadyClosedException or OperationInterruptedException)
        {
            await DropAsync().ConfigureAwait(false);
            throw;
        }
        finally
        {
            _gate.Release();
        }
    }

    /// <summary>
    ///     Sends a scheduled message: the stored body to its destination, with a new message id and the time it is sent
    ///     (what the Hangfire scheduler of MassTransit does with the serialized body).
    /// </summary>
    internal async Task SendScheduledAsync(HangfireScheduledMessageData data, CancellationToken cancellationToken)
    {
        var destination = data.DestinationAddress;
        if (string.IsNullOrWhiteSpace(destination))
        {
            throw new InvalidOperationException("A scheduled message without a destination cannot be sent.");
        }

        var exchange = ExchangeOf(destination);
        var messageId = !string.IsNullOrEmpty(data.MessageId) ? data.MessageId : Guid.NewGuid().ToString();
        var body = Encoding.UTF8.GetBytes(Rewrite(data, destination, messageId));
        var properties = new BasicProperties
        {
            ContentType = string.IsNullOrWhiteSpace(data.ContentType)
                ? MassTransitEnvelopeCodec.ContentType
                : data.ContentType,
            DeliveryMode = DeliveryModes.Persistent,
            MessageId = messageId
        };
        if (!string.IsNullOrEmpty(data.CorrelationId))
        {
            properties.CorrelationId = data.CorrelationId;
        }

        if (DateTimeOffset.TryParse(data.ExpirationTime, out var expiration))
        {
            var ttl = expiration.ToUniversalTime() - DateTimeOffset.UtcNow;
            properties.Expiration = ((long)Math.Max(1, ttl.TotalMilliseconds)).ToString();
        }

        await PublishAsync(exchange, body, properties, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>The stored envelope with the fields of this send: message id, destination and sent time.</summary>
    internal static string Rewrite(HangfireScheduledMessageData data, string destination, string messageId)
    {
        if (JsonNode.Parse(data.Body ?? "{}") is not JsonObject envelope)
        {
            throw new InvalidOperationException("The body of a scheduled message is not a message envelope.");
        }

        envelope["messageId"] = messageId;
        envelope["destinationAddress"] = destination;
        envelope["sentTime"] = DateTime.UtcNow.ToString("O");
        if (!string.IsNullOrEmpty(data.ConversationId))
        {
            envelope["conversationId"] ??= data.ConversationId;
        }

        return envelope.ToJsonString();
    }

    /// <summary>
    ///     The exchange of an address as MassTransit resolves it: <c>queue:name</c> and <c>exchange:name</c> name the
    ///     exchange (a queue has the exchange of its name), a broker URI carries it as its last path segment.
    /// </summary>
    internal static string ExchangeOf(string address)
    {
        var withoutQuery = address.Split('?', 2)[0];
        if (withoutQuery.StartsWith("queue:", StringComparison.OrdinalIgnoreCase) ||
            withoutQuery.StartsWith("exchange:", StringComparison.OrdinalIgnoreCase))
        {
            return Uri.UnescapeDataString(withoutQuery[(withoutQuery.IndexOf(':') + 1)..]);
        }

        return MassTransitEnvelopeCodec.ExchangeNameOf(withoutQuery);
    }

    private async Task EnsureExchangeAsync(string exchange, CancellationToken cancellationToken)
    {
        if (_exchanges.ContainsKey(exchange))
        {
            return;
        }

        // An exchange that exists keeps the flags it was declared with (a temporary exchange of an exclusive queue);
        // redeclaring it with other flags would close the channel. Only a missing one is declared.
        try
        {
            await using var probe = await _connection!.CreateChannelAsync(cancellationToken: cancellationToken)
                .ConfigureAwait(false);
            await probe.ExchangeDeclarePassiveAsync(exchange, cancellationToken).ConfigureAwait(false);
        }
        catch (OperationInterruptedException)
        {
            await _channel!.ExchangeDeclareAsync(exchange, ExchangeType.Fanout, true, false,
                cancellationToken: cancellationToken).ConfigureAwait(false);
        }

        _exchanges[exchange] = 0;
    }

    private async Task<IChannel> EnsureChannelAsync(CancellationToken cancellationToken)
    {
        if (_channel is { IsOpen: true } && _connection is { IsOpen: true })
        {
            return _channel;
        }

        await DropAsync().ConfigureAwait(false);
        var factory = BrokerConnectionFactory.Create(_options.Value, "octo-eventhub-scheduler");
        factory.AutomaticRecoveryEnabled = false;
        factory.TopologyRecoveryEnabled = false;
        var connection = await factory.CreateConnectionAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            _channel = await connection.CreateChannelAsync(cancellationToken: cancellationToken).ConfigureAwait(false);
            _connection = connection;
            _exchanges.Clear();
            return _channel;
        }
        catch
        {
            await connection.DisposeAsync().ConfigureAwait(false);
            throw;
        }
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
                _logger.LogDebug(e, "Closing the scheduler connection failed");
            }
        }
    }

    public void Dispose() => Task.Run(async () => await DisposeAsync().ConfigureAwait(false)).GetAwaiter().GetResult();

    public async ValueTask DisposeAsync()
    {
        if (_disposed)
        {
            return;
        }

        _disposed = true;
        await DropAsync().ConfigureAwait(false);
        _gate.Dispose();
    }
}
