using System.Collections.Concurrent;
using System.Text;
using System.Text.Json.Nodes;
using Meshmakers.Octo.Common.DistributionEventHub.Configuration;
using Meshmakers.Octo.Common.DistributionEventHub.Messaging;
using Meshmakers.Octo.Common.DistributionEventHub.Services;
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
    private readonly ConcurrentDictionary<string, byte> _boundQueues = new();
    private IConnection? _connection;
    private IChannel? _channel;
    private bool _disposed;

    private readonly IBroadcastServiceAddress? _serviceAddress;

    public ScheduledMessagePublisher(IOptions<BrokerTransportOptions> options, ILogger<ScheduledMessagePublisher> logger,
        IBroadcastServiceAddress? serviceAddress = null)
    {
        _options = options;
        _logger = logger;
        _serviceAddress = serviceAddress;
    }

    /// <summary>
    ///     Publishes <paramref name="body" /> to the durable fanout exchange <paramref name="exchange" />. With a
    ///     <paramref name="queue" /> the queue and its binding to the exchange are declared first, so a message that is
    ///     sent before any consumer exists waits in the queue (what MassTransit's <c>queue:</c> address did).
    /// </summary>
    internal async Task PublishAsync(string exchange, byte[] body, BasicProperties properties,
        CancellationToken cancellationToken, string? queue = null)
    {
        await _gate.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            ObjectDisposedException.ThrowIf(_disposed, this);
            var channel = await EnsureChannelAsync(cancellationToken).ConfigureAwait(false);
            await EnsureExchangeAsync(exchange, cancellationToken).ConfigureAwait(false);
            if (queue != null)
            {
                await EnsureQueueBoundAsync(queue, exchange, cancellationToken).ConfigureAwait(false);
            }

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
        var queue = QueueOf(destination);
        var messageId = !string.IsNullOrEmpty(data.MessageId) ? data.MessageId : Guid.NewGuid().ToString();
        var schedulerAddress = SchedulingNames.SchedulerAddress(_options.Value, _serviceAddress?.InstancePrefix ?? string.Empty);
        var body = Encoding.UTF8.GetBytes(Rewrite(data, destination, messageId, schedulerAddress));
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

        await PublishAsync(exchange, body, properties, cancellationToken, queue).ConfigureAwait(false);
    }

    /// <summary>
    ///     The stored envelope with the fields of this send: message id, destination and sent time. The envelope is made
    ///     complete for Wolverine's interop (<see cref="MassTransitEnvelopeCodec.Complete" />), also when the job was
    ///     stored with <c>"headers": null</c> and <c>"sourceAddress": null</c>: the source is the stored one, else the
    ///     scheduler's endpoint.
    /// </summary>
    internal static string Rewrite(HangfireScheduledMessageData data, string destination, string messageId,
        string? schedulerAddress = null)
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

        MassTransitEnvelopeCodec.Complete(envelope,
            !string.IsNullOrWhiteSpace(data.SourceAddress) ? data.SourceAddress : schedulerAddress);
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

    /// <summary>
    ///     The queue an address asks to exist: <c>queue:name</c>, or <c>exchange:name?bind=true&amp;queue=q</c> (MassTransit
    ///     declares the queue and binds it to the exchange before it sends). <c>null</c> for an address that only names an
    ///     exchange.
    /// </summary>
    internal static string? QueueOf(string address)
    {
        var parts = address.Split('?', 2);
        if (parts[0].StartsWith("queue:", StringComparison.OrdinalIgnoreCase))
        {
            return Uri.UnescapeDataString(parts[0][(parts[0].IndexOf(':') + 1)..]);
        }

        if (parts.Length != 2)
        {
            return null;
        }

        string? queue = null;
        var bind = false;
        foreach (var pair in parts[1].Split('&', StringSplitOptions.RemoveEmptyEntries))
        {
            var keyValue = pair.Split('=', 2);
            var value = keyValue.Length == 2 ? Uri.UnescapeDataString(keyValue[1]) : string.Empty;
            if (keyValue[0].Equals("bind", StringComparison.OrdinalIgnoreCase))
            {
                bind = value.Equals("true", StringComparison.OrdinalIgnoreCase);
            }
            else if (keyValue[0].Equals("queue", StringComparison.OrdinalIgnoreCase))
            {
                queue = value;
            }
        }

        return bind && !string.IsNullOrWhiteSpace(queue) ? queue : null;
    }

    // A queue that exists keeps the flags it was declared with (declaring it again with other flags closes the channel);
    // only a missing one is declared, durable like the queue MassTransit declared for a queue: address. A queue that an
    // exclusive consumer of another connection holds answers 405: it is theirs, nothing is declared or bound here.
    private async Task EnsureQueueBoundAsync(string queue, string exchange, CancellationToken cancellationToken)
    {
        var key = queue + "\n" + exchange;
        if (_boundQueues.ContainsKey(key))
        {
            return;
        }

        var exists = true;
        try
        {
            await using var probe = await _connection!.CreateChannelAsync(cancellationToken: cancellationToken)
                .ConfigureAwait(false);
            await probe.QueueDeclarePassiveAsync(queue, cancellationToken).ConfigureAwait(false);
        }
        catch (OperationInterruptedException e)
        {
            exists = e.ShutdownReason?.ReplyCode == 405;
        }

        await using var channel = await _connection!.CreateChannelAsync(cancellationToken: cancellationToken)
            .ConfigureAwait(false);
        if (!exists)
        {
            await channel.QueueDeclareAsync(queue, true, false, false, cancellationToken: cancellationToken)
                .ConfigureAwait(false);
        }

        try
        {
            await channel.QueueBindAsync(queue, exchange, string.Empty, cancellationToken: cancellationToken)
                .ConfigureAwait(false);
        }
        catch (OperationInterruptedException e) when (e.ShutdownReason?.ReplyCode == 405)
        {
            _logger.LogDebug("Queue '{Queue}' is held by an exclusive consumer; its binding is not changed", queue);
        }

        _boundQueues[key] = 0;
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
            _boundQueues.Clear();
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
