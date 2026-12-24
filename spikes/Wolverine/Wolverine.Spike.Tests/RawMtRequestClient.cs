using System.Collections.Concurrent;
using System.Text;
using System.Text.Json;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;

namespace WolverineSpike;

/// <summary>
///     Custom request client for the Wolverine -> MassTransit direction: Wolverine's MassTransit interop writes no
///     requestId/responseAddress and has no mandatory-publish switch, so the request half is plain RabbitMQ.Client.
///     This is what a Wolverine-based ICommandClient would have to contain (spike size: about 80 lines).
/// </summary>
public sealed class RawMtRequestClient : IAsyncDisposable
{
    private readonly IConnection _connection;
    private readonly IChannel _channel;
    private readonly string _replyExchange = "wspike-reply-" + Guid.NewGuid().ToString("N")[..10];
    private readonly ConcurrentDictionary<string, TaskCompletionSource<JsonElement>> _pending = new();
    private bool _returned;

    private RawMtRequestClient(IConnection c, IChannel ch)
    {
        _connection = c;
        _channel = ch;
    }

    public static async Task<RawMtRequestClient> CreateAsync()
    {
        var c = await Broker.ConnectAsync();
        var ch = await c.CreateChannelAsync(new CreateChannelOptions(true, true));
        var self = new RawMtRequestClient(c, ch);
        await ch.ExchangeDeclareAsync(self._replyExchange, "fanout", false, true);
        await ch.QueueDeclareAsync(self._replyExchange, false, false, true);
        await ch.QueueBindAsync(self._replyExchange, self._replyExchange, "");
        var consumer = new AsyncEventingBasicConsumer(ch);
        consumer.ReceivedAsync += (_, ea) =>
        {
            using var doc = JsonDocument.Parse(ea.Body.ToArray());
            var root = doc.RootElement.Clone();
            if (root.TryGetProperty("requestId", out var rid) && rid.GetString() is { } id &&
                self._pending.TryRemove(id, out var tcs)) tcs.TrySetResult(root);
            return Task.CompletedTask;
        };
        await ch.BasicConsumeAsync(self._replyExchange, true, consumer);
        ch.BasicReturnAsync += (_, _) =>
        {
            self._returned = true;
            return Task.CompletedTask;
        };
        return self;
    }

    public async Task<JsonElement> RequestAsync(string exchange, string requestUrn, object message,
        string acceptUrn, bool mandatory, TimeSpan timeout)
    {
        var requestId = Guid.NewGuid().ToString();
        var tcs = new TaskCompletionSource<JsonElement>(TaskCreationOptions.RunContinuationsAsynchronously);
        _pending[requestId] = tcs;
        var address = $"rabbitmq://localhost/{_replyExchange}?temporary=true";
        var body = JsonSerializer.Serialize(new
        {
            messageId = Guid.NewGuid().ToString(),
            requestId,
            conversationId = Guid.NewGuid().ToString(),
            sourceAddress = address,
            destinationAddress = $"rabbitmq://localhost/{exchange}",
            responseAddress = address,
            messageType = new[] { requestUrn },
            message,
            expirationTime = DateTime.UtcNow + timeout,
            sentTime = DateTime.UtcNow,
            headers = new Dictionary<string, object> { ["MT-Request-AcceptType"] = new[] { acceptUrn } }
        }, new JsonSerializerOptions { PropertyNamingPolicy = JsonNamingPolicy.CamelCase });
        _returned = false;
        await _channel.BasicPublishAsync(exchange, "", mandatory,
            new BasicProperties
                { ContentType = "application/vnd.masstransit+json", DeliveryMode = DeliveryModes.Persistent },
            Encoding.UTF8.GetBytes(body));
        await Task.Delay(300);
        if (_returned) throw new InvalidOperationException("NotRoutable (basic.return)");
        var done = await Task.WhenAny(tcs.Task, Task.Delay(timeout));
        if (done != tcs.Task) throw new TimeoutException();
        return tcs.Task.Result;
    }

    public async ValueTask DisposeAsync()
    {
        await _channel.DisposeAsync();
        await _connection.DisposeAsync();
    }
}
