using System.Text;
using System.Text.Json;
using Wolverine;
using RabbitMQ.Client;

namespace WolverineSpike;

/// <summary>
///     Custom code a Wolverine consumer needs to answer a MassTransit request client: Wolverine's MassTransit interop
///     does not map requestId/responseAddress (MassTransitEnvelope declares them but never assigns), and the reply it
///     sends is a native Wolverine message, not an MT envelope. Spike workaround: MapTenantIdFrom carries
///     "requestId|responseAddress" into Envelope.TenantId, the handler writes the MT reply envelope itself.
/// </summary>
public static class MtReply
{
    public static string Carry(string? requestId, string? responseAddress) => $"{requestId}|{responseAddress}";

    public static async Task RespondAsync(Envelope incoming, string responseUrn, object response)
    {
        var parts = (incoming.TenantId ?? "").Split('|', 2);
        var requestId = parts[0];
        var address = new Uri(parts[1]);
        var exchange = address.AbsolutePath.TrimStart('/');
        var body = JsonSerializer.Serialize(new
        {
            messageId = Guid.NewGuid().ToString(),
            requestId,
            conversationId = incoming.ConversationId.ToString(),
            destinationAddress = parts[1],
            messageType = new[] { responseUrn },
            message = response,
            sentTime = DateTime.UtcNow
        }, new JsonSerializerOptions { PropertyNamingPolicy = JsonNamingPolicy.CamelCase });
        await using var conn = await Broker.ConnectAsync();
        await using var ch = await conn.CreateChannelAsync();
        await ch.BasicPublishAsync(exchange, "", false,
            new BasicProperties { ContentType = "application/vnd.masstransit+json", DeliveryMode = DeliveryModes.Persistent },
            Encoding.UTF8.GetBytes(body));
    }
}
