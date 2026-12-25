using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;
using RabbitMQ.Client;
using Wolverine.Runtime.Serialization;

namespace Meshmakers.Octo.Common.DistributionEventHub.Messaging;

/// <summary>What a command receiver needs from the envelope of a request (what Wolverine's interop does not map).</summary>
internal sealed record IncomingEnvelope(
    string? MessageId,
    string? RequestId,
    string? ConversationId,
    string? ResponseAddress,
    string? FaultAddress,
    string? SourceAddress,
    IReadOnlyList<string> MessageTypes,
    JsonElement? Message,
    string? TraceParent = null,
    string? TraceState = null);

/// <summary>
///     Reads and writes the MassTransit envelope (<c>application/vnd.masstransit+json</c>) of requests, responses and
///     faults, so that a requester and a responder of this library and one of MassTransit 8.5.12 understand each other.
///     The message body is written with the options Wolverine's interop uses for events, so every message type has one
///     JSON shape on the wire.
/// </summary>
internal static class MassTransitEnvelopeCodec
{
    internal const string ContentType = "application/vnd.masstransit+json";
    internal const string FaultUrnPrefix = "urn:message:MassTransit:Fault";

    private static readonly JsonSerializerOptions Options = SystemTextJsonSerializer.DefaultOptions();

    /// <summary>The URN of a message type: <c>urn:message:Namespace:Type</c>.</summary>
    internal static string Urn(Type messageType) => "urn:message:" + MessageNaming.GetUrnEntityName(messageType);

    /// <summary>The URN of the fault of a request type: <c>urn:message:MassTransit:Fault[[Namespace:Type]]</c>.</summary>
    internal static string FaultUrn(Type requestType) => FaultUrnPrefix + "[[" + MessageNaming.GetUrnEntityName(requestType) + "]]";

    internal static byte[] WriteRequest(object message, string requestId, string responseAddress,
        string destinationAddress, TimeSpan? timeToLive, Guid conversationId, string? traceParent = null,
        string? traceState = null)
    {
        Dictionary<string, string>? headers = null;
        if (traceParent != null)
        {
            headers = new Dictionary<string, string> { [CommandDiagnostics.TraceParentHeader] = traceParent };
            if (!string.IsNullOrEmpty(traceState))
            {
                headers[CommandDiagnostics.TraceStateHeader] = traceState;
            }
        }

        return Serialize(new Envelope
        {
            Headers = headers,
            MessageId = Guid.NewGuid().ToString(),
            RequestId = requestId,
            ConversationId = conversationId.ToString(),
            SourceAddress = responseAddress,
            ResponseAddress = responseAddress,
            DestinationAddress = destinationAddress,
            MessageType = [Urn(message.GetType())],
            Message = message,
            ExpirationTime = timeToLive is { } ttl ? DateTime.UtcNow + ttl : null,
            SentTime = DateTime.UtcNow
        });
    }

    /// <summary>
    ///     Makes a stored or scheduled envelope one that Wolverine's MassTransit interop can read: <c>headers</c> is an
    ///     object (Wolverine's <c>MassTransitEnvelope.TransferData</c> loops over it, and <c>"headers": null</c> in the
    ///     JSON makes it <c>null</c>) and <c>sourceAddress</c> names the sender. A value that is set stays.
    /// </summary>
    internal static JsonObject Complete(JsonObject envelope, string? sourceAddress)
    {
        if (envelope["headers"] is not JsonObject)
        {
            envelope["headers"] = new JsonObject();
        }

        var hasSource = envelope["sourceAddress"] is JsonValue value && value.TryGetValue<string>(out var text) &&
                        !string.IsNullOrWhiteSpace(text);
        if (!hasSource && !string.IsNullOrWhiteSpace(sourceAddress))
        {
            envelope["sourceAddress"] = sourceAddress;
        }

        return envelope;
    }

    /// <summary>The message types an envelope of <paramref name="type" /> carries: the type, then its bases and interfaces of this world.</summary>
    internal static string[] MessageTypeUrns(Type type)
    {
        var types = new List<Type> { type };
        for (var parent = type.BaseType; parent != null && parent != typeof(object); parent = parent.BaseType)
        {
            types.Add(parent);
        }

        types.AddRange(type.GetInterfaces());
        return types
            .Where(t => !t.IsGenericType && t.Namespace is { } ns &&
                        !ns.StartsWith("System", StringComparison.Ordinal) &&
                        !ns.StartsWith("Microsoft", StringComparison.Ordinal))
            .Select(Urn).Distinct().ToArray();
    }

    /// <summary>The body of a message as an element, written with the options of the envelope.</summary>
    internal static JsonElement ToElement(object message) => JsonSerializer.SerializeToElement(message, Options);

    /// <summary>
    ///     An envelope of <paramref name="message" /> with the given message types, as MassTransit publishes or sends it
    ///     (the body of a scheduling command, the body of a scheduled message).
    /// </summary>
    internal static byte[] WriteMessage(object message, string[] messageTypes, string? messageId,
        string? destinationAddress = null, string? conversationId = null)
    {
        return Serialize(new Envelope
        {
            MessageId = messageId,
            ConversationId = conversationId,
            DestinationAddress = destinationAddress,
            MessageType = messageTypes,
            Message = message,
            SentTime = DateTime.UtcNow
        });
    }

    internal static byte[] WriteResponse(object response, string requestId, string destinationAddress,
        string? conversationId)
    {
        return Serialize(new Envelope
        {
            MessageId = Guid.NewGuid().ToString(),
            RequestId = requestId,
            ConversationId = conversationId,
            DestinationAddress = destinationAddress,
            MessageType = [Urn(response.GetType())],
            Message = response,
            SentTime = DateTime.UtcNow
        });
    }

    /// <summary>The fault of a request: the original message with the exception, as MassTransit's <c>Fault&lt;T&gt;</c>.</summary>
    internal static byte[] WriteFault(object request, Exception exception, string? requestId,
        string destinationAddress, string? conversationId, string? faultedMessageId)
    {
        var fault = new FaultBody
        {
            FaultId = Guid.NewGuid().ToString(),
            FaultedMessageId = faultedMessageId,
            Timestamp = DateTime.UtcNow,
            Exceptions = Flatten(exception),
            FaultMessageTypes = [Urn(request.GetType())],
            Message = request
        };
        return Serialize(new Envelope
        {
            MessageId = Guid.NewGuid().ToString(),
            RequestId = requestId,
            ConversationId = conversationId,
            DestinationAddress = destinationAddress,
            MessageType = [FaultUrn(request.GetType())],
            Message = fault,
            SentTime = DateTime.UtcNow
        });
    }

    private static List<ExceptionBody> Flatten(Exception exception)
    {
        // MassTransit's ExceptionInfo nests the inner exception; the client reads the messages, so a flat chain keeps them.
        var list = new List<ExceptionBody>();
        for (var current = exception; current != null; current = current.InnerException)
        {
            list.Add(new ExceptionBody
            {
                ExceptionType = current.GetType().FullName,
                Message = current.Message,
                StackTrace = current.StackTrace,
                Source = current.Source
            });
        }

        return list;
    }

    private static byte[] Serialize(Envelope envelope) => JsonSerializer.SerializeToUtf8Bytes(envelope, Options);

    /// <summary>Reads the addressing of an envelope; <c>null</c> when the body is no MassTransit envelope.</summary>
    internal static IncomingEnvelope? TryRead(ReadOnlySpan<byte> data)
    {
        try
        {
            using var document = JsonDocument.Parse(data.ToArray());
            var root = document.RootElement;
            if (root.ValueKind != JsonValueKind.Object)
            {
                return null;
            }

            var types = new List<string>();
            if (root.TryGetProperty("messageType", out var typeArray) && typeArray.ValueKind == JsonValueKind.Array)
            {
                types.AddRange(typeArray.EnumerateArray().Where(e => e.ValueKind == JsonValueKind.String)
                    .Select(e => e.GetString()!));
            }

            JsonElement? message = root.TryGetProperty("message", out var body) ? body.Clone() : null;
            string? traceParent = null;
            string? traceState = null;
            if (root.TryGetProperty("headers", out var headers) && headers.ValueKind == JsonValueKind.Object)
            {
                traceParent = Text(headers, CommandDiagnostics.TraceParentHeader);
                traceState = Text(headers, CommandDiagnostics.TraceStateHeader);
            }

            return new IncomingEnvelope(Text(root, "messageId"), Text(root, "requestId"), Text(root, "conversationId"),
                Text(root, "responseAddress"), Text(root, "faultAddress"), Text(root, "sourceAddress"), types, message,
                traceParent, traceState);
        }
        catch (JsonException)
        {
            return null;
        }
    }

    private static string? Text(JsonElement root, string name) =>
        root.TryGetProperty(name, out var value) && value.ValueKind == JsonValueKind.String ? value.GetString() : null;

    internal static object? Deserialize(JsonElement message, Type type) => message.Deserialize(type, Options);

    /// <summary>Messages of the fault of a response: one entry per exception of the chain.</summary>
    internal static IReadOnlyList<string> FaultMessages(JsonElement? message)
    {
        if (message is { ValueKind: JsonValueKind.Object } body && body.TryGetProperty("exceptions", out var list) &&
            list.ValueKind == JsonValueKind.Array)
        {
            return list.EnumerateArray().Select(e => Text(e, "message") ?? string.Empty).ToList();
        }

        return [];
    }

    /// <summary>Name of the exchange an address (<c>rabbitmq://host[:port]/[vhost/]name?...</c>) points to.</summary>
    internal static string ExchangeNameOf(string address)
    {
        var path = new Uri(address).AbsolutePath.Trim('/');
        var slash = path.LastIndexOf('/');
        return Uri.UnescapeDataString(slash < 0 ? path : path[(slash + 1)..]);
    }

    /// <summary>
    ///     The address of an exchange or queue on the broker as MassTransit writes it, so that a MassTransit responder
    ///     recognises its own host: <c>rabbitmq://host[:port]/[vhost/]name[?temporary=true]</c>.
    /// </summary>
    internal static string BuildAddress(string host, int port, string? vhost, bool ssl, string name, bool temporary)
    {
        var scheme = ssl ? "rabbitmqs" : "rabbitmq";
        var defaultPort = ssl ? 5671 : 5672;
        var hostPart = port == defaultPort || port == 0 ? host : host + ":" + port;
        var vhostPart = string.IsNullOrEmpty(vhost) || vhost == "/" ? string.Empty : Uri.EscapeDataString(vhost) + "/";
        return $"{scheme}://{hostPart}/{vhostPart}{name}{(temporary ? "?temporary=true" : string.Empty)}";
    }

    internal static BasicProperties Properties(bool persistent, TimeSpan? timeToLive, string? messageId = null)
    {
        var properties = new BasicProperties
        {
            ContentType = ContentType,
            DeliveryMode = persistent ? DeliveryModes.Persistent : DeliveryModes.Transient,
            MessageId = messageId
        };
        if (timeToLive is { } ttl)
        {
            properties.Expiration = ((long)ttl.TotalMilliseconds).ToString();
        }

        return properties;
    }

    internal static string Text(byte[] data) => Encoding.UTF8.GetString(data);

    private sealed class Envelope
    {
        public string? MessageId { get; set; }
        public string? RequestId { get; set; }
        public string? ConversationId { get; set; }
        public Dictionary<string, string>? Headers { get; set; }
        public string? SourceAddress { get; set; }
        public string? ResponseAddress { get; set; }
        public string? DestinationAddress { get; set; }
        public string[]? MessageType { get; set; }
        public object? Message { get; set; }
        public DateTime? ExpirationTime { get; set; }
        public DateTime? SentTime { get; set; }
    }

    private sealed class FaultBody
    {
        public string? FaultId { get; set; }
        public string? FaultedMessageId { get; set; }
        public DateTime Timestamp { get; set; }
        public List<ExceptionBody> Exceptions { get; set; } = [];
        public string[]? FaultMessageTypes { get; set; }
        public object? Message { get; set; }
    }

    private sealed class ExceptionBody
    {
        public string? ExceptionType { get; set; }
        public string? Message { get; set; }
        public string? StackTrace { get; set; }
        public string? Source { get; set; }
    }
}
