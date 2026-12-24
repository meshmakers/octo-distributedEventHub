using System.Text.Json;
using Wolverine.Util;

namespace Meshmakers.Octo.Common.DistributionEventHub.Messaging;

/// <summary>
///     Names the message type of a MassTransit envelope. The type is in the envelope's <c>messageType</c> list
///     (<c>urn:message:Namespace:Name</c>), not in a header, so a queue that receives several message types (one
///     MassTransit receive endpoint with several consumers) needs it read from the body; Wolverine alone would give every
///     message the default type of the queue.
/// </summary>
internal sealed class MassTransitMessageTypeReader
{
    private readonly Dictionary<string, string> _wolverineNamesByUrn;

    public MassTransitMessageTypeReader(IEnumerable<Type> messageTypes)
    {
        _wolverineNamesByUrn = messageTypes.ToDictionary(t => "urn:message:" + MessageNaming.GetEntityName(t),
            t => t.ToMessageTypeName(), StringComparer.Ordinal);
    }

    /// <summary>The Wolverine message type name of the envelope in <paramref name="data" />; <c>null</c> when none matches.</summary>
    public string? Read(ReadOnlySpan<byte> data)
    {
        try
        {
            var reader = new Utf8JsonReader(data);
            if (!reader.Read() || reader.TokenType != JsonTokenType.StartObject)
            {
                return null;
            }

            while (reader.Read() && reader.TokenType == JsonTokenType.PropertyName)
            {
                var isMessageType = reader.ValueTextEquals("messageType"u8);
                reader.Read();
                if (!isMessageType)
                {
                    reader.Skip();
                    continue;
                }

                if (reader.TokenType != JsonTokenType.StartArray)
                {
                    return null;
                }

                while (reader.Read() && reader.TokenType == JsonTokenType.String)
                {
                    if (reader.GetString() is { } urn && _wolverineNamesByUrn.TryGetValue(urn, out var name))
                    {
                        return name;
                    }
                }

                return null;
            }
        }
        catch (JsonException)
        {
            // not a MassTransit envelope: the default type of the queue applies
        }

        return null;
    }
}
