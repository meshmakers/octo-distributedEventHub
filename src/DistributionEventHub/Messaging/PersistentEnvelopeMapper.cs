using RabbitMQ.Client;
using Wolverine;
using Wolverine.RabbitMQ.Internal;

namespace Meshmakers.Octo.Common.DistributionEventHub.Messaging;

/// <summary>
///     Marks every message Wolverine publishes as persistent, as MassTransit did, so that an event waiting in a durable queue
///     survives a restart of the broker. Everything else is mapped by <paramref name="inner" />.
///     Wolverine's sender sets the mark only for <c>EndpointMode.Durable</c>, a mode that also turns on its outbox, and calls
///     the mapper afterwards.
/// </summary>
internal sealed class PersistentEnvelopeMapper(IRabbitMqEnvelopeMapper inner) : IRabbitMqEnvelopeMapper
{
    public void MapEnvelopeToOutgoing(Envelope envelope, IBasicProperties outgoing)
    {
        inner.MapEnvelopeToOutgoing(envelope, outgoing);
        outgoing.Persistent = true;
    }

    public void MapIncomingToEnvelope(Envelope envelope, IReadOnlyBasicProperties incoming) =>
        inner.MapIncomingToEnvelope(envelope, incoming);
}
