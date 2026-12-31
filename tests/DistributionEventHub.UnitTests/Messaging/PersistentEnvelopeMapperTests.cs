using FluentAssertions;
using Meshmakers.Octo.Common.DistributionEventHub.Messaging;
using Moq;
using RabbitMQ.Client;
using Wolverine;
using Wolverine.RabbitMQ.Internal;
using Xunit;

namespace Meshmakers.Octo.Common.DistributionEventHub.UnitTests.Messaging;

[Trait("Category", "Unit")]
public class PersistentEnvelopeMapperTests
{
    [Fact]
    public void Outgoing_IsMappedByTheInnerMapper_AndPersistentWhateverItSets()
    {
        var envelope = new Envelope();
        // As the sender of Wolverine prepares it for an inline endpoint.
        var outgoing = new BasicProperties { Persistent = false };
        var inner = new Mock<IRabbitMqEnvelopeMapper>(MockBehavior.Strict);
        inner.Setup(m => m.MapEnvelopeToOutgoing(envelope, outgoing))
            .Callback<Envelope, IBasicProperties>((_, properties) =>
            {
                properties.MessageId = "id";
                properties.Persistent = false;
            });

        new PersistentEnvelopeMapper(inner.Object).MapEnvelopeToOutgoing(envelope, outgoing);

        outgoing.MessageId.Should().Be("id");
        outgoing.DeliveryMode.Should().Be(DeliveryModes.Persistent);
    }

    [Fact]
    public void Incoming_IsMappedByTheInnerMapper()
    {
        var envelope = new Envelope();
        var incoming = new BasicProperties();
        var inner = new Mock<IRabbitMqEnvelopeMapper>(MockBehavior.Strict);
        inner.Setup(m => m.MapIncomingToEnvelope(envelope, incoming));

        new PersistentEnvelopeMapper(inner.Object).MapIncomingToEnvelope(envelope, incoming);

        inner.VerifyAll();
    }
}
