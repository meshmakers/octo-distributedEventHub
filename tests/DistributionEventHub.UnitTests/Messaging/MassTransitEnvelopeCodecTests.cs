using System.Text;
using FluentAssertions;
using Meshmakers.Octo.Common.DistributionEventHub.Messaging;
using Xunit;

namespace Meshmakers.Octo.Common.DistributionEventHub.UnitTests.Messaging;

[Trait("Category", "Unit")]
public class MassTransitEnvelopeCodecTests
{
    public record Ping(string TenantId, int Count);

    public record Pong(string Echo);

    [Fact]
    public void Request_CarriesRequestIdResponseAddressAndUrn()
    {
        var conversation = Guid.NewGuid();
        var bytes = MassTransitEnvelopeCodec.WriteRequest(new Ping("t1", 3), "req-1",
            "rabbitmq://host/reply?temporary=true", "rabbitmq://host/cmd", TimeSpan.FromSeconds(30), conversation);

        var read = MassTransitEnvelopeCodec.TryRead(bytes);

        read.Should().NotBeNull();
        read!.RequestId.Should().Be("req-1");
        read.ResponseAddress.Should().Be("rabbitmq://host/reply?temporary=true");
        read.ConversationId.Should().Be(conversation.ToString());
        read.MessageTypes.Should().ContainSingle()
            .Which.Should().Be("urn:message:" + typeof(Ping).Namespace + ":MassTransitEnvelopeCodecTests+Ping");
        MassTransitEnvelopeCodec.Deserialize(read.Message!.Value, typeof(Ping)).Should().Be(new Ping("t1", 3));
    }

    [Fact]
    public void Request_BodyIsCamelCaseJson()
    {
        var text = Encoding.UTF8.GetString(MassTransitEnvelopeCodec.WriteRequest(new Ping("t1", 3), "r", "a", "b", null,
            Guid.NewGuid()));

        text.Should().Contain("\"requestId\":\"r\"").And.Contain("\"message\":{\"tenantId\":\"t1\",\"count\":3}");
    }

    [Fact]
    public void Response_KeepsTheRequestId()
    {
        var bytes = MassTransitEnvelopeCodec.WriteResponse(new Pong("x"), "req-9", "rabbitmq://host/reply", "conv");

        var read = MassTransitEnvelopeCodec.TryRead(bytes)!;

        read.RequestId.Should().Be("req-9");
        MassTransitEnvelopeCodec.Deserialize(read.Message!.Value, typeof(Pong)).Should().Be(new Pong("x"));
    }

    [Fact]
    public void Fault_IsNamedLikeMassTransitsFaultOfTheRequestAndCarriesTheMessages()
    {
        var bytes = MassTransitEnvelopeCodec.WriteFault(new Ping("t1", 3),
            new InvalidOperationException("outer", new ArgumentException("inner")), "req-2", "rabbitmq://host/reply",
            "conv", "msg");

        var read = MassTransitEnvelopeCodec.TryRead(bytes)!;

        read.MessageTypes.Should().ContainSingle().Which.Should()
            .Be("urn:message:MassTransit:Fault[[" + typeof(Ping).Namespace + ":MassTransitEnvelopeCodecTests+Ping]]");
        read.RequestId.Should().Be("req-2");
        MassTransitEnvelopeCodec.FaultMessages(read.Message).Should().Equal("outer", "inner");
    }

    [Theory]
    [InlineData("host", 5672, "/", false, "rabbitmq://host/reply?temporary=true")]
    [InlineData("host", 5673, "/", false, "rabbitmq://host:5673/reply?temporary=true")]
    [InlineData("host", 5672, "octo", false, "rabbitmq://host/octo/reply?temporary=true")]
    [InlineData("host", 5671, "/", true, "rabbitmqs://host/reply?temporary=true")]
    public void Address_IsWrittenAsMassTransitWritesIt(string host, int port, string vhost, bool ssl, string expected)
    {
        MassTransitEnvelopeCodec.BuildAddress(host, port, vhost, ssl, "reply", true).Should().Be(expected);
    }

    [Theory]
    [InlineData("rabbitmq://host/reply?temporary=true", "reply")]
    [InlineData("rabbitmq://host:5673/octo/reply-1?temporary=true", "reply-1")]
    public void ExchangeName_IsTheLastPathSegment(string address, string expected)
    {
        MassTransitEnvelopeCodec.ExchangeNameOf(address).Should().Be(expected);
    }

    [Fact]
    public void NoEnvelope_ReadsAsNull()
    {
        MassTransitEnvelopeCodec.TryRead("not json"u8).Should().BeNull();
    }
}
