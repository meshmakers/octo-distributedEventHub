using FluentAssertions;
using MassTransit;
using Meshmakers.Octo.Common.DistributionEventHub.Messaging;
using Meshmakers.Octo.Common.DistributionEventHub.Services;
using Moq;
using Xunit;

namespace Meshmakers.Octo.Common.DistributionEventHub.UnitTests.Services;

/// <summary>Publishing and sending of events: the exchange names, the prefix and the routing key the event host gets.</summary>
public class DistributionEventHubServiceTests
{
    private readonly Mock<IEventMessaging> _eventsMock = new();
    private readonly DistributionEventHubService _sut;

    private (string Exchange, string Type, string? RoutingKey, object Message, CancellationToken Token)? _sent;

    public DistributionEventHubServiceTests()
    {
        var serviceAddressMock = new Mock<IBroadcastServiceAddress>();
        serviceAddressMock.Setup(s => s.InstancePrefix).Returns("test");
        _eventsMock
            .Setup(e => e.SendToExchangeAsync(It.IsAny<string>(), It.IsAny<string>(), It.IsAny<string?>(),
                It.IsAny<object>(), It.IsAny<CancellationToken>()))
            .Callback<string, string, string?, object, CancellationToken>((exchange, type, key, message, token) =>
                _sent = (exchange, type, key, message, token))
            .Returns(Task.CompletedTask);
        _eventsMock
            .Setup(e => e.SendToQueueAsync(It.IsAny<string>(), It.IsAny<object>(), It.IsAny<CancellationToken>()))
            .Callback<string, object, CancellationToken>((queue, message, token) =>
                _sent = (queue, "queue", null, message, token))
            .Returns(Task.CompletedTask);

        _sut = new DistributionEventHubService(new Meshmakers.Octo.Common.DistributionEventHub.Scheduling.ScheduledMessagePublisher(Microsoft.Extensions.Options.Options.Create(new Meshmakers.Octo.Common.DistributionEventHub.Configuration.BrokerTransportOptions()), Microsoft.Extensions.Logging.Abstractions.NullLogger<Meshmakers.Octo.Common.DistributionEventHub.Scheduling.ScheduledMessagePublisher>.Instance), serviceAddressMock.Object,
            _eventsMock.Object, new Mock<Meshmakers.Octo.Common.DistributionEventHub.Messaging.ICommandRequestClient>().Object);
    }

    [Fact]
    public async Task PublishAsync_SendsToTheFanoutExchangeOfTheMessageType()
    {
        var message = new TestMessage { Data = "test" };

        await _sut.PublishAsync(message);

        _sent.Should().NotBeNull();
        _sent!.Value.Exchange.Should().Be("test-" + typeof(TestMessage).Namespace + ":TestMessage");
        _sent.Value.Type.Should().Be("fanout");
        _sent.Value.RoutingKey.Should().BeNull();
        _sent.Value.Message.Should().BeSameAs(message);
    }

    [Fact]
    public async Task SendAsync_AppliesInstancePrefixToAddress()
    {
        await _sut.SendAsync(new Uri("queue:my-queue"), new TestMessage { Data = "test" });

        _sent!.Value.Exchange.Should().Be("test-my-queue");
        _sent.Value.Type.Should().Be("queue", "a queue address is sent to the queue of that name");
    }

    [Fact]
    public async Task SendAsync_SendsMessage()
    {
        var message = new TestMessage { Data = "test" };

        await _sut.SendAsync(new Uri("queue:my-queue"), message);

        _sent!.Value.Message.Should().BeSameAs(message);
    }

    [Fact]
    public async Task SendAsync_WithCancellationToken_PassesTokenOn()
    {
        using var cts = new CancellationTokenSource();

        await _sut.SendAsync(new Uri("queue:my-queue"), new TestMessage { Data = "test" }, cts.Token);

        _sent!.Value.Token.Should().Be(cts.Token);
    }

    [Fact]
    public async Task SendAsync_WithExchangeAddress_AppliesPrefixCorrectly()
    {
        await _sut.SendAsync(new Uri("exchange:my-exchange?temporary=true"), new TestMessage { Data = "test" });

        _sent!.Value.Exchange.Should().StartWith("test-my-exchange");
    }

    [Fact]
    public async Task SendAsync_WithQueueUri_AppliesCorrectPrefix()
    {
        await _sut.SendAsync(new Uri("queue:processor-queue"), new TestMessage { Data = "test" });

        _sent!.Value.Exchange.Should().Be("test-processor-queue");
    }

    [Fact]
    public async Task SendAsync_ReturnsCompletedTask()
    {
        var result = await _sut.SendAsync(new Uri("queue:my-queue"), new TestMessage { Data = "test" });

        result.Should().NotBeNull();
        result.IsCompletedSuccessfully.Should().BeTrue();
    }

    [Fact]
    public async Task SendToExchangeAsync_AppliesInstancePrefixToExchangeName()
    {
        await _sut.SendToExchangeAsync("my-exchange", "routing.key", new TestMessage { Data = "test" });

        _sent!.Value.Exchange.Should().Be("test-my-exchange");
        _sent.Value.Type.Should().Be("topic");
    }

    [Fact]
    public async Task SendToExchangeAsync_SetsRoutingKey()
    {
        await _sut.SendToExchangeAsync("my-exchange", "tenant.events", new TestMessage { Data = "test" });

        _sent!.Value.RoutingKey.Should().Be("tenant.events");
    }

    [Fact]
    public async Task SendToExchangeAsync_AwaitsTheSendOperation()
    {
        var sendCompleted = false;
        _eventsMock
            .Setup(e => e.SendToExchangeAsync(It.IsAny<string>(), It.IsAny<string>(), It.IsAny<string?>(),
                It.IsAny<object>(), It.IsAny<CancellationToken>()))
            .Returns(async () =>
            {
                await Task.Delay(10);
                sendCompleted = true;
            });

        await _sut.SendToExchangeAsync("my-exchange", "key", new TestMessage { Data = "test" });

        sendCompleted.Should().BeTrue();
    }
}

public record TestMessage
{
    public string Data { get; init; } = null!;
}
