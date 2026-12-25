using FluentAssertions;
using Meshmakers.Octo.Common.DistributionEventHub.Configuration;
using Meshmakers.Octo.Common.DistributionEventHub.IntegrationTests.Fixtures;
using Meshmakers.Octo.Common.DistributionEventHub.Scheduling;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using RabbitMQ.Client;
using Xunit;

namespace Meshmakers.Octo.Common.DistributionEventHub.IntegrationTests.Messaging;

/// <summary>
///     AB#11755: a scheduled message to a <c>queue:</c> address (or to <c>?bind=true&amp;queue=</c>) reaches a queue that
///     does not exist when the job fires. MassTransit declared the queue, its exchange and their binding before it sent;
///     an unbound exchange would drop the message without a trace (a pipeline trigger tick for an on-demand adapter that
///     has not started yet waits in its queue).
/// </summary>
[Trait("Category", "Integration")]
public class ScheduledSendToQueueTests(RabbitMqFixture rabbitMq) : IClassFixture<RabbitMqFixture>
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public async Task AScheduledMessageToAQueueThatDoesNotExistYet_WaitsInTheQueue()
    {
        // Arrange — no queue, no exchange.
        var queue = $"sched-{Guid.NewGuid():N}-pipeline-trigger";
        await using var publisher = CreatePublisher();
        await using var connection = await CreateConnectionAsync();
        await using var channel = await connection.CreateChannelAsync(cancellationToken: Ct);

        // Act
        await publisher.SendScheduledAsync(Data($"queue:{queue}"), Ct);

        // Assert — the message waits in the queue, which is durable.
        var result = await WaitForMessageAsync(channel, queue);
        result.Should().NotBeNull("the queue was declared and bound before the message was sent");
    }

    [Fact]
    public async Task AScheduledMessageToAnExchangeWithBindTrue_WaitsInTheNamedQueue()
    {
        // Arrange
        var queue = $"sched-{Guid.NewGuid():N}-bound";
        var exchange = $"sched-{Guid.NewGuid():N}-exchange";
        await using var publisher = CreatePublisher();
        await using var connection = await CreateConnectionAsync();
        await using var channel = await connection.CreateChannelAsync(cancellationToken: Ct);

        // Act
        await publisher.SendScheduledAsync(Data($"exchange:{exchange}?bind=true&queue={queue}"), Ct);

        // Assert
        var result = await WaitForMessageAsync(channel, queue);
        result.Should().NotBeNull();
    }

    [Fact]
    public async Task AScheduledMessageToAnExchangeWithoutBind_DeclaresNoQueue()
    {
        // Arrange
        var exchange = $"sched-{Guid.NewGuid():N}-plain";
        await using var publisher = CreatePublisher();
        await using var connection = await CreateConnectionAsync();

        // Act
        await publisher.SendScheduledAsync(Data($"exchange:{exchange}"), Ct);

        // Assert — the exchange exists, no queue was declared for it.
        await using var channel = await connection.CreateChannelAsync(cancellationToken: Ct);
        await channel.ExchangeDeclarePassiveAsync(exchange, Ct);
        await using var probe = await connection.CreateChannelAsync(cancellationToken: Ct);
        var act = async () => await probe.QueueDeclarePassiveAsync(exchange, Ct);
        await act.Should().ThrowAsync<RabbitMQ.Client.Exceptions.OperationInterruptedException>();
    }

    [Theory]
    [InlineData("queue:a-queue", "a-queue")]
    [InlineData("queue:a-queue?durable=true", "a-queue")]
    [InlineData("exchange:x?bind=true&queue=q1", "q1")]
    [InlineData("exchange:x?queue=q1", null)]
    [InlineData("exchange:x?bind=false&queue=q1", null)]
    [InlineData("exchange:x", null)]
    public void QueueOf_ReadsTheQueueAnAddressAsksFor(string address, string? expected)
    {
        ScheduledMessagePublisher.QueueOf(address).Should().Be(expected);
    }

    // The publisher's channel has no confirms: the message is routed a moment after the publish returns.
    private static async Task<BasicGetResult?> WaitForMessageAsync(IChannel channel, string queue)
    {
        var until = DateTime.UtcNow.AddSeconds(15);
        while (true)
        {
            var result = await channel.BasicGetAsync(queue, true, Ct);
            if (result != null)
            {
                return result;
            }

            if (DateTime.UtcNow >= until)
            {
                return null;
            }

            await Task.Delay(100, Ct);
        }
    }

    private ScheduledMessagePublisher CreatePublisher() =>
        new(Options.Create(new BrokerTransportOptions
        {
            Host = rabbitMq.Host, Port = (ushort)rabbitMq.Port, User = rabbitMq.Username, Pass = rabbitMq.Password
        }), NullLogger<ScheduledMessagePublisher>.Instance);

    private Task<IConnection> CreateConnectionAsync() =>
        new ConnectionFactory
        {
            HostName = rabbitMq.Host, Port = rabbitMq.Port, UserName = rabbitMq.Username, Password = rabbitMq.Password
        }.CreateConnectionAsync(Ct);

    private static HangfireScheduledMessageData Data(string destination) =>
        new() { DestinationAddress = destination, Body = "{\"message\":{}}" };
}
