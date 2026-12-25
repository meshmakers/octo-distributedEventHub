using FluentAssertions;
using Meshmakers.Octo.Common.DistributionEventHub.Consumers;
using Meshmakers.Octo.Common.DistributionEventHub.Messaging;
using Meshmakers.Octo.Common.DistributionEventHub.Services;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Moq;
using Xunit;

namespace Meshmakers.Octo.Common.DistributionEventHub.UnitTests.Consumers;

[Trait("Category", "Unit")]
public class DistributedConsumerTests
{
    private static readonly CommandDeliveryInfo Delivery = new(false, 0, 0, null);

    private static (CommandEndpointHandler Handler, ServiceProvider Services) CreateHandler<TConsumer>(
        TConsumer consumer, Mock<ILogger>? logger = null)
        where TConsumer : class, IDistributedConsumer<TestEvent>
    {
        var services = new ServiceCollection();
        services.AddSingleton(consumer);
        services.AddSingleton(Mock.Of<IDistributionEventHubService>());
        var loggerFactory = new Mock<ILoggerFactory>();
        loggerFactory.Setup(f => f.CreateLogger(It.IsAny<string>())).Returns((logger ?? new Mock<ILogger>()).Object);
        services.AddSingleton(loggerFactory.Object);
        var provider = services.BuildServiceProvider();
        var registry = new CommandEndpointRegistry { Services = provider };
        return (CommandEndpointSpecs.Consumer<TConsumer, TestEvent>(registry), provider);
    }

    [Fact]
    public async Task Handler_DelegatesToUserConsumer()
    {
        var consumerMock = new Mock<TestConsumer>();
        var (handler, provider) = CreateHandler(consumerMock.Object);
        await using var _ = provider;
        var testEvent = new TestEvent { Id = "123" };

        await handler(testEvent, Delivery, _ => Task.CompletedTask, CancellationToken.None);

        consumerMock.Verify(
            c => c.ConsumeAsync(It.Is<IDistributedContext<TestEvent>>(ctx => ctx.Message == testEvent)),
            Times.Once);
    }

    [Fact]
    public async Task Handler_CreatesDistributedContextWithCorrectMessageAndRespondHandler()
    {
        IDistributedContext<TestEvent>? capturedContext = null;
        var consumer = new CapturingConsumer(ctx => capturedContext = ctx);
        var (handler, provider) = CreateHandler(consumer);
        await using var _ = provider;
        var testEvent = new TestEvent { Id = "event-456" };
        var responses = new List<object>();

        await handler(testEvent, Delivery, r =>
        {
            responses.Add(r);
            return Task.CompletedTask;
        }, CancellationToken.None);
        await capturedContext!.RespondAsync(new TestEvent { Id = "answer" });

        capturedContext.Message.Should().Be(testEvent);
        responses.Should().ContainSingle().Which.Should().Be(new TestEvent { Id = "answer" });
    }

    [Fact]
    public async Task Handler_LogsMessageType()
    {
        var logger = new Mock<ILogger>();
        var (handler, provider) = CreateHandler(new Mock<TestConsumer>().Object, logger);
        await using var _ = provider;

        await handler(new TestEvent { Id = "123" }, Delivery, _ => Task.CompletedTask, CancellationToken.None);

        logger.Verify(
            x => x.Log(
                LogLevel.Information,
                It.IsAny<EventId>(),
                It.Is<It.IsAnyType>((state, _) => $"{state}".Contains(nameof(TestEvent))),
                It.IsAny<Exception>(),
                It.IsAny<Func<It.IsAnyType, Exception?, string>>()),
            Times.Once);
    }

    [Fact]
    public async Task Handler_PropagatesTheExceptionOfTheConsumer()
    {
        var consumerMock = new Mock<TestConsumer>();
        consumerMock.Setup(c => c.ConsumeAsync(It.IsAny<IDistributedContext<TestEvent>>()))
            .ThrowsAsync(new InvalidOperationException("boom"));
        var (handler, provider) = CreateHandler(consumerMock.Object);
        await using var _ = provider;

        var act = () => handler(new TestEvent { Id = "1" }, Delivery, _ => Task.CompletedTask, CancellationToken.None);

        await act.Should().ThrowAsync<InvalidOperationException>().WithMessage("boom");
    }
}

public record TestEvent
{
    public string Id { get; init; } = null!;
}

public class TestConsumer : IDistributedConsumer<TestEvent>
{
    public virtual Task ConsumeAsync(IDistributedContext<TestEvent> context)
    {
        return Task.CompletedTask;
    }
}

public class CapturingConsumer : IDistributedConsumer<TestEvent>
{
    private readonly Action<IDistributedContext<TestEvent>> _captureAction;

    public CapturingConsumer(Action<IDistributedContext<TestEvent>> captureAction)
    {
        _captureAction = captureAction;
    }

    public Task ConsumeAsync(IDistributedContext<TestEvent> context)
    {
        _captureAction(context);
        return Task.CompletedTask;
    }
}
