using Meshmakers.Octo.Common.DistributionEventHub.Consumers;
using Meshmakers.Octo.Common.DistributionEventHub.Services;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;

namespace Meshmakers.Octo.Common.DistributionEventHub.Messaging;

/// <summary>Runs an <see cref="IDistributedConsumer{TMessage}" /> for a message of a Wolverine receive endpoint, in its own scope.</summary>
internal static class EventConsumerInvoker
{
    internal static async Task InvokeAsync<TConsumer, TMessage>(IServiceProvider services, TMessage message)
        where TConsumer : class, IDistributedConsumer<TMessage>
        where TMessage : class
    {
        await using var scope = services.CreateAsyncScope();
        var loggerFactory = scope.ServiceProvider.GetRequiredService<ILoggerFactory>();
        loggerFactory.CreateLogger<TConsumer>()
            .LogInformation("Received message of type '{MessageType}'", typeof(TMessage).Name);
        var consumer = scope.ServiceProvider.GetRequiredService<TConsumer>();
        var eventHub = scope.ServiceProvider.GetRequiredService<IDistributionEventHubService>();
        await consumer.ConsumeAsync(new EventDistributedContext<TMessage>(
            loggerFactory.CreateLogger<EventDistributedContext<TMessage>>(), message, eventHub)).ConfigureAwait(false);
    }
}

/// <summary>The context of an event consumer: events carry no reply address, so responding is not possible.</summary>
internal sealed class EventDistributedContext<TMessage>(
    ILogger<EventDistributedContext<TMessage>> logger,
    TMessage message,
    IDistributionEventHubService eventHub) : IDistributedContext<TMessage>
    where TMessage : class
{
    public TMessage Message => message;

    public Task RespondAsync<T>(T response) where T : class
    {
        throw new NotSupportedException(
            $"{typeof(TMessage).Name} is an event: it carries no reply address, so a consumer cannot respond to it.");
    }

    public Task PublishAsync<T>(T publishedMessage) where T : class
    {
        logger.LogInformation("{TMessage}: Publish message with {T}", typeof(TMessage), typeof(T));
        return eventHub.PublishAsync(publishedMessage);
    }
}
