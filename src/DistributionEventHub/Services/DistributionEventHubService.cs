using Meshmakers.Octo.Common.DistributionEventHub.Messaging;
using Meshmakers.Octo.Common.DistributionEventHub.Scheduling;

namespace Meshmakers.Octo.Common.DistributionEventHub.Services;

internal class DistributionEventHubService(ScheduledMessagePublisher scheduler, IBroadcastServiceAddress serviceAddress,
    IEventMessaging events, ICommandRequestClient commandClient)
    : IDistributionEventHubService
{
    public async Task ScheduleRecurringSendAsync<T>(T message, string destinationQueueAddress,
        RecurringSchedulingOptions recurringSchedulingOptions) where T : class
    {
        var recurringSchedule = new OctoRecurringSchedule(recurringSchedulingOptions);
        var prefixedDestinationQueueAddress =
            CacheCommon.ApplyInstancePrefixToUri(serviceAddress.InstancePrefix, new Uri(destinationQueueAddress));

        // The command of MassTransit's scheduler, published to the exchange of its message type as MassTransit
        // publishes it: the scheduler of this instance (the bot service, or one of MassTransit's of an older release)
        // stores it as a Hangfire recurring job.
        var command = new ScheduleRecurringCommand
        {
            CorrelationId = Guid.NewGuid(),
            Schedule = new RecurringScheduleBody
            {
                TimeZoneId = recurringSchedule.TimeZoneId,
                StartTime = recurringSchedule.StartTime,
                EndTime = recurringSchedule.EndTime,
                ScheduleId = recurringSchedule.ScheduleId,
                ScheduleGroup = recurringSchedule.ScheduleGroup,
                CronExpression = recurringSchedule.CronExpression,
                Description = recurringSchedule.Description,
                MisfirePolicy = (int)recurringSchedule.MisfirePolicy
            },
            PayloadType = MassTransitEnvelopeCodec.MessageTypeUrns(typeof(T)),
            Destination = prefixedDestinationQueueAddress.ToString(),
            Payload = MassTransitEnvelopeCodec.ToElement(message)
        };
        await PublishSchedulingAsync(SchedulingNames.ScheduleRecurringExchange(serviceAddress.InstancePrefix), command)
            .ConfigureAwait(false);
    }

    public async Task CancelScheduledRecurringSendAsync(string scheduleId, string scheduleGroup)
    {
        var command = new CancelRecurringCommand
        {
            CorrelationId = Guid.NewGuid(),
            Timestamp = DateTime.UtcNow,
            ScheduleId = scheduleId,
            ScheduleGroup = scheduleGroup
        };
        await PublishSchedulingAsync(SchedulingNames.CancelRecurringExchange(serviceAddress.InstancePrefix), command)
            .ConfigureAwait(false);
    }

    private async Task PublishSchedulingAsync(string exchange, object command)
    {
        var body = MassTransitEnvelopeCodec.WriteMessage(command, [MassTransitEnvelopeCodec.Urn(command.GetType())],
            Guid.NewGuid().ToString());
        await scheduler.PublishAsync(exchange, body,
            MassTransitEnvelopeCodec.Properties(true, null, Guid.NewGuid().ToString()), CancellationToken.None)
            .ConfigureAwait(false);
    }

    public async Task PublishAsync<T>(T message, CancellationToken? cancellationToken = null) where T : class
    {
        var exchangeName = MessageNaming.GetMessageExchangeName(serviceAddress.InstancePrefix, typeof(T));
        await events.SendToExchangeAsync(exchangeName, "fanout", null, message,
            cancellationToken ?? CancellationToken.None).ConfigureAwait(false);
    }

    public async Task<Task> SendAsync<T>(Uri address, T message, CancellationToken? cancellationToken = null)
        where T : class
    {
        // An address "queue:name" is a queue of that name, "exchange:name" the exchange of that name.
        var endpointAddress = CacheCommon.ApplyInstancePrefixToUri(serviceAddress.InstancePrefix, address);
        var text = endpointAddress.ToString();
        var name = text[(text.IndexOf(':') + 1)..];
        if (string.Equals(endpointAddress.Scheme, "exchange", StringComparison.OrdinalIgnoreCase))
        {
            await events.SendToExchangeAsync(name, "fanout", null, message,
                cancellationToken ?? CancellationToken.None).ConfigureAwait(false);
        }
        else
        {
            await events.SendToQueueAsync(name, message, cancellationToken ?? CancellationToken.None)
                .ConfigureAwait(false);
        }

        return Task.CompletedTask;
    }

    public async Task SendToExchangeAsync<T>(string exchangeName, string routingKey, T message,
        CancellationToken? cancellationToken = null) where T : class
    {
        var prefixedExchangeName = CacheCommon.ApplyInstancePrefix(serviceAddress.InstancePrefix, exchangeName);
        await events.SendToExchangeAsync(prefixedExchangeName, "topic", routingKey, message,
            cancellationToken ?? CancellationToken.None).ConfigureAwait(false);
    }

    public async Task<TResponse> GetCommandResponseAsync<TRequest, TResponse>(string commandAddress, TRequest request,
        CancellationToken cancellationToken = default, TimeSpan? timeout = default)
        where TRequest : class where TResponse : class
    {
        var requestTimeout = timeout ?? CommandDefaults.RequestTimeout;
        try
        {
            var prefixedCommandAddress = CacheCommon.ApplyInstancePrefix(serviceAddress.InstancePrefix, commandAddress);
            return await commandClient.RequestAsync<TRequest, TResponse>(CommandTarget.Classic(prefixedCommandAddress),
                request, new CommandRequestOptions(requestTimeout), cancellationToken).ConfigureAwait(false);
        }
        catch (CommandTimedOutException e)
        {
            throw DistributionTimeoutException.Create(typeof(TRequest).Name, requestTimeout, e);
        }
        catch (Exception e)
        {
            throw DistributedOperationFailedException.CreateCommandFailed(typeof(TRequest).Name, e);
        }
    }

    public async Task<TResponse> GetCommandResponseAsync<TRequest, TResponse>(string commandAddress, TRequest request,
        CommandSendOptions options, CancellationToken cancellationToken = default)
        where TRequest : class where TResponse : class
    {
        ArgumentNullException.ThrowIfNull(options);

        var requestTimeout = options.Timeout ?? CommandDefaults.RequestTimeout;
        var prefixedCommandAddress = CacheCommon.ApplyInstancePrefix(serviceAddress.InstancePrefix, commandAddress);
        var sendExchangeName = CacheCommon.GetSharedCommandSendExchangeName(prefixedCommandAddress);
        try
        {
            // Stable send exchange of the shared command topology (see EventHubControl): durable, not auto-delete,
            // so it survives the consumer queue and a mandatory send is returned instead of hitting a 404.
            return await commandClient.RequestAsync<TRequest, TResponse>(CommandTarget.Shared(sendExchangeName), request,
                new CommandRequestOptions(requestTimeout, options.Mandatory, options.TimeToLive, options.Persistent),
                cancellationToken).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception e) when (IsMessageReturned(e))
        {
            throw CommandNotRoutableException.Create(typeof(TRequest).Name, sendExchangeName, e);
        }
        catch (CommandTimedOutException e)
        {
            throw DistributionTimeoutException.Create(typeof(TRequest).Name, requestTimeout, e);
        }
        catch (Exception e)
        {
            // includes a fault of the consumer and an OperationCanceledException that was NOT caused by the caller's
            // token (e.g. the bus stopping)
            throw DistributedOperationFailedException.CreateCommandFailed(typeof(TRequest).Name, e);
        }
    }

    /// <summary>
    ///     Detects a broker return of a mandatory message (the RabbitMQ.Client <c>PublishReturnException</c>), also when wrapped as an inner exception.
    /// </summary>
    internal static bool IsMessageReturned(Exception exception)
    {
        for (var current = exception; current != null; current = current.InnerException)
        {
            if (current is RabbitMQ.Client.Exceptions.PublishReturnException)
            {
                return true;
            }

            if (current is AggregateException aggregate && aggregate.InnerExceptions.Any(IsMessageReturned))
            {
                return true;
            }
        }

        return false;
    }
}
