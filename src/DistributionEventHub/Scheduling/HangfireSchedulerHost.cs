using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;
using Hangfire;
using Hangfire.Common;
using Meshmakers.Octo.Common.DistributionEventHub.Configuration;
using Meshmakers.Octo.Common.DistributionEventHub.Messaging;
using Meshmakers.Octo.Common.DistributionEventHub.Services;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace Meshmakers.Octo.Common.DistributionEventHub.Scheduling;

/// <summary>A part of the hub that starts and stops with the event hub control, next to the endpoints.</summary>
internal interface ISchedulerHost
{
    Task StartAsync(CancellationToken cancellationToken);

    Task StopAsync(CancellationToken cancellationToken);
}

/// <summary>
///     The Hangfire scheduler of the command host (AB#11755). It consumes the scheduling commands of MassTransit's wire
///     format from the instance's scheduler queue (<c>dev-hangfire</c>) on the command consumer host, stores them as
///     Hangfire recurring jobs under the type names of MassTransit.Hangfire, and runs a Hangfire server for the jobs'
///     queue that publishes the scheduled messages. Hangfire (its storage, its job manager) is the one of the host
///     service; this class adds nothing to it but the scheduler.
/// </summary>
internal sealed class HangfireSchedulerHost(CommandConsumerHost commands, IBroadcastServiceAddress serviceAddress,
    IOptions<BrokerTransportOptions> transport, IServiceProvider services, ILogger<HangfireSchedulerHost> logger) : ISchedulerHost
{
    private CommandEndpoint? _endpoint;
    private BackgroundJobServer? _server;

    public async Task StartAsync(CancellationToken cancellationToken)
    {
        var prefix = serviceAddress.InstancePrefix;
        await new LegacyHangfireSchedulerBindingRemover(transport, () => prefix,
                services.GetRequiredService<ILogger<LegacyHangfireSchedulerBindingRemover>>())
            .RemoveLegacyBindingsAsync(SchedulingNames.AllSourceExchanges(prefix)).ConfigureAwait(false);

        if (_endpoint == null)
        {
            _endpoint = commands.Register(Spec(prefix));
        }

        if (_server == null)
        {
            StartServer();
        }
    }

    public async Task StopAsync(CancellationToken cancellationToken)
    {
        var server = _server;
        _server = null;
        if (server != null)
        {
            server.SendStop();
            try
            {
                using var timeout = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
                timeout.CancelAfter(TimeSpan.FromSeconds(10));
                await server.WaitForShutdownAsync(timeout.Token).ConfigureAwait(false);
            }
            catch (OperationCanceledException)
            {
                logger.LogWarning("The Hangfire scheduler server did not stop within 10 seconds");
            }

            server.Dispose();
        }

        var endpoint = _endpoint;
        _endpoint = null;
        if (endpoint != null)
        {
            await commands.RemoveAsync(endpoint, cancellationToken).ConfigureAwait(false);
        }
    }

    /// <summary>
    ///     The queue of the scheduler: durable, shared by the replicas of the host (competing consumers), bound to the
    ///     exchanges of the commands it handles. MassTransit declared it the same way.
    /// </summary>
    internal CommandEndpointSpec Spec(string prefix) => new()
    {
        QueueName = SchedulingNames.SchedulerQueue(prefix),
        MessageType = typeof(ScheduleRecurringCommand),
        AdditionalMessageTypes = [typeof(CancelRecurringCommand)],
        Durable = true,
        AutoDelete = false,
        Exclusive = false,
        Bindings =
        [
            new CommandBinding(SchedulingNames.ScheduleRecurringExchange(prefix)),
            new CommandBinding(SchedulingNames.CancelRecurringExchange(prefix))
        ],
        Handler = HandleAsync
    };

    private void StartServer()
    {
        var storage = services.GetService<JobStorage>();
        if (storage == null)
        {
            logger.LogWarning(
                "No Hangfire job storage is registered: the scheduler stores schedules but runs none of them");
            return;
        }

        var serverOptions = new BackgroundJobServerOptions
        {
            ServerName = $"MT-Server-{Guid.NewGuid():N}",
            Queues = [SchedulerJobs.QueueName],
            Activator = new SchedulerJobActivator(services)
        };
        if (services.GetService<ITimeZoneResolver>() is { } resolver)
        {
            serverOptions.TimeZoneResolver = resolver;
        }

        _server = new BackgroundJobServer(serverOptions, storage);
        logger.LogInformation("Hangfire scheduler started: queue '{Queue}', jobs of queue '{JobQueue}'",
            SchedulingNames.SchedulerQueue(serviceAddress.InstancePrefix), SchedulerJobs.QueueName);
    }

    private Task HandleAsync(object message, CommandDeliveryInfo delivery, RespondToCommandHandler respond,
        CancellationToken cancellationToken)
    {
        switch (message)
        {
            case ScheduleRecurringCommand schedule:
                Schedule(schedule);
                break;
            case CancelRecurringCommand cancel:
                Cancel(cancel);
                break;
        }

        return Task.CompletedTask;
    }

    internal void Schedule(ScheduleRecurringCommand command)
    {
        var schedule = command.Schedule;
        var key = JobKey(schedule.ScheduleId, schedule.ScheduleGroup);
        if (command.Payload is not JsonElement payload)
        {
            throw new InvalidOperationException($"The recurring schedule '{key}' carries no message.");
        }

        var schedulerAddress = SchedulingNames.SchedulerAddress(transport.Value, serviceAddress.InstancePrefix);
        var envelope = JsonNode.Parse(MassTransitEnvelopeCodec.WriteMessage(payload, command.PayloadType, null)) as JsonObject
                       ?? throw new InvalidOperationException($"The recurring schedule '{key}' carries no message.");
        var data = new HangfireRecurringScheduledMessageData
        {
            JobKey = key,
            StartTime = schedule.StartTime,
            EndTime = schedule.EndTime,
            DestinationAddress = command.Destination ?? string.Empty,
            ContentType = MassTransitEnvelopeCodec.ContentType,
            FaultAddress = string.Empty,
            ResponseAddress = string.Empty,
            SourceAddress = schedulerAddress,
            Body = MassTransitEnvelopeCodec.Complete(envelope, schedulerAddress).ToJsonString(),
            MessageType = string.Join(";", command.PayloadType),
            CorrelationId = command.CorrelationId == Guid.Empty ? null : command.CorrelationId.ToString(),
            MessageId = null
        };

        var timeZone = TimeZoneInfo.Local;
        if (!string.IsNullOrWhiteSpace(schedule.TimeZoneId) && schedule.TimeZoneId != timeZone.Id)
        {
            var resolver = services.GetService<ITimeZoneResolver>() ?? new DefaultTimeZoneResolver();
            timeZone = resolver.GetTimeZoneById(schedule.TimeZoneId);
        }

        services.GetRequiredService<IRecurringJobManager>().AddOrUpdate<ScheduleJob>(key,
            x => x.SendMessage(data, null!), schedule.CronExpression, new RecurringJobOptions { TimeZone = timeZone });
        logger.LogDebug("Scheduled: {Key}", key);
    }

    internal void Cancel(CancelRecurringCommand command)
    {
        var key = JobKey(command.ScheduleId, command.ScheduleGroup);
        services.GetRequiredService<IRecurringJobManager>().RemoveIfExists(key);
        logger.LogDebug("Canceled recurring message: {Key}", key);
    }

    /// <summary>The id of the recurring job (MassTransit's <c>JobKey</c>): the schedule id, then the group.</summary>
    internal static string JobKey(string scheduleId, string? scheduleGroup) =>
        string.IsNullOrEmpty(scheduleGroup) ? scheduleId : scheduleId + "-" + scheduleGroup;

    private sealed class SchedulerJobActivator(IServiceProvider services) : JobActivator
    {
        public override object ActivateJob(Type jobType) =>
            ActivatorUtilities.GetServiceOrCreateInstance(services, jobType);
    }
}
