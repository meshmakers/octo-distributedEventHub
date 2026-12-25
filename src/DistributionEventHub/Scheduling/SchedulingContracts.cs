using Meshmakers.Octo.Common.DistributionEventHub.Messaging;

namespace Meshmakers.Octo.Common.DistributionEventHub.Scheduling;

/// <summary>
///     The message that schedules a recurring message, in the shape of MassTransit's
///     <c>MassTransit.Scheduling.ScheduleRecurringMessage</c> (8.5.12): its exchange, its URN and its JSON body are the
///     ones a MassTransit client or scheduler writes and reads, so that old and new services share one broker.
/// </summary>
[MessageUrn("MassTransit.Scheduling:ScheduleRecurringMessage")]
internal sealed class ScheduleRecurringCommand
{
    public Guid CorrelationId { get; set; }

    public RecurringScheduleBody Schedule { get; set; } = new();

    /// <summary>The message types (URNs) of the scheduled message.</summary>
    public string[] PayloadType { get; set; } = [];

    /// <summary>The address the scheduled message is sent to (<c>queue:name</c>, <c>exchange:name</c> or a broker URI).</summary>
    public string? Destination { get; set; }

    /// <summary>The scheduled message; a <see cref="System.Text.Json.JsonElement" /> when read.</summary>
    public object? Payload { get; set; }
}

/// <summary>The schedule of a <see cref="ScheduleRecurringCommand" /> (MassTransit's <c>RecurringSchedule</c>).</summary>
internal sealed class RecurringScheduleBody
{
    public string? TimeZoneId { get; set; }

    public DateTimeOffset StartTime { get; set; }

    public DateTimeOffset? EndTime { get; set; }

    public string ScheduleId { get; set; } = string.Empty;

    public string? ScheduleGroup { get; set; }

    public string CronExpression { get; set; } = string.Empty;

    public string? Description { get; set; }

    /// <summary>
    ///     MassTransit's <c>MissedEventPolicy</c> (0 default, 1 skip, 2 send). The Hangfire scheduler of MassTransit never
    ///     reads it, so this one does not either; read as it comes (number or text), written as a number.
    /// </summary>
    public object? MisfirePolicy { get; set; }
}

/// <summary>Cancels a recurring schedule (MassTransit's <c>CancelScheduledRecurringMessage</c>).</summary>
[MessageUrn("MassTransit.Scheduling:CancelScheduledRecurringMessage")]
internal sealed class CancelRecurringCommand
{
    public Guid CorrelationId { get; set; }

    public DateTime Timestamp { get; set; }

    public string ScheduleId { get; set; } = string.Empty;

    public string? ScheduleGroup { get; set; }
}

/// <summary>The names of the scheduling messages on the broker.</summary>
internal static class SchedulingNames
{
    /// <summary>The queue (and exchange) the scheduler of an instance consumes: <c>dev-hangfire</c>.</summary>
    internal static string SchedulerQueue(string instancePrefix) =>
        CacheCommon.ApplyInstancePrefix(instancePrefix, "hangfire");

    /// <summary>
    ///     The address of the scheduler's endpoint as MassTransit wrote it into the envelopes it scheduled
    ///     (<c>rabbitmq://host/[vhost/]dev-hangfire</c>): the source address of a scheduled message.
    /// </summary>
    internal static string SchedulerAddress(Configuration.BrokerTransportOptions options, string instancePrefix) =>
        MassTransitEnvelopeCodec.BuildAddress(options.Host, options.Port, options.VHost, options.UseSsl,
            SchedulerQueue(instancePrefix), false);

    internal static string ScheduleRecurringExchange(string instancePrefix) =>
        MessageNaming.GetMessageExchangeName(instancePrefix, typeof(ScheduleRecurringCommand));

    internal static string CancelRecurringExchange(string instancePrefix) =>
        MessageNaming.GetMessageExchangeName(instancePrefix, typeof(CancelRecurringCommand));

    /// <summary>
    ///     The exchanges of the scheduling messages MassTransit bound into the scheduler queue: the two this scheduler
    ///     handles and the four it does not (one-off schedule and cancel, pause, resume).
    /// </summary>
    internal static IReadOnlyList<string> AllSourceExchanges(string instancePrefix) =>
    [
        CacheCommon.ApplyInstancePrefix(instancePrefix, "MassTransit.Scheduling:ScheduleMessage"),
        ScheduleRecurringExchange(instancePrefix),
        CacheCommon.ApplyInstancePrefix(instancePrefix, "MassTransit.Scheduling:CancelScheduledMessage"),
        CancelRecurringExchange(instancePrefix),
        CacheCommon.ApplyInstancePrefix(instancePrefix, "MassTransit.Scheduling:PauseScheduledRecurringMessage"),
        CacheCommon.ApplyInstancePrefix(instancePrefix, "MassTransit.Scheduling:ResumeScheduledRecurringMessage")
    ];
}
