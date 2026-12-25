using System.Linq.Expressions;
using System.Text.Json.Nodes;
using Hangfire;
using Hangfire.Client;
using Hangfire.Common;
using Hangfire.Server;
using Hangfire.Storage;
using Meshmakers.Octo.Common.DistributionEventHub.Messaging;
using Microsoft.Extensions.Logging;
using RabbitMQ.Client;

namespace Meshmakers.Octo.Common.DistributionEventHub.Scheduling;

// The jobs of the scheduler are stored under the type names of MassTransit.Hangfire 8.5.12, with the same members and the
// same JSON of the arguments (Newtonsoft, as Hangfire writes them): a job this library creates is a job MassTransit's
// package can run, and the other way round, so a rollback to the release before this one keeps every schedule
// (AB#11755). The types below are those of MassTransit.HangfireIntegration, rebuilt; MassTransitHangfireTypeMap
// translates their names for Hangfire.

/// <summary>The hash of a scheduled message that is removed when the message was sent (MassTransit's <c>IHashedScheduleId</c>).</summary>
internal interface IHashedScheduleId
{
    string? HashId { get; }
}

/// <summary>A scheduled message as the Hangfire job carries it (MassTransit's <c>HangfireScheduledMessageData</c>).</summary>
internal class HangfireScheduledMessageData
{
    public string? DestinationAddress { get; set; }

    public string? ContentType { get; set; }

    public string? ExpirationTime { get; set; }

    public string? SourceAddress { get; set; }

    public string? ResponseAddress { get; set; }

    public string? FaultAddress { get; set; }

    public string? Body { get; set; }

    public string? MessageId { get; set; }

    public string? RequestId { get; set; }

    public string? CorrelationId { get; set; }

    public string? ConversationId { get; set; }

    public string? InitiatorId { get; set; }

    public string? TokenId { get; set; }

    public string? HeadersAsJson { get; set; }

    public string? TransportProperties { get; set; }

    public string? MessageType { get; set; }

    // Read only on purpose: serialized as "Destination" like MassTransit's property of the same name.
    public Uri Destination => new(DestinationAddress!);
}

/// <summary>A one-off scheduled message (MassTransit's <c>HashedHangfireScheduledMessageData</c>).</summary>
internal class HashedHangfireScheduledMessageData : HangfireScheduledMessageData, IHashedScheduleId
{
    public string? HashId { get; set; }
}

/// <summary>A recurring scheduled message (MassTransit's <c>HangfireRecurringScheduledMessageData</c>).</summary>
internal class HangfireRecurringScheduledMessageData : HangfireScheduledMessageData
{
    public string? JobKey { get; set; }

    public DateTimeOffset StartTime { get; set; }

    public DateTimeOffset? EndTime { get; set; }
}

/// <summary>
///     Starts a recurring job only inside its start and end time (MassTransit's <c>RecurringScheduleDateTimeIntervalAttribute</c>):
///     before the start time the run is cancelled, after the end time the recurring job is removed.
/// </summary>
internal sealed class RecurringScheduleDateTimeIntervalAttribute : JobFilterAttribute, IClientFilter, IServerFilter
{
    public void OnCreating(CreatingContext filterContext)
    {
        var now = DateTimeOffset.Now;
        var data = filterContext.Job.Args.OfType<HangfireRecurringScheduledMessageData>().Single();
        if (data.StartTime > now)
        {
            filterContext.Canceled = true;
        }
        else if (data.EndTime.HasValue && data.EndTime.Value < now)
        {
            filterContext.Canceled = true;
            if (filterContext.Parameters.TryGetValue("RecurringJobId", out var value))
            {
                RecurringJob.RemoveIfExists((string)value);
            }
        }
    }

    public void OnCreated(CreatedContext filterContext)
    {
    }

    public void OnPerforming(PerformingContext filterContext)
    {
        var now = DateTimeOffset.Now;
        var data = filterContext.BackgroundJob.Job.Args.OfType<HangfireRecurringScheduledMessageData>().Single();
        if (data.StartTime > now || (data.EndTime.HasValue && data.EndTime.Value < now))
        {
            filterContext.Canceled = true;
        }
    }

    public void OnPerformed(PerformedContext filterContext)
    {
    }
}

/// <summary>Removes the hash of a one-off scheduled message after it was sent (MassTransit's <c>HashCleanupAttribute</c>).</summary>
internal sealed class HashCleanupAttribute : JobFilterAttribute, IServerFilter
{
    public void OnPerforming(PerformingContext filterContext)
    {
    }

    public void OnPerformed(PerformedContext filterContext)
    {
        if (filterContext.Exception != null && !filterContext.ExceptionHandled)
        {
            return;
        }

        var hashed = filterContext.BackgroundJob.Job.Args.OfType<IHashedScheduleId>().FirstOrDefault();
        if (hashed == null || string.IsNullOrEmpty(hashed.HashId))
        {
            return;
        }

        try
        {
            using var transaction = filterContext.Connection.CreateWriteTransaction();
            transaction.RemoveHash(hashed.HashId);
            transaction.Commit();
        }
        catch (Exception)
        {
            // The hash stays; the next schedule with the same id overwrites it.
        }
    }
}

/// <summary>
///     The Hangfire job that sends a scheduled message when its time has come (MassTransit's <c>ScheduleJob</c>): the
///     stored body is published to the destination as it was scheduled, with a new message id and sent time.
/// </summary>
[Queue(SchedulerJobs.QueueName)]
internal sealed class ScheduleJob(ScheduledMessagePublisher publisher, ILogger<ScheduleJob> logger)
{
    [HashCleanup]
    public Task SendMessage(HashedHangfireScheduledMessageData messageData, PerformContext performContext) =>
        SendMessage((HangfireScheduledMessageData)messageData, performContext);

    public async Task SendMessage(HangfireScheduledMessageData messageData, PerformContext performContext)
    {
        await SendAsync(messageData, performContext).ConfigureAwait(false);
    }

    [RecurringScheduleDateTimeInterval]
    public async Task SendMessage(HangfireRecurringScheduledMessageData messageData, PerformContext performContext)
    {
        await SendAsync(messageData, performContext).ConfigureAwait(false);
    }

    private async Task SendAsync(HangfireScheduledMessageData data, PerformContext performContext)
    {
        try
        {
            await publisher.SendScheduledAsync(data, performContext?.CancellationToken.ShutdownToken ?? default)
                .ConfigureAwait(false);
            logger.LogDebug("Schedule executed: {JobId}, created at {CreatedAt}", performContext?.BackgroundJob.Id,
                performContext?.BackgroundJob.CreatedAt);
        }
        catch (Exception e) when (e is not OperationCanceledException)
        {
            logger.LogError(e, "Failed to send scheduled message {JobId} to {Destination}",
                performContext?.BackgroundJob.Id, data.DestinationAddress);
            throw new JobPerformanceException("Job Execution exception", e);
        }
    }
}

/// <summary>Names of the scheduler's Hangfire jobs.</summary>
internal static class SchedulerJobs
{
    /// <summary>The queue of MassTransit's scheduler jobs; a constant in the attribute, the server below reads it.</summary>
    internal const string QueueName = "mt-message-queue";
}

/// <summary>
///     Translates the names of the scheduler's job types to those of MassTransit.Hangfire 8.5.12 and back, for Hangfire's
///     type serializer and resolver (both global in Hangfire).
/// </summary>
internal static class MassTransitHangfireTypeMap
{
    /// <summary>The assembly MassTransit's scheduler types live in (the package MassTransit.Hangfire ships MassTransit.HangfireIntegration.dll): unsigned, version 8.5.12.0, as the jobs of MassTransit store it.</summary>
    internal const string MassTransitAssembly =
        "MassTransit.HangfireIntegration, Version=8.5.12.0, Culture=neutral, PublicKeyToken=null";

    private const string Namespace = "MassTransit.HangfireIntegration.";

    private static readonly Dictionary<Type, string> ToMassTransit = new()
    {
        [typeof(ScheduleJob)] = Namespace + "ScheduleJob",
        [typeof(HangfireScheduledMessageData)] = Namespace + "HangfireScheduledMessageData",
        [typeof(HashedHangfireScheduledMessageData)] = Namespace + "HashedHangfireScheduledMessageData",
        [typeof(HangfireRecurringScheduledMessageData)] = Namespace + "HangfireRecurringScheduledMessageData"
    };

    private static readonly Dictionary<string, Type> FromMassTransit =
        ToMassTransit.ToDictionary(p => p.Value, p => p.Key, StringComparer.Ordinal);

    private static readonly object Gate = new();
    private static bool _installed;

    /// <summary>The full type name Hangfire stores for <paramref name="type" /> (what MassTransit's own type stores).</summary>
    internal static string? Serialize(Type type) =>
        ToMassTransit.TryGetValue(type, out var name) ? name + ", " + MassTransitAssembly : null;

    /// <summary>
    ///     The type of a stored name: a type of MassTransit.Hangfire of any version maps to the rebuilt type, anything else
    ///     is left to Hangfire.
    /// </summary>
    internal static Type? Resolve(string typeName)
    {
        var first = typeName.IndexOf(',');
        if (first < 0)
        {
            return null;
        }

        var name = typeName[..first].Trim();
        var rest = typeName[(first + 1)..];
        var second = rest.IndexOf(',');
        var assembly = (second < 0 ? rest : rest[..second]).Trim();
        return assembly is "MassTransit.HangfireIntegration" && FromMassTransit.TryGetValue(name, out var type) ? type : null;
    }

    /// <summary>Installs the translation into Hangfire once per process, around what is configured now.</summary>
    internal static void Install()
    {
        lock (Gate)
        {
            if (_installed)
            {
                return;
            }

            var serializer = TypeHelper.CurrentTypeSerializer;
            var resolver = TypeHelper.CurrentTypeResolver;
            GlobalConfiguration.Configuration.UseTypeSerializer(type => Serialize(type) ?? serializer(type));
            GlobalConfiguration.Configuration.UseTypeResolver(name => Resolve(name) ?? resolver(name));
            _installed = true;
        }
    }
}
