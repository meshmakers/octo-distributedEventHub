using System.Diagnostics;
using RabbitMQ.Client;

namespace Meshmakers.Octo.Common.DistributionEventHub.Messaging;

/// <summary>
///     Trace propagation of the command path (AB#11755). MassTransit 8.5.12 wrote the W3C trace context of the sending
///     activity into the message header <c>MT-Activity-Id</c> (envelope header and AMQP header) and read it back on the
///     receiving side; the command path of this library does the same with its own <see cref="ActivitySource" />, so a
///     request is one trace from the caller through the bus to the handler, also between a MassTransit replica and a
///     replica of this library during a rolling update.
/// </summary>
internal static class CommandDiagnostics
{
    /// <summary>
    ///     Name of the hub's <see cref="ActivitySource" />. A tracer provider must subscribe to it by name
    ///     (<c>AddSource</c>), otherwise no send/process span exists and the trace context is not written.
    /// </summary>
    public const string ActivitySourceName = "Meshmakers.Octo.DistributionEventHub";

    /// <summary>The W3C <c>traceparent</c> of the sending activity, under the name MassTransit 8.5.12 uses.</summary>
    internal const string TraceParentHeader = "MT-Activity-Id";

    /// <summary>The W3C <c>tracestate</c>; MassTransit 8.5.12 neither writes nor reads it, it only travels between replicas of this library.</summary>
    internal const string TraceStateHeader = "MT-Activity-Tracestate";

    private static readonly ActivitySource Source = new(ActivitySourceName);

    /// <summary>The span of a command send ("&lt;exchange&gt; send"); <c>null</c> when nothing listens to the source.</summary>
    internal static Activity? StartSend(string exchangeName)
    {
        var activity = Source.StartActivity(exchangeName + " send", ActivityKind.Producer);
        if (activity is { IsAllDataRequested: true })
        {
            activity.SetTag("messaging.system", "rabbitmq");
            activity.SetTag("messaging.operation", "send");
            activity.SetTag("messaging.destination.name", exchangeName);
        }

        return activity;
    }

    /// <summary>The span of a command being processed ("&lt;queue&gt; process"), child of the span that sent it.</summary>
    internal static Activity? StartProcess(string queueName, IncomingEnvelope envelope,
        IReadOnlyBasicProperties? properties)
    {
        var traceParent = envelope.TraceParent ?? AmqpHeader(properties, TraceParentHeader);
        var traceState = envelope.TraceState ?? AmqpHeader(properties, TraceStateHeader);
        var parent = default(ActivityContext);
        if (traceParent != null && ActivityContext.TryParse(traceParent, traceState, true, out var context))
        {
            parent = context;
        }

        var activity = Source.StartActivity(queueName + " process", ActivityKind.Consumer, parent);
        if (activity is { IsAllDataRequested: true })
        {
            activity.SetTag("messaging.system", "rabbitmq");
            activity.SetTag("messaging.operation", "process");
            activity.SetTag("messaging.destination.name", queueName);
            if (envelope.MessageId != null)
            {
                activity.SetTag("messaging.message.id", envelope.MessageId);
            }
        }

        return activity;
    }

    /// <summary>The trace context of <paramref name="activity" /> as header values; both <c>null</c> without an activity.</summary>
    internal static (string? TraceParent, string? TraceState) Context(Activity? activity) =>
        activity?.Id is { } id && activity.IdFormat == ActivityIdFormat.W3C ? (id, activity.TraceStateString) : (null, null);

    /// <summary>Copies the trace context into the AMQP headers (MassTransit reads it there on a receive).</summary>
    internal static void WriteAmqpHeaders(BasicProperties properties, string? traceParent, string? traceState)
    {
        if (traceParent == null)
        {
            return;
        }

        properties.Headers ??= new Dictionary<string, object?>();
        properties.Headers[TraceParentHeader] = traceParent;
        if (!string.IsNullOrEmpty(traceState))
        {
            properties.Headers[TraceStateHeader] = traceState;
        }
    }

    private static string? AmqpHeader(IReadOnlyBasicProperties? properties, string name) =>
        properties?.Headers is { } headers && headers.TryGetValue(name, out var value)
            ? value switch
            {
                string text => text,
                byte[] bytes => System.Text.Encoding.UTF8.GetString(bytes),
                _ => null
            }
            : null;
}
