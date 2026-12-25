using Meshmakers.Octo.Common.DistributionEventHub.Configuration;
using Meshmakers.Octo.Common.DistributionEventHub.Messaging;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using Microsoft.Extensions.Options;

namespace Meshmakers.Octo.Common.DistributionEventHub.Services;

/// <summary>
///     The health check of the event hub under the name and with the data shape of the check of the MassTransit bus
///     (<c>masstransit-bus</c>), which the services of OctoMesh published before AB#11755 and which Refinery Studio
///     reads by its title: <c>data.Endpoints</c> maps the address of every receive endpoint (events and commands) to
///     <c>{ Status, Description }</c>. The name stays for compatibility; it is no sign of MassTransit.
/// </summary>
/// <remarks>
///     Unhealthy (the failure status of the registration) while the hub is not started, the broker is unreachable or
///     refuses the login, or a receive endpoint does not receive. The <c>ready</c> tag is set only when the hub starts
///     with the service (<c>AutomaticallyStartBusDuringStartup</c>), as it was with the bus.
/// </remarks>
internal sealed class EventHubBusHealthCheck(EventHubRuntime runtime, IEventEndpointStates events,
    CommandConsumerHost commands, IOptions<BrokerTransportOptions> transport) : IHealthCheck
{
    /// <summary>The name of the check; Refinery Studio finds it by this title.</summary>
    public const string Name = "masstransit-bus";

    /// <summary>The tag the check had on the bus.</summary>
    public const string Tag = "masstransit";

    /// <summary>Takes the check into the readiness probe of the service.</summary>
    public const string ReadyTag = "ready";

    /// <summary>The key of the endpoint map in the data of the result.</summary>
    public const string EndpointsKey = "Endpoints";

    /// <summary>The key of the flag that tells a hub that is not started from one that does not receive.</summary>
    public const string StartedKey = "Started";

    /// <summary>The key of the flag that is true when a start of the hub failed (its message is under <see cref="StartErrorKey" />).</summary>
    public const string StartFailedKey = "StartFailed";

    /// <summary>The key of the message of a failed start.</summary>
    public const string StartErrorKey = "StartError";

    public const string Healthy = "Healthy";
    public const string Unhealthy = "Unhealthy";

    public Task<HealthCheckResult> CheckHealthAsync(HealthCheckContext context,
        CancellationToken cancellationToken = default)
    {
        var endpoints = new Dictionary<string, EndpointHealth>(StringComparer.Ordinal);
        var startFailure = runtime.StartFailure;
        if (startFailure != null)
        {
            // A start that failed is not a start that did not happen: the monitor of the adapters reports it.
            return Task.FromResult(Result(context, endpoints, "Not ready: starting the event hub failed: " + startFailure,
                runtime.IsStarted, startFailure));
        }

        if (!runtime.IsStarted)
        {
            return Task.FromResult(Result(context, endpoints, "Not ready: the event hub is not started", false));
        }

        var brokerProblem = events.BrokerProblem;
        foreach (var (name, running) in events.GetEndpointStates())
        {
            endpoints[Address(name)] = running
                ? new EndpointHealth(Healthy, "ready")
                : new EndpointHealth(Unhealthy, "not ready: " + (brokerProblem ?? "the endpoint does not receive"));
        }

        // The command consumers start with IEventHubControl.StartAsync, after the initialisation of the service; until
        // then they are not expected to receive.
        foreach (var endpoint in runtime.CommandsStarted ? commands.Endpoints : Array.Empty<CommandEndpoint>())
        {
            endpoints[Address(endpoint.Name)] = endpoint.IsConsuming
                ? new EndpointHealth(Healthy, "ready")
                : new EndpointHealth(Unhealthy,
                    endpoint.IsFaulted ? "not ready: the endpoint faulted" : "not ready: the endpoint does not receive");
        }

        var down = endpoints.Where(e => e.Value.Status != Healthy).Select(e => e.Key).Order(StringComparer.Ordinal)
            .ToList();
        if (brokerProblem == null && down.Count == 0)
        {
            return Task.FromResult(Result(context, endpoints, null, true));
        }

        var description = "Not ready: " + (brokerProblem ?? "receive endpoints not running") +
                          (down.Count > 0 ? " (" + string.Join(", ", down) + ")" : "");
        return Task.FromResult(Result(context, endpoints, description, true));
    }

    private HealthCheckResult Result(HealthCheckContext context, Dictionary<string, EndpointHealth> endpoints,
        string? problem, bool started, string? startFailure = null)
    {
        var data = new Dictionary<string, object> { [EndpointsKey] = endpoints, [StartedKey] = started };
        if (startFailure != null)
        {
            data[StartFailedKey] = true;
            data[StartErrorKey] = startFailure;
        }

        return problem == null
            ? HealthCheckResult.Healthy("Ready", data)
            : new HealthCheckResult(context.Registration.FailureStatus, problem, data: data);
    }

    /// <summary>The address of an endpoint as the bus check wrote it: <c>rabbitmq://host[/vhost]/queue</c>.</summary>
    private string Address(string queueName)
    {
        var options = transport.Value;
        var vhost = string.IsNullOrEmpty(options.VHost) || options.VHost == "/" ? "" : options.VHost.Trim('/') + "/";
        return $"rabbitmq://{options.Host}/{vhost}{queueName}";
    }

    /// <summary>One endpoint in <c>data.Endpoints</c>; the property names are the contract with Refinery Studio.</summary>
    internal sealed record EndpointHealth(string Status, string Description);
}
