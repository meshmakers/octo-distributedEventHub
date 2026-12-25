using Microsoft.Extensions.Diagnostics.HealthChecks;

namespace Meshmakers.Octo.Common.DistributionEventHub.Services;

/// <summary>
///     Names the receive endpoints that gave up and do not receive messages. Registered as Degraded and without the
///     <c>ready</c> tag: a broker outage must neither take a service out of the load balancer nor restart it.
/// </summary>
internal sealed class EndpointRecoveryHealthCheck(EndpointRecoverySupervisor supervisor,
    Messaging.CommandConsumerHost commands) : IHealthCheck
{
    public const string Name = "EventHubEndpoints";

    public Task<HealthCheckResult> CheckHealthAsync(HealthCheckContext context,
        CancellationToken cancellationToken = default)
    {
        var faulted = supervisor.FaultedEndpoints.Concat(commands.FaultedEndpoints).Order(StringComparer.Ordinal).ToList();
        return Task.FromResult(faulted.Count == 0
            ? HealthCheckResult.Healthy("No receive endpoint gave up")
            : new HealthCheckResult(context.Registration.FailureStatus,
                $"Faulted receive endpoints: {string.Join(", ", faulted)}",
                data: new Dictionary<string, object> { ["faultedEndpoints"] = faulted }));
    }
}
