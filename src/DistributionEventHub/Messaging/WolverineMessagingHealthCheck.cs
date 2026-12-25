using Microsoft.Extensions.Diagnostics.HealthChecks;
using Meshmakers.Octo.Common.DistributionEventHub.Services;
using Microsoft.Extensions.Hosting;

namespace Meshmakers.Octo.Common.DistributionEventHub.Messaging;

/// <summary>
///     Health of the event endpoints: not healthy while the broker is unreachable or refuses the login, or while a
///     receive endpoint does not run; healthy again once they receive, without a restart.
/// </summary>
internal sealed class WolverineMessagingHealthCheck(WolverineMessagingHost host) : IHealthCheck
{
    public const string Name = "EventHubEvents";

    public Task<HealthCheckResult> CheckHealthAsync(HealthCheckContext context,
        CancellationToken cancellationToken = default)
    {
        if (!host.IsStarted)
        {
            return Task.FromResult(HealthCheckResult.Healthy("The event hub is not started"));
        }

        var problem = host.Problem;
        return Task.FromResult(problem == null
            ? HealthCheckResult.Healthy("The broker is reachable and every event endpoint receives")
            : new HealthCheckResult(context.Registration.FailureStatus, problem));
    }
}

/// <summary>Starts the event hub with the service host (the automatic start).</summary>
internal sealed class EventHubHostedService(EventHubRuntime runtime) : IHostedService
{
    public Task StartAsync(CancellationToken cancellationToken) => runtime.StartAsync(cancellationToken);

    public Task StopAsync(CancellationToken cancellationToken) => runtime.StopAsync(cancellationToken);
}
