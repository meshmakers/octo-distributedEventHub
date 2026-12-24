using Microsoft.Extensions.Diagnostics.HealthChecks;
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

/// <summary>Starts the event host with the service host (the bus is started at startup).</summary>
internal sealed class WolverineMessagingHostedService(WolverineMessagingHost host) : IHostedService
{
    public Task StartAsync(CancellationToken cancellationToken) => host.StartAsync(cancellationToken);

    public Task StopAsync(CancellationToken cancellationToken) => host.StopAsync(cancellationToken);
}
