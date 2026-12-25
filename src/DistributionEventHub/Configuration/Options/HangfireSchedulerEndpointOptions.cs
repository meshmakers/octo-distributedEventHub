namespace Meshmakers.Octo.Common.DistributionEventHub.Configuration.Options;

/// <summary>
///     The queue of the Hangfire scheduler of a service that called <c>AddHangfireMessageScheduler</c> (AB#5867,
///     AB#11755): <c>{instance}-hangfire</c>, never the un-prefixed name MassTransit used for every instance.
/// </summary>
public class HangfireSchedulerEndpointOptions
{
    /// <summary>The name of the scheduler queue; set by the library from the instance prefix.</summary>
    public string QueueName { get; set; } = "hangfire";
}
