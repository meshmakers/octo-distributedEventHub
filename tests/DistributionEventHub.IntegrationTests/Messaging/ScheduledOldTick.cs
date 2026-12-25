namespace OldSchedulerHost;

/// <summary>
///     The message the MassTransit test scheduler fires (<c>OldSchedulerHost.OldTick</c>): the same namespace and name give
///     the same URN, so a listener of the new package takes it (AB#11755, SchedulerInteropTests).
/// </summary>
public record OldTick : Meshmakers.Octo.Common.DistributionEventHub.IntegrationTests.Messaging.IScheduledProbe
{
    public int Value { get; init; }

    [System.Text.Json.Serialization.JsonIgnore]
    public string Key => Value.ToString();
}
