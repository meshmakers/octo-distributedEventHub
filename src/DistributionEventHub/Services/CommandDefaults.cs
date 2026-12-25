namespace Meshmakers.Octo.Common.DistributionEventHub.Services;

internal static class CommandDefaults
{
    /// <summary>The response timeout of a command when the caller gives none (as MassTransit's request default).</summary>
    internal static readonly TimeSpan RequestTimeout = TimeSpan.FromSeconds(30);
}
