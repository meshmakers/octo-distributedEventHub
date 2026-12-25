using Meshmakers.Octo.Common.DistributionEventHub.Messaging;
using Meshmakers.Octo.Common.DistributionEventHub.Services;
using Microsoft.Extensions.DependencyInjection;

namespace Meshmakers.Octo.Common.DistributionEventHub.UnitTests;

internal static class EventHubDescriptors
{
    /// <summary>A lifecycle hook of the command host (deprecation notice, legacy command bridges).</summary>
    public static bool IsLifecycleHook(this ServiceDescriptor descriptor) =>
        descriptor.ServiceType == typeof(IEventHubLifecycleHook);

    /// <summary>The command endpoints the DI registrations declared (read by the command consumer host at start).</summary>
    public static IReadOnlyList<CommandEndpointSpec> SpecsOf(IServiceCollection services) =>
        ((CommandEndpointRegistry)services.Single(d => d.ServiceType == typeof(CommandEndpointRegistry))
            .ImplementationInstance!).Specs;
}
