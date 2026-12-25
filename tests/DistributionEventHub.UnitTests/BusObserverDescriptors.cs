using MassTransit;
using Meshmakers.Octo.Common.DistributionEventHub.Messaging;
using Meshmakers.Octo.Common.DistributionEventHub.Services;
using Microsoft.Extensions.DependencyInjection;

namespace Meshmakers.Octo.Common.DistributionEventHub.UnitTests;

internal static class BusObserverDescriptors
{
    /// <summary>
    ///     A registered bus observer other than the endpoint recovery, which every configuration has. Told apart by the type
    ///     its factory returns, as <c>TryAddEnumerable</c> does.
    /// </summary>
    public static bool IsFeatureBusObserver(this ServiceDescriptor descriptor) =>
        descriptor.ServiceType == typeof(IBusObserver) &&
        descriptor.ImplementationFactory?.GetType().GenericTypeArguments[1] != typeof(EndpointRecoverySupervisor);

    /// <summary>The command endpoints the DI registrations declared (read by the command consumer host at start).</summary>
    public static IReadOnlyList<CommandEndpointSpec> SpecsOf(IServiceCollection services) =>
        ((CommandEndpointRegistry)services.Single(d => d.ServiceType == typeof(CommandEndpointRegistry))
            .ImplementationInstance!).Specs;
}
