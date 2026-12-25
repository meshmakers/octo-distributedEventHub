using Meshmakers.Octo.Common.DistributionEventHub.Configuration.Options;
using Microsoft.Extensions.Options;

namespace Meshmakers.Octo.Common.DistributionEventHub.Configuration;

/// <summary>Fills <see cref="BrokerTransportOptions" /> from the <see cref="DistributionEventHubOptions" /> keys.</summary>
internal class ConfigureBrokerTransportOptions(IOptions<DistributionEventHubOptions> distributionEventHubOptions)
    : IConfigureNamedOptions<BrokerTransportOptions>
{
    public void Configure(BrokerTransportOptions options)
    {
        Configure(Microsoft.Extensions.Options.Options.DefaultName, options);
    }

    public void Configure(string? name, BrokerTransportOptions options)
    {
        options.Host = distributionEventHubOptions.Value.BrokerHost;
        options.Port = distributionEventHubOptions.Value.BrokerPort;
        options.User = distributionEventHubOptions.Value.BrokerUser;
        options.Pass = distributionEventHubOptions.Value.BrokerPassword;
    }
}
