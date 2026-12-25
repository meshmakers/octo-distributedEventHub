using System.Text;
using FluentAssertions;
using Meshmakers.Octo.Common.DistributionEventHub.Configuration;
using Meshmakers.Octo.Common.DistributionEventHub.Configuration.Options;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;
using Xunit;

namespace Meshmakers.Octo.Common.DistributionEventHub.UnitTests.Configuration;

/// <summary>
///     AB#11755: the broker connection of the library is configured by the keys of the <c>DistributionEventHub</c>
///     section, as before the options type of MassTransit was replaced by the hub's own one.
/// </summary>
[Trait("Category", "Unit")]
public class BrokerTransportOptionsBindingTests
{
    private static BrokerTransportOptions Resolve(IConfiguration configuration)
    {
        var services = new ServiceCollection();
        services.Configure<DistributionEventHubOptions>(configuration.GetSection("DistributionEventHub"));
        services.ConfigureOptions<ConfigureBrokerTransportOptions>();
        using var provider = services.BuildServiceProvider();
        return provider.GetRequiredService<IOptions<BrokerTransportOptions>>().Value;
    }

    [Fact]
    public void AppSettingsShape_BindsHostPortUserAndPassword()
    {
        const string json = """
                            {
                              "DistributionEventHub": {
                                "InstancePrefix": "dev",
                                "BrokerHost": "rabbit.octo.svc",
                                "BrokerPort": 5673,
                                "BrokerUser": "octo-mq-user",
                                "BrokerPassword": "not-a-real-password"
                              }
                            }
                            """;
        var configuration = new ConfigurationBuilder()
            .AddJsonStream(new MemoryStream(Encoding.UTF8.GetBytes(json))).Build();

        var options = Resolve(configuration);

        options.Host.Should().Be("rabbit.octo.svc");
        options.Port.Should().Be(5673);
        options.User.Should().Be("octo-mq-user");
        options.Pass.Should().Be("not-a-real-password");
        options.VHost.Should().Be("/");
        options.UseSsl.Should().BeFalse();
    }

    [Fact]
    public void EnvironmentShape_BindsTheKeysOfAHelmValue()
    {
        // helm values reach the pod as DistributionEventHub__BrokerHost etc.; the environment provider turns "__" into ":"
        var configuration = new ConfigurationBuilder().AddInMemoryCollection(new Dictionary<string, string?>
        {
            ["DistributionEventHub:BrokerHost"] = "octo-rabbitmq",
            ["DistributionEventHub:BrokerPort"] = "5672",
            ["DistributionEventHub:BrokerUser"] = "svc",
            ["DistributionEventHub:BrokerPassword"] = "pw"
        }).Build();

        var options = Resolve(configuration);

        options.Host.Should().Be("octo-rabbitmq");
        options.Port.Should().Be(5672);
        options.User.Should().Be("svc");
        options.Pass.Should().Be("pw");
    }

    [Fact]
    public void NothingConfigured_KeepsTheLocalDefaults()
    {
        var options = Resolve(new ConfigurationBuilder().Build());

        options.Host.Should().Be("localhost");
        options.Port.Should().Be(5672);
        options.User.Should().BeNull();
        options.Pass.Should().BeNull();
    }
}
