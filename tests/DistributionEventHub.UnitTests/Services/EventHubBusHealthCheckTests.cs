using System.Text.Json;
using FluentAssertions;
using Meshmakers.Octo.Common.DistributionEventHub.Configuration;
using Meshmakers.Octo.Common.DistributionEventHub.Configuration.Options;
using Meshmakers.Octo.Common.DistributionEventHub.Messaging;
using Meshmakers.Octo.Common.DistributionEventHub.Services;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using Moq;
using Xunit;

namespace Meshmakers.Octo.Common.DistributionEventHub.UnitTests.Services;

/// <summary>
///     The health check keeps the name, the tags and the data shape of MassTransit's <c>masstransit-bus</c> check:
///     Refinery Studio reads it by its title and parses <c>data.Endpoints</c> as a map of <c>{ Status, Description }</c>
///     (octo-frontend-refinery-studio, service-health-detail.component.ts, AB#11755).
/// </summary>
public class EventHubBusHealthCheckTests
{
    [Fact]
    public void TheNameIsTheOneRefineryStudioReads()
    {
        EventHubBusHealthCheck.Name.Should().Be("masstransit-bus");
        EventHubBusHealthCheck.Tag.Should().Be("masstransit");
        EventHubBusHealthCheck.EndpointsKey.Should().Be("Endpoints");
    }

    [Theory]
    [InlineData(true, new[] { "ready", "masstransit" })]
    [InlineData(false, new[] { "masstransit" })]
    public void TheRegistration_HasTheNameAndFailureStatusOfTheBusCheck_AndTheReadyTagOnlyInTheAutoStart(
        bool autoStart, string[] tags)
    {
        var services = new ServiceCollection();
        services.AddLogging();
        services.Configure<DistributionEventHubOptions>(o => o.InstancePrefix = "test");
        services.AddDistributionEventHub(config =>
        {
            config.UniqueServiceAddress = "svc";
            config.AutomaticallyStartBusDuringStartup = autoStart;
        });
        using var provider = services.BuildServiceProvider();

        var registration = provider.GetRequiredService<IOptions<HealthCheckServiceOptions>>().Value.Registrations
            .Should().ContainSingle(r => r.Name == "masstransit-bus").Subject;

        registration.FailureStatus.Should().Be(HealthStatus.Unhealthy);
        registration.Tags.Should().BeEquivalentTo(tags);
    }

    [Fact]
    public async Task NotStarted_IsUnhealthy_WithAnEmptyEndpointMap()
    {
        var (sut, _, _) = Create(started: false, brokerProblem: null);

        var result = await sut.CheckHealthAsync(Context(sut), TestContext.Current.CancellationToken);

        result.Status.Should().Be(HealthStatus.Unhealthy);
        result.Description.Should().StartWith("Not ready");
        EndpointsOf(result).Should().BeEmpty();
        result.Data[EventHubBusHealthCheck.StartedKey].Should().Be(false, "a hub that is not started is not a broker outage");
    }

    [Fact]
    public async Task EveryEndpointReceives_IsHealthy_AndMapsTheAddressToStatusAndDescription()
    {
        var (sut, _, _) = Create(started: true, brokerProblem: null, ("dev-ticks", true), ("dev-octo::service::a", true));

        var result = await sut.CheckHealthAsync(Context(sut), TestContext.Current.CancellationToken);

        result.Status.Should().Be(HealthStatus.Healthy);
        result.Data[EventHubBusHealthCheck.StartedKey].Should().Be(true);
        var endpoints = EndpointsOf(result);
        endpoints.Keys.Should().BeEquivalentTo(
            new[] { "rabbitmq://broker.test/dev-ticks", "rabbitmq://broker.test/dev-octo::service::a" });
        endpoints.Values.Should().OnlyContain(e => e.Status == "Healthy" && e.Description == "ready");
    }

    [Fact]
    public async Task AnEndpointThatDoesNotReceive_IsUnhealthy_AndNamedInTheDescription()
    {
        var (sut, _, _) = Create(started: true, brokerProblem: null, ("dev-ticks", true), ("dev-broken", false));

        var result = await sut.CheckHealthAsync(Context(sut), TestContext.Current.CancellationToken);

        result.Status.Should().Be(HealthStatus.Unhealthy);
        result.Description.Should().Contain("dev-broken");
        var endpoints = EndpointsOf(result);
        endpoints["rabbitmq://broker.test/dev-ticks"].Status.Should().Be("Healthy");
        endpoints["rabbitmq://broker.test/dev-broken"].Status.Should().Be("Unhealthy");
    }

    [Fact]
    public async Task ABrokerProblem_IsUnhealthy_AndExplainsEveryEndpointThatDoesNotReceive()
    {
        var (sut, _, _) = Create(started: true, brokerProblem: "Broker login refused: ACCESS_REFUSED",
            ("dev-ticks", false));

        var result = await sut.CheckHealthAsync(Context(sut), TestContext.Current.CancellationToken);

        result.Status.Should().Be(HealthStatus.Unhealthy);
        result.Description.Should().Contain("Broker login refused");
        EndpointsOf(result).Values.Single().Description.Should().Contain("Broker login refused");
    }

    [Fact]
    public async Task TheDataSerializesToTheShapeRefineryStudioParses()
    {
        var (sut, _, _) = Create(started: true, brokerProblem: null, ("dev-ticks", true));

        var result = await sut.CheckHealthAsync(Context(sut), TestContext.Current.CancellationToken);

        // Studio: data['Endpoints'] is a map of address -> { Status, Description }, both read in PascalCase.
        var json = JsonSerializer.Serialize(result.Data);
        using var document = JsonDocument.Parse(json);
        var entry = document.RootElement.GetProperty("Endpoints").EnumerateObject().Single();
        entry.Name.Should().Be("rabbitmq://broker.test/dev-ticks");
        entry.Value.GetProperty("Status").GetString().Should().Be("Healthy");
        entry.Value.GetProperty("Description").GetString().Should().Be("ready");
    }

    private static Dictionary<string, EventHubBusHealthCheck.EndpointHealth> EndpointsOf(HealthCheckResult result) =>
        result.Data[EventHubBusHealthCheck.EndpointsKey]
            .Should().BeOfType<Dictionary<string, EventHubBusHealthCheck.EndpointHealth>>().Subject;

    private static HealthCheckContext Context(IHealthCheck check) => new()
    {
        Registration = new HealthCheckRegistration(EventHubBusHealthCheck.Name, check, HealthStatus.Unhealthy,
            [EventHubBusHealthCheck.Tag])
    };

    private static (EventHubBusHealthCheck Sut, EventHubRuntime Runtime, CommandConsumerHost Commands) Create(
        bool started, string? brokerProblem, params (string Name, bool Running)[] eventEndpoints)
    {
        var events = new Mock<IEventMessaging>();
        events.Setup(e => e.StartAsync(It.IsAny<CancellationToken>())).Returns(Task.CompletedTask);
        var states = new Mock<IEventEndpointStates>();
        states.SetupGet(s => s.BrokerProblem).Returns(brokerProblem);
        states.Setup(s => s.GetEndpointStates()).Returns(eventEndpoints);
        var options = Options.Create(new BrokerTransportOptions { Host = "broker.test" });
        var commands = new CommandConsumerHost(options, new CommandEndpointRegistry(), Mock.Of<IServiceProvider>(),
            NullLogger<CommandConsumerHost>.Instance);
        var runtime = new EventHubRuntime(events.Object, commands, [], []);
        if (started)
        {
            runtime.StartAsync(CancellationToken.None).GetAwaiter().GetResult();
        }

        return (new EventHubBusHealthCheck(runtime, states.Object, commands, options), runtime, commands);
    }
}
