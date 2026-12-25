using FluentAssertions;
using Meshmakers.Octo.Common.DistributionEventHub.Configuration;
using Meshmakers.Octo.Common.DistributionEventHub.Messaging;
using Meshmakers.Octo.Common.DistributionEventHub.Scheduling;
using Meshmakers.Octo.Common.DistributionEventHub.Services;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using Moq;
using Xunit;

namespace Meshmakers.Octo.Common.DistributionEventHub.UnitTests.Services;

/// <summary>
///     The automatic start of the service host starts the event host only, as the automatic start of the MassTransit
///     bus did for the services; command consumers, schedulers and lifecycle hooks start with
///     <see cref="IEventHubControl.StartAsync" />, and a failed start is recorded for the health check (AB#11755).
/// </summary>
public class EventHubRuntimeTests
{
    [Fact]
    public async Task TheAutomaticStart_StartsTheEventHostOnly_NoSchedulerNoHookNoCommand()
    {
        var f = new Fixture();

        await f.Runtime.StartEventsAsync(TestContext.Current.CancellationToken);

        f.Events.Verify(e => e.StartAsync(It.IsAny<CancellationToken>()), Times.Once);
        f.Scheduler.Verify(s => s.StartAsync(It.IsAny<CancellationToken>()), Times.Never);
        f.Hook.Verify(h => h.OnCommandsStartedAsync(It.IsAny<CancellationToken>()), Times.Never);
        f.Runtime.IsStarted.Should().BeTrue();
        f.Runtime.CommandsStarted.Should().BeFalse();
        f.Commands.IsStarted.Should().BeFalse("no command is consumed before IEventHubControl.StartAsync");
    }

    [Fact]
    public async Task TheControlStart_AfterTheAutomaticStart_StartsTheRestOnce()
    {
        var f = new Fixture();
        await f.Runtime.StartEventsAsync(TestContext.Current.CancellationToken);

        await f.Runtime.StartAsync(TestContext.Current.CancellationToken);
        await f.Runtime.StartAsync(TestContext.Current.CancellationToken);

        f.Events.Verify(e => e.StartAsync(It.IsAny<CancellationToken>()), Times.Once);
        f.Scheduler.Verify(s => s.StartAsync(It.IsAny<CancellationToken>()), Times.Once);
        f.Hook.Verify(h => h.OnCommandsStartedAsync(It.IsAny<CancellationToken>()), Times.Once);
        f.Runtime.CommandsStarted.Should().BeTrue();
        f.Commands.IsStarted.Should().BeTrue();
    }

    [Fact]
    public async Task AStopAfterTheAutomaticStartOnly_StopsTheEventHost_AndNothingElse()
    {
        var f = new Fixture();
        await f.Runtime.StartEventsAsync(TestContext.Current.CancellationToken);

        await f.Runtime.StopAsync(TestContext.Current.CancellationToken);

        f.Events.Verify(e => e.StopAsync(It.IsAny<CancellationToken>()), Times.Once);
        f.Scheduler.Verify(s => s.StopAsync(It.IsAny<CancellationToken>()), Times.Never);
        f.Hook.Verify(h => h.OnCommandsStoppingAsync(It.IsAny<CancellationToken>()), Times.Never);
        f.Runtime.IsStarted.Should().BeFalse();
    }

    [Fact]
    public async Task AFailedStart_IsRecorded_AndExposedInTheCheckData_NextToStartedFalse()
    {
        var f = new Fixture();
        f.Scheduler.Setup(s => s.StartAsync(It.IsAny<CancellationToken>()))
            .ThrowsAsync(new InvalidOperationException("scheduler storage is down"));

        var act = () => f.Runtime.StartAsync(TestContext.Current.CancellationToken);

        await act.Should().ThrowAsync<InvalidOperationException>();
        f.Runtime.StartFailure.Should().Contain("scheduler storage is down");
        var result = await f.Check.CheckHealthAsync(f.Context(), TestContext.Current.CancellationToken);
        result.Status.Should().Be(HealthStatus.Unhealthy);
        result.Data[EventHubBusHealthCheck.StartFailedKey].Should().Be(true);
        result.Data[EventHubBusHealthCheck.StartErrorKey].Should().BeOfType<string>().Which
            .Should().Contain("scheduler storage is down");
        result.Description.Should().Contain("starting the event hub failed");
    }

    [Fact]
    public async Task ANotStartedHub_HasNoStartFailedFlag()
    {
        var f = new Fixture();

        var result = await f.Check.CheckHealthAsync(f.Context(), TestContext.Current.CancellationToken);

        result.Data[EventHubBusHealthCheck.StartedKey].Should().Be(false);
        result.Data.Should().NotContainKey(EventHubBusHealthCheck.StartFailedKey);
    }

    [Fact]
    public async Task ASuccessfulStartAfterAFailedOne_ClearsTheFailure()
    {
        var f = new Fixture();
        var fail = true;
        f.Scheduler.Setup(s => s.StartAsync(It.IsAny<CancellationToken>())).Returns(() =>
            fail ? Task.FromException(new InvalidOperationException("down")) : Task.CompletedTask);
        await ((Func<Task>)(() => f.Runtime.StartAsync(TestContext.Current.CancellationToken)))
            .Should().ThrowAsync<InvalidOperationException>();

        fail = false;
        await f.Runtime.StartAsync(TestContext.Current.CancellationToken);

        f.Runtime.StartFailure.Should().BeNull();
        var result = await f.Check.CheckHealthAsync(f.Context(), TestContext.Current.CancellationToken);
        result.Data.Should().NotContainKey(EventHubBusHealthCheck.StartFailedKey);
    }

    [Fact]
    public async Task AFailedStart_StaysVisibleAcrossTheStop_UntilASuccessfulStart()
    {
        var f = new Fixture();
        var fail = true;
        f.Scheduler.Setup(s => s.StartAsync(It.IsAny<CancellationToken>())).Returns(() =>
            fail ? Task.FromException(new InvalidOperationException("scheduler storage is down")) : Task.CompletedTask);
        await ((Func<Task>)(() => f.Runtime.StartAsync(TestContext.Current.CancellationToken)))
            .Should().ThrowAsync<InvalidOperationException>();

        await f.Runtime.StopAsync(TestContext.Current.CancellationToken);

        f.Runtime.StartFailure.Should().Contain("scheduler storage is down");
        var afterStop = await f.Check.CheckHealthAsync(f.Context(), TestContext.Current.CancellationToken);
        afterStop.Status.Should().Be(HealthStatus.Unhealthy);
        afterStop.Data[EventHubBusHealthCheck.StartFailedKey].Should().Be(true);

        fail = false;
        await f.Runtime.StartAsync(TestContext.Current.CancellationToken);

        f.Runtime.StartFailure.Should().BeNull();
    }

    private sealed class Fixture
    {
        public Fixture()
        {
            Events = new Mock<IEventMessaging>();
            Events.Setup(e => e.StartAsync(It.IsAny<CancellationToken>())).Returns(Task.CompletedTask);
            Events.Setup(e => e.StopAsync(It.IsAny<CancellationToken>())).Returns(Task.CompletedTask);
            Scheduler = new Mock<ISchedulerHost>();
            Scheduler.Setup(s => s.StartAsync(It.IsAny<CancellationToken>())).Returns(Task.CompletedTask);
            Scheduler.Setup(s => s.StopAsync(It.IsAny<CancellationToken>())).Returns(Task.CompletedTask);
            Hook = new Mock<IEventHubLifecycleHook>();
            Hook.Setup(h => h.OnCommandsStartedAsync(It.IsAny<CancellationToken>())).Returns(Task.CompletedTask);
            Hook.Setup(h => h.OnCommandsStoppingAsync(It.IsAny<CancellationToken>())).Returns(Task.CompletedTask);
            var options = Options.Create(new BrokerTransportOptions { Host = "broker.test" });
            Commands = new CommandConsumerHost(options, new CommandEndpointRegistry(), Mock.Of<IServiceProvider>(),
                NullLogger<CommandConsumerHost>.Instance);
            Runtime = new EventHubRuntime(Events.Object, Commands, [Scheduler.Object], [Hook.Object]);
            var states = new Mock<IEventEndpointStates>();
            states.SetupGet(s => s.BrokerProblem).Returns((string?)null);
            states.Setup(s => s.GetEndpointStates()).Returns([]);
            Check = new EventHubBusHealthCheck(Runtime, states.Object, Commands, options);
        }

        public Mock<IEventMessaging> Events { get; }
        public Mock<ISchedulerHost> Scheduler { get; }
        public Mock<IEventHubLifecycleHook> Hook { get; }
        public CommandConsumerHost Commands { get; }
        public EventHubRuntime Runtime { get; }
        public EventHubBusHealthCheck Check { get; }

        public HealthCheckContext Context() => new()
        {
            Registration = new HealthCheckRegistration(EventHubBusHealthCheck.Name, Check, HealthStatus.Unhealthy,
                [EventHubBusHealthCheck.Tag])
        };
    }
}
