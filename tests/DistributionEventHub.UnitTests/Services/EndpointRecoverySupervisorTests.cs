using System.Collections.Concurrent;
using System.Diagnostics.Metrics;
using FluentAssertions;
using MassTransit;
using Meshmakers.Octo.Common.DistributionEventHub.Services;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Time.Testing;
using Moq;
using RabbitMQ.Client.Exceptions;
using Xunit;

namespace Meshmakers.Octo.Common.DistributionEventHub.UnitTests.Services;

/// <summary>The rules of the endpoint recovery on a fake clock; the real broker is in the integration tests.</summary>
public sealed class EndpointRecoverySupervisorTests : IDisposable
{
    private readonly FakeTimeProvider _time = new();
    private readonly RecordingLogger _log = new();
    private readonly ConcurrentQueue<DateTimeOffset> _logins = new();
    private readonly EndpointRecoverySupervisor _sut;
    private volatile bool _loginRefused;

    public EndpointRecoverySupervisorTests()
    {
        _sut = new EndpointRecoverySupervisor(_log, _ =>
        {
            _logins.Enqueue(_time.GetUtcNow());
            return _loginRefused ? Task.FromException(RefusedLogin()) : Task.CompletedTask;
        }, _time);
    }

    public void Dispose() => _sut.Dispose();

    [Fact]
    public async Task RefusedLogin_RestartsEveryEndpointOnceWithOneLogin()
    {
        await StartBusAsync();
        var endpoints = Enumerable.Range(0, 50).Select(i => new FakeEndpoint(_sut, $"queue-{i}")).ToList();

        await Task.WhenAll(endpoints.Select(e => e.FaultAsync(RefusedLogin())));
        await AdvanceUntilAsync(() => _sut.FaultedEndpoints.Count == 0);

        endpoints.Should().OnlyContain(e => e.Stops == 1 && e.Starts == 1);
        _logins.Should().HaveCount(1);
        _log.Count(LogLevel.Error, "Receive endpoint faulted: queue-").Should().Be(50);
        _log.Count(LogLevel.Information, "Receive endpoint recovered: queue-").Should().Be(50);
    }

    [Fact]
    public async Task LoginStaysRefused_AsksWithGrowingPausesAndNeverEnds()
    {
        _loginRefused = true;
        await StartBusAsync();
        var start = _time.GetUtcNow();
        var endpoints = Enumerable.Range(0, 20).Select(i => new FakeEndpoint(_sut, $"queue-{i}")).ToList();
        await Task.WhenAll(endpoints.Select(e => e.FaultAsync(RefusedLogin())));

        await AdvanceUntilAsync(() => _logins.Count >= 30);

        var times = _logins.Prepend(start).ToList();
        var pauses = times.Zip(times.Skip(1), (a, b) => b - a).ToList();
        pauses[0].Should().BeGreaterThan(TimeSpan.FromSeconds(3));
        pauses.Skip(4).Should().OnlyContain(p => p >= TimeSpan.FromSeconds(45) && p <= TimeSpan.FromSeconds(75));
        endpoints.Should().OnlyContain(e => e.Stops == 0 && e.Starts == 0);
        _log.Count(LogLevel.Error, "Receive endpoint faulted: ").Should().Be(20, "once per outage, not per round");

        _loginRefused = false;
        await AdvanceUntilAsync(() => _sut.FaultedEndpoints.Count == 0);
        endpoints.Should().OnlyContain(e => e.Starts == 1);
    }

    [Fact]
    public async Task RestartedEndpointIsRefusedAgain_IsRestartedAgainWithoutASecondError()
    {
        await StartBusAsync();
        var endpoint = new FakeEndpoint(_sut, "queue") { RefusedStarts = 2 };

        await endpoint.FaultAsync(RefusedLogin());
        await AdvanceUntilAsync(() => _sut.FaultedEndpoints.Count == 0);

        endpoint.Starts.Should().Be(3);
        _log.Count(LogLevel.Error, "Receive endpoint faulted: ").Should().Be(1);
        _log.Count(LogLevel.Information, "Receive endpoint recovered: ").Should().Be(1);
    }

    [Fact]
    public async Task StopFails_IsTriedAgain()
    {
        await StartBusAsync();
        var endpoint = new FakeEndpoint(_sut, "queue") { FailingStops = 1 };

        await endpoint.FaultAsync(RefusedLogin());
        await AdvanceUntilAsync(() => _sut.FaultedEndpoints.Count == 0);

        endpoint.Stops.Should().Be(2);
        endpoint.Starts.Should().Be(1);
    }

    [Fact]
    public async Task StopOfOneEndpointHangs_TheOthersRecover()
    {
        await StartBusAsync();
        var hanging = new FakeEndpoint(_sut, "hanging") { StopGate = new TaskCompletionSource() };
        var other = new FakeEndpoint(_sut, "other");
        await hanging.FaultAsync(RefusedLogin());
        await other.FaultAsync(RefusedLogin());

        await AdvanceUntilAsync(() => other.Starts == 1);
        hanging.Starts.Should().Be(0);
        await AdvanceUntilAsync(() => _sut.FaultedEndpoints.SequenceEqual(["hanging"]));

        // A fault after the first round is still served while the hanging endpoint is left alone.
        await other.FaultAsync(RefusedLogin());
        await AdvanceUntilAsync(() => other.Starts == 2);
        hanging.Stops.Should().Be(1);

        hanging.StopGate.SetResult();
        await AdvanceUntilAsync(() => _sut.FaultedEndpoints.Count == 0);
        hanging.Starts.Should().Be(1);
    }

    [Fact]
    public async Task UnreachableBroker_IsLeftToMassTransit()
    {
        await StartBusAsync();
        var endpoint = new FakeEndpoint(_sut, "queue");

        await endpoint.FaultAsync(Unreachable());

        _sut.FaultedEndpoints.Should().BeEmpty();
        _log.Count(LogLevel.Error, "").Should().Be(0);
    }

    [Fact]
    public async Task BusStops_NothingIsStartedAfterwards()
    {
        await StartBusAsync();
        var waiting = new FakeEndpoint(_sut, "waiting") { StopGate = new TaskCompletionSource() };
        await waiting.FaultAsync(RefusedLogin());
        await AdvanceUntilAsync(() => waiting.Stops == 1);

        var stop = _sut.PreStop(Mock.Of<IBus>());
        waiting.StopGate.SetResult();
        await stop.WaitAsync(TimeSpan.FromSeconds(30), TestContext.Current.CancellationToken);
        await waiting.FaultAsync(RefusedLogin());
        for (var second = 0; second < 120; second++)
        {
            _time.Advance(TimeSpan.FromSeconds(1));
        }

        waiting.Starts.Should().Be(0);
        _logins.Should().HaveCount(1, "a stopped bus does not ask the broker");
    }

    /// <summary>
    ///     MassTransit skips a faulted endpoint when the bus is started again, so the start succeeds without it.
    /// </summary>
    [Fact]
    public async Task StartIsRefused_TheNextStartRestartsTheEndpointsThatGaveUp()
    {
        var early = new FakeEndpoint(_sut, "registered-before-the-start");
        var configured = new FakeEndpoint(_sut, "configured");
        await early.FaultAsync(RefusedLogin());
        await _sut.PreStart(Mock.Of<IBus>());
        await configured.FaultAsync(RefusedLogin());
        await _sut.PreStop(Mock.Of<IBus>());
        var late = new FakeEndpoint(_sut, "registered-between-the-starts");
        await late.FaultAsync(RefusedLogin());
        _sut.FaultedEndpoints.Should().HaveCount(3);

        await StartBusAsync();

        await AdvanceUntilAsync(() => _sut.FaultedEndpoints.Count == 0);
        new[] { early, configured, late }.Should().OnlyContain(e => e.Starts == 1);
    }

    [Fact]
    public async Task BusStopsAndStartsDuringTheOutage_TheEndpointIsRestarted()
    {
        _loginRefused = true;
        await StartBusAsync();
        var endpoint = new FakeEndpoint(_sut, "queue");
        await endpoint.FaultAsync(RefusedLogin());
        await AdvanceUntilAsync(() => _logins.Count >= 1);

        await _sut.PreStop(Mock.Of<IBus>());
        await StartBusAsync();
        _loginRefused = false;

        await AdvanceUntilAsync(() => _sut.FaultedEndpoints.Count == 0);
        endpoint.Starts.Should().Be(1);
        _log.Count(LogLevel.Error, "Receive endpoint faulted: ").Should().Be(1);
    }

    /// <summary>The bus stop ends MassTransit's own retries, and the next start skips the endpoint as well.</summary>
    [Fact]
    public async Task BusStopsAndStartsWhileTheBrokerIsUnreachable_TheEndpointIsRestarted()
    {
        await StartBusAsync();
        var endpoint = new FakeEndpoint(_sut, "queue");
        await endpoint.FaultAsync(Unreachable());

        await _sut.PreStop(Mock.Of<IBus>());
        await StartBusAsync();

        await AdvanceUntilAsync(() => endpoint.Starts == 1);
        _log.Count(LogLevel.Error, "").Should().Be(0);
    }

    /// <summary>A replica that waits for an exclusive queue of another one is retried by MassTransit: not given up.</summary>
    [Fact]
    public async Task RestartedEndpointWaitsForAnExclusiveQueue_IsNotFaultedAnyMore()
    {
        await StartBusAsync();
        var standby = new FakeEndpoint(_sut, "standby") { LockedStarts = 1 };

        await standby.FaultAsync(RefusedLogin());
        await AdvanceUntilAsync(() => standby.Starts == 1 && _sut.FaultedEndpoints.Count == 0);
        for (var second = 0; second < 120; second++)
        {
            _time.Advance(TimeSpan.FromSeconds(1));
        }

        standby.Starts.Should().Be(1, "MassTransit retries it");
        _log.Count(LogLevel.Information, "Receive endpoint recovered: ").Should().Be(0);

        await standby.FaultAsync(RefusedLogin());
        _log.Count(LogLevel.Error, "Receive endpoint faulted: ").Should().Be(2, "the next outage is a new one");
        await AdvanceUntilAsync(() => _sut.FaultedEndpoints.Count == 0);
        standby.Starts.Should().Be(2);
    }

    [Fact]
    public async Task EndpointRemovedWhileItIsRestarted_IsNotStarted()
    {
        await StartBusAsync();
        var endpoint = new FakeEndpoint(_sut, "queue") { StopGate = new TaskCompletionSource() };
        await endpoint.FaultAsync(RefusedLogin());
        await AdvanceUntilAsync(() => endpoint.Stops == 1);

        var forget = _sut.ForgetAsync(endpoint.Endpoint, TestContext.Current.CancellationToken);
        forget.IsCompleted.Should().BeFalse("the caller's stop must come after the one under way");
        endpoint.StopGate.SetResult();
        await forget;

        endpoint.Starts.Should().Be(0);
        _sut.FaultedEndpoints.Should().BeEmpty();
    }

    /// <summary>The RabbitMQ client wraps a canceled login: it must neither break the bus stop nor the next start.</summary>
    [Fact]
    public async Task BusStopsDuringTheLoginCheck_TheStopSucceedsAndTheNextStartIsSupervised()
    {
        var checks = 0;
        using var sut = new EndpointRecoverySupervisor(_log, async cancellationToken =>
        {
            if (Interlocked.Increment(ref checks) > 1)
            {
                return;
            }

            try
            {
                await Task.Delay(Timeout.Infinite, cancellationToken);
            }
            catch (OperationCanceledException e)
            {
                throw new BrokerUnreachableException(e);
            }
        }, _time);
        await StartBusAsync(sut);
        await new FakeEndpoint(sut, "first").FaultAsync(RefusedLogin());
        await AdvanceUntilAsync(() => Volatile.Read(ref checks) == 1);

        await sut.PreStop(Mock.Of<IBus>()).WaitAsync(TimeSpan.FromSeconds(30), TestContext.Current.CancellationToken);

        await StartBusAsync(sut);
        var endpoint = new FakeEndpoint(sut, "second");
        await endpoint.FaultAsync(RefusedLogin());
        await AdvanceUntilAsync(() => endpoint.Starts == 1);
    }

    /// <summary>The stop of a removed endpoint can still report a refused login that was under way.</summary>
    [Fact]
    public async Task FaultAfterTheRemoval_IsIgnored()
    {
        await StartBusAsync();
        var endpoint = new FakeEndpoint(_sut, "queue");

        await _sut.ForgetAsync(endpoint.Endpoint, TestContext.Current.CancellationToken);
        await endpoint.FaultAsync(RefusedLogin());

        _sut.FaultedEndpoints.Should().BeEmpty();
    }

    private static Meshmakers.Octo.Common.DistributionEventHub.Messaging.CommandConsumerHost NewCommandHost() =>
        new(Microsoft.Extensions.Options.Options.Create(new Meshmakers.Octo.Common.DistributionEventHub.Configuration.BrokerTransportOptions()),
            new Meshmakers.Octo.Common.DistributionEventHub.Messaging.CommandEndpointRegistry(), Mock.Of<IServiceProvider>(),
            Microsoft.Extensions.Logging.Abstractions.NullLogger<Meshmakers.Octo.Common.DistributionEventHub.Messaging.CommandConsumerHost>.Instance);

    [Fact]
    public async Task HealthCheck_NamesTheFaultedEndpointsAndStaysDegraded()
    {
        _loginRefused = true;
        await StartBusAsync();
        await new FakeEndpoint(_sut, "orders").FaultAsync(RefusedLogin());
        var context = new HealthCheckContext
        {
            Registration = new HealthCheckRegistration("x", Mock.Of<IHealthCheck>(), HealthStatus.Degraded, null)
        };

        var result = await new EndpointRecoveryHealthCheck(_sut, NewCommandHost())
            .CheckHealthAsync(context, TestContext.Current.CancellationToken);

        result.Status.Should().Be(HealthStatus.Degraded);
        result.Description.Should().Contain("orders");
    }

    [Fact]
    public async Task Registration_HasNoReadyTag()
    {
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddDistributionEventHub(c => c.UniqueServiceAddress = "svc");
        await using var provider = services.BuildServiceProvider();

        var registration = provider.GetRequiredService<Microsoft.Extensions.Options.IOptions<HealthCheckServiceOptions>>()
            .Value.Registrations.Single(r => r.Name == EndpointRecoveryHealthCheck.Name);

        registration.Tags.Should().NotContain("ready", "a broker outage must not make a service unready");
        registration.FailureStatus.Should().Be(HealthStatus.Degraded);
    }

    [Fact]
    public async Task Metrics_ShowFaultedAndRecovered()
    {
        // A name of its own: other tests of the process emit on a meter of the same name.
        var queue = $"metric-{Random.Shared.Next()}";
        var counted = new ConcurrentDictionary<string, long>();
        var gauge = -1;
        using var listener = new MeterListener();
        listener.InstrumentPublished = (instrument, l) =>
        {
            if (instrument.Meter.Name == EndpointRecoveryMetrics.MeterName)
            {
                l.EnableMeasurementEvents(instrument);
            }
        };
        listener.SetMeasurementEventCallback<long>((instrument, value, tags, _) =>
        {
            if (tags[0].Value as string == queue)
            {
                counted.AddOrUpdate(instrument.Name, value, (_, sum) => sum + value);
            }
        });
        listener.SetMeasurementEventCallback<int>((_, value, tags, _) =>
        {
            if (tags[0].Value as string == queue)
            {
                gauge = value;
            }
        });
        listener.Start();
        await StartBusAsync();

        await new FakeEndpoint(_sut, queue).FaultAsync(RefusedLogin());
        listener.RecordObservableInstruments();
        gauge.Should().Be(1);

        await AdvanceUntilAsync(() => _sut.FaultedEndpoints.Count == 0);
        listener.RecordObservableInstruments();
        gauge.Should().Be(0);
        counted["octo.eventhub.endpoint.faults"].Should().Be(1);
        counted["octo.eventhub.endpoint.recoveries"].Should().Be(1);
    }

    [Theory]
    [InlineData("rabbitmq://host/p-octo%3A%3Aservice%3A%3AA-5f0c3a52-91b1-4b8e-9a53-0d7c2f1be001?temporary=true",
        "p-octo::service::A-5f0c3a52-91b1-4b8e-9a53-0d7c2f1be001", "p-octo::service::A-*")]
    [InlineData("rabbitmq://host/vhost/p-trigger-670000000000000000000002", "p-trigger-670000000000000000000002",
        "p-trigger-670000000000000000000002")]
    [InlineData("rabbitmq://host/pod1_dotnet_bus_4yyoyy8oyyyrw4iabdqq1ry8hy?temporary=true",
        "pod1_dotnet_bus_4yyoyy8oyyyrw4iabdqq1ry8hy", "bus")]
    public void Names_KeepTheQueueInTheLogAndDropTheRandomPartInTheMetric(string address, string name, string metric)
    {
        EndpointRecoveryMetrics.GetEndpointName(new Uri(address)).Should().Be(name);
        EndpointRecoveryMetrics.GetMetricName(name).Should().Be(metric);
    }

    private static RabbitMqConnectionException RefusedLogin() => new("refused",
        new BrokerUnreachableException(new AuthenticationFailureException("ACCESS_REFUSED")));

    private static RabbitMqConnectionException Unreachable() => new("down",
        new BrokerUnreachableException(new ConnectFailureException("refused", new IOException())));

    private Task StartBusAsync() => StartBusAsync(_sut);

    private static async Task StartBusAsync(EndpointRecoverySupervisor sut)
    {
        await sut.PreStart(Mock.Of<IBus>());
        await sut.PostStart(Mock.Of<IBus>(), Task.FromResult(Mock.Of<BusReady>()));
    }

    /// <summary>Moves the fake clock second by second; the real-time limit is only a guard against a hang.</summary>
    private async Task AdvanceUntilAsync(Func<bool> condition)
    {
        var guard = DateTime.UtcNow + TimeSpan.FromSeconds(60);
        while (!condition())
        {
            (DateTime.UtcNow < guard).Should().BeTrue("the condition must be reached");
            _time.Advance(TimeSpan.FromSeconds(1));
            await Task.Delay(1, TestContext.Current.CancellationToken);
        }
    }

    /// <summary>An endpoint that reports Ready or Faulted to the supervisor after a start, as MassTransit does.</summary>
    private sealed class FakeEndpoint
    {
        private readonly EndpointRecoverySupervisor _supervisor;
        private readonly Uri _address;
        private int _stops;
        private int _starts;

        public FakeEndpoint(EndpointRecoverySupervisor supervisor, string name)
        {
            _supervisor = supervisor;
            _address = new Uri($"rabbitmq://host/{name}");
            var endpoint = new Mock<IReceiveEndpoint>();
            endpoint.Setup(e => e.Stop(It.IsAny<CancellationToken>())).Returns(StopAsync);
            endpoint.Setup(e => e.Start(It.IsAny<CancellationToken>())).Returns(Start);
            Endpoint = endpoint.Object;
        }

        public IReceiveEndpoint Endpoint { get; }

        public int Stops => Volatile.Read(ref _stops);

        public int Starts => Volatile.Read(ref _starts);

        public int RefusedStarts { get; init; }

        /// <summary>Starts whose queue is held by another connection: a transient fault and no Ready.</summary>
        public int LockedStarts { get; init; }

        public int FailingStops { get; init; }

        public TaskCompletionSource? StopGate { get; init; }

        public Task FaultAsync(Exception exception) => _supervisor.Faulted(Mock.Of<ReceiveEndpointFaulted>(f =>
            f.Exception == exception && f.InputAddress == _address && f.ReceiveEndpoint == Endpoint));

        private async Task StopAsync()
        {
            if (Interlocked.Increment(ref _stops) <= FailingStops)
            {
                throw new InvalidOperationException("stop failed");
            }

            if (StopGate != null)
            {
                await StopGate.Task;
            }
        }

        private ReceiveEndpointHandle Start()
        {
            var start = Interlocked.Increment(ref _starts);
            return Mock.Of<ReceiveEndpointHandle>(h =>
                h.Ready == Task.Run(() => ReportAsync(start <= RefusedStarts, start <= LockedStarts)));
        }

        private async Task<ReceiveEndpointReady> ReportAsync(bool refused, bool locked)
        {
            if (locked)
            {
                await FaultAsync(new RabbitMqConnectionException("RESOURCE_LOCKED", new IOException()));
                return await new TaskCompletionSource<ReceiveEndpointReady>().Task;
            }

            if (refused)
            {
                await FaultAsync(RefusedLogin());
                throw RefusedLogin();
            }

            var ready = Mock.Of<ReceiveEndpointReady>(r => r.InputAddress == _address && r.ReceiveEndpoint == Endpoint);
            await _supervisor.Ready(ready);
            return ready;
        }
    }

    private sealed class RecordingLogger : ILogger
    {
        private readonly ConcurrentQueue<(LogLevel Level, string Message)> _entries = new();

        public int Count(LogLevel level, string start) =>
            _entries.Count(e => e.Level == level && e.Message.StartsWith(start, StringComparison.Ordinal));

        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;

        public bool IsEnabled(LogLevel logLevel) => true;

        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception,
            Func<TState, Exception?, string> formatter) => _entries.Enqueue((logLevel, formatter(state, exception)));
    }
}
