using System.Diagnostics;
using System.Net;
using System.Net.Sockets;
using FluentAssertions;
using Meshmakers.Octo.Common.DistributionEventHub.Configuration;
using Meshmakers.Octo.Common.DistributionEventHub.Messaging;
using Meshmakers.Octo.Common.DistributionEventHub.Scheduling;
using Meshmakers.Octo.Common.DistributionEventHub.Services;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Xunit;

namespace Meshmakers.Octo.Common.DistributionEventHub.UnitTests.Services;

/// <summary>
///     A stop of the hub ends within a bounded time when the broker cannot be reached (AB#11755, decision on the stop
///     hang): <see cref="IEventHubControl.StopAsync" /> and the disposal of the container while the start of the event
///     host still waits for the broker (Wolverine retries it 20 times, 5 s apart, and ignores the token of its start),
///     and the stop of the command host and the scheduler against a port nobody listens on or a name that does not
///     resolve. The bound is the one origin/main kept for an offline stop of the adapter (about 8 s).
/// </summary>
public class EventHubStopWithoutBrokerTests(ITestOutputHelper output)
{
    private static readonly TimeSpan Bound = TimeSpan.FromSeconds(8);

    /// <summary>A wall that fails a hang with the timings instead of blocking the whole run.</summary>
    private static readonly TimeSpan Hang = TimeSpan.FromSeconds(60);

    public sealed class DeadEvent
    {
    }

    public sealed class DeadCommand
    {
    }

    public static TheoryData<string> Modes => ["connectionRefused", "nameNotResolving"];

    private static int ClosedPort()
    {
        var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        var port = ((IPEndPoint)listener.LocalEndpoint).Port;
        listener.Stop();
        return port;
    }

    private static (string Host, int Port) Endpoint(string mode) =>
        mode == "nameNotResolving" ? ("octo-centre.invalid", 5672) : ("127.0.0.1", ClosedPort());

    private ServiceProvider Build(string mode)
    {
        var (host, port) = Endpoint(mode);
        var services = new ServiceCollection();
        services.AddLogging(b => b.AddProvider(new OutputLoggerProvider(output)).SetMinimumLevel(LogLevel.Information));
        services.AddDistributionEventHubWithOptions(options =>
        {
            options.InstancePrefix = "test";
            options.BrokerHost = host;
            options.BrokerPort = (ushort)port;
            options.BrokerUser = "unused";
            options.BrokerPassword = "unused";
        }, configuration =>
        {
            configuration.AutomaticallyStartBusDuringStartup = false;
            configuration.UniqueServiceAddress = "stop_test";
            configuration.AddHangfireMessageScheduler();
        });
        var provider = services.BuildServiceProvider();
        var control = provider.GetRequiredService<IEventHubControl>();
        control.RegisterRoutedEventConsumer<DeadEvent>("dead-event", _ => Task.CompletedTask);
        control.RegisterCommandConsumer<DeadCommand>("dead-command", (_, _) => Task.CompletedTask);
        return provider;
    }

    private static async Task<TimeSpan> MeasureAsync(Task task, string what)
    {
        var sw = Stopwatch.StartNew();
        var finished = await Task.WhenAny(task, Task.Delay(Hang, TestContext.Current.CancellationToken)) == task;
        finished.Should().BeTrue($"{what} must not hang");
        return sw.Elapsed;
    }

    /// <summary>The start the service host makes: no token of its own, it waits for the broker.</summary>
    private static async Task<Task> StartInFlightAsync(ServiceProvider provider)
    {
        var start = Task.Run(() => provider.GetRequiredService<IEventHubControl>().StartAsync(CancellationToken.None),
            TestContext.Current.CancellationToken);
        // Wolverine is in its first retry of the broker by now.
        await Task.Delay(TimeSpan.FromSeconds(1), TestContext.Current.CancellationToken);
        start.IsCompleted.Should().BeFalse("the start waits for the broker");
        return start;
    }

    [Theory]
    [MemberData(nameof(Modes))]
    public async Task TheControlStop_WhileTheStartWaitsForTheBroker_EndsWithinTheBound(string mode)
    {
        await using var provider = Build(mode);
        var start = await StartInFlightAsync(provider);

        var stopTime = await MeasureAsync(provider.GetRequiredService<IEventHubControl>()
            .StopAsync(TestContext.Current.CancellationToken), "the stop");

        output.WriteLine($"{mode}: stop after {stopTime.TotalSeconds:F1} s");
        stopTime.Should().BeLessThan(Bound);
        var startTime = await MeasureAsync(start.ContinueWith(_ => { }, TestContext.Current.CancellationToken), "the start");
        output.WriteLine($"{mode}: start ended {startTime.TotalSeconds:F1} s after the stop");
        start.IsCanceled.Should().BeTrue("a start that a stop cancelled ends as canceled, not as a fault");
    }

    [Theory]
    [MemberData(nameof(Modes))]
    public async Task TheDisposalOfTheContainer_WhileTheStartWaitsForTheBroker_EndsWithinTheBound(string mode)
    {
        var provider = Build(mode);
        await StartInFlightAsync(provider);

        var disposeTime = await MeasureAsync(provider.DisposeAsync().AsTask(), "the disposal");

        output.WriteLine($"{mode}: dispose after {disposeTime.TotalSeconds:F1} s");
        disposeTime.Should().BeLessThan(Bound);
    }

    [Theory]
    [MemberData(nameof(Modes))]
    public async Task CommandHostAndScheduler_StopWithinTheBound_WhileTheyWaitForTheBroker(string mode)
    {
        await using var provider = Build(mode);
        var commands = provider.GetRequiredService<CommandConsumerHost>();
        var scheduler = provider.GetRequiredService<ISchedulerHost>();
        using var startTimeout = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken);
        startTimeout.CancelAfter(TimeSpan.FromSeconds(2));
        try
        {
            await scheduler.StartAsync(startTimeout.Token);
            await commands.StartAsync(startTimeout.Token);
        }
        catch (OperationCanceledException)
        {
            // the first round of the endpoints did not finish: they keep trying
        }

        var schedulerTime = await MeasureAsync(scheduler.StopAsync(TestContext.Current.CancellationToken), "the scheduler stop");
        var commandsTime = await MeasureAsync(commands.StopAsync(TestContext.Current.CancellationToken), "the command host stop");

        output.WriteLine($"{mode}: scheduler stop {schedulerTime.TotalSeconds:F1} s, command host stop {commandsTime.TotalSeconds:F1} s");
        schedulerTime.Should().BeLessThan(Bound);
        commandsTime.Should().BeLessThan(Bound);
    }

    private sealed class OutputLoggerProvider(ITestOutputHelper output) : ILoggerProvider
    {
        public ILogger CreateLogger(string categoryName) => new OutputLogger(output, categoryName);

        public void Dispose()
        {
        }
    }

    private sealed class OutputLogger(ITestOutputHelper output, string category) : ILogger
    {
        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;

        public bool IsEnabled(LogLevel logLevel) => true;

        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception,
            Func<TState, Exception?, string> formatter)
        {
            try
            {
                output.WriteLine($"[{DateTime.UtcNow:HH:mm:ss.fff}] {logLevel} {category}: {formatter(state, exception)}");
            }
            catch (InvalidOperationException)
            {
                // the test is over
            }
        }
    }
}
