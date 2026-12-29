using System.Collections.Concurrent;
using FluentAssertions;
using Meshmakers.Octo.Common.DistributionEventHub.Configuration;
using Meshmakers.Octo.Common.DistributionEventHub.Configuration.Options;
using Meshmakers.Octo.Common.DistributionEventHub.Consumers;
using Meshmakers.Octo.Common.DistributionEventHub.IntegrationTests.Fixtures;
using Meshmakers.Octo.Common.DistributionEventHub.Messaging;
using Meshmakers.Octo.Common.DistributionEventHub.Services;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Xunit;

namespace Meshmakers.Octo.Common.DistributionEventHub.IntegrationTests.Messaging;

public sealed class ShutdownBroadcast
{
    public string Id { get; init; } = "";
}

public sealed class ShutdownRouted
{
    public string Id { get; init; } = "";
}

/// <summary>What the consumers of one instance received; <see cref="Fail" /> decides how they fail.</summary>
public sealed class ShutdownLedger
{
    public ConcurrentQueue<string> Received { get; } = new();

    public int Calls;

    /// <summary>The exception the consumers throw, or null to consume the message.</summary>
    public Func<Exception?> Fail { get; set; } = () => null;

    /// <summary>How long a consumer works on a message.</summary>
    public TimeSpan Work { get; set; } = TimeSpan.Zero;
}

public sealed class ShutdownBroadcastConsumer(ShutdownLedger ledger) : IDistributedConsumer<ShutdownBroadcast>
{
    public async Task ConsumeAsync(IDistributedContext<ShutdownBroadcast> context)
    {
        Interlocked.Increment(ref ledger.Calls);
        if (ledger.Work > TimeSpan.Zero)
        {
            await Task.Delay(ledger.Work);
        }

        if (ledger.Fail() is { } failure)
        {
            throw failure;
        }

        ledger.Received.Enqueue(context.Message.Id);
    }
}

public sealed class ShutdownRoutedConsumer(ShutdownLedger ledger) : IDistributedConsumer<ShutdownRouted>
{
    public Task ConsumeAsync(IDistributedContext<ShutdownRouted> context)
    {
        Interlocked.Increment(ref ledger.Calls);
        if (ledger.Fail() is { } failure)
        {
            throw failure;
        }

        ledger.Received.Enqueue(context.Message.Id);
        return Task.CompletedTask;
    }
}

/// <summary>Records every log entry with the type names of its exception chain.</summary>
public sealed class ShutdownLog : ILoggerProvider, ILogger
{
    private readonly ConcurrentQueue<(LogLevel Level, string Message, string Exceptions)> _entries = new();

    public IReadOnlyCollection<(LogLevel Level, string Message, string Exceptions)> Entries => _entries.ToArray();

    public ILogger CreateLogger(string categoryName) => this;

    public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;

    public bool IsEnabled(LogLevel logLevel) => true;

    public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception,
        Func<TState, Exception?, string> formatter)
    {
        var names = new List<string>();
        for (var e = exception; e != null; e = e.InnerException)
        {
            names.Add(e.GetType().Name);
        }

        _entries.Enqueue((logLevel, formatter(state, exception), string.Join(",", names)));
    }

    public string Tail(int count) => string.Join(" // ", _entries.Where(e => e.Level >= LogLevel.Information)
        .TakeLast(count).Select(e => $"{e.Level}: {e.Message} [{e.Exceptions}]"));

    public void Dispose()
    {
    }
}

/// <summary>
///     A graceful shutdown of a service that uses the event hub (manual start) raises no
///     <see cref="ObjectDisposedException" /> and writes no fault to an error queue, also while broadcasts keep arriving;
///     a message that could not run during the shutdown stays in its shared queue for the next instance; the error queue of
///     a per-instance queue is not durable and expires.
/// </summary>
[Collection("RabbitMQ")]
[Trait("Category", "Integration")]
public class ShutdownTests(RabbitMqFixture rabbitMq)
{
    private readonly string _prefix = $"shutdown-{Guid.NewGuid():N}";

    /// <summary>Starts the hub like EventHubStartupService and publishes a broadcast when it stops, like the heartbeat's withdrawal.</summary>
    private sealed class StartAndWithdrawService(IEventHubControl control, IDistributionEventHubService hub)
        : IHostedService
    {
        public Task StartAsync(CancellationToken cancellationToken) => control.StartAsync(cancellationToken);

        public Task StopAsync(CancellationToken cancellationToken) =>
            hub.PublishAsync(new ShutdownBroadcast { Id = "withdrawn" }, cancellationToken);
    }

    private void Configure(IServiceCollection services, string name, ShutdownLedger ledger, ShutdownLog? log,
        Action<IDistributionEventHubConfiguration> register)
    {
        services.AddLogging(b =>
        {
            b.SetMinimumLevel(LogLevel.Debug);
            if (log != null)
            {
                b.AddProvider(log);
            }
        });
        services.AddSingleton(ledger);
        services.Configure<DistributionEventHubOptions>(o =>
        {
            o.InstancePrefix = _prefix;
            o.BrokerHost = rabbitMq.Host;
            o.BrokerPort = (ushort)rabbitMq.Port;
            o.BrokerUser = rabbitMq.Username;
            o.BrokerPassword = rabbitMq.Password;
        });
        services.AddDistributionEventHub(config =>
        {
            config.UniqueServiceAddress = name;
            config.AutomaticallyStartBusDuringStartup = false;
            register(config);
        });
    }

    private async Task<ServiceProvider> StartInstanceAsync(string name, ShutdownLedger ledger, ShutdownLog? log,
        Action<IDistributionEventHubConfiguration> register)
    {
        var services = new ServiceCollection();
        Configure(services, name, ledger, log, register);
        var provider = services.BuildServiceProvider();
        await provider.GetRequiredService<IEventHubControl>().StartAsync();
        return provider;
    }

    /// <summary>Publishes broadcasts as other pods of a rollout do, until cancelled.</summary>
    private static async Task<int> PublishUntilAsync(IDistributionEventHubService hub, CancellationToken stop)
    {
        var sent = 0;
        while (!stop.IsCancellationRequested)
        {
            await hub.PublishAsync(new ShutdownBroadcast { Id = "traffic-" + sent++ });
            try
            {
                await Task.Delay(20, stop);
            }
            catch (OperationCanceledException)
            {
                break;
            }
        }

        return sent;
    }

    private async Task<List<string>> ErrorQueueLinesAsync() =>
        (await rabbitMq.DumpTopologyAsync(_prefix)).Where(l => l.Contains("_error", StringComparison.Ordinal)).ToList();

    private static void AssertNoShutdownFault(ShutdownLog log)
    {
        log.Entries.Where(e => e.Exceptions.Contains(nameof(ObjectDisposedException), StringComparison.Ordinal))
            .Should().BeEmpty("no handler may run into a disposed container: " + log.Tail(10));
        log.Entries.Where(e => e.Message.Contains("faulted", StringComparison.Ordinal) ||
                               e.Message.Contains("retrying", StringComparison.Ordinal))
            .Should().BeEmpty("nothing is retried or moved to an error queue: " + log.Tail(10));
    }

    [Fact]
    public async Task GracefulHostStop_BroadcastsDuringTheStop_NoObjectDisposedNoFaultNoErrorQueue()
    {
        var ledger = new ShutdownLedger { Work = TimeSpan.FromMilliseconds(10) };
        var log = new ShutdownLog();
        var builder = Host.CreateApplicationBuilder();
        builder.Logging.ClearProviders();
        Configure(builder.Services, "ShutdownService", ledger, log,
            c => c.AddBroadcastEventConsumer<ShutdownBroadcastConsumer, ShutdownBroadcast>());
        builder.Services.AddHostedService<StartAndWithdrawService>();
        var host = builder.Build();
        await host.StartAsync(TestContext.Current.CancellationToken);

        await using var publisher = await StartInstanceAsync("Publisher", new ShutdownLedger(), null, _ => { });
        var hub = publisher.GetRequiredService<IDistributionEventHubService>();
        await hub.PublishAsync(new ShutdownBroadcast { Id = "hello" });
        await TestHelpers.WaitForCondition(() => ledger.Received.Contains("hello"), TimeSpan.FromSeconds(20));

        using var stopTraffic = new CancellationTokenSource();
        var traffic = PublishUntilAsync(hub, stopTraffic.Token);
        await Task.Delay(500, TestContext.Current.CancellationToken);

        await host.StopAsync(TestContext.Current.CancellationToken);

        // The hub ended with the service host, before the container is disposed.
        host.Services.GetRequiredService<WolverineMessagingHost>().IsStarted.Should().BeFalse();
        ledger.Received.Should().Contain("withdrawn",
            "the broadcast sent while the hosted services stop is still sent and received");

        await Task.Delay(1000, TestContext.Current.CancellationToken);
        host.Dispose();
        await Task.Delay(1000, TestContext.Current.CancellationToken);
        await stopTraffic.CancelAsync();
        (await traffic).Should().BeGreaterThan(10, "broadcasts kept arriving during the stop");
        await Task.Delay(1000, TestContext.Current.CancellationToken);

        AssertNoShutdownFault(log);
        (await ErrorQueueLinesAsync()).Should().BeEmpty();
    }

    [Fact]
    public async Task ContainerDisposedWithoutAHostStop_BroadcastsArriving_NoFaultNoErrorQueue()
    {
        // The repro of the bug: the root container is disposed while the event host still receives broadcasts.
        var ledger = new ShutdownLedger { Work = TimeSpan.FromMilliseconds(10) };
        var log = new ShutdownLog();
        var service = await StartInstanceAsync("DisposedService", ledger, log,
            c => c.AddBroadcastEventConsumer<ShutdownBroadcastConsumer, ShutdownBroadcast>());
        await using var publisher = await StartInstanceAsync("Publisher", new ShutdownLedger(), null, _ => { });
        var hub = publisher.GetRequiredService<IDistributionEventHubService>();
        await hub.PublishAsync(new ShutdownBroadcast { Id = "hello" });
        await TestHelpers.WaitForCondition(() => ledger.Received.Contains("hello"), TimeSpan.FromSeconds(20));

        using var stopTraffic = new CancellationTokenSource();
        var traffic = PublishUntilAsync(hub, stopTraffic.Token);
        await Task.Delay(500, TestContext.Current.CancellationToken);

        await service.DisposeAsync();
        await Task.Delay(1000, TestContext.Current.CancellationToken);
        await stopTraffic.CancelAsync();
        await traffic;
        await Task.Delay(1000, TestContext.Current.CancellationToken);

        log.Entries.Where(e => e.Message.Contains("faulted", StringComparison.Ordinal))
            .Should().BeEmpty(log.Tail(10));
        (await ErrorQueueLinesAsync()).Should().BeEmpty();
    }

    [Fact]
    public async Task SharedDurableQueue_ContainerDisposedWhileStopping_MessageStaysForTheNextInstance()
    {
        var failing = new ShutdownLedger { Fail = () => new ObjectDisposedException("IServiceProvider") };
        var log = new ShutdownLog();
        var first = await StartInstanceAsync("SharedService", failing, log,
            c => c.AddRoutedEventConsumer<ShutdownRoutedConsumer, ShutdownRouted>("shutdown-shared"));
        first.GetRequiredService<WolverineMessagingHost>().MarkStopping();

        await await first.GetRequiredService<IDistributionEventHubService>().SendAsync(
            new Uri("queue:shutdown-shared"), new ShutdownRouted { Id = "kept" },
            TestContext.Current.CancellationToken);
        // Handed back and delivered again (more often than a counted requeue allows), once per pause while it stops.
        await TestHelpers.WaitForCondition(() => Volatile.Read(ref failing.Calls) >= 4, TimeSpan.FromSeconds(30));

        await first.GetRequiredService<IEventHubControl>().StopAsync(TestContext.Current.CancellationToken);
        await first.DisposeAsync();

        var queue = _prefix + "-shutdown-shared";
        long? left = null;
        for (var i = 0; i < 50 && left != 1; i++)
        {
            left = await rabbitMq.CountMessagesAsync(queue);
            if (left != 1)
            {
                await Task.Delay(200, TestContext.Current.CancellationToken);
            }
        }

        left.Should().Be(1, "the message was handed back to the broker, not acknowledged (calls {0}): {1}",
            Volatile.Read(ref failing.Calls), log.Tail(25));
        log.Entries.Where(e => e.Message.Contains("retrying", StringComparison.Ordinal) ||
                               e.Message.Contains("faulted", StringComparison.Ordinal))
            .Should().BeEmpty(log.Tail(10));
        (await ErrorQueueLinesAsync()).Should().BeEmpty();

        var next = new ShutdownLedger();
        await using var second = await StartInstanceAsync("SharedService", next, null,
            c => c.AddRoutedEventConsumer<ShutdownRoutedConsumer, ShutdownRouted>("shutdown-shared"));
        await TestHelpers.WaitForCondition(() => next.Received.Contains("kept"), TimeSpan.FromSeconds(20));
    }

    [Fact]
    public async Task FaultedBroadcastOfAPerInstanceQueue_ErrorQueueNotDurableWithExpiryAndAutoDeleteExchange()
    {
        var ledger = new ShutdownLedger { Fail = () => new InvalidOperationException("scripted failure") };
        await using var service = await StartInstanceAsync("FaultingService", ledger, null,
            c => c.AddBroadcastEventConsumer<ShutdownBroadcastConsumer, ShutdownBroadcast>());
        await service.GetRequiredService<IDistributionEventHubService>()
            .PublishAsync(new ShutdownBroadcast { Id = "broken" });

        // One call and three retries (1 s, 5 s, 15 s), then the error queue.
        await TestHelpers.WaitForCondition(() => Volatile.Read(ref ledger.Calls) >= 4, TimeSpan.FromSeconds(60));
        List<string> lines = [];
        for (var i = 0; i < 50 && lines.Count(l => l.StartsWith("queue ", StringComparison.Ordinal)) == 0; i++)
        {
            await Task.Delay(200, TestContext.Current.CancellationToken);
            lines = await ErrorQueueLinesAsync();
        }

        var queueLine = lines.Should().ContainSingle(l => l.StartsWith("queue ", StringComparison.Ordinal)).Subject;
        queueLine.Should().Contain("-octo::service::FaultingService-").And.Contain("durable=false")
            .And.Contain("x-expires").And.Contain("86400000");
        lines.Should().ContainSingle(l => l.StartsWith("exchange ", StringComparison.Ordinal)).Which
            .Should().Contain("durable=false").And.Contain("auto_delete=true");
        var name = queueLine.Split(' ')[1];
        (await rabbitMq.CountMessagesAsync(name)).Should().Be(1, "the faulted message is kept for diagnosis");
    }
}
