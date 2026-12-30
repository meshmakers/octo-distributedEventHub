using FluentAssertions;
using Meshmakers.Octo.Common.DistributionEventHub.Messaging;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging.Abstractions;
using Xunit;

namespace Meshmakers.Octo.Common.DistributionEventHub.UnitTests.Messaging;

/// <summary>
///     A handler that fails because the service's container is disposed during a shutdown is neither retried nor
///     moved to the error queue; the same failure outside a shutdown keeps the retry and the error queue (no requeue loop).
///     Per-instance endpoints get an error queue that does not outlive them; durable shared queues keep theirs.
/// </summary>
public class ShutdownAndErrorQueueTests
{
    public sealed class Probe
    {
        public string Id { get; init; } = "";
    }

    private sealed class Run
    {
        public int Calls;
        public int MovedToErrorQueue;
    }

    private static EventListenerHandler<Probe> Handler(Run run, Func<Exception?> failure, bool stopping) =>
        new("svc-queue",
            (_, _) =>
            {
                run.Calls++;
                return failure() is { } e ? Task.FromException(e) : Task.CompletedTask;
            },
            (_, _) =>
            {
                run.MovedToErrorQueue++;
                return Task.CompletedTask;
            },
            NullLogger.Instance,
            [TimeSpan.Zero, TimeSpan.Zero, TimeSpan.Zero],
            () => stopping);

    [Fact]
    public async Task DisposedContainer_WhileStopping_NoRetryNoErrorQueueHandedBackToTheBroker()
    {
        var run = new Run();
        var handler = Handler(run, () => new ObjectDisposedException("IServiceProvider"), stopping: true);

        var act = () => handler.HandleMessageAsync(new Probe(), CancellationToken.None);

        await act.Should().ThrowAsync<ListenerShutdownException>();
        run.Calls.Should().Be(1, "a disposed container cannot recover: no retry");
        run.MovedToErrorQueue.Should().Be(0);
    }

    [Fact]
    public async Task DisposedContainerInsideAnAggregate_WhileStopping_HandedBackToTheBroker()
    {
        // Several consumers of one queue fail together (ListenerSpec.Merge): the disposed container is inside.
        var run = new Run();
        var handler = Handler(run,
            () => new AggregateException(new InvalidOperationException("x"),
                new ObjectDisposedException("IServiceProvider")), stopping: true);

        var act = () => handler.HandleMessageAsync(new Probe(), CancellationToken.None);

        await act.Should().ThrowAsync<ListenerShutdownException>();
        run.Calls.Should().Be(1);
        run.MovedToErrorQueue.Should().Be(0);
    }

    [Fact]
    public async Task ObjectDisposed_OutsideAShutdown_RetriedAndMovedToTheErrorQueue()
    {
        // A real bug (a consumer uses something it disposed itself): normal path, never an endless requeue.
        var run = new Run();
        var handler = Handler(run, () => new ObjectDisposedException("IServiceProvider"), stopping: false);

        await handler.HandleMessageAsync(new Probe(), CancellationToken.None);

        run.Calls.Should().Be(4, "one call and three retries");
        run.MovedToErrorQueue.Should().Be(1);
    }

    [Fact]
    public async Task OtherFailure_WhileStopping_RetriedAndMovedToTheErrorQueue()
    {
        var run = new Run();
        var handler = Handler(run, () => new InvalidOperationException("broken"), stopping: true);

        await handler.HandleMessageAsync(new Probe(), CancellationToken.None);

        run.Calls.Should().Be(4);
        run.MovedToErrorQueue.Should().Be(1);
    }

    [Fact]
    public async Task ShutdownStartsDuringTheRetries_LaterAttemptIsHandedBack()
    {
        // The container is flagged disposed before the hub's own dispose marks it stopping: the next attempt sees it.
        var run = new Run();
        var stopping = false;
        var handler = new EventListenerHandler<Probe>("svc-queue",
            (_, _) =>
            {
                run.Calls++;
                stopping = true;
                return Task.FromException(new ObjectDisposedException("IServiceProvider"));
            },
            (_, _) =>
            {
                run.MovedToErrorQueue++;
                return Task.CompletedTask;
            },
            NullLogger.Instance, [TimeSpan.Zero, TimeSpan.Zero, TimeSpan.Zero], () => stopping);

        var act = () => handler.HandleMessageAsync(new Probe(), CancellationToken.None);

        await act.Should().ThrowAsync<ListenerShutdownException>();
        run.Calls.Should().Be(1);
        run.MovedToErrorQueue.Should().Be(0);
    }

    private static ListenerSpec Spec(bool durable, bool autoDelete, bool exclusive) => new()
    {
        QueueName = "q",
        MessageType = typeof(Probe),
        Durable = durable,
        AutoDelete = autoDelete,
        Exclusive = exclusive,
        Handler = (_, _) => Task.CompletedTask
    };

    [Theory]
    [InlineData(false, false, true)] // the service queue of the instance (AddBroadcastEventConsumer)
    [InlineData(false, true, true)] // a topic consumer (RegisterRoutedEventConsumer with a routing key)
    [InlineData(false, false, false)] // any other non-durable queue
    public void ErrorQueue_PerInstanceEndpoint_NotDurableExpiresAndAutoDeleteExchange(bool durable, bool autoDelete,
        bool exclusive)
    {
        var spec = Spec(durable, autoDelete, exclusive);

        WolverineMessagingHost.IsPerInstance(spec).Should().BeTrue();
        var (errorDurable, autoDeleteExchange, arguments) = WolverineMessagingHost.ErrorQueueTopology(spec);

        errorDurable.Should().BeFalse();
        autoDeleteExchange.Should().BeTrue();
        arguments.Should().ContainKey("x-expires")
            .WhoseValue.Should().Be((long)TimeSpan.FromHours(24).TotalMilliseconds);
    }

    [Theory]
    [InlineData(true, false)] // a routed event queue shared by the replicas
    [InlineData(true, true)]
    public void ErrorQueue_DurableSharedQueue_StaysDurable(bool durable, bool autoDelete)
    {
        var spec = Spec(durable, autoDelete, exclusive: false);

        WolverineMessagingHost.IsPerInstance(spec).Should().BeFalse();
        var (errorDurable, autoDeleteExchange, arguments) = WolverineMessagingHost.ErrorQueueTopology(spec);

        errorDurable.Should().BeTrue();
        autoDeleteExchange.Should().BeFalse();
        arguments.Should().BeNull();
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void AddDistributionEventHub_RegistersTheShutdownServiceInBothStartModes(bool automaticStart)
    {
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddDistributionEventHubWithOptions(o => o.InstancePrefix = "unit", config =>
        {
            config.UniqueServiceAddress = "Svc";
            config.AutomaticallyStartBusDuringStartup = automaticStart;
        });

        services.Should().Contain(d =>
            d.ServiceType == typeof(IHostedService) && d.ImplementationType == typeof(EventHubShutdownService));
    }
}
