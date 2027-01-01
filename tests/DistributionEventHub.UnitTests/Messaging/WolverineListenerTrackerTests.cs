using FluentAssertions;
using Meshmakers.Octo.Common.DistributionEventHub.Messaging;
using Microsoft.Extensions.Logging;
using Wolverine;
using Wolverine.Runtime;
using Wolverine.Transports;
using Xunit;

namespace Meshmakers.Octo.Common.DistributionEventHub.UnitTests.Messaging;

/// <summary>The listeners of failed starts are found from the log entries of Wolverine, whatever level is configured.</summary>
public class WolverineListenerTrackerTests
{
    private const string Category = "Wolverine.RabbitMQ.Internal.RabbitMqListener";
    private static readonly Uri Queue = new("rabbitmq://queue/a");

    [Theory]
    [InlineData(LogLevel.Trace, 1)]
    [InlineData(LogLevel.Error, 0)]
    [InlineData(LogLevel.None, 0)]
    public void ListenerInALogEntry_IsALeftover_AndTheEntryIsWrittenOnlyWhenItsLevelAllows(LogLevel level, int written)
    {
        var log = new CountingProvider();
        using var factory = LoggerFactory.Create(b => b.SetMinimumLevel(level).AddProvider(log));
        var tracker = new WolverineListenerTracker(factory);
        var listener = new FakeListener(Queue);

        Open(tracker, listener);
        Open(tracker, listener);

        log.Entries.Should().Be(2 * written);
        tracker.TakeLeftovers(new Uri("rabbitmq://queue/b")).Should().BeEmpty("another queue");
        tracker.TakeLeftovers(Queue).Should().Equal(listener);
        tracker.TakeLeftovers(Queue).Should().BeEmpty("taken once");
    }

    [Fact]
    public void ListenerOfASuccessfulStart_IsNeverALeftover_AlsoWhenItOpensAChannelAgain()
    {
        var tracker = new WolverineListenerTracker(LoggerFactory.Create(_ => { }));
        var valid = new FakeListener(Queue);
        var failed = new FakeListener(Queue);
        Open(tracker, valid);
        tracker.Accept(valid);
        Open(tracker, valid);
        Open(tracker, failed);

        tracker.TakeLeftovers(Queue).Should().Equal(failed);
    }

    [Theory]
    [InlineData("Wolverine.Runtime.WolverineRuntime", true)]
    [InlineData(Category, false)]
    public void OtherCategoryOrSwitchedOff_NothingIsFound(string category, bool enabled)
    {
        var tracker = new WolverineListenerTracker(LoggerFactory.Create(_ => { })) { Enabled = enabled };
        Open(tracker, new FakeListener(Queue), category);

        tracker.TakeLeftovers(Queue).Should().BeEmpty();
    }

    /// <summary>A rebuild that was opening a channel while its listener was disposed brings up a consumer: it is cancelled.</summary>
    [Fact]
    public async Task DisposedListenerThatConsumesAgain_IsStopped()
    {
        var tracker = new WolverineListenerTracker(LoggerFactory.Create(_ => { }));
        var listener = new FakeListener(Queue);
        Open(tracker, listener);
        tracker.Ended(listener);
        tracker.TakeLeftovers(Queue).Should().BeEmpty();
        listener.Stopped.Task.IsCompleted.Should().BeFalse("it does not consume");

        listener.ConnectionState = TransportConnectionState.Connected;

        await listener.Stopped.Task.WaitAsync(TimeSpan.FromSeconds(10), TestContext.Current.CancellationToken);
    }

    /// <summary>The broker is slow: the channel opens at the end of the watch, the consumer comes after its first end.</summary>
    [Fact]
    public async Task DisposedListenerThatConsumesLongAfterItOpenedAChannel_IsStopped()
    {
        var tracker = new WolverineListenerTracker(LoggerFactory.Create(_ => { })) { WatchTime = TimeSpan.FromSeconds(4) };
        var listener = new FakeListener(Queue);
        tracker.Ended(listener);
        await Task.Delay(TimeSpan.FromSeconds(3), TestContext.Current.CancellationToken);
        Open(tracker, listener);
        await Task.Delay(TimeSpan.FromSeconds(2), TestContext.Current.CancellationToken);
        listener.Stopped.Task.IsCompleted.Should().BeFalse("it does not consume yet");

        listener.ConnectionState = TransportConnectionState.Connected;

        await listener.Stopped.Task.WaitAsync(TimeSpan.FromSeconds(10), TestContext.Current.CancellationToken);
    }

    /// <summary>The cancel fails once: it is tried again.</summary>
    [Fact]
    public async Task DisposedListenerWhoseCancelFails_IsStoppedWithTheNextTry()
    {
        var tracker = new WolverineListenerTracker(LoggerFactory.Create(_ => { }));
        var listener = new FakeListener(Queue) { FailedStops = 1, ConnectionState = TransportConnectionState.Connected };

        tracker.Ended(listener);

        await listener.Stopped.Task.WaitAsync(TimeSpan.FromSeconds(10), TestContext.Current.CancellationToken);
    }

    [Fact]
    public async Task DisposedListenerThatOpensAChannelMuchLater_IsStopped()
    {
        var tracker = new WolverineListenerTracker(LoggerFactory.Create(_ => { })) { WatchTime = TimeSpan.FromSeconds(1) };
        var listener = new FakeListener(Queue);
        tracker.Ended(listener);
        await Task.Delay(TimeSpan.FromSeconds(4), TestContext.Current.CancellationToken);

        listener.ConnectionState = TransportConnectionState.Connected;
        listener.Stopped.Task.IsCompleted.Should().BeFalse("nobody watches it any more");
        Open(tracker, listener);

        await listener.Stopped.Task.WaitAsync(TimeSpan.FromSeconds(10), TestContext.Current.CancellationToken);
    }

    /// <summary>
    ///     The listener is rebuilt once more while the watch waits for the answer to its cancel, which does not come any
    ///     more: the watch cancels again on the new channel. A watch of another queue does not wait for it.
    /// </summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task ListenerRebuiltWhileTheWatchWaitsForTheAnswer_IsCancelledAgain(bool newChannel)
    {
        var tracker = new WolverineListenerTracker(LoggerFactory.Create(_ => { }));
        var listener = new FakeListener(Queue) { ConnectionState = TransportConnectionState.Connected };
        var cancels = 0;
        var first = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var second = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        tracker.Ended(listener, () =>
        {
            if (Interlocked.Increment(ref cancels) == 1)
            {
                first.TrySetResult();
                return new TaskCompletionSource().Task;
            }

            second.TrySetResult();
            return Task.CompletedTask;
        });
        // The listener is disposed after that; the cancel of the first call stays.
        tracker.Ended(listener);
        await first.Task.WaitAsync(TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);

        var other = new FakeListener(new Uri("rabbitmq://queue/b")) { ConnectionState = TransportConnectionState.Connected };
        tracker.Ended(other);
        await other.Stopped.Task.WaitAsync(TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);
        await Task.Delay(500, TestContext.Current.CancellationToken);
        cancels.Should().Be(1, "the watch still waits for the answer");

        if (newChannel)
        {
            Open(tracker, listener);
        }
        else
        {
            listener.ConnectionState = TransportConnectionState.Disconnected;
            await Task.Delay(1000, TestContext.Current.CancellationToken);
            cancels.Should().Be(1, "it does not consume");
            listener.ConnectionState = TransportConnectionState.Connected;
        }

        await second.Task.WaitAsync(TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);
        await Task.Delay(1000, TestContext.Current.CancellationToken);
        cancels.Should().Be(2, "the second one was answered");
    }

    /// <summary>The broker never answers: the watch ends its wait, and the next channel of the listener is still noticed.</summary>
    [Fact]
    public async Task CancelWithoutAnAnswer_TheWatchWaitsNotLongerThanItsLimit()
    {
        var tracker = new WolverineListenerTracker(LoggerFactory.Create(_ => { }))
        {
            WatchTime = TimeSpan.FromSeconds(1), CancelLimit = TimeSpan.FromSeconds(1)
        };
        var listener = new FakeListener(Queue) { ConnectionState = TransportConnectionState.Connected };
        var cancels = 0;
        tracker.Ended(listener, () =>
        {
            Interlocked.Increment(ref cancels);
            return new TaskCompletionSource().Task;
        });
        await Task.Delay(3000, TestContext.Current.CancellationToken);
        cancels.Should().Be(1, "the broker got the cancel");

        Open(tracker, listener);

        await Task.Delay(1000, TestContext.Current.CancellationToken);
        cancels.Should().Be(2, "the listener consumes on a new channel");
    }

    /// <summary>A stop waits for it: only a channel this listener opens from now on ends the wait, and only one wait.</summary>
    [Fact]
    public void NextChannel_EndsWithTheNextChannelOfThisListenerOnly()
    {
        var tracker = new WolverineListenerTracker(LoggerFactory.Create(_ => { }));
        var listener = new FakeListener(Queue);
        Open(tracker, listener);
        var next = tracker.NextChannel(listener);

        Open(tracker, new FakeListener(Queue));
        tracker.CreateLogger(Category).LogError("Error trying to start a new Rabbit MQ channel for {Endpoint}", listener);
        next.IsCompleted.Should().BeFalse("another listener, and a channel that did not open");
        // Also an information with the listener as a value, but written after the rebuild, without a new channel.
        tracker.CreateLogger(Category)
            .LogInformation("Rebuilt Rabbit MQ {Role} agent {Agent} after a failed connection recovery", "Listening", listener);
        next.IsCompleted.Should().BeFalse("the entry after a rebuild does not open a channel");

        Open(tracker, listener);
        next.IsCompleted.Should().BeTrue();
        tracker.NextChannel(listener).IsCompleted.Should().BeFalse("it waits for the one after that");
    }

    private static void Open(WolverineListenerTracker tracker, FakeListener listener, string category = Category) =>
        tracker.CreateLogger(category).LogInformation("Opened a new channel for Wolverine endpoint {Endpoint}", listener);

    private sealed class FakeListener(Uri address) : IListener, IReportConnectionState
    {
        public TaskCompletionSource Stopped { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public int FailedStops { get; set; }

        public Uri Address { get; } = address;

        public TransportConnectionState ConnectionState { get; set; } = TransportConnectionState.Disconnected;

        public IHandlerPipeline? Pipeline => null;

        public ValueTask CompleteAsync(Envelope envelope) => ValueTask.CompletedTask;

        public ValueTask DeferAsync(Envelope envelope) => ValueTask.CompletedTask;

        public ValueTask StopAsync()
        {
            if (FailedStops-- > 0)
            {
                throw new InvalidOperationException("The channel is just closing");
            }

            Stopped.TrySetResult();
            return ValueTask.CompletedTask;
        }

        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }

    private sealed class CountingProvider : ILoggerProvider, ILogger
    {
        public int Entries { get; private set; }

        public ILogger CreateLogger(string categoryName) => this;

        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;

        public bool IsEnabled(LogLevel logLevel) => true;

        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception,
            Func<TState, Exception?, string> formatter) => Entries++;

        public void Dispose()
        {
        }
    }
}
