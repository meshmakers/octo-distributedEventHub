using System.Runtime.CompilerServices;
using Microsoft.Extensions.Logging;
using Wolverine.Transports;

namespace Meshmakers.Octo.Common.DistributionEventHub.Messaging;

/// <summary>
///     Knows every RabbitMQ listener Wolverine creates in one Wolverine host, also those whose start failed, so that they
///     can be disposed. It is the logger factory of that host and passes every log entry on to the real one.
///     <para>
///         Why: Wolverine registers a listener with the monitor of its connection in the constructor. When its start fails
///         afterwards, nobody gets a reference to it (<c>ListeningAgent.Listener</c> stays empty), but the monitor rebuilds
///         it with the next recovery of the connection: every failed start left one more consumer with an old handler on
///         the queue. Wolverine's public API does not hand out such a listener.
///     </para>
///     <para>
///         Read in WolverineFx.RabbitMQ 7.4.2 (<c>RabbitMqChannelAgent</c>, <c>RabbitMqTransport.buildListener</c>): the
///         start of a listener logs either "Opened a new channel for Wolverine endpoint {Endpoint}" or "Error trying to start
///         a new Rabbit MQ channel for {Endpoint}", with the listener itself as the value of <c>Endpoint</c>. To find a
///         listener, the texts and the name do not matter, only that the listener is a value of an entry of a
///         <c>Wolverine.RabbitMQ</c> category. <see cref="NextChannel" /> needs the text of the first one
///         (<see cref="OpenedChannel" />): Wolverine writes other information entries with the listener as well, such as
///         "Rebuilt Rabbit MQ {Role} agent {Agent} after a failed connection recovery".
///     </para>
///     <para>
///         On an upgrade of Wolverine: check that this still holds, or whether a failed start disposes its listener now
///         (then this class can go). <c>FailedStartTests</c> fails when it does not hold; in production the
///         event host then replaces the whole Wolverine host (<see cref="WolverineMessagingHost" />, warning in the log).
///     </para>
/// </summary>
internal sealed class WolverineListenerTracker(ILoggerFactory inner) : ILoggerFactory
{
    private const string TrackedCategories = "Wolverine.RabbitMQ";

    /// <summary>How the message template of the entry begins that Wolverine writes for every channel it opened.</summary>
    private const string OpenedChannel = "Opened a new channel";

    /// <summary>The key under which the values of a log entry hold its message template.</summary>
    private const string MessageTemplate = "{OriginalFormat}";

    private static readonly TimeSpan WatchPause = TimeSpan.FromMilliseconds(200);

    private readonly Lock _lock = new();
    private readonly List<IListener> _unclaimed = [];
    private readonly ConditionalWeakTable<IListener, Mark> _marks = [];

    private sealed class Mark
    {
        public bool Ended { get; set; }

        public bool Watched { get; set; }

        public long WatchedUntil { get; set; }

        public Func<Task>? Cancel { get; set; }

        public TaskCompletionSource? NextChannel { get; set; }
    }

    /// <summary>
    ///     How long an ended listener is watched for a consumer it still brings up (see <see cref="Ended" />), from its
    ///     end and again from every channel it opens. After it opened one it sends three requests until it consumes
    ///     (passive declare, QoS, consume), and the RabbitMQ client gives up each of them after 20 s.
    /// </summary>
    internal TimeSpan WatchTime { get; init; } = TimeSpan.FromSeconds(65);

    /// <summary>How long a watch waits for the answer to its cancel: as long as the RabbitMQ client waits for a broker.</summary>
    internal TimeSpan CancelLimit { get; init; } = TimeSpan.FromSeconds(20);

    /// <summary>Off: no listener is found, as after an upgrade of Wolverine that logs differently (for the tests).</summary>
    internal bool Enabled { get; init; } = true;

    /// <summary>The start of this listener succeeded: from now on it ends with its agent, never as a leftover.</summary>
    public void Accept(IListener listener)
    {
        lock (_lock)
        {
            _marks.GetOrCreateValue(listener);
            _unclaimed.RemoveAll(l => ReferenceEquals(l, listener));
        }
    }

    /// <summary>
    ///     The listeners of a queue whose start did not succeed. The caller disposes them. Call it only while no start of
    ///     the queue is running.
    /// </summary>
    public IReadOnlyList<IListener> TakeLeftovers(Uri queue)
    {
        lock (_lock)
        {
            var leftovers = _unclaimed.Where(l => l.Address == queue).ToList();
            _unclaimed.RemoveAll(leftovers.Contains);
            return leftovers;
        }
    }

    /// <summary>
    ///     This listener was disposed, or its stop goes on without waiting for its rebuild. Wolverine does not stop a rebuild
    ///     that is just opening a channel at that moment: the ended listener would consume with it. It is watched for
    ///     <see cref="WatchTime" />, and that long again whenever it opens a channel, and its consumer is cancelled. Its
    ///     channel stays open for a handler that still runs. May be called more than once.
    /// </summary>
    /// <param name="listener">The listener that ended.</param>
    /// <param name="cancel">
    ///     Cancels its consumer and ends with the broker's answer. Needed while a handler keeps the channel open: what the
    ///     broker had pushed before a cancel without an answer stays unacknowledged until the channel closes. With the
    ///     answer, the listener gets those messages and hands them back. Without it: <see cref="IListener.StopAsync" />.
    /// </param>
    public void Ended(IListener listener, Func<Task>? cancel = null)
    {
        lock (_lock)
        {
            var mark = _marks.GetOrCreateValue(listener);
            mark.Ended = true;
            mark.Cancel = cancel ?? mark.Cancel;
            _unclaimed.RemoveAll(l => ReferenceEquals(l, listener));
            Watch(listener, mark);
        }
    }

    /// <summary>
    ///     Ends when this listener opens its next channel, that is, when Wolverine rebuilds it: what was asked on the
    ///     channel before gets no answer any more, and the listener is about to consume again.
    /// </summary>
    public Task NextChannel(IListener listener)
    {
        lock (_lock)
        {
            var mark = _marks.GetOrCreateValue(listener);
            mark.NextChannel ??= new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            return mark.NextChannel.Task;
        }
    }

    private void Observe(IListener listener, bool openedChannel)
    {
        if (!Enabled)
        {
            return;
        }

        lock (_lock)
        {
            if (_marks.TryGetValue(listener, out var mark))
            {
                if (openedChannel)
                {
                    mark.NextChannel?.TrySetResult();
                    mark.NextChannel = null;
                }

                if (mark.Ended)
                {
                    Watch(listener, mark);
                }
            }
            else if (!_unclaimed.Exists(l => ReferenceEquals(l, listener)))
            {
                _unclaimed.Add(listener);
            }
        }
    }

    /// <summary>Call it with <see cref="_lock" /> held.</summary>
    private void Watch(IListener listener, Mark mark)
    {
        mark.WatchedUntil = Environment.TickCount64 + (long)WatchTime.TotalMilliseconds;
        if (!mark.Watched && listener is IReportConnectionState state)
        {
            mark.Watched = true;
            _ = Task.Run(() => WatchAsync(listener, state, mark));
        }
    }

    private async Task WatchAsync(IListener listener, IReportConnectionState state, Mark mark)
    {
        var stopped = false;
        while (true)
        {
            lock (_lock)
            {
                // Decided under the lock: a channel opened now either extends this watch or starts the next one.
                if (stopped || Environment.TickCount64 >= mark.WatchedUntil)
                {
                    mark.Watched = false;
                    return;
                }
            }

            try
            {
                // Before the look at the state: a channel opened in between ends the wait for the answer at once.
                var nextChannel = NextChannel(listener);
                if (state.ConnectionState == TransportConnectionState.Connected)
                {
                    stopped = await TryCancelAsync(mark.Cancel ?? (() => listener.StopAsync().AsTask()), nextChannel, state)
                        .ConfigureAwait(false);
                    if (stopped)
                    {
                        continue;
                    }
                }
            }
            catch (Exception e) when (e is not OutOfMemoryException)
            {
                inner.CreateLogger<WolverineListenerTracker>()
                    .LogDebug(e, "Cancelling the consumer of the ended listener of {Queue} failed", listener.Address);
            }

            await Task.Delay(WatchPause).ConfigureAwait(false);
        }
    }

    /// <summary>
    ///     False: the channel was lost or replaced during the cancel, so its answer does not come, and the listener can consume
    ///     again. A broker that does not answer within <see cref="CancelLimit" /> got the cancel all the same.
    /// </summary>
    private async Task<bool> TryCancelAsync(Func<Task> cancel, Task nextChannel, IReportConnectionState state)
    {
        var end = Environment.TickCount64 + (long)CancelLimit.TotalMilliseconds;
        var answer = cancel();
        while (!answer.IsCompleted && Environment.TickCount64 < end)
        {
            if (nextChannel.IsCompleted || state.ConnectionState != TransportConnectionState.Connected)
            {
                return false;
            }

            await Task.WhenAny(answer, nextChannel, Task.Delay(WatchPause)).ConfigureAwait(false);
        }

        if (answer.IsCompleted)
        {
            await answer.ConfigureAwait(false);
        }

        return !nextChannel.IsCompleted;
    }

    public ILogger CreateLogger(string categoryName)
    {
        var logger = inner.CreateLogger(categoryName);
        return categoryName.StartsWith(TrackedCategories, StringComparison.Ordinal) ? new TrackingLogger(this, logger) : logger;
    }

    public void AddProvider(ILoggerProvider provider) => inner.AddProvider(provider);

    /// <summary>The real factory belongs to the service, not to the Wolverine host.</summary>
    public void Dispose()
    {
    }

    /// <summary>Sees every entry, whatever level is configured; the real logger gets only what its level allows.</summary>
    private sealed class TrackingLogger(WolverineListenerTracker tracker, ILogger logger) : ILogger
    {
        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => logger.BeginScope(state);

        public bool IsEnabled(LogLevel logLevel) => logLevel != LogLevel.None;

        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception,
            Func<TState, Exception?, string> formatter)
        {
            if (state is IEnumerable<KeyValuePair<string, object?>> values)
            {
                IListener? listener = null;
                var openedChannel = false;
                foreach (var (key, value) in values)
                {
                    listener = value as IListener ?? listener;
                    openedChannel |= key == MessageTemplate && value is string template &&
                                     template.StartsWith(OpenedChannel, StringComparison.Ordinal);
                }

                if (listener != null)
                {
                    tracker.Observe(listener, openedChannel);
                }
            }

            if (logger.IsEnabled(logLevel))
            {
                logger.Log(logLevel, eventId, state, exception, formatter);
            }
        }
    }
}
