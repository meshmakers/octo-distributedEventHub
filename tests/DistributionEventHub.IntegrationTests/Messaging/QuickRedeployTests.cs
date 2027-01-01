using System.Collections.Concurrent;
using System.Diagnostics;
using System.Text;
using System.Text.RegularExpressions;
using FluentAssertions;
using Meshmakers.Octo.Common.DistributionEventHub.Configuration.Options;
using Meshmakers.Octo.Common.DistributionEventHub.IntegrationTests.Fixtures;
using Meshmakers.Octo.Common.DistributionEventHub.Messaging;
using Meshmakers.Octo.Common.DistributionEventHub.Services;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using Testcontainers.RabbitMq;
using Xunit;

namespace Meshmakers.Octo.Common.DistributionEventHub.IntegrationTests.Messaging;

/// <summary>
///     An endpoint is stopped just when a message reaches it, as in a redeploy: every message is handled once. The moment
///     is some milliseconds wide at most, so each test aims many stops at it, on several queues at once. The firehose of
///     the broker records every publish and every delivery; a failure shows whether the hub published a copy of
///     the message or the broker delivered it again.
/// </summary>
[Trait("Category", "Integration")]
[Trait("Category", "QuickRedeploy")]
public sealed partial class QuickRedeployTests : IAsyncLifetime
{
    public record Ping(int Sequence);

    public record Ask(int Sequence);

    public record Answer(int Number);

    public enum Run
    {
        /// <summary>The handler ends at once.</summary>
        Quick,

        /// <summary>The handler takes 200 ms.</summary>
        Long,

        /// <summary>The handler waits and throws its cancellation when its registration stops.</summary>
        ThrowsItsCancellation
    }

    public enum Consumer
    {
        Serial,
        Parallel,
        LatestOnly
    }

    private readonly RabbitMqContainer _broker = new RabbitMqBuilder("rabbitmq:3-management")
        .WithUsername("guest").WithPassword("guest").Build();

    private readonly Stopwatch _clock = Stopwatch.StartNew();
    private readonly ConcurrentDictionary<int, ConcurrentQueue<Entry>> _trace = new();
    private readonly ConcurrentDictionary<int, byte> _sent = new();
    private readonly ConcurrentQueue<double> _stops = new();
    private IConnection _connection = null!;

    private static CancellationToken Token => TestContext.Current.CancellationToken;

    private sealed record Entry(double Milliseconds, string Kind, string Detail);

    /// <summary>
    ///     The kinds of endpoints side by side, with the cases that failed most often: a message that waits when the endpoint
    ///     starts, and one that arrives at an idle endpoint.
    /// </summary>
    [Fact]
    public async Task StoppedWhileAMessageArrives_EveryMessageIsHandledOnce()
    {
        await using var hub = await StartHubAsync();
        await Task.WhenAll(
            RedeployAsync(hub, 0, Run.Quick, Consumer.Serial, 1, 20, 20),
            RedeployAsync(hub, 20, Run.Quick, Consumer.Parallel, 0, 20, 20),
            RedeployAsync(hub, 40, Run.Quick, Consumer.LatestOnly, 1, 10, 20));
        await Task.Delay(2000, Token);
        AssertEachHandledOnce();
    }

    /// <summary>
    ///     The sweep over handlers, endpoints and messages; it runs only on purpose (<c>docs/TEST-CONCEPT.md</c>).
    ///     <paramref name="waiting" /> 0: one message arrives at an idle endpoint.
    /// </summary>
    [Theory(Explicit = true)]
    [InlineData(Run.Quick, Consumer.Serial, 1, 20, 25)]
    [InlineData(Run.Quick, Consumer.Serial, 0, 20, 25)]
    [InlineData(Run.Quick, Consumer.Parallel, 1, 20, 25)]
    [InlineData(Run.Quick, Consumer.Parallel, 5, 20, 25)]
    [InlineData(Run.Quick, Consumer.Parallel, 0, 20, 25)]
    [InlineData(Run.Quick, Consumer.LatestOnly, 1, 20, 25)]
    [InlineData(Run.Quick, Consumer.LatestOnly, 0, 20, 25)]
    [InlineData(Run.Long, Consumer.Serial, 1, 20, 25)]
    [InlineData(Run.Long, Consumer.Parallel, 5, 20, 15)]
    [InlineData(Run.ThrowsItsCancellation, Consumer.Serial, 1, 20, 5)]
    public async Task StoppedWhileMessagesArrive_Sweep(Run run, Consumer consumer, int waiting, int queues, int rounds)
    {
        await using var hub = await StartHubAsync();
        await RedeployAsync(hub, 0, run, consumer, waiting, queues, rounds);
        // Longer than the in-process retries of the event hub (1 + 5 + 15 s) where a handler throws.
        await Task.Delay(run == Run.ThrowsItsCancellation ? 25000 : 3000, Token);
        AssertEachHandledOnce();
    }

    /// <summary>A steady stream into endpoints whose handlers overlap, while they are stopped and registered again.</summary>
    [Fact]
    public async Task StoppedUnderSteadyLoad_ParallelHandlers_EveryMessageIsHandledOnce()
    {
        const int queues = 10;
        const int redeploys = 20;
        await using var hub = await StartHubAsync();
        var overlapped = 0;
        await Task.WhenAll(Enumerable.Range(0, queues).Select(async number =>
        {
            var queue = "steady-" + number;
            var running = 0;
            var handle = Register(1);
            await handle.WaitUntilReadyAsync(Token);
            using var done = new CancellationTokenSource();
            var sending = Task.Run(async () =>
            {
                for (var i = 1; !done.IsCancellationRequested; i++)
                {
                    await SendAsync(hub, queue, number * 100000 + i);
                    await Task.Delay(1, Token);
                }
            }, Token);
            for (var redeploy = 2; redeploy <= redeploys; redeploy++)
            {
                await Task.Delay(50 + number, Token);
                await handle.DisposeAsync();
                handle = Register(redeploy);
                await handle.WaitUntilReadyAsync(Token);
            }

            await done.CancelAsync();
            await sending;

            EndpointHandle Register(int registration) => hub.Control.RegisterRoutedEventConsumer<Ping>(queue, async (m, _) =>
            {
                if (Interlocked.Increment(ref running) > 1)
                {
                    Interlocked.Increment(ref overlapped);
                }

                await Task.Delay(10, CancellationToken.None);
                Interlocked.Decrement(ref running);
                Add(m.Sequence, "end", "registration " + registration);
            }, RoutedEventConsumerOptions.Default);
        }));

        await WaitUntilHandledAsync();
        AssertEachHandledOnce();
        overlapped.Should().BePositive("the handlers of a queue run in parallel");
    }

    /// <summary>A whole event hub stops, as in a rolling update; another process consumes the same queues and goes on.</summary>
    [Fact]
    public async Task HubStoppedWhileMessagesArrive_EveryMessageIsHandledOnce()
    {
        const int queues = 40;
        await using var staying = await StartHubAsync();
        foreach (var number in Enumerable.Range(0, queues))
        {
            await Register(staying, number, "staying").WaitUntilReadyAsync(Token);
        }

        for (var round = 1; round <= 10; round++)
        {
            // Several processes leave at once, so most messages reach one that is stopping.
            var leaving = await Task.WhenAll(Enumerable.Range(0, 4).Select(_ => StartHubAsync()));
            await Task.WhenAll(leaving.SelectMany(hub => Enumerable.Range(0, queues)
                .Select(number => Register(hub, number, "leaving").WaitUntilReadyAsync(Token))));
            using var stopped = new CancellationTokenSource();
            var sending = Enumerable.Range(0, queues).Select(number => Task.Run(async () =>
            {
                for (var i = 1; i < 1000 && !stopped.IsCancellationRequested; i++)
                {
                    await SendAsync(staying, "hub-stop-" + number, number * 100000 + round * 1000 + i);
                }
            }, Token)).ToArray();
            await Task.Delay(50, Token);
            await Task.WhenAll(leaving.Select(hub => hub.Control.StopAsync(Token)));
            await stopped.CancelAsync();
            await Task.WhenAll(sending);
            foreach (var hub in leaving)
            {
                await hub.DisposeAsync();
            }
        }

        await WaitUntilHandledAsync();
        AssertEachHandledOnce();
        _trace.Values.SelectMany(e => e).Where(e => e.Kind == "end").Select(e => e.Detail).Distinct()
            .Should().BeEquivalentTo("staying", "leaving");

        EndpointHandle Register(Hub hub, int number, string name) =>
            hub.Control.RegisterRoutedEventConsumer<Ping>("hub-stop-" + number, (m, _) =>
            {
                Add(m.Sequence, "end", name);
                return Task.CompletedTask;
            }, RoutedEventConsumerOptions.Default);
    }

    /// <summary>
    ///     Command endpoints have a stop of their own. Another process serves the same command all the time: what the
    ///     stopped endpoint has not started goes there, and every command runs once and is answered.
    /// </summary>
    [Fact]
    public async Task CommandEndpointStoppedWhileCommandsArrive_EveryCommandRunsOnceAndIsAnswered()
    {
        await using var staying = await StartHubAsync();
        await using var redeployed = await StartHubAsync();
        await Task.WhenAll(Enumerable.Range(0, 10).Select(async number =>
        {
            var random = new Random(number);
            var command = "quick-command-" + number;
            await using var other = Register(staying, "staying");
            await other.WaitUntilReadyAsync(Token);
            using var done = new CancellationTokenSource();
            var asking = Task.Run(async () =>
            {
                List<Task> asks = [];
                for (var i = 1; !done.IsCancellationRequested; i++)
                {
                    asks.Add(AskAsync(number * 100000 + i));
                    await Task.Delay(3, Token);
                }

                await Task.WhenAll(asks);
            }, Token);
            for (var round = 1; round <= 20; round++)
            {
                var handle = Register(redeployed, "redeployed");
                await handle.WaitUntilReadyAsync(Token);
                await Task.Delay(random.Next(30, 60), Token);
                await handle.DisposeAsync();
            }

            await done.CancelAsync();
            await asking;

            async Task AskAsync(int sequence)
            {
                _sent[sequence] = 0;
                var answer = await staying.Service.GetCommandResponseAsync<Ask, Answer>(command, new Ask(sequence),
                    new CommandSendOptions(), Token);
                answer.Number.Should().Be(sequence);
            }

            EndpointHandle Register(Hub hub, string name) => hub.Control.RegisterCommandConsumer<Ask>(command,
                (request, respond) =>
                {
                    Add(request.Sequence, "end", name);
                    return respond(new Answer(request.Sequence));
                }, new CommandConsumerOptions());
        }));

        await Task.Delay(2000, Token);
        AssertEachHandledOnce();
        _trace.Values.SelectMany(e => e).Where(e => e.Kind == "end").Select(e => e.Detail).Distinct()
            .Should().BeEquivalentTo("staying", "redeployed");
    }

    /// <summary>
    ///     The connection is lost while the stop of a serial endpoint waits for the broker's confirmation, which cannot get
    ///     past the running handler: the stop returns in its time, and the next registration gets every message.
    /// </summary>
    [Fact]
    public async Task ConnectionLostWhileAStopWaitsForTheBroker_TheNextRegistrationReceivesEverything()
    {
        const string queue = "stop-connection-lost";
        var limit = TimeSpan.FromSeconds(6);
        var serial = new RoutedEventConsumerOptions { ConcurrentMessageLimit = 1 };
        await using var hub = await StartHubAsync();
        hub.Provider.GetRequiredService<WolverineMessagingHost>().EndpointStopTimeout = limit;
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        try
        {
            var old = hub.Control.RegisterRoutedEventConsumer<Ping>(queue, async (m, _) =>
            {
                Add(m.Sequence, "old", "");
                await release.Task;
            }, serial);
            await old.WaitUntilReadyAsync(Token);
            await SendAsync(hub, queue, 1);
            await TestHelpers.WaitForCondition(() => Count(1, "old") == 1, TimeSpan.FromSeconds(20));
            await SendAsync(hub, queue, 2);

            var clock = Stopwatch.StartNew();
            var stop = old.DisposeAsync().AsTask();
            await Task.Delay(1000, Token);
            stop.IsCompleted.Should().BeFalse("the handler still runs");
            (await _broker.ExecAsync(["rabbitmqctl", "close_all_connections", "connection lost test"], Token)).ExitCode.Should().Be(0);
            await stop;
            clock.Elapsed.Should().BeLessThan(limit + TimeSpan.FromSeconds(5));

            await RegisterCurrentAsync(hub, queue, serial);
            await SendAsync(hub, queue, 3);
            await TestHelpers.WaitForCondition(() => new[] { 1, 2, 3 }.All(IsSettled), TimeSpan.FromSeconds(60));
            release.TrySetResult();
            // Longer than the recovery interval of the client (5 s): a listener that came back would consume now.
            await Task.Delay(8000, Token);

            (await ConsumersAsync(queue)).Should().Be(1, "only the current registration consumes");
            AssertEachHandledOnce();
            (Count(2, "old"), Count(3, "old")).Should().Be((0, 0), "the old handler starts nothing new");
            clock.Restart();
            await hub.Control.StopAsync(Token);
            TestContext.Current.TestOutputHelper?.WriteLine($"hub stopped after {clock.Elapsed}");
            clock.Elapsed.Should().BeLessThan(TimeSpan.FromSeconds(10), "nothing runs any more");
        }
        finally
        {
            release.TrySetResult();
        }
    }

    /// <summary>
    ///     The broker answers nothing while an endpoint stops, and the connection stays open. The client gives up on the
    ///     cancel after 20 s, and the stop of the listener that follows asks once more: the limit of 30 s holds for all of
    ///     it together. The next registration, which waits for the stop, then starts and gets every message once.
    /// </summary>
    [Fact]
    public async Task BrokerDoesNotAnswerTheStop_TheNextRegistrationStartsAfterThirtySeconds()
    {
        const string queue = "stop-no-answer";
        var log = new RecoveryLog();
        await using var hub = await StartHubAsync(log);
        var limit = hub.Provider.GetRequiredService<WolverineMessagingHost>().EndpointStopTimeout;
        limit.Should().Be(TimeSpan.FromSeconds(30));
        var old = hub.Control.RegisterRoutedEventConsumer<Ping>(queue, (m, _) =>
        {
            Add(m.Sequence, "end", "old");
            return Task.CompletedTask;
        }, RoutedEventConsumerOptions.Default);
        await old.WaitUntilReadyAsync(Token);
        TimeSpan stopped;
        Task ready;
        Task sending;
        var clock = Stopwatch.StartNew();
        await _broker.PauseAsync(Token);
        try
        {
            var stop = old.DisposeAsync().AsTask();
            ready = RegisterCurrentAsync(hub, queue, RoutedEventConsumerOptions.Default);
            await stop.WaitAsync(limit + TimeSpan.FromSeconds(15), Token);
            stopped = clock.Elapsed;
            // The first message the broker pushes when it answers again: its consumer is still the old one.
            sending = SendAsync(hub, queue, 11);
            await Task.Delay(500, Token);
        }
        finally
        {
            await _broker.UnpauseAsync(CancellationToken.None);
        }

        stopped.Should().BeCloseTo(limit, TimeSpan.FromSeconds(4), "the stop waited for the broker, but not longer");
        // Without the wait for the cancel-ok the stop takes as long here, because closing the channel waits as well.
        log.Count("Timed out or errored waiting for prefetched messages to drain").Should().BePositive(
            "the stop of an endpoint asks the broker to confirm the end of its consumer (log entry of Wolverine 7.4.2)");
        await ready.WaitAsync(TimeSpan.FromSeconds(30), Token);
        await sending;
        TestContext.Current.TestOutputHelper?.WriteLine($"stopped after {stopped}, registered after {clock.Elapsed}");
        for (var i = 1; i <= 10; i++)
        {
            await SendAsync(hub, queue, i);
        }

        await WaitUntilHandledAsync();
        AssertEachHandledOnce();
        _trace.Values.SelectMany(e => e).Where(e => e.Kind == "end").Should().OnlyContain(e => e.Detail == "current");
    }

    /// <summary>
    ///     The whole hub stops while the broker answers nothing: it waits 30 s for its endpoints and 15 s for its
    ///     connections. Runs only on purpose.
    /// </summary>
    [Fact(Explicit = true)]
    public async Task BrokerDoesNotAnswerTheStopOfTheHub_TheHubStopsAllTheSame()
    {
        await using var hub = await StartHubAsync();
        await RegisterCurrentAsync(hub, "hub-no-answer", RoutedEventConsumerOptions.Default);
        await _broker.PauseAsync(Token);
        try
        {
            await hub.Control.StopAsync(Token).WaitAsync(TimeSpan.FromSeconds(50), Token);
        }
        finally
        {
            await _broker.UnpauseAsync(CancellationToken.None);
        }
    }

    /// <summary>
    ///     A handler that still runs when the connection is lost does not keep the other queues of the process from getting
    ///     their consumer back, with and without a stop of its endpoint. Consumers at the broker: <c>QueueRecoveryTests</c>.
    /// </summary>
    [Theory]
    [InlineData(true, true)]
    [InlineData(true, false)]
    [InlineData(false, true)]
    [InlineData(false, false)]
    public async Task HeldHandlerDuringALoss_TheOtherQueuesRecover(bool serial, bool stopped)
    {
        var options = serial ? new RoutedEventConsumerOptions { PrefetchCount = 1, ConcurrentMessageLimit = 1 } : RoutedEventConsumerOptions.Default;
        await using var hub = await StartHubAsync();
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        try
        {
            await OtherAsync("before");
            var held = hub.Control.RegisterRoutedEventConsumer<Ping>("held", async (m, _) =>
            {
                Add(m.Sequence, "held", "");
                await release.Task;
            }, options);
            await held.WaitUntilReadyAsync(Token);
            await OtherAsync("after-1");
            await OtherAsync("after-2");
            await SendAsync(hub, "held", 1);
            await TestHelpers.WaitForCondition(() => Count(1, "held") == 1, TimeSpan.FromSeconds(20));
            if (stopped)
            {
                _ = held.DisposeAsync().AsTask();
                await Task.Delay(1000, Token);
            }

            (await _broker.ExecAsync(["rabbitmqctl", "close_all_connections", "connection lost test"], Token)).ExitCode.Should().Be(0);
            var clock = Stopwatch.StartNew();
            await Task.Delay(15000, Token);
            await SendAsync(hub, "before", 11);
            await SendAsync(hub, "after-1", 12);
            await SendAsync(hub, "after-2", 13);
            for (var i = 0; i < 250 && !new[] { 11, 12, 13 }.All(IsSettled); i++)
            {
                await Task.Delay(100, Token);
            }

            var beforeTheRelease = string.Join(", ", new[] { 11, 12, 13 }.Select(s => Count(s, "end")));
            var after = clock.Elapsed;
            release.TrySetResult();
            for (var i = 0; i < 200 && !new[] { 11, 12, 13 }.All(IsSettled); i++)
            {
                await Task.Delay(100, Token);
            }

            var report = $"RESULT serial {serial}, stopped {stopped}: handled while the handler is held (before, after-1, after-2): " +
                         $"{beforeTheRelease} at {after.TotalSeconds:F0} s; 20 s after its end: {string.Join(", ", new[] { 11, 12, 13 }.Select(s => Count(s, "end")))}";
            TestContext.Current.TestOutputHelper?.WriteLine(report);
            beforeTheRelease.Should().Be("1, 1, 1", report);
        }
        finally
        {
            release.TrySetResult();
        }

        Task OtherAsync(string queue) => hub.Control.RegisterRoutedEventConsumer<Ping>(queue, (m, _) =>
        {
            Add(m.Sequence, "end", queue);
            return Task.CompletedTask;
        }, options).WaitUntilReadyAsync(Token);
    }

    private Task RegisterCurrentAsync(Hub hub, string queue, RoutedEventConsumerOptions options) => hub.Control
        .RegisterRoutedEventConsumer<Ping>(queue, (m, _) =>
        {
            Add(m.Sequence, "end", "current");
            return Task.CompletedTask;
        }, options).WaitUntilReadyAsync(Token);

    /// <summary>The consumers of a queue as the broker counts them.</summary>
    private async Task<int> ConsumersAsync(string queue) =>
        (await _broker.ExecAsync(["rabbitmqctl", "list_queues", "name", "consumers", "--no-table-headers"], Token)).Stdout
        .Split('\n').Select(line => line.Split('\t', StringSplitOptions.TrimEntries))
        .Where(f => f.Length == 2 && f[0] == "quick-" + queue).Select(f => int.Parse(f[1])).SingleOrDefault(-1);

    private Task RedeployAsync(Hub hub, int firstQueue, Run run, Consumer consumer, int waiting, int queues, int rounds) =>
        Task.WhenAll(Enumerable.Range(firstQueue, queues)
            .Select(number => RedeployAsync(hub, number, run, consumer, waiting, rounds)));

    private async Task RedeployAsync(Hub hub, int number, Run run, Consumer consumer, int waiting, int rounds)
    {
        var random = new Random(number);
        var queue = "quick-redeploy-" + number;
        var options = consumer switch
        {
            Consumer.Serial => new RoutedEventConsumerOptions { ConcurrentMessageLimit = 1 },
            Consumer.LatestOnly => RoutedEventConsumerOptions.LatestOnly,
            _ => RoutedEventConsumerOptions.Default
        };
        await using (var declare = Register((_, _) => Task.CompletedTask))
        {
            await declare.WaitUntilReadyAsync(Token);
        }

        for (var round = 1; round <= rounds; round++)
        {
            var sequences = Enumerable.Range(1, Math.Max(1, waiting)).Select(i => number * 100000 + round * 100 + i).ToArray();
            if (waiting > 0)
            {
                foreach (var sequence in sequences)
                {
                    await SendAsync(hub, queue, sequence);
                }
            }

            using var redeploy = new CancellationTokenSource();
            var first = Register((m, _) => HandleAsync(m, "first", redeploy.Token));
            await first.WaitUntilReadyAsync(Token);
            var sending = Task.CompletedTask;
            if (waiting == 0)
            {
                await Task.Delay(200, Token);
                sending = Task.Run(() => SendAsync(hub, queue, sequences[0]), Token);
                await PauseAsync(TimeSpan.FromMilliseconds(random.NextDouble() * 4));
            }
            else
            {
                await PauseAsync(TimeSpan.FromMilliseconds(random.NextDouble() * (round % 2 == 0 ? 6 : 50)));
            }

            Mark("stop");
            var clock = Stopwatch.StartNew();
            var stop = first.DisposeAsync();
            await redeploy.CancelAsync();
            await stop;
            _stops.Enqueue(clock.Elapsed.TotalMilliseconds);
            await sending;
            Mark("stopped");

            var second = Register((m, _) => HandleAsync(m, "second", CancellationToken.None));
            await second.WaitUntilReadyAsync(Token);
            // A message that never settles is reported as lost at the end.
            for (var i = 0; i < 1250 && !sequences.All(IsSettled); i++)
            {
                await Task.Delay(20, Token);
            }

            // Time for a second copy.
            await Task.Delay(100, Token);
            await second.DisposeAsync();

            void Mark(string kind)
            {
                foreach (var sequence in sequences)
                {
                    Add(sequence, kind, "");
                }
            }
        }

        // What still lies in the queue is delivered now.
        await Register((m, _) => HandleAsync(m, "last", CancellationToken.None)).WaitUntilReadyAsync(Token);

        EndpointHandle Register(Func<Ping, RoutedEventDeliveryContext, Task> handler) =>
            hub.Control.RegisterRoutedEventConsumer(queue, handler, options);

        async Task HandleAsync(Ping message, string handler, CancellationToken stopped)
        {
            Add(message.Sequence, "start", handler);
            if (run == Run.Long)
            {
                await Task.Delay(200, CancellationToken.None);
            }
            else if (run == Run.ThrowsItsCancellation && handler == "first")
            {
                await Task.Delay(Timeout.Infinite, stopped);
            }

            Add(message.Sequence, "end", handler);
        }
    }

    private async Task SendAsync(Hub hub, string queue, int sequence)
    {
        _sent[sequence] = 0;
        await await hub.Service.SendAsync(new Uri("queue:" + queue), new Ping(sequence));
    }

    /// <summary>A pause below the resolution of the timer.</summary>
    private static Task PauseAsync(TimeSpan pause) => Task.Run(() =>
    {
        var clock = Stopwatch.StartNew();
        while (clock.Elapsed < pause)
        {
            Thread.Sleep(pause - clock.Elapsed > TimeSpan.FromMilliseconds(3) ? 1 : 0);
        }
    });

    private async Task WaitUntilHandledAsync()
    {
        for (var i = 0; i < 300 && !_sent.Keys.All(IsSettled); i++)
        {
            await Task.Delay(100, Token);
        }

        // Time for a second copy.
        await Task.Delay(2000, Token);
    }

    private int Count(int sequence, string kind) =>
        _trace.TryGetValue(sequence, out var entries) ? entries.Count(e => e.Kind == kind) : 0;

    private bool InErrorQueue(int sequence) => _trace.TryGetValue(sequence, out var entries) &&
                                               entries.Any(e => e.Kind == "publish" && e.Detail.Contains("_error"));

    private bool IsSettled(int sequence) => Count(sequence, "end") > 0 || InErrorQueue(sequence);

    /// <summary>
    ///     By message: handled to its end once, or in the error queue when its handler failed for good. Fails also when a
    ///     message ended and lies in the error queue all the same.
    /// </summary>
    private void AssertEachHandledOnce()
    {
        var sequences = _sent.Keys.Order().ToArray();
        var twice = sequences.Where(s => Count(s, "end") + (InErrorQueue(s) ? 1 : 0) > 1).ToArray();
        var lost = sequences.Where(s => !IsSettled(s)).ToArray();
        var copied = sequences.Count(s => _trace.TryGetValue(s, out var entries) &&
                                          entries.Count(e => e.Kind == "publish" && !e.Detail.Contains("_error")) > 1);
        var again = sequences.Count(s => _trace.TryGetValue(s, out var entries) &&
                                         entries.Any(e => e.Kind == "deliver" && e.Detail.Contains("redelivered=1")));
        var text = new StringBuilder();
        text.AppendLine($"RESULT sent {sequences.Length}, handled twice {twice.Length}, lost {lost.Length}, in the error queue " +
                        $"{sequences.Count(InErrorQueue)}, published again by the hub {copied}, delivered again by the broker {again}");
        var stops = _stops.Order().ToArray();
        if (stops.Length > 0)
        {
            text.AppendLine($"  {stops.Length} stops: median {stops[stops.Length / 2]:F0} ms, longest {stops[^1]:F0} ms");
        }

        foreach (var sequence in twice.Take(3).Concat(lost.Take(3)))
        {
            text.AppendLine($"  message {sequence}");
            foreach (var entry in _trace.TryGetValue(sequence, out var entries) ? entries.OrderBy(e => e.Milliseconds).ToArray() : [])
            {
                text.AppendLine($"    {entry.Milliseconds,10:F2} {entry.Kind} {entry.Detail}");
            }
        }

        TestContext.Current.TestOutputHelper?.WriteLine(text.ToString());
        var report = text.ToString();
        sequences.Should().NotBeEmpty();
        (twice.Length, lost.Length).Should().Be((0, 0), "every message is handled once: {0}", report);
    }

    private void Add(int sequence, string kind, string detail) => _trace.GetOrAdd(sequence, _ => new ConcurrentQueue<Entry>())
        .Enqueue(new Entry(_clock.Elapsed.TotalMilliseconds, kind, detail));

    [GeneratedRegex("\"sequence\"\\s*:\\s*(\\d+)", RegexOptions.IgnoreCase)]
    private static partial Regex SequencePattern();

    public async ValueTask InitializeAsync()
    {
        await _broker.StartAsync();
        (await _broker.ExecAsync(["rabbitmqctl", "trace_on"])).ExitCode.Should().Be(0);
        _connection = await new ConnectionFactory
        {
            HostName = _broker.Hostname, Port = _broker.GetMappedPublicPort(5672), UserName = "guest", Password = "guest"
        }.CreateConnectionAsync();
        var channel = await _connection.CreateChannelAsync();
        var queue = (await channel.QueueDeclareAsync()).QueueName;
        await channel.QueueBindAsync(queue, "amq.rabbitmq.trace", "#");
        var consumer = new AsyncEventingBasicConsumer(channel);
        consumer.ReceivedAsync += (_, e) =>
        {
            var match = SequencePattern().Match(Encoding.UTF8.GetString(e.Body.Span));
            if (match.Success)
            {
                var published = e.RoutingKey.StartsWith("publish", StringComparison.Ordinal);
                object? redelivered = null;
                e.BasicProperties.Headers?.TryGetValue("redelivered", out redelivered);
                Add(int.Parse(match.Groups[1].Value), published ? "publish" : "deliver",
                    published ? e.RoutingKey : $"redelivered={redelivered}");
            }

            return Task.CompletedTask;
        };
        await channel.BasicConsumeAsync(queue, true, consumer);
    }

    public async ValueTask DisposeAsync()
    {
        await _connection.DisposeAsync();
        await _broker.DisposeAsync();
    }

    private async Task<Hub> StartHubAsync(ILoggerProvider? log = null)
    {
        var services = new ServiceCollection();
        services.AddLogging(b =>
        {
            if (log != null)
            {
                b.AddProvider(log);
            }
        });
        services.Configure<DistributionEventHubOptions>(o =>
        {
            o.InstancePrefix = "quick";
            o.BrokerHost = _broker.Hostname;
            o.BrokerPort = _broker.GetMappedPublicPort(5672);
            o.BrokerUser = "guest";
            o.BrokerPassword = "guest";
        });
        services.AddDistributionEventHub(config =>
        {
            config.UniqueServiceAddress = "QuickRedeployTestService";
            config.AutomaticallyStartBusDuringStartup = false;
        });
        var provider = services.BuildServiceProvider();
        var control = provider.GetRequiredService<IEventHubControl>();
        await control.StartAsync(Token);
        return new Hub(provider, control, provider.GetRequiredService<IDistributionEventHubService>());
    }

    private sealed record Hub(ServiceProvider Provider, IEventHubControl Control, IDistributionEventHubService Service)
        : IAsyncDisposable
    {
        public async ValueTask DisposeAsync()
        {
            await Control.StopAsync();
            await Provider.DisposeAsync();
        }
    }
}
