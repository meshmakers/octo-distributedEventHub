using System.Collections.Concurrent;
using FluentAssertions;
using Meshmakers.Octo.Common.DistributionEventHub.Configuration.Options;
using Meshmakers.Octo.Common.DistributionEventHub.IntegrationTests.Fixtures;
using Meshmakers.Octo.Common.DistributionEventHub.Messaging;
using Meshmakers.Octo.Common.DistributionEventHub.Services;
using Microsoft.Extensions.DependencyInjection;
using RabbitMQ.Client;
using Xunit;

namespace Meshmakers.Octo.Common.DistributionEventHub.IntegrationTests.Messaging;

/// <summary>
///     A receive endpoint is stopped and connected again on the same queue in a running process, as the
///     redeploy of a pipeline does. Only the handler and the options registered last may be in effect.
/// </summary>
[Collection("RabbitMQ")]
[Trait("Category", "Integration")]
[Trait("Category", "EndpointReconnect")]
public class EndpointReconnectTests(RabbitMqFixture rabbitMq)
{
    public record Ping(int Sequence);

    public record Pong(int Sequence);

    public record AskRequest(int Value);

    public record AskResponse(string Handler);

    /// <summary>The ways a routed event consumer is registered at runtime on a queue whose name stays the same.</summary>
    public enum Registration
    {
        ExplicitQueue,
        ExplicitQueueDefaultOptions,
        ExplicitQueueLatestOnly,
        MessageTypeQueue
    }

    [Theory]
    [InlineData(Registration.ExplicitQueue, true, 0)]
    [InlineData(Registration.ExplicitQueue, true, 5000)]
    [InlineData(Registration.ExplicitQueue, false, 0)]
    [InlineData(Registration.ExplicitQueueDefaultOptions, true, 0)]
    [InlineData(Registration.ExplicitQueueLatestOnly, true, 0)]
    [InlineData(Registration.MessageTypeQueue, true, 0)]
    public async Task AfterReconnect_OnlyTheNewHandlerReceives(Registration registration, bool firstHandledAMessage,
        int pauseMilliseconds)
    {
        await using var host = await StartHostAsync();
        var received = new ConcurrentQueue<string>();

        var first = await RegisterAsync(host, registration, "first", received);
        if (firstHandledAMessage)
        {
            await SendAndWaitAsync(host, registration, 1, received);
        }

        await first.DisposeAsync();
        await Task.Delay(pauseMilliseconds, TestContext.Current.CancellationToken);

        await using var second = await RegisterAsync(host, registration, "second", received);
        for (var i = 2; i <= 4; i++)
        {
            await SendAndWaitAsync(host, registration, i, received);
        }

        received.Where(r => !r.EndsWith(":1", StringComparison.Ordinal))
            .Should().Equal("second:2", "second:3", "second:4");
    }

    [Fact]
    public async Task AfterSeveralReconnects_OnlyTheLastHandlerReceives()
    {
        await using var host = await StartHostAsync();
        var received = new ConcurrentQueue<string>();
        for (var i = 1; i <= 4; i++)
        {
            await using var handle = await RegisterAsync(host, Registration.ExplicitQueue, "h" + i, received);
            await SendAndWaitAsync(host, Registration.ExplicitQueue, i, received);
        }

        received.Should().Equal("h1:1", "h2:2", "h3:3", "h4:4");
    }

    [Fact]
    public async Task ReconnectWithAnotherMessageType_ThenWithTheFirstOne_TheNewHandlersReceive()
    {
        await using var host = await StartHostAsync();
        var received = new ConcurrentQueue<string>();

        await using (await RegisterAsync(host, Registration.ExplicitQueue, "ping-1", received))
        {
            await SendAndWaitAsync(host, Registration.ExplicitQueue, 1, received);
        }

        var pong = host.Control.RegisterRoutedEventConsumer<Pong>(Queue, m => Add(received, "pong-1", m.Sequence));
        await pong.WaitUntilReadyAsync(TestContext.Current.CancellationToken);
        await await host.Hub.SendAsync(new Uri("queue:" + Queue), new Pong(2));
        await WaitForCountAsync(received, 2);
        await pong.DisposeAsync();

        await using (await RegisterAsync(host, Registration.ExplicitQueue, "ping-2", received))
        {
            await SendAndWaitAsync(host, Registration.ExplicitQueue, 3, received);
        }

        received.Should().Equal("ping-1:1", "pong-1:2", "ping-2:3");
    }

    [Fact]
    public async Task AfterStop_NoHandlerReceives_AndTheWaitingMessageGoesToTheNextHandler()
    {
        await using var host = await StartHostAsync();
        var received = new ConcurrentQueue<string>();
        await using (await RegisterAsync(host, Registration.ExplicitQueue, "first", received))
        {
            await SendAndWaitAsync(host, Registration.ExplicitQueue, 1, received);
        }

        await SendAsync(host, Registration.ExplicitQueue, 2);
        await Task.Delay(3000, TestContext.Current.CancellationToken);
        received.Should().Equal(["first:1"], "a stopped endpoint receives nothing");

        await using var second = await RegisterAsync(host, Registration.ExplicitQueue, "second", received);
        await WaitForCountAsync(received, 2);
        received.Should().Equal("first:1", "second:2");
    }

    /// <summary>The options of a redeployed trigger change: the coalescing of the old registration must be gone.</summary>
    [Fact]
    public async Task ReconnectFromLatestOnlyToDefault_HandlesTheWholeBacklog()
    {
        await using var host = await StartHostAsync();
        var received = new ConcurrentQueue<string>();
        await using (await RegisterAsync(host, Registration.ExplicitQueueLatestOnly, "latest", received))
        {
            await SendAndWaitAsync(host, Registration.ExplicitQueue, 1, received);
        }

        for (var i = 2; i <= 6; i++)
        {
            await SendAsync(host, Registration.ExplicitQueue, i);
        }

        await using var second = await RegisterAsync(host, Registration.ExplicitQueueDefaultOptions, "default", received);
        await Task.Delay(5000, TestContext.Current.CancellationToken);
        received.Skip(1).Should().BeEquivalentTo("default:2", "default:3", "default:4", "default:5", "default:6");
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task CommandConsumer_AfterReconnect_TheNewHandlerAnswers(bool shared)
    {
        await using var host = await StartHostAsync();
        var command = "reconnect-command-" + shared;
        for (var i = 1; i <= 3; i++)
        {
            var name = "h" + i;
            ExecuteCommandHandler<AskRequest> handler = (_, respond) => respond(new AskResponse(name));
            await using var handle = shared
                ? host.Control.RegisterCommandConsumer(command, handler, new CommandConsumerOptions())
                : host.Control.RegisterCommandConsumer(command, handler);
            await handle.WaitUntilReadyAsync(TestContext.Current.CancellationToken);
            var answer = shared
                ? await host.Hub.GetCommandResponseAsync<AskRequest, AskResponse>(command, new AskRequest(i),
                    new CommandSendOptions(), TestContext.Current.CancellationToken)
                : await host.Hub.GetCommandResponseAsync<AskRequest, AskResponse>(command, new AskRequest(i),
                    TestContext.Current.CancellationToken, TimeSpan.FromSeconds(20));
            answer.Handler.Should().Be(name);
        }
    }

    [Fact]
    public async Task TopicConsumer_GetsAQueueOfItsOwnWithEveryRegistration_AndTheNewHandlerReceives()
    {
        await using var host = await StartHostAsync();
        var received = new ConcurrentQueue<string>();
        for (var i = 1; i <= 2; i++)
        {
            var name = "h" + i;
            await using var handle = host.Control.RegisterRoutedEventConsumer<Ping>("reconnect-topic", "a.b",
                m => Add(received, name, m.Sequence));
            await handle.WaitUntilReadyAsync(TestContext.Current.CancellationToken);
            await host.Hub.SendToExchangeAsync("reconnect-topic", "a.b", new Ping(i));
            await WaitForCountAsync(received, i);
        }

        received.Should().Equal("h1:1", "h2:2");
    }

    /// <summary>
    ///     Two messages of one queue with a handler that holds the first one. The output says where the second one is:
    ///     ready in the queue or already delivered to the process (prefetched).
    /// </summary>
    [Theory]
    [InlineData("no options", null, null, true)]
    [InlineData("default options", null, null, false)]
    [InlineData("prefetch 8, limit 4", 8, 4, false)]
    public async Task TwoMessagesOfOneQueue_RunInParallel(string name, int? prefetch, int? limit, bool withoutOptions)
    {
        await using var host = await StartHostAsync();
        var running = 0;
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        async Task Hold()
        {
            Interlocked.Increment(ref running);
            await release.Task;
        }

        await using var handle = withoutOptions
            ? host.Control.RegisterRoutedEventConsumer<Ping>(Queue, _ => Hold())
            : host.Control.RegisterRoutedEventConsumer<Ping>(Queue, (_, _) => Hold(),
                new RoutedEventConsumerOptions { PrefetchCount = prefetch, ConcurrentMessageLimit = limit });
        await handle.WaitUntilReadyAsync(TestContext.Current.CancellationToken);
        try
        {
            await SendAsync(host, Registration.ExplicitQueue, 1);
            await SendAsync(host, Registration.ExplicitQueue, 2);
            await Task.Delay(8000, TestContext.Current.CancellationToken);
            var ready = await CountReadyAsync(host.Prefix + "-" + Queue);
            Volatile.Read(ref running).Should().Be(2,
                "both messages run at once ({0}); ready in the queue: {1}", name, ready?.ToString() ?? "queue not found");
        }
        finally
        {
            release.TrySetResult();
        }
    }

    /// <summary>More messages than the limit: exactly the limit runs at once, also when the queue had another one before.</summary>
    [Theory]
    [InlineData(null, 4, 4)]
    [InlineData(null, 1, 1)]
    [InlineData(3, null, 3)]
    public async Task ManyMessages_RunUpToTheLimitAtOnce(int? prefetch, int? limit, int expected)
    {
        await using var host = await StartHostAsync();
        var ignored = new ConcurrentQueue<string>();
        await using (await RegisterAsync(host, Registration.ExplicitQueue, "before", ignored))
        {
            await SendAndWaitAsync(host, Registration.ExplicitQueue, 0, ignored);
        }

        var handler = new HeldRuns();
        await using var handle = host.Control.RegisterRoutedEventConsumer<Ping>(Queue, (m, _) => handler.HandleAsync(m),
            new RoutedEventConsumerOptions { PrefetchCount = prefetch, ConcurrentMessageLimit = limit });
        await handle.WaitUntilReadyAsync(TestContext.Current.CancellationToken);
        for (var i = 1; i <= 8; i++)
        {
            await SendAsync(host, Registration.ExplicitQueue, i);
        }

        await TestHelpers.WaitForCondition(() => handler.Running >= expected, TimeSpan.FromSeconds(20));
        await Task.Delay(2000, TestContext.Current.CancellationToken);
        handler.Running.Should().Be(expected);
        handler.Release();
        await TestHelpers.WaitForCondition(() => handler.Finished.Count >= 8, TimeSpan.FromSeconds(20));
        handler.MaximumRunning.Should().Be(expected);
        handler.Finished.Should().BeEquivalentTo(Enumerable.Range(1, 8));
    }

    /// <summary>LatestOnly after a registration without a limit: never two at once, in the order of the queue.</summary>
    [Fact]
    public async Task ReconnectFromDefaultToLatestOnly_IsStrictlySerial()
    {
        await using var host = await StartHostAsync();
        var received = new ConcurrentQueue<string>();
        await using (await RegisterAsync(host, Registration.ExplicitQueueDefaultOptions, "default", received))
        {
            await SendAndWaitAsync(host, Registration.ExplicitQueue, 1, received);
        }

        var running = 0;
        var maximum = 0;
        var handled = new ConcurrentQueue<int>();
        await using var handle = host.Control.RegisterRoutedEventConsumer<Ping>(Queue, async (m, _) =>
        {
            maximum = Math.Max(maximum, Interlocked.Increment(ref running));
            await Task.Delay(200, TestContext.Current.CancellationToken);
            handled.Enqueue(m.Sequence);
            Interlocked.Decrement(ref running);
        }, RoutedEventConsumerOptions.LatestOnly);
        await handle.WaitUntilReadyAsync(TestContext.Current.CancellationToken);
        for (var i = 2; i <= 20; i++)
        {
            await SendAsync(host, Registration.ExplicitQueue, i);
        }

        await TestHelpers.WaitForCondition(() => handled.Contains(20), TimeSpan.FromSeconds(20));
        maximum.Should().Be(1);
        handled.Should().BeInAscendingOrder();
    }

    /// <summary>A stream of messages while the endpoint is stopped and registered again and again: each is handled once.</summary>
    [Fact]
    public async Task ReconnectsUnderLoad_EveryMessageIsHandledExactlyOnce()
    {
        const int count = 300;
        var refusedBefore = await CountRefusedAsync();
        await using var host = await StartHostAsync();
        var received = new ConcurrentQueue<string>();
        var handle = Register(1);
        await handle.WaitUntilReadyAsync(TestContext.Current.CancellationToken);
        var sending = Task.Run(async () =>
        {
            for (var i = 1; i <= count; i++)
            {
                await SendAsync(host, Registration.ExplicitQueue, i);
            }
        }, TestContext.Current.CancellationToken);

        var generation = 1;
        while (!sending.IsCompleted || generation < 6)
        {
            await handle.DisposeAsync();
            var afterStop = received.Count;
            await Task.Delay(50, TestContext.Current.CancellationToken);
            received.Count.Should().Be(afterStop, "a stopped endpoint handles nothing");
            handle = Register(++generation);
            await handle.WaitUntilReadyAsync(TestContext.Current.CancellationToken);
            await Task.Delay(100, TestContext.Current.CancellationToken);
        }

        await sending;
        await WaitForCountAsync(received, count);
        await Task.Delay(1000, TestContext.Current.CancellationToken);
        await handle.DisposeAsync();
        TestContext.Current.TestOutputHelper?.WriteLine($"{generation} registrations");
        received.Select(r => int.Parse(r.Split(':')[1])).Should().BeEquivalentTo(Enumerable.Range(1, count));
        received.Select(r => r.Split(':')[0]).Distinct().Count().Should().BeGreaterThan(1, "several handlers took part");
        (await CountReadyAsync(host.Prefix + "-" + Queue)).Should().Be(0);
        (await CountRefusedAsync()).Should().Be(refusedBefore,
            "a stopped listener hands messages back without a permission the adapter user does not have");

        EndpointHandle Register(int number) => host.Control.RegisterRoutedEventConsumer<Ping>(Queue, async m =>
        {
            await Task.Delay(20, TestContext.Current.CancellationToken);
            await Add(received, "h" + number, m.Sequence);
        });
    }

    /// <summary>A run that ends within the stop: the stop waits for it, and its message is not delivered again.</summary>
    [Fact]
    public async Task RunOfTheOldHandlerDuringTheReconnect_EndsAndIsAcknowledgedOnce()
    {
        await using var host = await StartHostAsync();
        var old = new HeldRuns();
        var first = host.Control.RegisterRoutedEventConsumer<Ping>(Queue, old.HandleAsync);
        await first.WaitUntilReadyAsync(TestContext.Current.CancellationToken);
        await SendAsync(host, Registration.ExplicitQueue, 1);
        await TestHelpers.WaitForCondition(() => old.Running == 1, TimeSpan.FromSeconds(20));

        var received = new ConcurrentQueue<string>();
        var stopping = first.DisposeAsync().AsTask();
        await using var second = host.Control.RegisterRoutedEventConsumer<Ping>(Queue,
            m => Add(received, "second", m.Sequence));
        await SendAsync(host, Registration.ExplicitQueue, 2);
        await Task.Delay(2000, TestContext.Current.CancellationToken);
        old.Started.Should().Equal([1], "the stopped endpoint takes nothing new");

        old.Release();
        await stopping;
        await WaitForCountAsync(received, 1);
        await Task.Delay(2000, TestContext.Current.CancellationToken);
        received.Should().Equal("second:2");
        old.Finished.Should().Equal(1);
        await second.DisposeAsync();
        (await CountReadyAsync(host.Prefix + "-" + Queue)).Should().Be(0, "the message of the old run was acknowledged");
    }

    /// <summary>
    ///     A run that outlives the stop of its endpoint (a hung handler, a run of hours): the new registration and the
    ///     other queues of the process get their messages all the same, and when the run ends after all it is acknowledged
    ///     on its own channel, so its message is never delivered a second time.
    /// </summary>
    [Fact]
    public async Task RunLongerThanTheStop_BlocksNeitherTheNewHandlerNorOtherQueues_AndIsHandledOnce()
    {
        await using var host = await StartHostAsync();
        host.Provider.GetRequiredService<WolverineMessagingHost>().EndpointStopTimeout = TimeSpan.FromSeconds(3);
        var received = new ConcurrentQueue<string>();
        await using var other = host.Control.RegisterRoutedEventConsumer<Pong>("endpoint-reconnect-other",
            m => Add(received, "other", m.Sequence));
        await other.WaitUntilReadyAsync(TestContext.Current.CancellationToken);
        var hung = new HeldRuns();
        var first = host.Control.RegisterRoutedEventConsumer<Ping>(Queue, hung.HandleAsync);
        await first.WaitUntilReadyAsync(TestContext.Current.CancellationToken);
        await SendAsync(host, Registration.ExplicitQueue, 1);
        await TestHelpers.WaitForCondition(() => hung.Running == 1, TimeSpan.FromSeconds(20));

        await first.DisposeAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(20), TestContext.Current.CancellationToken);
        var second = await RegisterAsync(host, Registration.ExplicitQueue, "second", received);
        for (var i = 2; i <= 4; i++)
        {
            await SendAndWaitAsync(host, Registration.ExplicitQueue, i, received);
            await await host.Hub.SendAsync(new Uri("queue:endpoint-reconnect-other"), new Pong(i));
            await WaitForCountAsync(received, 2 * (i - 1));
        }

        // Once more, with the first run still working: neither the stop nor the start waits for it again.
        await second.DisposeAsync();
        await using var third = await RegisterAsync(host, Registration.ExplicitQueue, "third", received);
        await SendAndWaitAsync(host, Registration.ExplicitQueue, 5, received);
        hung.Running.Should().Be(1, "the first run still works");

        hung.Release();
        await TestHelpers.WaitForCondition(() => hung.Finished.Count == 1, TimeSpan.FromSeconds(20));
        await Task.Delay(3000, TestContext.Current.CancellationToken);
        received.Should().BeEquivalentTo("second:2", "other:2", "second:3", "other:3", "second:4", "other:4", "third:5");
        hung.Started.Should().Equal(1);
        await third.DisposeAsync();
        (await CountReadyAsync(host.Prefix + "-" + Queue)).Should().Be(0, "the long run was acknowledged");
    }

    /// <summary>
    ///     A serial consumer with a backlog behind a run that outlives the stop: the waiting messages go to the new
    ///     registration and do not stay in this process behind the old run.
    /// </summary>
    [Fact]
    public async Task BacklogBehindALongRunOfASerialConsumer_GoesToTheNewHandler()
    {
        await using var host = await StartHostAsync();
        host.Provider.GetRequiredService<WolverineMessagingHost>().EndpointStopTimeout = TimeSpan.FromSeconds(3);
        var hung = new HeldRuns();
        var received = new ConcurrentQueue<string>();
        try
        {
            var first = host.Control.RegisterRoutedEventConsumer<Ping>(Queue, (m, _) => hung.HandleAsync(m),
                new RoutedEventConsumerOptions { ConcurrentMessageLimit = 1 });
            await first.WaitUntilReadyAsync(TestContext.Current.CancellationToken);
            for (var i = 1; i <= 4; i++)
            {
                await SendAsync(host, Registration.ExplicitQueue, i);
            }

            await TestHelpers.WaitForCondition(() => hung.Running == 1, TimeSpan.FromSeconds(20));
            await first.DisposeAsync();
            await using var second = await RegisterAsync(host, Registration.ExplicitQueue, "second", received);
            await WaitForCountAsync(received, 3);

            received.Should().BeEquivalentTo("second:2", "second:3", "second:4");
            hung.Started.Should().Equal([1], "the old handler takes nothing new");
        }
        finally
        {
            hung.Release();
        }
    }

    /// <summary>
    ///     Two registrations of one queue that start together (with the hub, as after an outage): the earlier one never
    ///     gets a message, and only the last one counts for the health.
    /// </summary>
    [Fact]
    public async Task RegisteredTwiceBeforeTheStart_OnlyTheLastHandlerReceives()
    {
        await using var host = await StartHostAsync();
        var received = new ConcurrentQueue<string>();
        await using (await RegisterAsync(host, Registration.ExplicitQueue, "before", received))
        {
            await SendAndWaitAsync(host, Registration.ExplicitQueue, 1, received);
        }

        for (var i = 2; i <= 6; i++)
        {
            await SendAsync(host, Registration.ExplicitQueue, i);
        }

        await host.Control.StopAsync(TestContext.Current.CancellationToken);
        var first = host.Control.RegisterRoutedEventConsumer<Ping>(Queue, m => Add(received, "first", m.Sequence));
        await using var second = host.Control.RegisterRoutedEventConsumer<Ping>(Queue,
            m => Add(received, "second", m.Sequence));
        await host.Control.StartAsync(TestContext.Current.CancellationToken);
        await WaitForCountAsync(received, 6);
        await first.WaitUntilReadyAsync(TestContext.Current.CancellationToken)
            .WaitAsync(TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);

        received.Skip(1).Should().BeEquivalentTo("second:2", "second:3", "second:4", "second:5", "second:6");
        var messaging = host.Provider.GetRequiredService<WolverineMessagingHost>();
        messaging.GetEndpointStates().Where(s => s.Name.EndsWith(Queue, StringComparison.Ordinal))
            .Should().ContainSingle().Which.Running.Should().BeTrue();
        messaging.Problem.Should().BeNull();
    }

    /// <summary>A handler that never ends, of a stopped or of the current registration, does not keep the hub from stopping.</summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task HandlerThatNeverEnds_TheHubStopsAllTheSame(bool registrationStopped)
    {
        var host = await StartHostAsync();
        host.Provider.GetRequiredService<WolverineMessagingHost>().EndpointStopTimeout = TimeSpan.FromSeconds(3);
        var hung = new HeldRuns();
        try
        {
            var first = host.Control.RegisterRoutedEventConsumer<Ping>(Queue, hung.HandleAsync);
            await first.WaitUntilReadyAsync(TestContext.Current.CancellationToken);
            await SendAsync(host, Registration.ExplicitQueue, 1);
            await TestHelpers.WaitForCondition(() => hung.Running == 1, TimeSpan.FromSeconds(20));
            if (registrationStopped)
            {
                await first.DisposeAsync();
                var received = new ConcurrentQueue<string>();
                await RegisterAsync(host, Registration.ExplicitQueue, "second", received);
                await SendAndWaitAsync(host, Registration.ExplicitQueue, 2, received);
            }

            // 30 s for the running handlers, 15 s for the end of the host, and a margin.
            await host.Control.StopAsync(TestContext.Current.CancellationToken)
                .WaitAsync(TimeSpan.FromSeconds(60), TestContext.Current.CancellationToken);
        }
        finally
        {
            hung.Release();
            await host.DisposeAsync();
        }
    }

    /// <summary>Registered again without a stop: the last one gets the messages, and the stop of the first leaves it alone.</summary>
    [Fact]
    public async Task RegisteredAgainWithoutAStop_TheLastHandlerReceives_AlsoAfterTheFirstIsStopped()
    {
        await using var host = await StartHostAsync();
        var received = new ConcurrentQueue<string>();
        var first = await RegisterAsync(host, Registration.ExplicitQueue, "first", received);
        await SendAndWaitAsync(host, Registration.ExplicitQueue, 1, received);
        await using var second = await RegisterAsync(host, Registration.ExplicitQueue, "second", received);
        await SendAndWaitAsync(host, Registration.ExplicitQueue, 2, received);

        await first.DisposeAsync();
        await SendAndWaitAsync(host, Registration.ExplicitQueue, 3, received);

        received.Should().Equal("first:1", "second:2", "second:3");
    }

    /// <summary>Holds every message until <see cref="Release" />.</summary>
    private sealed class HeldRuns
    {
        private readonly TaskCompletionSource _release = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private readonly Lock _lock = new();
        private int _running;

        public ConcurrentQueue<int> Started { get; } = new();

        public ConcurrentQueue<int> Finished { get; } = new();

        public int Running => Volatile.Read(ref _running);

        public int MaximumRunning { get; private set; }

        public void Release() => _release.TrySetResult();

        public async Task HandleAsync(Ping message)
        {
            Started.Enqueue(message.Sequence);
            lock (_lock)
            {
                MaximumRunning = Math.Max(MaximumRunning, ++_running);
            }

            await _release.Task;
            await Task.Delay(50);
            lock (_lock)
            {
                _running--;
            }

            Finished.Enqueue(message.Sequence);
        }
    }

    private const string Queue = "endpoint-reconnect";

    private static Task Add(ConcurrentQueue<string> received, string handler, int sequence)
    {
        received.Enqueue($"{handler}:{sequence}");
        return Task.CompletedTask;
    }

    private static async Task<EndpointHandle> RegisterAsync(TestHost host, Registration registration, string name,
        ConcurrentQueue<string> received)
    {
        var handle = registration switch
        {
            Registration.ExplicitQueue => host.Control.RegisterRoutedEventConsumer<Ping>(Queue,
                m => Add(received, name, m.Sequence)),
            Registration.ExplicitQueueDefaultOptions => host.Control.RegisterRoutedEventConsumer<Ping>(Queue,
                (m, _) => Add(received, name, m.Sequence), RoutedEventConsumerOptions.Default),
            Registration.ExplicitQueueLatestOnly => host.Control.RegisterRoutedEventConsumer<Ping>(Queue,
                (m, _) => Add(received, name, m.Sequence), RoutedEventConsumerOptions.LatestOnly),
            _ => host.Control.RegisterRoutedEventConsumer<Ping>(m => Add(received, name, m.Sequence))
        };
        await handle.WaitUntilReadyAsync(TestContext.Current.CancellationToken);
        return handle;
    }

    private static async Task SendAsync(TestHost host, Registration registration, int sequence)
    {
        if (registration == Registration.MessageTypeQueue)
        {
            await host.Hub.PublishAsync(new Ping(sequence));
        }
        else
        {
            await await host.Hub.SendAsync(new Uri("queue:" + Queue), new Ping(sequence));
        }
    }

    private static async Task SendAndWaitAsync(TestHost host, Registration registration, int sequence,
        ConcurrentQueue<string> received)
    {
        await SendAsync(host, registration, sequence);
        await TestHelpers.WaitForCondition(
            () => received.Any(r => r.EndsWith(":" + sequence, StringComparison.Ordinal)), TimeSpan.FromSeconds(20));
    }

    private static Task WaitForCountAsync(ConcurrentQueue<string> received, int count) =>
        TestHelpers.WaitForCondition(() => received.Count >= count, TimeSpan.FromSeconds(20));

    private async Task<int> CountRefusedAsync() =>
        (await rabbitMq.GetBrokerLogAsync()).Split("access_refused").Length - 1;

    private async Task<uint?> CountReadyAsync(string queue)
    {
        var factory = new ConnectionFactory
        {
            HostName = rabbitMq.Host, Port = rabbitMq.Port, UserName = rabbitMq.CoreUsername, Password = rabbitMq.CorePassword
        };
        await using var connection = await factory.CreateConnectionAsync(TestContext.Current.CancellationToken);
        await using var channel = await connection.CreateChannelAsync(cancellationToken: TestContext.Current.CancellationToken);
        try
        {
            return (await channel.QueueDeclarePassiveAsync(queue, TestContext.Current.CancellationToken)).MessageCount;
        }
        catch (RabbitMQ.Client.Exceptions.OperationInterruptedException)
        {
            return null;
        }
    }

    private async Task<TestHost> StartHostAsync()
    {
        var prefix = $"reconnect-{Guid.NewGuid():N}";
        var services = new ServiceCollection();
        services.AddLogging();
        services.Configure<DistributionEventHubOptions>(o =>
        {
            o.InstancePrefix = prefix;
            o.BrokerHost = rabbitMq.Host;
            o.BrokerPort = (ushort)rabbitMq.Port;
            o.BrokerUser = rabbitMq.Username;
            o.BrokerPassword = rabbitMq.Password;
        });
        services.AddDistributionEventHub(config =>
        {
            config.UniqueServiceAddress = "EndpointReconnectTestService";
            config.AutomaticallyStartBusDuringStartup = false;
        });

        var provider = services.BuildServiceProvider();
        var control = provider.GetRequiredService<IEventHubControl>();
        await control.StartAsync(TestContext.Current.CancellationToken);
        return new TestHost(provider, control, provider.GetRequiredService<IDistributionEventHubService>(), prefix);
    }

    private sealed record TestHost(ServiceProvider Provider, IEventHubControl Control, IDistributionEventHubService Hub,
        string Prefix) : IAsyncDisposable
    {
        public async ValueTask DisposeAsync()
        {
            await Control.StopAsync();
            await Provider.DisposeAsync();
        }
    }
}
