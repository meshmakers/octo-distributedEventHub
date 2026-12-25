using System.Diagnostics;
using System.Text;
using System.Text.Json;
using FluentAssertions;
using Hangfire;
using Hangfire.Mongo;
using Hangfire.Mongo.Migration.Strategies;
using Hangfire.Mongo.Migration.Strategies.Backup;
using System.Text.Json.Serialization;
using Meshmakers.Octo.Common.DistributionEventHub.Configuration.Options;
using Meshmakers.Octo.Common.DistributionEventHub.Consumers;
using Meshmakers.Octo.Common.DistributionEventHub.Messaging;
using Meshmakers.Octo.Common.DistributionEventHub.Scheduling;
using Meshmakers.Octo.Common.DistributionEventHub.IntegrationTests.Fixtures;
using Meshmakers.Octo.Common.DistributionEventHub.Services;
using Microsoft.Extensions.DependencyInjection;
using MongoDB.Driver;
using RabbitMQ.Client;
using Xunit;

namespace Meshmakers.Octo.Common.DistributionEventHub.IntegrationTests.Messaging;

/// <summary>
///     AB#11755: the Hangfire scheduler of this release and the one of the release before it (MassTransit 8.5.12 with
///     MassTransit.Hangfire, run as a process of its own, see <c>OldSchedulerHost</c>) share one broker and one Hangfire.Mongo
///     database: a job one of them created is fired by the other, and a client of either schedules and cancels at either.
/// </summary>
/// <remarks>
///     Hangfire's job type serializer and resolver are global in a process, so the old scheduler cannot live in the test
///     process: the old bus runs as a child process and takes its commands on stdin.
/// </remarks>
[Trait("Category", "Integration")]
public class SchedulerInteropTests(RabbitMqFixture rabbitMq, MongoDbFixture mongo)
    : IClassFixture<RabbitMqFixture>, IClassFixture<MongoDbFixture>, IAsyncLifetime
{
    private const string ScheduleGroup = "interop-group";
    private const string Cron = "*/5 * * * * ?";
    private static readonly TimeSpan Timeout = TimeSpan.FromSeconds(90);

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    private readonly InteropLedger _ledger = new();
    private readonly List<ServiceProvider> _hubs = [];
    private readonly List<OldSchedulerProcess> _olds = [];
    private string _prefix = null!;
    private string _database = null!;
    private string _probeQueue = null!;
    private IConnection _connection = null!;
    private IChannel _channel = null!;
    private MongoStorage _storage = null!;

    public async ValueTask InitializeAsync()
    {
        var run = Guid.NewGuid().ToString("N")[..8];
        _prefix = $"s{run}";
        _database = $"hangfire_{run}";
        _probeQueue = $"{_prefix}-sink-probe";
        _connection = await new ConnectionFactory
        {
            HostName = rabbitMq.Host, Port = rabbitMq.Port, UserName = rabbitMq.Username, Password = rabbitMq.Password
        }.CreateConnectionAsync(Ct);
        _channel = await _connection.CreateChannelAsync(cancellationToken: Ct);
        await _channel.ExchangeDeclareAsync($"{_prefix}-sink", ExchangeType.Fanout, durable: true, cancellationToken: Ct);
        await _channel.QueueDeclareAsync(_probeQueue, durable: false, exclusive: false, autoDelete: false,
            cancellationToken: Ct);
        await _channel.QueueBindAsync(_probeQueue, $"{_prefix}-sink", string.Empty, cancellationToken: Ct);
        _storage = CreateStorage();
    }

    public async ValueTask DisposeAsync()
    {
        foreach (var hub in _hubs.ToList())
        {
            await StopHubAsync(hub);
        }

        foreach (var old in _olds)
        {
            await old.DisposeAsync();
        }

        await _channel.DisposeAsync();
        await _connection.DisposeAsync();
    }

    [Fact]
    public async Task AJobCreatedByTheOldScheduler_IsFiredByTheNewOne()
    {
        // Arrange — the old scheduler stores a recurring job in Hangfire.Mongo and ends.
        const string id = "a-job";
        await using (var old = await StartOldAsync("server"))
        {
            await old.CommandAsync($"schedule {id} {ScheduleGroup} {Cron.Replace(' ', '_')} {Destination} 7");
            await WaitUntilAsync(() => JobExists(id));
            // The names the old package stores are the ones this release stores (test B proves the old one reads them).
            JobEntry(id)!["Job"].Should().Contain("MassTransit.HangfireIntegration.ScheduleJob, MassTransit.HangfireIntegration, Version=8.5.12.0, Culture=neutral, PublicKeyToken=null\"");
        }

        await DrainProbeAsync();

        // Act — the new scheduler takes over the same database and broker.
        var hub = await StartHubAsync(scheduler: true);

        // Assert
        var values = await WaitForValuesAsync(1);
        values.Should().OnlyContain(v => v == 7);
        await StopHubAsync(hub);
    }

    [Fact]
    public async Task AJobCreatedByTheNewScheduler_IsFiredByTheOldOne()
    {
        // Arrange — the new scheduler stores a recurring job and ends.
        const string id = "b-job";
        var hub = await StartHubAsync(scheduler: true);
        await hub.GetRequiredService<IDistributionEventHubService>().ScheduleRecurringSendAsync(
            new ScheduledTick { Value = 11 }, "queue:sink",
            new RecurringSchedulingOptions(Cron, DateTime.Now.AddMinutes(-1), null, id, ScheduleGroup, "test",
                SchedulingMissedEventPolicy.Skip));
        await WaitUntilAsync(() => JobExists(id));
        JobEntry(id)!["Job"].Should().Contain("MassTransit.HangfireIntegration.ScheduleJob, MassTransit.HangfireIntegration, Version=8.5.12.0, Culture=neutral, PublicKeyToken=null\"");
        await StopHubAsync(hub);
        await DrainProbeAsync();

        // Act — the old scheduler takes over.
        await using var old = await StartOldAsync("server");

        // Assert
        var values = await WaitForValuesAsync(1);
        values.Should().OnlyContain(v => v == 11);
    }

    [Fact]
    public async Task AScheduleAndItsCancelFromAnOldClient_AreHandledByTheNewScheduler()
    {
        // Arrange
        const string id = "c-job";
        var hub = await StartHubAsync(scheduler: true);
        await using var old = await StartOldAsync("client");

        // Act / Assert — scheduled by the old client: stored and fired.
        await old.CommandAsync($"schedule {id} {ScheduleGroup} {Cron.Replace(' ', '_')} {Destination} 21");
        await WaitUntilAsync(() => JobExists(id));
        (await WaitForValuesAsync(2)).Should().OnlyContain(v => v == 21);

        // Cancelled by the old client: removed, nothing is fired any more.
        await old.CommandAsync($"cancel {id} {ScheduleGroup}");
        await WaitUntilAsync(() => !JobExists(id));
        await AssertNothingFiresAnymoreAsync();
        await StopHubAsync(hub);
    }

    [Fact]
    public async Task AScheduleAndItsCancelFromTheNewClient_AreHandledByTheOldScheduler()
    {
        // Arrange
        const string id = "d-job";
        await using var old = await StartOldAsync("server");
        var hub = await StartHubAsync(scheduler: false);
        var service = hub.GetRequiredService<IDistributionEventHubService>();

        // Act / Assert — scheduled by the new client: stored and fired.
        await service.ScheduleRecurringSendAsync(new ScheduledTick { Value = 31 }, "queue:sink",
            new RecurringSchedulingOptions(Cron, DateTime.Now.AddMinutes(-1), null, id, ScheduleGroup, "test",
                SchedulingMissedEventPolicy.Skip));
        await WaitUntilAsync(() => JobExists(id));
        (await WaitForValuesAsync(2)).Should().OnlyContain(v => v == 31);

        // Cancelled by the new client: removed, nothing is fired any more.
        await service.CancelScheduledRecurringSendAsync(id, ScheduleGroup);
        await WaitUntilAsync(() => !JobExists(id));
        await AssertNothingFiresAnymoreAsync();
        await StopHubAsync(hub);
    }

    // The tests below read what the fired message does at a real Wolverine listener: the probe queue of the tests above
    // takes a message raw (BasicGet), so it would never show a message the listener's MassTransit interop cannot read.

    [Fact]
    public async Task EveryScheduledMessageTypeOfTheNewScheduler_IsConsumedByAWolverineListener()
    {
        // Arrange — one representative type for each message that is scheduled on this path (PipelineTriggerSchedule,
        // NotificationScheduleTick, LifecycleWake and LeaseTrigger live in octo-common-services and
        // octo-communication-controller-services, which this repository does not reference): same shape, same wire form.
        var hub = await StartHubAsync(scheduler: true, consume: true);
        var service = hub.GetRequiredService<IDistributionEventHubService>();
        var key = Guid.NewGuid().ToString("N");
        var now = DateTime.UtcNow;

        // Act
        await ScheduleAsync(service, "t-job", new ScheduledPipelineTriggerSchedule(key, Guid.NewGuid(), now),
            "sched-pipeline-trigger");
        await ScheduleAsync(service, "n-job", new ScheduledNotificationScheduleTick(key, "pref-1", Guid.NewGuid(), now),
            "sched-notification-tick");
        await ScheduleAsync(service, "w-job", new ScheduledLifecycleWake(key, "workload-1", now), "sched-lifecycle-wake");
        await ScheduleAsync(service, "l-job", new ScheduledLeaseTrigger(key, "adapter-1", Guid.NewGuid(), now),
            "sched-lease-trigger");

        // Assert — a Wolverine listener consumes each of them; none ends in the error queue.
        string[] types =
        [
            nameof(ScheduledPipelineTriggerSchedule), nameof(ScheduledNotificationScheduleTick),
            nameof(ScheduledLifecycleWake), nameof(ScheduledLeaseTrigger)
        ];
        await WaitUntilAsync(() => types.All(t => _ledger.Count("deh", t, key) >= 1),
            "every scheduled message type consumed");
        await StopHubAsync(hub);
    }

    [Fact]
    public async Task AJobStoredByMassTransit_FiredByTheNewScheduler_IsConsumedByAWolverineListener()
    {
        // Arrange — the MassTransit 8.5.12 scheduler stores a recurring job and ends; whatever it fired meanwhile is
        // removed from the queue, so that only a message of the new scheduler can be consumed below.
        const string id = "o-job";
        var queue = $"{_prefix}-sched-old";
        await using (var old = await StartOldAsync("server"))
        {
            await old.CommandAsync($"schedule {id} {ScheduleGroup} {Cron.Replace(' ', '_')} queue:{queue} 7");
            await WaitUntilAsync(() => JobExists(id));
        }

        await PurgeIfExistsAsync(queue);

        // Act — the new scheduler fires the job of the old one; a listener of the new package consumes it.
        var hub = await StartHubAsync(scheduler: true, consume: true);

        // Assert
        await WaitUntilAsync(() => _ledger.Count("deh", "OldTick", "7") >= 1, "the job of MassTransit consumed");
        await StopHubAsync(hub);
    }

    [Fact]
    public async Task AJobStoredWithNullHeadersAndSourceAddress_IsRepairedWhenItFires()
    {
        // Arrange — a job as the first build of this release stored it: the envelope keeps "headers": null and
        // "sourceAddress": null.
        var hub = await StartHubAsync(scheduler: true, consume: true);
        var key = Guid.NewGuid().ToString("N");
        var message = new ScheduledLeaseTrigger(key, "adapter-1", Guid.NewGuid(), DateTime.UtcNow);
        var body = Encoding.UTF8.GetString(MassTransitEnvelopeCodec.WriteMessage(
            MassTransitEnvelopeCodec.ToElement(message), [MassTransitEnvelopeCodec.Urn(typeof(ScheduledLeaseTrigger))],
            null));
        using (var envelope = JsonDocument.Parse(body))
        {
            envelope.RootElement.GetProperty("headers").ValueKind.Should().Be(JsonValueKind.Null,
                "this is the stored form the fix must repair");
        }

        var data = new HangfireRecurringScheduledMessageData
        {
            JobKey = $"stored-{ScheduleGroup}",
            StartTime = DateTimeOffset.Now.AddMinutes(-1),
            DestinationAddress = $"queue:{_prefix}-sched-lease-trigger",
            ContentType = MassTransitEnvelopeCodec.ContentType,
            FaultAddress = string.Empty,
            ResponseAddress = string.Empty,
            Body = body,
            MessageType = MassTransitEnvelopeCodec.Urn(typeof(ScheduledLeaseTrigger))
        };

        // Act
        hub.GetRequiredService<IRecurringJobManager>().AddOrUpdate<ScheduleJob>($"stored-{ScheduleGroup}",
            x => x.SendMessage(data, null!), Cron, new RecurringJobOptions { TimeZone = TimeZoneInfo.Local });

        // Assert
        await WaitUntilAsync(() => _ledger.Count("deh", nameof(ScheduledLeaseTrigger), key) >= 1,
            "the job with null headers consumed");
        await StopHubAsync(hub);
    }

    private Task ScheduleAsync<T>(IDistributionEventHubService service, string id, T message, string queue)
        where T : class =>
        service.ScheduleRecurringSendAsync(message, $"queue:{queue}",
            new RecurringSchedulingOptions(Cron, DateTime.Now.AddMinutes(-1), null, id, ScheduleGroup, "test",
                SchedulingMissedEventPolicy.Skip));

    private async Task PurgeIfExistsAsync(string queue)
    {
        try
        {
            await using var channel = await _connection.CreateChannelAsync(cancellationToken: Ct);
            await channel.QueuePurgeAsync(queue, Ct);
        }
        catch (RabbitMQ.Client.Exceptions.OperationInterruptedException)
        {
            // The old scheduler had not fired yet: there is no queue to empty.
        }
    }

    private string Destination => $"queue:{_prefix}-sink";

    private MongoStorage CreateStorage() => new(new MongoClient(mongo.ConnectionString), _database,
        new MongoStorageOptions
        {
            MigrationOptions = new MongoMigrationOptions
            {
                MigrationStrategy = new MigrateMongoMigrationStrategy(),
                BackupStrategy = new NoneMongoBackupStrategy()
            }
        });

    private Dictionary<string, string>? JobEntry(string id)
    {
        using var connection = _storage.GetConnection();
        return connection.GetAllEntriesFromHash($"recurring-job:{id}-{ScheduleGroup}");
    }

    private bool JobExists(string id) => JobEntry(id) is { Count: > 0 };

    private async Task<ServiceProvider> StartHubAsync(bool scheduler, bool consume = false)
    {
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddSingleton(_ledger);
        services.Configure<DistributionEventHubOptions>(o =>
        {
            o.InstancePrefix = _prefix;
            o.BrokerHost = rabbitMq.Host;
            o.BrokerPort = (ushort)rabbitMq.Port;
            o.BrokerUser = rabbitMq.Username;
            o.BrokerPassword = rabbitMq.Password;
        });
        var storage = CreateStorage();
        services.AddSingleton<JobStorage>(storage);
        services.AddSingleton<IRecurringJobManager>(new RecurringJobManager(storage));
        services.AddSingleton<ITimeZoneResolver, DefaultTimeZoneResolver>();
        services.AddDistributionEventHub(config =>
        {
            config.UniqueServiceAddress = $"Interop-{_prefix}-{_hubs.Count}";
            config.AutomaticallyStartBusDuringStartup = false;
            if (scheduler)
            {
                config.AddHangfireMessageScheduler();
            }

            if (consume)
            {
                config.AddRoutedEventConsumer<ScheduledProbeConsumer<ScheduledPipelineTriggerSchedule>,
                    ScheduledPipelineTriggerSchedule>("sched-pipeline-trigger");
                config.AddRoutedEventConsumer<ScheduledProbeConsumer<ScheduledNotificationScheduleTick>,
                    ScheduledNotificationScheduleTick>("sched-notification-tick");
                config.AddRoutedEventConsumer<ScheduledProbeConsumer<ScheduledLifecycleWake>, ScheduledLifecycleWake>(
                    "sched-lifecycle-wake");
                config.AddRoutedEventConsumer<ScheduledProbeConsumer<ScheduledLeaseTrigger>, ScheduledLeaseTrigger>(
                    "sched-lease-trigger");
                // The message of the MassTransit test scheduler: its URN is urn:message:OldSchedulerHost:OldTick.
                config.AddRoutedEventConsumer<ScheduledProbeConsumer<OldSchedulerHost.OldTick>,
                    OldSchedulerHost.OldTick>("sched-old");
            }
        });
        var provider = services.BuildServiceProvider();
        _hubs.Add(provider);
        await provider.GetRequiredService<IEventHubControl>().StartAsync();
        return provider;
    }

    private async Task StopHubAsync(ServiceProvider hub)
    {
        if (!_hubs.Remove(hub))
        {
            return;
        }

        await hub.GetRequiredService<IEventHubControl>().StopAsync();
        await hub.DisposeAsync();
    }

    private async Task<OldSchedulerProcess> StartOldAsync(string mode)
    {
        var old = await OldSchedulerProcess.StartAsync(mode, _prefix, rabbitMq, mongo.ConnectionString, _database);
        _olds.Add(old);
        return old;
    }

    /// <summary>The values of the scheduled messages that arrive at the probe queue, at least <paramref name="count" />.</summary>
    private async Task<List<int>> WaitForValuesAsync(int count)
    {
        var values = new List<int>();
        await WaitUntilAsync(async () =>
        {
            while (await _channel.BasicGetAsync(_probeQueue, true, Ct) is { } result)
            {
                using var document = JsonDocument.Parse(Encoding.UTF8.GetString(result.Body.Span));
                values.Add(document.RootElement.GetProperty("message").GetProperty("value").GetInt32());
            }

            return values.Count >= count;
        }, $"{count} scheduled message(s) at the probe queue");
        return values;
    }

    private async Task DrainProbeAsync() => await _channel.QueuePurgeAsync(_probeQueue, Ct);

    /// <summary>After a cancel: lets a job that was already enqueued go (the storage polls its queue about every 15 s), empties the probe, and expects silence.</summary>
    private async Task AssertNothingFiresAnymoreAsync()
    {
        await Task.Delay(TimeSpan.FromSeconds(25), Ct);
        await DrainProbeAsync();
        await Task.Delay(TimeSpan.FromSeconds(12), Ct);
        (await _channel.QueueDeclarePassiveAsync(_probeQueue, Ct)).MessageCount.Should().Be(0,
            "a cancelled recurring schedule must not fire again");
    }

    private async Task WaitUntilAsync(Func<bool> condition,
        [System.Runtime.CompilerServices.CallerArgumentExpression(nameof(condition))] string? what = null) =>
        await WaitUntilAsync(() => Task.FromResult(condition()), what);

    private async Task WaitUntilAsync(Func<Task<bool>> condition,
        [System.Runtime.CompilerServices.CallerArgumentExpression(nameof(condition))] string? what = null)
    {
        var deadline = DateTime.UtcNow + Timeout;
        while (!await condition())
        {
            if (DateTime.UtcNow > deadline)
            {
                throw new TimeoutException($"Condition not met within {Timeout}: {what}" + OldOutput());
            }

            await Task.Delay(250, Ct);
        }
    }

    private string OldOutput() => string.Concat(_olds.Select((old, i) => $"\n--- old scheduler {i} output ---\n{old.Output}"));

    public record ScheduledTick
    {
        public int Value { get; init; }
    }

    /// <summary>The scheduler of the release before AB#11755 as a child process (stdin commands, stdout answers).</summary>
    private sealed class OldSchedulerProcess : IAsyncDisposable
    {
        private readonly Process _process;
        private readonly List<string> _lines = [];
        private bool _disposed;

        private OldSchedulerProcess(Process process)
        {
            _process = process;
            process.OutputDataReceived += (_, e) => Add(e.Data);
            process.ErrorDataReceived += (_, e) => Add(e.Data);
        }

        public string Output
        {
            get
            {
                lock (_lines)
                {
                    return string.Join("\n", _lines);
                }
            }
        }

        private void Add(string? line)
        {
            if (line != null)
            {
                lock (_lines)
                {
                    _lines.Add(line);
                }
            }
        }

        public static async Task<OldSchedulerProcess> StartAsync(string mode, string prefix, RabbitMqFixture rabbit,
            string mongoUrl, string database)
        {
            var dll = FindHostDll();
            var info = new ProcessStartInfo("dotnet", $"\"{dll}\"")
            {
                RedirectStandardInput = true,
                RedirectStandardOutput = true,
                RedirectStandardError = true,
                UseShellExecute = false
            };
            info.Environment["OLD_MODE"] = mode;
            info.Environment["OLD_PREFIX"] = prefix;
            info.Environment["OLD_RABBIT_HOST"] = rabbit.Host;
            info.Environment["OLD_RABBIT_PORT"] = rabbit.Port.ToString();
            info.Environment["OLD_RABBIT_USER"] = rabbit.Username;
            info.Environment["OLD_RABBIT_PASS"] = rabbit.Password;
            info.Environment["OLD_MONGO_URL"] = mongoUrl;
            info.Environment["OLD_MONGO_DB"] = database;
            var process = Process.Start(info) ?? throw new InvalidOperationException("The old scheduler did not start.");
            var old = new OldSchedulerProcess(process);
            process.BeginOutputReadLine();
            process.BeginErrorReadLine();
            await old.ExpectAsync("READY");
            return old;
        }

        public async Task CommandAsync(string line)
        {
            await _process.StandardInput.WriteLineAsync(line.AsMemory(), Ct);
            await _process.StandardInput.FlushAsync(Ct);
            await ExpectAsync("OK " + line.Split(' ')[0]);
        }

        private async Task ExpectAsync(string expected)
        {
            var deadline = DateTime.UtcNow + TimeSpan.FromSeconds(60);
            while (DateTime.UtcNow < deadline)
            {
                lock (_lines)
                {
                    var index = _lines.FindIndex(l => l.Trim() == expected);
                    if (index >= 0)
                    {
                        _lines.RemoveAt(index);
                        return;
                    }
                }

                if (_process.HasExited)
                {
                    throw new InvalidOperationException($"The old scheduler ended before it answered '{expected}': {Output}");
                }

                await Task.Delay(50, Ct);
            }

            throw new TimeoutException($"The old scheduler did not answer '{expected}': {Output}");
        }

        public async ValueTask DisposeAsync()
        {
            if (_disposed)
            {
                return;
            }

            _disposed = true;
            try
            {
                if (!_process.HasExited)
                {
                    await _process.StandardInput.WriteLineAsync("quit");
                    await _process.StandardInput.FlushAsync();
                    using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(20));
                    await _process.WaitForExitAsync(timeout.Token);
                }
            }
            catch (Exception e) when (e is OperationCanceledException or IOException or InvalidOperationException)
            {
                if (!_process.HasExited)
                {
                    _process.Kill(true);
                }
            }
            finally
            {
                _process.Dispose();
            }
        }

        private static string FindHostDll()
        {
            for (var directory = new DirectoryInfo(AppContext.BaseDirectory); directory != null;
                 directory = directory.Parent)
            {
                var project = Path.Combine(directory.FullName, "DistributionEventHub.OldSchedulerHost");
                if (!Directory.Exists(project))
                {
                    continue;
                }

                var dll = Directory.EnumerateFiles(Path.Combine(project, "bin"), "OldSchedulerHost.dll",
                        SearchOption.AllDirectories)
                    .OrderByDescending(File.GetLastWriteTimeUtc).FirstOrDefault();
                return dll ?? throw new FileNotFoundException("OldSchedulerHost.dll is not built.", project);
            }

            throw new DirectoryNotFoundException("The OldSchedulerHost project was not found above the test output.");
        }
    }
}

/// <summary>A message of the scheduled-message tests; <see cref="Key" /> says which test sent it.</summary>
public interface IScheduledProbe
{
    [JsonIgnore]
    string Key { get; }
}

public sealed class ScheduledProbeConsumer<T>(InteropLedger ledger) : IDistributedConsumer<T>
    where T : class, IScheduledProbe
{
    public Task ConsumeAsync(IDistributedContext<T> context)
    {
        ledger.Add("deh", typeof(T).Name, context.Message.Key);
        return Task.CompletedTask;
    }
}

/// <summary>Shaped like <c>PipelineTriggerSchedule</c> (octo-common-services).</summary>
public record ScheduledPipelineTriggerSchedule(string TenantId, Guid CorrelationId, DateTime Timestamp)
    : IScheduledProbe
{
    [JsonIgnore]
    public string Key => TenantId;
}

/// <summary>Shaped like <c>NotificationScheduleTick</c> (octo-common-services).</summary>
public record ScheduledNotificationScheduleTick(string TenantId, string PreferenceRtId, Guid CorrelationId,
    DateTime Timestamp) : IScheduledProbe
{
    [JsonIgnore]
    public string Key => TenantId;
}

/// <summary>Shaped like the <c>LifecycleWake</c> message of the communication controller.</summary>
public record ScheduledLifecycleWake(string TenantId, string WorkloadRtId, DateTime Timestamp) : IScheduledProbe
{
    [JsonIgnore]
    public string Key => TenantId;
}

/// <summary>Shaped like the <c>LeaseTrigger</c> message of the communication controller.</summary>
public record ScheduledLeaseTrigger(string TenantId, string AdapterRtId, Guid CorrelationId, DateTime Timestamp)
    : IScheduledProbe
{
    [JsonIgnore]
    public string Key => TenantId;
}
