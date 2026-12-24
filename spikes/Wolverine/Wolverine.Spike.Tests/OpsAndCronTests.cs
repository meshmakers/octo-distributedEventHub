using System.Collections.Concurrent;
using System.Diagnostics;
using FluentAssertions;
using Hangfire;
using Hangfire.InMemory;
using Hangfire.Storage;
using Meshmakers.Octo.Services.Contracts.DistributionEventHub.Commands;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Wolverine;
using Wolverine.ErrorHandling;
using Wolverine.RabbitMQ;
using Xunit;

namespace WolverineSpike;

public static class FlakyState
{
    public static readonly ConcurrentDictionary<string, ConcurrentQueue<DateTime>> Attempts = new();
}

public class FlakyHandler
{
    public static void Handle(SpikeFlakyCommand command)
    {
        var q = FlakyState.Attempts.GetOrAdd(command.Key, _ => new ConcurrentQueue<DateTime>());
        q.Enqueue(DateTime.UtcNow);
        if (q.Count <= command.FailTimes) throw new InvalidOperationException("transient " + q.Count);
    }
}

public static class TickState
{
    public static readonly Sink<SpikeScheduleTick> Ticks = new();
}

public class TickHandler
{
    public static void Handle(SpikeScheduleTick tick) => TickState.Ticks.Add(tick);
}

/// <summary>Hangfire job: the only thing it does is to hand the tick to Wolverine (replaces MassTransit's ScheduleJob).</summary>
public class TickJob(IMessageBus bus)
{
    public async Task Run(string scheduleId, string group) => await bus.SendAsync(new SpikeScheduleTick(scheduleId, group));
}

[Trait("Category", "Spike")]
public class OpsAndCronTests
{
    private static void Rabbit(WolverineOptions opts) =>
        opts.UseRabbitMq(f =>
        {
            f.HostName = Broker.Host;
            f.Port = Broker.Port;
            f.UserName = Broker.User;
            f.Password = Broker.Password;
        }).AutoProvision();

    /// <summary>Retry 1/5/15 s like cfg.UseMessageRetry(Intervals(...)) and the ActivitySource names Wolverine emits.</summary>
    [Fact]
    public async Task Retry_1_5_15_seconds_and_activity_sources()
    {
        var queue = Broker.NewPrefix() + "-flaky";
        var sources = new ConcurrentDictionary<string, int>();
        using var listener = new ActivityListener
        {
            ShouldListenTo = s => s.Name.Contains("Wolverine", StringComparison.OrdinalIgnoreCase),
            Sample = (ref ActivityCreationOptions<ActivityContext> _) => ActivitySamplingResult.AllData,
            ActivityStarted = a => sources.AddOrUpdate(a.Source.Name + " / " + a.OperationName, 1, (_, v) => v + 1)
        };
        ActivitySource.AddActivityListener(listener);

        using var host = await Host.CreateDefaultBuilder().UseWolverine(opts =>
        {
            opts.Discovery.DisableConventionalDiscovery();
            opts.Discovery.IncludeType<FlakyHandler>();
            Rabbit(opts);
            opts.ListenToRabbitQueue(queue);
            opts.PublishMessage<SpikeFlakyCommand>().ToRabbitQueue(queue);
            opts.OnException<InvalidOperationException>()
                .RetryWithCooldown(TimeSpan.FromSeconds(1), TimeSpan.FromSeconds(5), TimeSpan.FromSeconds(15));
        }).StartAsync();

        var bus = host.Services.GetRequiredService<IMessageBus>();
        await bus.PublishAsync(new SpikeFlakyCommand("k1", 3));
        var deadline = DateTime.UtcNow.AddSeconds(40);
        while (DateTime.UtcNow < deadline && (!FlakyState.Attempts.TryGetValue("k1", out var q) || q.Count < 4))
            await Task.Delay(250);

        var times = FlakyState.Attempts["k1"].ToArray();
        var gaps = times.Zip(times.Skip(1), (a, b) => Math.Round((b - a).TotalSeconds, 1)).ToArray();
        File.WriteAllText("/private/tmp/claude-501/s/566877460455/scratchpad/spike-logs/OPS_retry.txt",
            $"attempts={times.Length} gaps(s)={string.Join(",", gaps)}\nactivities:\n{string.Join("\n", sources.Select(kv => kv.Key + " x" + kv.Value))}\n");
        times.Length.Should().Be(4);
        gaps[0].Should().BeInRange(0.8, 2.5);
        gaps[1].Should().BeInRange(4.8, 7);
        gaps[2].Should().BeInRange(14.8, 17);
        await host.StopAsync();
    }

    /// <summary>
    ///     Cron proof: Hangfire (in memory) keeps the recurring registry, the job sends through Wolverine.
    ///     Also add/update/cancel by id and remove-by-group like ScheduleRecurringSend / CancelScheduledRecurringSend /
    ///     RemoveRecurringJobsByScheduleGroup.
    /// </summary>
    [Fact]
    public async Task Hangfire_recurring_job_sends_via_Wolverine_and_can_be_cancelled_by_id_and_group()
    {
        var queue = Broker.NewPrefix() + "-ticks";
        using var host = await Host.CreateDefaultBuilder()
            .ConfigureServices(s =>
            {
                s.AddScoped<TickJob>();
                s.AddHangfire(c => c.UseInMemoryStorage());
                s.AddHangfireServer(o => o.SchedulePollingInterval = TimeSpan.FromSeconds(1));
            })
            .UseWolverine(opts =>
            {
                opts.Discovery.DisableConventionalDiscovery();
                opts.Discovery.IncludeType<TickHandler>();
                Rabbit(opts);
                opts.ListenToRabbitQueue(queue);
                opts.PublishMessage<SpikeScheduleTick>().ToRabbitQueue(queue);
            }).StartAsync();

        var manager = host.Services.GetRequiredService<IRecurringJobManager>();
        const string group = "tenant-a";
        // Hangfire cron with seconds (6 fields): every 2 s
        manager.AddOrUpdate<TickJob>($"{group}:trigger-1", j => j.Run($"{group}:trigger-1", group), "*/2 * * * * *");
        manager.AddOrUpdate<TickJob>($"{group}:trigger-2", j => j.Run($"{group}:trigger-2", group), "*/2 * * * * *");
        manager.AddOrUpdate<TickJob>("other:trigger-3", j => j.Run("other:trigger-3", "other"), "*/2 * * * * *");

        await TickState.Ticks.WaitAsync(t => t.ScheduleId == $"{group}:trigger-1", TimeSpan.FromSeconds(15));
        await TickState.Ticks.WaitAsync(t => t.ScheduleId == "other:trigger-3", TimeSpan.FromSeconds(15));

        // cancel by id
        manager.RemoveIfExists($"{group}:trigger-1");
        // remove by group: list the registry and remove ids of the group
        var storage = host.Services.GetRequiredService<JobStorage>();
        using (var connection = storage.GetConnection())
        {
            foreach (var job in connection.GetRecurringJobs().Where(j => j.Id.StartsWith(group + ":")))
                manager.RemoveIfExists(job.Id);
        }

        await Task.Delay(1500);
        var count1 = TickState.Ticks.Items.Count(t => t.Group == group);
        await Task.Delay(5000);
        TickState.Ticks.Items.Count(t => t.Group == group).Should().Be(count1, "cancelled jobs must not fire again");
        TickState.Ticks.Items.Count(t => t.Group == "other").Should().BeGreaterThan(1, "the untouched job keeps firing");
        await host.StopAsync();
    }
}
