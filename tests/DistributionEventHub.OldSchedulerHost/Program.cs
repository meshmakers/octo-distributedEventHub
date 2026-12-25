using Hangfire;
using Hangfire.Mongo;
using Hangfire.Mongo.Migration.Strategies;
using Hangfire.Mongo.Migration.Strategies.Backup;
using MassTransit;
using MassTransit.Scheduling;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using MongoDB.Driver;
using OldSchedulerHost;

// The scheduler of the release before AB#11755, as a process: MassTransit 8.5.12 bus with the Hangfire consumers
// (mode "server": consumes the scheduling commands, stores them in Hangfire.Mongo, fires the jobs) or only the
// client (mode "client": publishes the commands). Commands arrive on stdin, one per line:
//   schedule <id> <group> <cron> <destination> <value> | cancel <id> <group> | quit
// Environment: OLD_MODE, OLD_PREFIX, OLD_RABBIT_HOST, OLD_RABBIT_PORT, OLD_RABBIT_USER, OLD_RABBIT_PASS,
// OLD_MONGO_URL, OLD_MONGO_DB.
static string Env(string name) => Environment.GetEnvironmentVariable(name) ?? throw new InvalidOperationException(name);

var mode = Env("OLD_MODE");
var prefix = Env("OLD_PREFIX");
var builder = Host.CreateApplicationBuilder(args);
builder.Logging.ClearProviders();
builder.Logging.AddConsole();
builder.Logging.SetMinimumLevel(LogLevel.Information);

if (mode == "server")
{
    builder.Services.AddHangfire(config => config.UseMongoStorage(new MongoClient(Env("OLD_MONGO_URL")),
        Env("OLD_MONGO_DB"), new MongoStorageOptions
        {
            MigrationOptions = new MongoMigrationOptions
            {
                MigrationStrategy = new MigrateMongoMigrationStrategy(),
                BackupStrategy = new NoneMongoBackupStrategy()
            }
        }));
}

// READY must mean "the bus is started and its queues are bound": by default the hosted service returns before the bus is
// up (MassTransit logs "Bus started" after "Application started"), and a client that publishes in that window loses its message.
builder.Services.Configure<MassTransitHostOptions>(o => o.WaitUntilStarted = true);
builder.Services.AddMassTransit(x =>
{
    x.AddPublishMessageScheduler();
    if (mode == "server")
    {
        x.AddHangfireConsumers(o => o.QueueName = $"{prefix}-hangfire");
    }

    x.UsingRabbitMq((context, cfg) =>
    {
        cfg.Host(Env("OLD_RABBIT_HOST"), ushort.Parse(Env("OLD_RABBIT_PORT")), "/", h =>
        {
            h.Username(Env("OLD_RABBIT_USER"));
            h.Password(Env("OLD_RABBIT_PASS"));
        });
        cfg.UsePublishMessageScheduler();
        cfg.MessageTopology.SetEntityNameFormatter(
            new PrefixEntityNameFormatter(cfg.MessageTopology.EntityNameFormatter, $"{prefix}-"));
        cfg.ConfigureEndpoints(context, new DefaultEndpointNameFormatter($"{prefix}-", false));
    });
});

using var host = builder.Build();
await host.StartAsync();
var bus = host.Services.GetRequiredService<IBus>();
Console.Out.WriteLine("READY");
await Console.Out.FlushAsync();

while (await Console.In.ReadLineAsync() is { } line)
{
    var parts = line.Split(' ', StringSplitOptions.RemoveEmptyEntries);
    if (parts.Length == 0)
    {
        continue;
    }

    if (parts[0] == "quit")
    {
        break;
    }

    if (parts[0] == "schedule")
    {
        var schedule = new Schedule(parts[1], parts[2], parts[3].Replace('_', ' '));
        await bus.ScheduleRecurringSend(new Uri(parts[4]), schedule, new OldTick { Value = int.Parse(parts[5]) });
    }
    else if (parts[0] == "cancel")
    {
        await bus.CancelScheduledRecurringSend(parts[1], parts[2]);
    }

    Console.Out.WriteLine("OK " + parts[0]);
    await Console.Out.FlushAsync();
}

await host.StopAsync();

namespace OldSchedulerHost
{
    /// <summary>The scheduled message of the old scheduler tests.</summary>
    public record OldTick
    {
        public int Value { get; init; }
    }

    internal sealed class Schedule(string id, string group, string cron) : RecurringSchedule
    {
        public string TimeZoneId => TimeZoneInfo.Local.Id;

        public DateTimeOffset StartTime => DateTimeOffset.Now.AddMinutes(-1);

        public DateTimeOffset? EndTime => null;

        public string ScheduleId => id;

        public string ScheduleGroup => group;

        public string CronExpression => cron;

        public string Description => "old scheduler test";

        public MissedEventPolicy MisfirePolicy => MissedEventPolicy.Skip;
    }
}
