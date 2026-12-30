---
description: Configuration pattern, instance prefix, Hangfire scheduler queue isolation and recurring-send time zones
applies_to: ["src/**/Configuration/**", "src/**/RecurringSchedulingOptions.cs", "src/**/OctoRecurringSchedule.cs", "tests/**/HangfireScheduler*.cs"]
---

Recurring sends (`ScheduleRecurringSendAsync` with `RecurringSchedulingOptions`) evaluate the cron in
`RecurringSchedulingOptions.TimeZoneId` (IANA or Windows id). When it is null or empty, the local zone of the process that
creates the schedule is used (usually UTC in a container). Set it whenever the cron names a time of day for a person (the
notification schedule passes each recipient's zone). Usage: `docs/DEVELOPER.md`; tests: `OctoRecurringScheduleTests`.

### Configuration Pattern

Services configure the event hub via `AddDistributionEventHub()`:

```csharp
services.AddDistributionEventHub(config =>
{
    config.UniqueServiceAddress = "my-service";  // Required
    config.InstancePrefix = "prod";              // Default "default" - isolates environments

    config.AddBroadcastEventConsumer<TConsumer, TMessage>();
    config.AddRoutedEventConsumer<TConsumer, TMessage>("queue-name");
    config.AddCommandConsumer<TConsumer, TMessage>("command-name");
    config.AddCommandClient<TRequest>("target-service");
});
```

### Instance Prefix

All queue/exchange names are prefixed with `InstancePrefix` (default: "default") to isolate environments sharing the same RabbitMQ cluster. Can be set via:
- `DistributionEventHubOptions.InstancePrefix` in appsettings.json
- `config.InstancePrefix` in code (takes precedence)

**Hangfire scheduler queue.** MassTransit's `HangfireEndpointDefinition` (release before AB#11755) ignored the endpoint
name formatter, so the scheduler queue was the un-prefixed `hangfire` in every instance while the
scheduling exchanges bound into it are prefixed. Two instances on one broker (for example a `main` and a `dev` instance)
consumed it as competing consumers and stored each other's recurring jobs in the wrong Hangfire database,
where `RemoveRecurringJobsByScheduleGroup` never reaches them (doubled cron ticks, jobs surviving
`UndeployTriggers`). `AddHangfireMessageScheduler` now sets the queue to `{prefix}-hangfire`, and
`LegacyHangfireSchedulerBindingRemover` (bus observer, `PreStart`) unbinds this instance's
`{prefix}-MassTransit.Scheduling:*` exchanges from the legacy `hangfire` exchange — other instances'
bindings stay, so a not yet updated instance keeps working. Jobs that already landed in a foreign
Hangfire database are not moved; remove them there by hand. The cleanup is best effort: if the broker call fails, startup continues
with a warning and a failure partway through leaves the later bindings in place, so schedules of this instance still reach the
legacy queue. A refused unbind of a single binding is logged only at Debug; the Information line shows `n/6 accepted`. Check the broker for `{prefix}-MassTransit.Scheduling:*` bindings to `hangfire` and remove them by hand. Tests:
`UnitTests/Configuration/HangfireSchedulerTopologyTests`, `IntegrationTests/Messaging/HangfireSchedulerIsolationTests`.

**Scheduled messages are complete envelopes.** The body a recurring job stores and sends is a MassTransit envelope that
Wolverine's interop reads: `headers` is an object (never `null`) and `sourceAddress` is the scheduler endpoint
(`rabbitmq://host/[vhost/]{prefix}-hangfire`) unless the stored envelope names one. `HangfireSchedulerHost.Schedule`
completes it when the job is stored, `ScheduledMessagePublisher.Rewrite` again when it fires, so a job stored with
`"headers": null` (an earlier build of this release) fires correctly. Tests: `IntegrationTests/Messaging/SchedulerInteropTests`
(a real Wolverine listener consumes the fired message), `UnitTests/Scheduling/HangfireSchedulerTests`.
