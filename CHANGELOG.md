# Changelog

All notable changes to the NuGet packages `Meshmakers.Octo.Common.DistributionEventHub` and
`Meshmakers.Octo.Common.DistributionEventHub.MongoDB`. Versions come from the pipeline, so entries are grouped by work item
until a release assigns the version.

## Unreleased

### Changed

- **AB#11755** — The hub no longer references MassTransit (version 9 is commercially licensed). Events run on Wolverine
  (RabbitMQ transport), command consumers and clients on RabbitMQ.Client (`CommandConsumerHost`), the Hangfire scheduler on
  the command host. The wire format is unchanged: messages are read and written in the MassTransit envelope, and the
  exchange, queue and binding names of the MassTransit topology are kept, so a process of this release and one of the
  release before it (MassTransit 8.5.12) exchange events, commands and scheduling commands on the same broker and the same
  Hangfire.Mongo database (tests: `SchedulerInteropTests`, command and event tests against a real MassTransit 8.5.12 bus).
  Broker settings stay under the same `DistributionEventHub` keys (`BrokerHost`, `BrokerPort`, `BrokerUser`,
  `BrokerPassword`); the options type is the hub's own `BrokerTransportOptions`.
- A command is one trace from the caller to the handler (decision of AB#11755): the request client writes the W3C trace
  context of its send span (`<exchange> send`, Producer) into the request envelope and the AMQP headers as `MT-Activity-Id`,
  the header MassTransit 8.5.12 used (the hub adds `MT-Activity-Tracestate`, which MassTransit ignores), and the command host
  restores it and runs the handler inside the process span (`<queue> process`, Consumer). Both spans are on the new
  `ActivitySource` `Meshmakers.Octo.DistributionEventHub`; a tracer provider must subscribe to it by name
  (`AddObservability()` of common-services does). Between a replica on MassTransit 8.5.12 and one of this release the trace
  is the same in both directions (tests: `CommandTraceTests`). Before, MassTransit's own source `MassTransit` carried these
  spans; the name changes for dashboards and `OTEL_DOTNET_AUTO_TRACES_ADDITIONAL_SOURCES`. Events keep Wolverine's source
  `Wolverine`.
- `AutomaticallyStartBusDuringStartup` starts the event host only; command consumers start with
  `IEventHubControl.StartAsync` as before. A failed start is recorded in the health check `masstransit-bus`
  (`data.StartFailed`, `data.StartError`), which the adapter's endpoint monitor reports as a problem.

### Breaking

- The MassTransit saga API is removed: `IDistributionEventHubConfiguration.AddSagaStateMachine`,
  `TenantSagaStateMachineInstance` and the saga repository. No repository of the platform used them.
- `ITenantResolver.GetRepositoryNameAsync(ConsumeContext)` is removed (it needed a MassTransit type).
- `bus.Send` / `EndpointConvention` of MassTransit no longer exist in consuming code: send through
  `IDistributionEventHubService` (`SendAsync`, `PublishAsync`) and the command clients. Consuming projects that referenced
  MassTransit types through the hub add the package themselves (tests that pin the wire format reference
  `MassTransit.RabbitMQ` 8.5.12 test-only).
- Package dependencies of `Meshmakers.Octo.Common.DistributionEventHub` change: `MassTransit.RabbitMQ` and
  `MassTransit.Hangfire` are removed; `Hangfire.Core`, `WolverineFx.RabbitMQ` and
  `Microsoft.Extensions.Diagnostics.HealthChecks` are added. The `buildTransitive` targets of the package strip the Wolverine
  analyzers and source generator from consuming projects. A consumer that used MassTransit types only through the hub no
  longer compiles and must reference the MassTransit package itself (or drop the usage).
- The public constructor `EndpointHandle(HostReceiveEndpointHandle)` is removed (it needed a MassTransit type).
  `EndpointHandle` is now extendable for test doubles of `IEventHubControl`: it has a protected parameterless constructor,
  virtual members (`WaitUntilReadyAsync`, `DisposeAsync`) and the new virtual property `QueueName`.

### Added

- `HangfireSchedulerEndpointOptions` (namespace `Meshmakers.Octo.Common.DistributionEventHub.Configuration.Options`), public:
  the queue name of the Hangfire scheduler, `{instance}-hangfire` (`QueueName`), set by `AddHangfireMessageScheduler`.

### Fixed

- A command consumer registered exclusive by design (`CommandConsumerOptions.ExclusiveByDesign`) keeps the binding of its
  queue to the exchange of the message type, as under MassTransit. A message that is published (not sent to the command
  address), such as the notifications of identity-services and common-services, reaches such an endpoint again
  (`ExclusiveByDesignCommandTests`).
- A scheduled message fired by Hangfire is a complete MassTransit envelope that a Wolverine listener reads: `headers` is an
  object and `sourceAddress` names the scheduler endpoint (`rabbitmq://host/[vhost/]{prefix}-hangfire`). The envelope stored
  by `ScheduleRecurringSendAsync` had `"headers": null`, which Wolverine's MassTransit interop cannot read (a
  `NullReferenceException` in `MassTransitEnvelope.TransferData`), so every fired message ended in the error queue of its
  listener. The envelope is completed when the job is stored and again when it fires, so jobs already stored with `null`
  fire correctly after the update (tests: `SchedulerInteropTests` with a real Wolverine listener, `HangfireSchedulerTests`).

- **AB#11783** — The event host no longer floods the broker log with `resource_locked`. Its supervisor looked for lost
  queues every 5 s with a passive declare from its own probe connection; for an exclusive per-instance queue (the service
  queue of every instance, the routed queues with a random name) the broker answers that with a RESOURCE_LOCKED channel
  exception and logs it as an error (about 2 lines per exclusive queue every 5 s). Exclusive queues stay exclusive and are now looked
  for only in the 3 rounds after a lost or recovered connection (the probe connection was closed or opened again, or
  Wolverine's `RabbitMqTransport.ReconnectAttempts` grew) and every 5 minutes as a fallback; non-exclusive queues are
  looked for every round as before (`EndpointRecoveryTests`).

- **AB#11853** — The event host no longer writes `resource_locked` to the broker log at all. Since AB#11783 the supervisor
  still looked for lost exclusive queues with a passive declare from its probe connection every 5 minutes and in the 3
  rounds after a lost connection: one `resource_locked` broker error per exclusive queue and instance (96 per hour on a
  cluster with 8 services). The supervisor now never probes an exclusive queue. It reads the loss from the queue's own
  listener instead: when Wolverine's public endpoint health (`CollectEndpointHealth`) reports the listener as not
  connected in 2 rounds in a row while the broker is reachable, the endpoint is restarted and declares its queue again.
  A queue deleted at the broker while every connection stays up is back within about 15 s instead of 5 minutes.
  Non-exclusive queues are looked for every round as before. If the endpoint health cannot be read in a round, that
  round falls back to the passive declare for the exclusive queues and logs a warning, so a lost listener is never left
  unnoticed (`EndpointRecoveryTests`).

- **AB#11854** — A graceful shutdown no longer faults broadcasts with `ObjectDisposedException: IServiceProvider`, and a
  per-instance queue no longer leaves a durable `<queue>_error` queue behind.
  - Services with the manual start (common-services) never stopped the hub, so the Wolverine listeners kept receiving
    until the container disposed them; a broadcast that arrived then (for example `CkMethodHandlerWithdrawn` during a
    rollout) failed, was retried three times and moved to the error queue. `AddDistributionEventHub` now registers
    `EventHubShutdownService` (an `IHostedLifecycleService`, in both start modes): `StoppingAsync` marks the hub as
    stopping, `StoppedAsync` stops it after every hosted service stopped and before the container is disposed. Messages
    sent while the hosted services stop (the heartbeat's withdrawal) are still sent and received.
  - Fallback when the container is disposed anyway: while the hub stops, a handler failure with an
    `ObjectDisposedException` in its exception chain is not retried and not moved to the error queue; the message goes back
    to the broker (`ListenerShutdownException`, Wolverine `RequeueIndefinitely`, 1 s pause in the handler), so a shared
    queue keeps it for the next instance. Outside a stop the same exception takes the normal retry and error-queue path.
  - The error queue of a per-instance endpoint (exclusive or not durable: the service queue of the instance, topic
    consumers) is not durable, has `x-expires` 24 h (declared again with every fault) and an auto-delete exchange; on a
    durable queue of that name from an earlier version the message goes there. Durable shared queues keep their durable
    error queues unchanged. Existing leftover `*_error` queues on the clusters are not removed by this change.
  - Tests: `ShutdownTests` (host stop with broadcasts arriving, container disposed without a stop, shared queue keeps the
    message, per-instance error queue topology), `ShutdownAndErrorQueueTests`.

- **AB#11876** — An event queue that is stopped and registered again in a running process is served by its new handler and
  options. Since AB#11755 the handler of the first registration kept getting every message until the hub stopped, because
  Wolverine keeps one listening agent per queue and that agent caches its handler. Every registration now has an agent of
  its own.
  - Messages of another type than the queue had first were acknowledged without being handled, that is, lost: Wolverine
    learned the message types of a queue only once. The hub now makes the type of every registration known.
  - A run longer than 30 s at the stop of its endpoint keeps its channel until it ends and is acknowledged once, beside
    the next registration of the queue. Before, the stop closed the channel under it, so the broker delivered the message
    again.
  - A message that arrives while an endpoint or the whole hub stops is handled once. The stop waits for the broker's
    confirmation that the consumer ended, and 50 ms for deliveries that are already on their way, before it closes the
    listener (`QuickRedeployTests`). A stop therefore takes at least 50 ms.
  - A listener that Wolverine reports as not connected although it consumes (after a connection loss during a long run of a
    stopped endpoint) is no longer closed under its running handler (`EndpointRecoveryTests`).
  - A queue registered twice without a stop belongs to the last registration for good; the earlier one neither starts
    again nor counts for the health check.
  - Tests: `EndpointReconnectTests`, `EndpointRecoveryTests`.
  - An endpoint whose start failed (connection just lost, consumer refused) left its listener registered with the
    connection, and every such listener consumed again after the recovery, with the old handler. The listeners of failed
    starts are disposed now (`WolverineListenerTracker`, `FailedStartTests`).
- **AB#11877** — Messages of one event queue run in parallel again, up to `ConcurrentMessageLimit`. Since AB#11755 each
  queue handled one message at a time, whatever the options said. The default is that of MassTransit 8.5.12:
  `max(processor count × 2, 16)` messages at once. The broker pushes no more messages than are handled at once, so none
  waits in a process behind a long run. Consumers with a limit of 1 and `RoutedEventConsumerOptions.LatestOnly` stay
  serial (`EndpointReconnectTests`, `ConsumptionLimitTests`).
- **AB#11889** — Events that wait in a durable queue survive a restart of RabbitMQ again. Since AB#11755 the hub sent them
  as transient (`delivery_mode` 1), so the broker dropped them without an error; MassTransit sent them as persistent. Now
  every event is persistent, whether sent to a queue, published or sent to a topic exchange, and also when it is handed
  back to its queue or moved to the error queue. Commands and schedules were persistent all along. Events that an
  earlier version sent as transient and that still wait in a queue stay transient there, so a restart of RabbitMQ still
  drops them (`EventPersistenceTests`, `EventBrokerRestartTests`).
- **AB#11888** — After a lost connection to the broker every event queue of the process has its consumer back within
  seconds, also while a handler of another queue still runs. Since AB#11876 the rebuild of the first listener waited
  without a limit for a confirmation that never came, so the event queues could stay without a consumer until the process
  restarted. The hub now waits for that confirmation only when it stops an endpoint itself (`QueueRecoveryTests`).
- **AB#11921** — An endpoint that is stopped or registered again while Wolverine rebuilds its listener after a lost connection
  ends with its stop. Before, in a rare moment, the next registration was ready only after 30 s and the old consumer stayed
  beside it, the stop of the hub took 30 s longer, or the queues behind the stopped one stayed without a consumer. The hub
  now stops a listener again when it was rebuilt during the stop, and its wait for the broker's confirmation no longer
  reaches the rebuild of other listeners. A rebuild that takes longer than 1 s is not waited for: the listener is disposed,
  and a consumer the rebuild still brings up is cancelled, also while a handler of the queue still runs (`QueueRecoveryTests`).
- **AB#11926** — A process no longer stays without its event connection when that connection is lost again while it is still
  being recovered. Before, no event queue of the process had a consumer until a restart. The RabbitMQ client now restores
  only the connection and Wolverine alone the consumers, so the recovery no longer causes such a second loss itself. When the
  connection stays dead for 15 to 20 s although the broker can be reached, the hub logs a warning and replaces its event host
  (`QueueRecoveryTests`, `LostConnectionWatchTests`).
- **AB#11923** — After a lost connection every event queue of a process with an exclusive per-instance queue (broadcasts) has
  its consumer back within 30 s, also while handlers of several other queues still run. Before, none had one until those
  handlers ended (`QueueRecoveryTests`).

### Known limitations

- When Wolverine rebuilds a listener after a lost connection in exactly the microseconds in which the hub stops that
  listener, the queues behind it can still stay without a consumer until the next lost connection or restart. Read in the
  code, never seen; `docs/DEVELOPER.md` names the reason.
- When Wolverine rebuilds a listener while a handler of it runs, the channel closes under the handler and its message is
  handled again, also without a stop. It happens when a handler of another queue, held since a lost connection, ends
  (AB#11921). When the queue is registered again in that moment, the new registration can be ready about 10 s late.
- When the event connection is lost again within a few milliseconds after the client reconnected, before Wolverine knows
  about the reconnect, the hub does not see that it is dead, and the event queues stay without a consumer until a restart
  (AB#11926). Read in the code, never seen.
- Commands run on the hub's own AMQP code, not on Wolverine; a Wolverine upgrade does not reach them.
- One-off, pause and resume scheduling commands of MassTransit.Hangfire are not handled by the new scheduler; a message of
  such a type ends in `{queue}_skipped`.
- Wolverine's analyzer and source generator are kept out of consuming projects through `buildTransitive` removal; a project
  that needs them adds the package itself.
- `Fault<T>` messages are no longer published for events.
- A lost exclusive event queue is found only through the connection state Wolverine reports for its listener
  (`EndpointHealthSnapshot.ConnectionState`, AB#11853). A Wolverine version that reports `Unknown` there would leave such a
  queue lost until the process restarts; `EndpointRecoveryTests` pins the behaviour of the referenced version.
- A message sent after the hub stopped (by a hosted service whose `StoppedAsync` runs after `EventHubShutdownService`'s)
  starts the event host again for that send (AB#11854); send everything during `StopAsync`.
- Modbus and Dilos adapters are out of this migration.
- The health check keeps its name `masstransit-bus` (Refinery Studio finds it by that title).
