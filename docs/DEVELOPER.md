---
description: "Developer guide of the event hub: usage, topology, gotchas, command migration, broker permissions"
applies_to: "src/**"
---
# Developer Documentation - DistributionEventHub

This documentation describes the implementation and usage of the DistributionEventHub for OctoMesh services.

## Note on MassTransit and Wolverine

Since AB#11755 this library does not reference MassTransit any more: MassTransit v9 has been commercialized and requires a
paid license. Events run on **Wolverine** (RabbitMQ transport), command consumers and clients on **RabbitMQ.Client**
(`CommandConsumerHost`), the Hangfire scheduler on the command host. The wire format is unchanged: messages are read and
written in the MassTransit envelope (`MassTransitEnvelopeCodec`) and the exchange, queue and binding names of the
MassTransit topology are kept, so a process of this release and one of the release before it (MassTransit 8.5.12) exchange
events, commands and scheduling commands on the same broker. Names that still say MassTransit (the health check
`masstransit-bus`, the exchanges `{prefix}-MassTransit.Scheduling:*`, the Hangfire job type
`MassTransit.HangfireIntegration.ScheduleJob`) are wire or compatibility names, not a dependency.

---

## Table of Contents

1. [Installation and Configuration](#installation-and-configuration)
2. [Messaging Patterns](#messaging-patterns)
   - [Broadcast Events](#1-broadcast-events)
   - [Routed Events](#2-routed-events)
   - [Command Client (Request/Response)](#3-command-client-requestresponse)
3. [File Caching with MongoDB](#file-caching-with-mongodb)
4. [Message Scheduling](#message-scheduling)
5. [Exception Handling](#exception-handling)
6. [Recovery after a broker outage](#recovery-after-a-broker-outage)
7. [Configuration Options](#configuration-options)

---

## Installation and Configuration

### NuGet Packages

```xml
<PackageReference Include="Meshmakers.Octo.Common.DistributionEventHub" Version="3.5.*" />
<!-- Optional for MongoDB file caching -->
<PackageReference Include="Meshmakers.Octo.Common.DistributionEventHub.MongoDB" Version="3.5.*" />
```

### Basic Setup

```csharp
services.Configure<DistributionEventHubOptions>(options =>
    hostContext.Configuration.GetSection("DistributionEventHub").Bind(options));

services.AddDistributionEventHub(config =>
{
    // Required: Unique service address
    config.UniqueServiceAddress = "MyService";

    // Instance prefix for environment isolation (default: "default")
    // Can also be set via appsettings.json
    config.InstancePrefix = "production";

    // Register consumers and clients here...
});
```

### appsettings.json Configuration

```json
{
  "DistributionEventHub": {
    "BrokerHost": "rabbitmq.example.com",
    "BrokerPort": 5672,
    "BrokerUser": "myuser",
    "BrokerPassword": "mypassword",
    "InstancePrefix": "production",
    "RepositoryHost": "mongodb.example.com",
    "SystemDatabaseName": "OctoSystem",
    "RepositoryUser": "octo-system-admin",
    "RepositoryPassword": "password",
    "RepositoryUseTls": true
  }
}
```

---

## Messaging Patterns

### 1. Broadcast Events

Broadcast events are sent to **all** registered consumer instances (fanout pattern).

**Use Cases:**
- Tenant reload notifications
- Global configuration changes
- Cache invalidation

#### Define Message

```csharp
public record TenantReloadEvent
{
    public string TenantId { get; init; } = null!;
}
```

#### Implement Consumer

```csharp
public class TenantReloadConsumer : IDistributedConsumer<TenantReloadEvent>
{
    private readonly ILogger<TenantReloadConsumer> _logger;

    public TenantReloadConsumer(ILogger<TenantReloadConsumer> logger)
    {
        _logger = logger;
    }

    public Task ConsumeAsync(IDistributedContext<TenantReloadEvent> context)
    {
        _logger.LogInformation("Tenant reload for: {TenantId}", context.Message.TenantId);

        // Business logic here...

        return Task.CompletedTask;
    }
}
```

#### Register Consumer

```csharp
services.AddDistributionEventHub(config =>
{
    config.UniqueServiceAddress = "MyService";
    config.AddBroadcastEventConsumer<TenantReloadConsumer, TenantReloadEvent>();
});
```

#### Publish Event

```csharp
public class MyService
{
    private readonly IDistributionEventHubService _eventHub;

    public MyService(IDistributionEventHubService eventHub)
    {
        _eventHub = eventHub;
    }

    public async Task NotifyTenantReload(string tenantId)
    {
        await _eventHub.PublishAsync(new TenantReloadEvent { TenantId = tenantId });
    }
}
```

---

### 2. Routed Events

Routed events are sent to **one** consumer instance (fire-and-forget with automatic load balancing).

**Use Cases:**
- Asynchronous job processing
- Background tasks
- Event routing to specific queues

#### Define Message

```csharp
public record ProcessDataEvent
{
    public string DataId { get; init; } = null!;
    public string Payload { get; init; } = null!;
}
```

#### Implement Consumer

```csharp
public class ProcessDataConsumer : IDistributedConsumer<ProcessDataEvent>
{
    private readonly ILogger<ProcessDataConsumer> _logger;

    public ProcessDataConsumer(ILogger<ProcessDataConsumer> logger)
    {
        _logger = logger;
    }

    public async Task ConsumeAsync(IDistributedContext<ProcessDataEvent> context)
    {
        _logger.LogInformation("Processing data: {DataId}", context.Message.DataId);

        // Long-running processing...
        await Task.Delay(1000);

        // Optional: Publish another event
        await context.PublishAsync(new DataProcessedEvent { DataId = context.Message.DataId });
    }
}
```

#### Register Consumer

**With explicit queue address:**
```csharp
config.AddRoutedEventConsumer<ProcessDataConsumer, ProcessDataEvent>("data-processor");
```

**Without explicit address (uses `{prefix}-octo::service::{full message type name}` as the queue name):**
```csharp
config.AddRoutedEventConsumer<ProcessDataConsumer, ProcessDataEvent>();
```

#### Send Event

```csharp
public async Task SendProcessingJob(string dataId, string payload)
{
    var message = new ProcessDataEvent { DataId = dataId, Payload = payload };
    await _eventHub.SendAsync(new Uri("queue:data-processor"), message);
}
```

---

#### How many messages run at once

Broadcast and routed events of one queue are handled in parallel. `RoutedEventConsumerOptions` sets the limits of a
consumer registered at runtime; every other event consumer has the defaults:

| Option | Meaning | Default (`null`) |
|---|---|---|
| `PrefetchCount` | unacknowledged messages the broker pushes to this process | the concurrency limit |
| `ConcurrentMessageLimit` | messages handled at once | the prefetch count |

With neither option the number is `max(processor count × 2, 16)`, as in MassTransit 8.5.12
(`TransportConfiguration.DefaultTransportConfiguration`), which earlier versions of this library ran on. It depends on
the machine; set an option when a consumer needs a fixed number. With both options the smaller one applies to both: the
broker pushes no more messages than are handled at once. A message that waited in the process behind a long run would
be out of reach of the next registration of the queue (below) and of other processes on it.

Parallel handling keeps no order: a consumer that needs one message after the other sets `ConcurrentMessageLimit = 1`
(`LatestOnly` does). The limit holds per registration, so several processes on one queue each have their own. Both are
settings of the consuming channel (`ConsumerDispatchConcurrency` and QoS), no queue arguments; they need no broker
permission and apply to an existing queue (`ConsumptionLimit`).

#### Registering a queue again

An endpoint registered through `IEventHubControl` can be stopped (`EndpointHandle.DisposeAsync`) and registered again on
the same queue in a running process, also with other options or another message type. Only the last registration counts:

- `DisposeAsync` cancels the consumer and waits until the broker has confirmed it, then 50 ms more
  (`WolverineMessagingHost.LastDeliveriesPause`). A message that was already on its way is still handled by the old
  handler; the others wait in the queue for the next registration.
- Messages that are being handled finish in the old handler and are acknowledged once. `DisposeAsync` waits for them for
  up to 30 s, and so does the start of the next registration of the queue.
- A run that takes longer goes on in the background on its own channel, **beside** the new registration (also when that
  one has a limit of 1), and is logged as a warning. It blocks neither the new registration nor other queues, and its
  message is not delivered again when it ends. If its connection is lost before, the broker delivers the message again.
- A queue that is registered again without a stop goes over to the last registration for good. The earlier one never
  starts again, also not after an outage or when the last one is stopped, and does not count for the health check.

Messages of another type that still wait in the queue are read as the type registered last; give another message type a
queue of its own when messages may be left. Tests: `EndpointReconnectTests`, `ConsumptionLimitTests`.

**Why the stop waits before it closes the listener** (`WolverineMessagingHost.EndConsumerAsync`, also when the whole hub
stops). A stopped Wolverine listener does not run a message that still arrives: it publishes a copy to the queue and
acknowledges the original afterwards. When its channel closes in between, the broker delivers the original again, and the
message runs twice. The confirmation of the broker (cancel-ok) alone is not enough, because with parallel dispatch it can
overtake a delivery. The 50 ms are a reserve, not a proof: no public API of Wolverine 7.4.2 or RabbitMQ.Client 7.2 tells
whether a delivery is still between dispatcher and handler. The wait ends when the channel is lost, and the client
gives up on a broker that does not answer after 20 s; the 30 s above hold for all of it together. When the connection is
lost or the broker does not answer in that moment, a message can still be delivered twice, as with every lost connection.

**Only the hub's own stop waits for the cancel-ok** (`RabbitMqQueue.DrainWaitForPrefetch`: on only while
`CancelAndWaitAsync` calls `RabbitMqListener.StopAsync`, which reads it before its first await). After a lost connection
Wolverine stops and rebuilds its listeners one after the other. On a recovered channel the cancel-ok reaches no consumer, so a
wait for it ends only with `DrainTimeout`, which is infinite while the host runs: every queue behind would stay without a
consumer. With the wait off, all queues have their consumer back within seconds, also while a handler still runs on the lost
connection or a queue is stopped during the recovery. `DrainTimeout` must stay infinite: the same value limits the wait for a
running handler (`InlineReceiver.DrainAsync`), and a stopped endpoint would close the channel under a run that takes longer.

**A stop is repeated when Wolverine rebuilds the listener during it** (`EndConsumerAsync`). That happens in the recovery, and
once more when a handler held since the loss ends: the client tells the channels behind it about the loss only then, and
Wolverine takes that for a new failure. The rebuild closes the channel the stop waits for and consumes again on a new one.
`WolverineListenerTracker.NextChannel` reports the new channel; the stop then waits until the listener consumes and stops it
there.

**That wait ends after 1 s** (`RebuildLimit`), or at once when the connection is lost. When the limit is reached, the stop
sends no cancel that waits for its answer: the new channel can be open without a consumer, and the answer would never
come. It goes on to the drain, which still waits for a running handler, and then disposes the listener. A rebuild that is
already under way can still end after that; the consumer it brings up is cancelled (`WolverineListenerTracker.Ended`). That
watch starts when the limit is reached, not after the drain: a handler of the queue can run since the loss for hours, and
until it ends the old consumer would hand every message back as a copy. It looks every 200 ms, so some messages can be
published again before the cancel; each is still handled once. The watch waits for the answer to its cancel too, until the
listener opens another channel, loses the one it has, or for 20 s at most: what the broker had pushed before a cancel without
an answer would stay unacknowledged until the handler ends and its channel closes.

The limit does not have to be longer than a rebuild. A longer wait would not help: a listener whose rebuild fails again and
again, and one that was asked to stop before the client told it about the loss, do not consume again on this connection,
and both look the same from outside as a slow rebuild.

A listener the hub is stopping when the connection is lost is disposed as soon as the hub sees the loss
(`AbandonLostChannelAsync` looks once a second), normally before the recovery, so Wolverine does not rebuild it. Tests:
`QueueRecoveryTests`.

**That does not hold for a stop that begins in the last second or so before the client reconnects**, while a handler of that
queue still runs: the connection is back before the hub looks. Wolverine then rebuilds the old listener. Until the handler
ends, it hands every message of the queue back as a copy, again and again. Measured with a stop 0.1 to 0.9 s before the
reconnect: 4 of 4 runs, about 90,000 publications for about 170 messages. No message was missing; one was handled twice.

What remains: when Wolverine rebuilds a listener in exactly the microseconds in which the hub calls its `StopAsync`, it reads
the switch as on and can still wait without a limit. Then the queues behind have no consumer until the next
lost connection or restart. The public API of Wolverine 7.4.2 offers no switch per listener. Read in the code, never seen.

What also remains: **a rebuild closes the channel under a handler that still runs, and its message is handled again**, with
and without a stop. Wolverine pauses before the rebuild when a channel fails again within 30 s: 1 s the second time, 2 s the
third time. A stop keeps the channel only when it reaches `RebuildLimit` before that pause is over, as after the third
failure. With a pause of 1 s the message was handled twice in every measured run. When the queue was registered again
in that moment, the new registration was ready 10 s late in 1 of 12 runs; it came up by itself, without a lost message.

On an upgrade of Wolverine check `InlineReceiver`, `RabbitMqListener.StopAsync`, the text of the log entry "Opened a new
channel" (`WolverineListenerTracker`) and the value `ListeningConnectionAlive` of its RabbitMQ health check (it tells that a
stopped listener lost its connection, and that the connection stays dead) again. Tests: `QuickRedeployTests`; its sweep over all kinds of endpoints runs only on
purpose (`docs/TEST-CONCEPT.md`).

### 3. Command Client (Request/Response)

Command clients enable synchronous RPC communication with timeout and retry mechanisms.

**Use Cases:**
- Data queries from other services
- Operations requiring confirmation
- Service-to-service communication

#### Define Request and Response

```csharp
public record GetUserRequest
{
    public string UserId { get; init; } = null!;
}

public record GetUserResponse
{
    public string UserId { get; init; } = null!;
    public string Name { get; init; } = null!;
    public string Email { get; init; } = null!;
}
```

#### Implement Command Consumer

```csharp
public class GetUserCommandConsumer : IDistributedConsumer<GetUserRequest>
{
    private readonly IUserRepository _userRepository;
    private readonly ILogger<GetUserCommandConsumer> _logger;

    public GetUserCommandConsumer(IUserRepository userRepository, ILogger<GetUserCommandConsumer> logger)
    {
        _userRepository = userRepository;
        _logger = logger;
    }

    public async Task ConsumeAsync(IDistributedContext<GetUserRequest> context)
    {
        _logger.LogInformation("User request for: {UserId}", context.Message.UserId);

        var user = await _userRepository.GetByIdAsync(context.Message.UserId);

        // Send response
        await context.RespondAsync(new GetUserResponse
        {
            UserId = user.Id,
            Name = user.Name,
            Email = user.Email
        });
    }
}
```

#### Register Consumer and Client

**Service A (Consumer):**
```csharp
services.AddDistributionEventHub(config =>
{
    config.UniqueServiceAddress = "UserService";
    config.AddCommandConsumer<GetUserCommandConsumer, GetUserRequest>("get-user");
});
```

**Service B (Client):**
```csharp
services.AddDistributionEventHub(config =>
{
    config.UniqueServiceAddress = "ApiGateway";
    config.AddCommandClient<GetUserRequest>("get-user", timeout: TimeSpan.FromSeconds(30));
});
```

#### Call Command

**Standard call:**
```csharp
public class ApiController
{
    private readonly ICommandClient<GetUserRequest> _userClient;

    public ApiController(ICommandClient<GetUserRequest> userClient)
    {
        _userClient = userClient;
    }

    public async Task<GetUserResponse> GetUser(string userId)
    {
        var response = await _userClient.GetResponse<GetUserResponse>(
            new GetUserRequest { UserId = userId });

        return response;
    }
}
```

**With retry mechanism:**
```csharp
var response = await _userClient.GetResponseWithRetry<GetUserResponse>(
    new GetUserRequest { UserId = userId },
    retryCount: 3,
    retryWaitTime: TimeSpan.FromSeconds(5),
    timeout: TimeSpan.FromSeconds(10));
```

`retryWaitTime` is currently ignored: the retries run back to back, only timeouts are retried, and when the retries are exhausted `DistributedOperationFailedException` is thrown.

#### Routed Command Client (Dynamic Addressing)

For cases where the target is determined at runtime:

**Registration:**
```csharp
config.AddRoutedCommandClient<GetUserRequest>();
```

**Usage:**
```csharp
public class DynamicServiceCaller
{
    private readonly IRoutedCommandClient<GetUserRequest> _routedClient;

    public DynamicServiceCaller(IRoutedCommandClient<GetUserRequest> routedClient)
    {
        _routedClient = routedClient;
    }

    public async Task<GetUserResponse> GetUserFromService(string serviceAddress, string userId)
    {
        return await _routedClient.GetResponse<GetUserResponse>(
            serviceAddress,
            new GetUserRequest { UserId = userId });
    }

    public async Task<GetUserResponse> GetUserWithRetry(string serviceAddress, string userId)
    {
        return await _routedClient.GetResponseWithRetry<GetUserResponse>(
            serviceAddress,
            new GetUserRequest { UserId = userId },
            retryCount: 5,
            retryWaitTime: TimeSpan.FromSeconds(30));
    }
}
```

#### Shared Command Endpoints (Competing Consumers, `mandatory` Send)

Used by CK v2 methods (`Meshmakers.Octo.Services.Methods`). A dynamic command endpoint registered with
`CommandConsumerOptions` is a **shared** endpoint: any number of processes can register the same command name and
become competing consumers on one queue. It is called with the `CommandSendOptions` overload of
`GetCommandResponseAsync`. **The two options overloads form a pair** — do not mix them with the legacy
`RegisterCommandConsumer(name, handler)` / `GetCommandResponseAsync(..., timeout)` overloads for the same command
name (the broker topology differs and declarations would conflict).

```csharp
// Handler side (bus already started)
EndpointHandle handle = eventHubControl.RegisterCommandConsumer<MyRequest>(
    "octo::method::system.identity::user::changepassword-1",
    async (request, respond) =>
    {
        try { await respond(await HandleAsync(request)); }
        catch (Exception e) { await respond(MyResponse.Failed(e)); } // never let an exception escape (see below)
    },
    new CommandConsumerOptions { PrefetchCount = 16 });      // ConfigureConsumeTopology defaults to false
await handle.WaitUntilReadyAsync();                          // queue + bindings exist → announce now
...
await handle.DisposeAsync();                                 // removes the consumer; queue is auto-deleted

// Caller side
try
{
    var response = await eventHub.GetCommandResponseAsync<MyRequest, MyResponse>(
        "octo::method::system.identity::user::changepassword-1", request,
        new CommandSendOptions { Timeout = timeout, Mandatory = true, TimeToLive = timeout },
        cancellationToken);
}
catch (CommandNotRoutableException) { /* no consumer registered: returned by the broker within milliseconds */ }
catch (DistributionTimeoutException) { /* consumer did not answer in time */ }
catch (DistributedOperationFailedException) { /* consumer faulted / send failed */ }
// OperationCanceledException from the caller's token is re-thrown unchanged.
```

**Broker topology** (all names carry the instance prefix):

| Entity | Name | Flags | Why |
|---|---|---|---|
| Queue | `{prefix}-{commandName}` | durable, auto-delete, **non-exclusive** | The classic command queues (as MassTransit 8.x declared them) are non-durable auto-delete queues, which RabbitMQ treats as exclusive to one connection here, so a second process would fail with `RESOURCE_LOCKED` and its endpoint would never become ready. Durable + auto-delete is non-exclusive and is still removed when the last consumer leaves (graceful stop, or broker-detected dead connection). |
| Send exchange | `{prefix}-{commandName}::send` (fanout) | durable, **not** auto-delete | Stable target for senders. The endpoint's own exchange is auto-deleted together with the queue; publishing to a deleted exchange closes the channel (404) and the next send took ~6 s to recover. A `mandatory` send to the stable exchange with no bound queue is returned within milliseconds. |
| Endpoint exchange | `{prefix}-{commandName}` | durable, auto-delete | The per-endpoint exchange of the MassTransit topology, kept so that old and new processes bind the same names; not used by senders. |

**`mandatory` and publisher confirms.** The command client publishes with RabbitMQ publisher confirmation (as MassTransit 8.5.x
did), which is what surfaces a `basic.return` as an exception. Measured on a local RabbitMQ container: round trip p50 0.91 ms (non-mandatory)
vs 0.95 ms (mandatory); return without a bound queue 0–2 ms (integration test `CommandSendOptionsTests`).

**Retry.** The bus-level `UseMessageRetry(1s, 5s, 15s)` also wraps dynamically connected endpoints: a handler that
throws is executed **4 times** (proven by `ThrowingDynamicConsumer_IsRetriedByBus_FourExecutions`). Handlers that must
run at most once (CK methods) catch everything and respond with an error instead of throwing.

**Delivery information (duplicate detection).** The overload taking an `ExecuteDeliveredCommandHandler<TMessage>`
`(message, CommandDeliveryInfo delivery, respond)` exposes `Redelivered` (the broker delivered the message before
without an ack — consumer connection lost, process killed, broker restart; the earlier delivery may or may not have
been processed), `RetryAttempt` (bus retry filter) and `RedeliveryCount`. `delivery.IsPossibleDuplicate` is `true` if
any of them indicates an earlier attempt. Non-idempotent handlers must not execute such a message again (CK methods
answer `METHOD_OUTCOME_UNKNOWN`). Proven by `CommandDeliveryTests` (a raw consumer takes the message without ack, the
broker redelivers it with `redelivered = true`).

**Sensitive payloads.**
- `CommandSendOptions.Persistent = false` sends a transient message (`delivery_mode = 1`), so it is not written to the
  persistent message store. Residual risk: RabbitMQ can still page transient messages to disk under memory pressure
  (classic queue v2 paging); keep `TimeToLive` short.
- `CommandConsumerOptions.SuppressFaults = true`: exceptions escaping the handler are logged without the message and
  swallowed (no bus retry, no `Fault<TMessage>` — which embeds the full message — to the requester or as a publish,
  requester runs into its timeout); faulted messages (e.g. undeserializable bodies) and skipped messages are
  **discarded** instead of being moved to the never-consumed `{queue}_error` / `{queue}_skipped` queues
  (`DiscardFaultedMessages`, `DiscardSkippedMessages`, `PublishFaults = false`).
- The queue itself must be durable (non-exclusive, see above); with transient messages that only means the queue
  definition survives a broker restart, not the messages.

**Cancellation.** The options send overload re-throws `OperationCanceledException` only for the caller's token; a
cancellation from elsewhere (e.g. the bus is stopping) is wrapped in `DistributedOperationFailedException`.

**Mandatory returns.** A broker return is an expected outcome for CK methods (no handler): callers get
`CommandNotRoutableException`, and the hub logs no error of its own for it (MassTransit logged `ERROR SendTransport: S-FAULT
…::send`; processes of the release before still do, on their side).

**Legacy endpoints are exclusive.** The same rule (kept from the MassTransit topology) makes the classic `AddCommandConsumer(name)` endpoints
(`Temporary = true`) and the legacy dynamic `RegisterCommandConsumer(name, handler)` queues **exclusive** at the broker:
only one process consumes a given command name at a time; other replicas retry the declaration until the owner's
connection is gone. This is deprecated (one warning per command name and process); see the next section
for the migration to a shared queue.

#### Migrating exclusive command queues

**Opt-in per consumer.** Nothing changes for a registration without the switch: queue name, arguments and behaviour are
byte-identical to before (pinned by `LegacyCommandEndpointUnchangedTests` and
`LegacyCommandMigrationTests.ClassicRegistration_WithoutOption_KeepsExclusiveQueue_NoSharedQueueNoSendExchange`).

```csharp
// DI registration (service Program.cs)
config.AddCommandConsumer<ImportCkConsumer, ImportCkCommandRequest>("octo::bot::import-ck",
    new CommandConsumerOptions { MigratesLegacyCommand = true });

// dynamic registration
EndpointHandle handle = eventHubControl.RegisterCommandConsumer<MyRequest>("my-command", handler,
    new CommandConsumerOptions { MigratesLegacyCommand = true });
await handle.WaitUntilReadyAsync();
```

Senders (`AddCommandClient`, `ICommandClient`, `GetCommandResponseAsync(..., timeout)`) are **not changed**.

**Topology decision (and why).** RabbitMQ refuses to redeclare a queue or an exchange with different arguments
(`PRECONDITION_FAILED`, 406), and an exclusive queue cannot be used by any other connection (`RESOURCE_LOCKED`, 405).
The classic queue/exchange `N` is non-durable/exclusive; the shared topology needs a durable, non-exclusive queue. Both on
the name `N` would make the old and the new replica fail on each other, in either start order. A migrated command therefore
uses its own names and never touches `N`:

| Entity | Name | Flags | Used by |
|---|---|---|---|
| Queue | `{prefix}-{commandName}::shared` | durable, auto-delete, non-exclusive | migrated replicas (competing consumers) |
| Send exchange | `{prefix}-{commandName}::send` (fanout) | durable, not auto-delete | `CommandSendOptions` senders |
| Classic exchange | `{prefix}-{commandName}` (fanout) | non-durable, auto-delete | classic senders; bound to the shared queue only by the bridge, only while no classic consumer exists |

**The bridge: no loss, no double processing without a flag day.** A fanout exchange copies a message into every bound
queue. If the shared queue were bound to the classic exchange permanently, every classic command would be processed twice
while an old replica runs. The migrated replicas therefore reconcile every `LegacyProbeInterval` (default 2 s):
the classic queue alive (passive declare answers 405 or succeeds) -> unbind and stand by; gone (404) -> bind. While an old
replica exists it receives all classic commands (as before); as soon as the last one is gone, the migrated replicas serve them.
All replicas run the same idempotent check, so they converge. The bridge never creates the shared queue and does not remove its
binding on shutdown (the queue is shared and disappears with its last consumer).

**Probe interval and back-off.** A passive declare of a queue that does not exist makes RabbitMQ close the channel
and log an error (`operation queue.declare caused a channel exception not_found: no queue '…'`). After the migration "no
classic queue" is the steady state, so a fixed 2 s probe wrote one error line per migrated command, replica and 2 s
(about 600,000 lines per cluster and day with 7 migrated commands, seen with 3.5.65). The bridge therefore probes the
classic queue on this schedule (`LegacyProbeSchedule`):

| Bridge state | Classic probe | Why |
|---|---|---|
| `LegacyConsumerPresent`, `SharedQueueMissing`, `Faulted`, start | every `LegacyProbeInterval` (default 2 s) | the take-over after the last old replica stopped stays within one interval: no slower hand-over, no extra loss window |
| `Bound` (no classic queue) | after 1, 2, 4, 8, … intervals, capped at **60 intervals** (2 minutes at the default) | the steady state; ~720 probes per bridge and day instead of 43,200 (−98 %) |
| `Bound`, consumer count of the shared queue changed | at once on the next tick, back-off restarts at one interval | a rollout or rollback replaces replicas; this is when a classic replica may appear |

Between two backed-off probes the bridge reads the consumer count of the shared queue on every tick with a passive declare
on one reused channel. The shared queue exists, so this raises no channel exception and writes nothing to the broker log.
The classic probe keeps a fresh channel per probe on purpose: a 404/405 answer closes the channel on the broker side, so
it cannot be reused; channel open/close is cheap and not logged as an error.

**Clock of the loop.** The loop timer (`PeriodicTimer`) and the monotonic clock the schedule runs on come from one
`TimeProvider`, an optional constructor argument of the internal `LegacyCommandBridge` (`TimeProvider.System` when omitted,
which is what every registration uses; same timing as before). Broker calls and the 15 s connect timeout always run in real
time. Tests that check the reaction bound pass a `FakeTimeProvider` and advance it one interval per tick, waiting on
`CompletedPasses` after each advance, so the bound is proven on the bridge's own clock instead of the wall clock of the test host.

**No RabbitMQ errors in the steady state.** The back-off bounds the errors *per bridge*, but one bridge runs per
migrated command and per replica, so the rate still grew with the replica count (a test environment with two identity and two bot
replicas: 0.233 ERROR lines/s, above the 0.2/s threshold of `ApplicationErrorLogRateHigh`). The bridge therefore picks the
kind of classic probe by state (`LegacyClassicProbe`):

| Bridge state before the pass | Classic probe | Broker log |
|---|---|---|
| `Bound` (the last probe found no classic queue) | **mandatory publish** of a probe message to the default exchange, routing key = classic queue name, on a channel with publisher confirms: returned (`basic.return`, NO_ROUTE) = no queue, routed = classic queue exists | nothing — a return is normal protocol |
| start (`Unknown`), `LegacyConsumerPresent`, `Faulted` | passive declare (as before) | one `not_found` (404) or `resource_locked` (405) error pair per probe |
| shared queue missing | none — nothing to bind or unbind until the shared endpoint declared its queue | nothing |

So a bridge writes at most one error pair when it starts and none in the steady state, independent of the number of
replicas. The passive declare stays where the classic queue may well exist: during a migration rollout the old replica must
not receive probe messages. A routed probe reaches a classic consumer only when one appeared while the bridge was bound
(rollback), once per detection; it is transient, carries `expiration: 0` and a MassTransit-format envelope of a message type no
consumer handles (`urn:message:Meshmakers.Octo.Common.DistributionEventHub:LegacyCommandBridgeProbe`), so a classic
endpoint of the release before (MassTransit) skips it rather than faulting, and it does not stay in a queue without a consumer.

Publishing to the default exchange needs write permission on `amq.default`. The core services' broker user has it; the
restricted adapter user does not. When the broker refuses the publish (403 ACCESS_REFUSED, one error line) the
bridge logs a WARN and uses the passive declare with the back-off above for the rest of its lifetime.

Alternatives considered: the management HTTP API (`GET /api/queues/{vhost}/{name}` answers 404 without a channel error, but
needs the management endpoint, port and a user tag in every environment), "stop probing after N absent probes until restart"
(a rollback would then process every classic command twice until the next restart) and a per-service switch that turns the
bridge off once the migration is done (a config change per environment and a decision per service; still possible later on
top of this).

**Reaction bound.** A classic consumer that appears while the bridge is bound is seen at the latest after
`60 × LegacyProbeInterval + LegacyProbeInterval` (2 min 2 s at the default), and on the next tick (≤ one interval) when the
number of shared consumers changes at the same time — which is what a Kubernetes rolling rollback does (a new old-version
pod becomes ready, then a migrated pod is terminated). `LegacyProbeInterval` scales both values.

**One bridge per migrated command.** A service may migrate several commands (bot-services migrates six). Each migrated
command gets its own bridge; for the DI registrations they are all started and stopped by one lifecycle hook
(`LegacyCommandBridgeHook`, `IEventHubLifecycleHook`: after the command host started, before it stops). Up to
event hub 3.5.64 each migrated command registered its own observer of the same type, so only the **first** migrated command
of a process served classic senders and the others timed out. Use a release with the fix before migrating more
than one command per service; `LegacyCommandMigrationTests.SeveralMigratedCommandsInOneProcess_EachServesClassicSenders_EachProcessedOnce_ExclusiveByDesignUnaffected`
covers two migrated commands and one exclusive-by-design command in the same process.

**Rollout order** (per service, no order between services, senders untouched):

1. Release the library containing this change; no service behaviour changes.
2. Set `MigratesLegacyCommand = true` on the registrations of one service (bot-services and identity). Make sure the
   handler is safe under competing consumers.
3. Roll the service (rolling update). Old replicas keep the classic traffic; new replicas start cleanly and stand by; after the
   last old replica terminated, the new replicas take over within one probe interval and share the work.
4. Optionally move senders to `CommandSendOptions` (mandatory send) later, when every consumer of the command is migrated.
5. Rollback: stop the migrated replicas first, then start the old version.

**What can be lost (honest window).** (a) Commands that are *ready in the old queue* when the last old replica stops vanish
with that non-durable queue; delivered commands are completed first. This is identical to a restart of the former single
consumer. (b) Between the stop of the last old replica and the next bridge pass (<= `LegacyProbeInterval`) classic commands
reach no queue; the sender's timeout/retry covers it. (c) In a rollback where an old replica starts while the shared queue is
bound, commands are processed twice until the bridge's next classic probe: on the next tick when the number of shared
consumers changes (rolling rollback), otherwise at the latest after the reaction bound above (2 min 2 s by default) — stop the
migrated replicas first to avoid it. `LegacyCommandMigrationTests` proves: no command is processed twice
in the rolling-update scenario, no command is processed twice after the bridge stepped aside in a rollback, and everything
sent after the take-over is processed exactly once.

**Failure behaviour of the new replica.**

| Situation | Reaction | Test |
|---|---|---|
| Classic queue held exclusively by an old replica | starts normally, stands by, INFO log | `QueueDeclaredExclusiveByForeignConnection_SharedReplicaStartsAndReactsWithoutPreconditionFailed` |
| Classic exchange exists with other arguments (for example durable) | bridge `Faulted`, WARN log; the shared queue still serves `::send`; recovers when the exchange is removed | `ClassicExchangeWithOtherArguments_FaultsWithoutThrowing_AndRecoversWhenItIsRemoved` |
| Broker unreachable for the bridge | bridge `Faulted`, retries every interval, never throws | `BrokerUnreachable_ReconcileFaultsWithoutThrowing` |
| Shared queue not declared yet | `SharedQueueMissing`, retried; the bridge never creates the queue | `SharedQueueDoesNotExistYet_ReportsMissing_AndDoesNotCreateIt` |
| No classic queue for a long time (steady state) | probe backs off to 60 intervals and is a mandatory publish: no RabbitMQ error after the first pass, also with several replicas | `BackgroundLoop_NoClassicQueue_TwoReplicas_NoRecurringChannelExceptions`, `LegacyProbeScheduleTests`, `LegacyClassicProbeTests` |
| Classic consumer appears while bound | the publish probe is routed, the bridge unbinds; the probe expires in the classic queue | `Bound_ClassicConsumerAppears_PublishProbeSeesIt_WithoutChannelException_AndLeavesNoMessage` |
| Broker user may not write to `amq.default` | one 403, WARN log, passive declare with back-off from then on | `UserWithoutDefaultExchangeWrite_FallsBackToPassiveDeclare_AndStillStepsAside` |
| Shared queue missing | the classic queue is not probed | `SharedQueueMissing_DoesNotProbeTheClassicQueue` |
| Classic consumer appears while backed off | steps aside within 60 intervals + 1, at once if the shared consumer count changes | `BackgroundLoop_ClassicConsumerAppearsAfterFullBackOff_StepsAsideWithinCapPlusOneInterval`, `BackgroundLoop_SharedConsumerCountChanges_ProbesAtOnceDespiteTheBackOff` |

**Deprecation.** The classic registrations log one warning per command name and process. No `[Obsolete]` attribute: all consumer
repositories build with warnings as errors, and consumers that are exclusive *by design* (one instance owns the address, for
example per-pipeline command nodes) must keep compiling. The consumer list is in `docs/command-consumers.md`.

**Exclusive by design.** A consumer that must stay exclusive — exactly one instance owns the command address, for
example a command addressed to one pipeline instance — declares it with a reason instead of staying silent:

```csharp
// dynamic registration
EndpointHandle handle = eventHubControl.RegisterCommandConsumer<ExecutePipelineRequest>(address, handler,
    CommandConsumerOptions.ExclusiveByDesign("addressed to one pipeline instance"));

// DI registration
config.AddCommandConsumer<MyConsumer, MyRequest>("my-command",
    CommandConsumerOptions.ExclusiveByDesign("only one scheduler may own the address"));
```

| Aspect | Behaviour |
|---|---|
| Topology | Identical to the classic registration of the same method: queue `{prefix}-{commandName}` (non-durable, auto-delete, exclusive), no `::shared` queue, no `::send` exchange, no bridge. Classic senders are unchanged. |
| Deprecation warning | Not logged. Registrations without a declaration still warn exactly as before. |
| Reason | `CommandConsumerOptions.ExclusiveByDesignReason`; must not be empty or whitespace (`ArgumentException` at registration; the factory `ExclusiveByDesign(reason)` checks it at once). Logged at `Debug` on dynamic registration. Write it for the next developer and list it in the audit table of `docs/command-consumers.md`. |
| Rejected combinations | `MigratesLegacyCommand` (contradiction), `LegacyProbeInterval`, `ConfigureConsumeTopology = true` (shared-topology options) — `ArgumentException`. `SuppressFaults` stays unsupported by `AddCommandConsumer`. |
| Applied options | `PrefetchCount`, `ConcurrentMessageLimit`; `SuppressFaults` on the dynamic `RegisterCommandConsumer` only. They are consumer-side settings and do not change the queue. |
| Compatibility | Additive: a new property and factory on `CommandConsumerOptions`, no new interface member. The dynamic registration requires the `IEventHubControl` implementation of this library (test doubles that implement the interface directly get the default `NotSupportedException` of the options overloads). |

Tests: `ExclusiveByDesignCommandConsumerUnitTests` (validation, no deprecation observer, warning regression) and
`ExclusiveByDesignCommandTests` (broker topology and logs, both registration paths).

**Operations.** New broker names appear (`*::shared` queues, `*::send` exchanges). Monitoring or broker policies that match
command queue names must include them; the classic queue disappears from a migrated service as soon as its last old replica
is gone.

---

## File Caching with MongoDB

The MongoDB module provides GridFS-based file caching with TTL support.

### Setup

```csharp
services.AddDistributionEventHub(config => { /* ... */ })
    .AddMongoDbRepository();
```

### Usage

```csharp
public class ReportService
{
    private readonly IDistributedCacheService _cacheService;

    public ReportService(IDistributedCacheService cacheService)
    {
        _cacheService = cacheService;
    }

    // Cache file with TTL
    public async Task<string> CacheReport(string tenantId, Stream reportStream)
    {
        var cacheKey = await _cacheService.CreateStreamAsync(
            tenantId,
            reportStream,
            "application/pdf",
            "report.pdf",
            expiry: TimeSpan.FromHours(24));

        return cacheKey;
    }

    // Cache file without TTL (unlimited validity, overwritten on re-upload)
    public async Task<string> CachePermanentFile(string tenantId, Stream fileStream)
    {
        return await _cacheService.CreateOrUpdateStreamAsync(
            tenantId,
            fileStream,
            "application/json",
            "config.json");
    }

    // Retrieve file
    public async Task<CacheStream?> GetReport(string tenantId, string cacheKey)
    {
        return await _cacheService.GetCacheStreamByIdAsync(tenantId, cacheKey);
    }

    // Retrieve file by filename
    public async Task<CacheStream?> GetReportByFileName(string tenantId, string fileName)
    {
        return await _cacheService.GetCacheStreamByFileNameAsync(tenantId, fileName);
    }

    // Delete single file
    public async Task DeleteReport(string tenantId, string cacheKey)
    {
        await _cacheService.DeleteCacheStreamAsync(tenantId, cacheKey);
    }

    // Delete all expired files for a tenant
    public async Task CleanupExpiredFiles(string tenantId)
    {
        await _cacheService.DeleteAllExpiredCacheStreamsAsync(tenantId);
    }

    // Delete all files of a tenant that have an expiry (files without a time to live are kept)
    public async Task DeleteAllFiles(string tenantId)
    {
        await _cacheService.DeleteAllCacheStreamsAsync(tenantId);
    }
}
```

---

## Message Scheduling

Hangfire is supported for time-based message scheduling.

### Setup

```csharp
services.AddDistributionEventHub(config =>
{
    config.UniqueServiceAddress = "SchedulerService";
    config.AddHangfireMessageScheduler();

    // Optional: Customize scheduler endpoint
    config.SchedulerEndpointAddress = "queue:my-scheduler";
});
```

### Create Recurring Schedule

```csharp
public class ScheduledJobService
{
    private readonly IDistributionEventHubService _eventHub;

    public ScheduledJobService(IDistributionEventHubService eventHub)
    {
        _eventHub = eventHub;
    }

    public async Task ScheduleDailyReport()
    {
        var options = new RecurringSchedulingOptions(
            cronExpression: "0 8 * * *",  // Daily at 8:00 AM
            scheduleId: "daily-report",
            scheduleGroup: "reports",
            description: "Daily report generation",
            misfirePolicy: SchedulingMissedEventPolicy.Default);

        await _eventHub.ScheduleRecurringSendAsync(
            new GenerateReportEvent { ReportType = "daily" },
            destinationQueueAddress: "queue:report-processor",
            options);
    }

    public async Task ScheduleInUserTimeZone()
    {
        // Fires at 07:00 in Vienna, daylight saving included. Without TimeZoneId the
        // cron expression is evaluated in the local zone of the process that creates
        // the schedule.
        var options = new RecurringSchedulingOptions(
            cronExpression: "0 0 7 * * ?",
            scheduleId: "morning-digest",
            scheduleGroup: "digests",
            description: "Morning digest")
        {
            TimeZoneId = "Europe/Vienna"
        };

        await _eventHub.ScheduleRecurringSendAsync(
            new GenerateReportEvent { ReportType = "digest" },
            destinationQueueAddress: "queue:report-processor",
            options);
    }

    public async Task ScheduleWithTimeRange()
    {
        var options = new RecurringSchedulingOptions(
            cronExpression: "0 */2 * * *",  // Every 2 hours
            startTime: DateTime.Now,
            endTime: DateTime.Now.AddMonths(1),  // Only for one month
            scheduleId: "hourly-sync",
            scheduleGroup: "sync",
            description: "Bi-hourly synchronization");

        await _eventHub.ScheduleRecurringSendAsync(
            new SyncEvent(),
            destinationQueueAddress: "queue:sync-processor",
            options);
    }

    public async Task CancelScheduledJob()
    {
        await _eventHub.CancelScheduledRecurringSendAsync(
            scheduleId: "daily-report",
            scheduleGroup: "reports");
    }
}
```

### Consuming recurring ticks: latest-only consumers

A recurring send is delivered into a **durable** queue. While its consumer is down, the ticks pile up,
and a plain consumer then handles all of them at once — up to the default prefetch of the endpoint
(`max(processor count × 2, 16)`) in parallel. For periodic work (cron pipeline triggers) a backlog of N ticks is
worth exactly one run. Register such consumers at runtime with `RoutedEventConsumerOptions.LatestOnly`:

```csharp
var handle = eventHubControl.RegisterRoutedEventConsumer<PipelineTriggerSchedule>(queueName,
    async (tick, delivery) =>
    {
        // delivery.CoalescedMessageCount = older ticks that were skipped in favour of this one
        await RunAsync(tick);
    },
    RoutedEventConsumerOptions.LatestOnly);
```

`LatestOnly` = `PrefetchCount = 1`, `ConcurrentMessageLimit = 1`, `CoalescePendingMessages = true`:

- one message at a time — the handler never runs concurrently with itself on this endpoint;
- before invoking the handler, the queue is passively declared on the consuming channel; if newer
  messages are already waiting (`message-count > 0`), the delivery is acknowledged without invoking the
  handler. A backlog of 20 ⇒ 19 skips + 1 handled message (the newest), and ticks that arrive while the
  handler runs collapse into one follow-up run — the semantics of `x-max-length = 1` +
  `x-overflow = drop-head`;
- if the count cannot be read (non-RabbitMQ transport, broker error) the message is handled (fail open).

**No queue arguments are involved.** Prefetch is channel QoS and the rest is decided in-process, so the
options apply to existing durable queues as they are — no redeclare, no `PRECONDITION_FAILED`, no queue
migration. (Producers that send to `queue:<name>` declare the queue too, without arguments; adding
`x-max-length`/`x-message-ttl` as queue arguments on one side only would break the other.)

Limits: the guarantee is per receive endpoint, i.e. per consumer process. Several processes consuming the
same queue each run one message at a time. `CoalescePendingMessages` requires a prefetch count and
concurrency limit of 1 (validated; `ArgumentException` otherwise) because prefetched messages are not
counted as waiting by the broker. With N competing consumers the tail of a backlog can therefore still
produce up to N runs (one per consumer, in parallel), e.g. briefly during a rolling update.

Further notes from the review of that change:

- `message-count` of `queue.declare-ok` is the number of **ready** messages; the delivery being decided
  on is unacknowledged and not included — for classic and for quorum queues (covered by
  `BacklogInAQuorumQueue_IsHandledOnceWithTheNewestTick`). Since both sides declare the queue without
  arguments, a quorum queue only arises from the vhost's default queue type. For quorum queues the count
  comes from the leader's state and could in theory be stale right after a leader change; the worst case
  is one skipped tick that the next tick makes up for.
- A delivery is only skipped while a newer message is still in the queue, and nothing is acknowledged
  before the handler finishes, so a crash never loses the last tick: the unacknowledged delivery is
  requeued and coalesced against whatever is waiting when it is redelivered (at worst one extra run).
- The count is read by the event host with a passive declare on its own RabbitMQ channel
  (`IEventMessaging.GetPendingMessageCountAsync`). If it cannot be read, coalescing falls back to handling every message
  (still one at a time). `RoutedEventLatestOnlyTests` (RabbitMQ Testcontainer) is the guard.
- A passive declare of a missing queue closes the channel (404). The queue being consumed always exists,
  unless it is deleted while the consumer runs — then RabbitMQ cancels the consumer anyway and the event host
  recovers the channel and endpoint.

Note on `SchedulingMissedEventPolicy`: the scheduler registers recurring jobs with only a
time zone (`RecurringJobOptions { TimeZone }`), as MassTransit.Hangfire 8.5.x did; the misfire policy is not passed to Hangfire. It would only
concern ticks missed while the **scheduler** is down anyway — not ticks buffered while the consumer is down.

---

## Exception Handling

### Exception Types

| Exception | Description |
|-----------|-------------|
| `DistributionException` | Base exception for all distribution errors |
| `DistributionTimeoutException` | Request timeout on command calls |
| `DistributedOperationFailedException` | General operation failures |
| `CommandNotRoutableException` | A `mandatory` command send was returned by the broker (no queue bound / no consumer registered) |

### Error Handling

```csharp
public async Task<GetUserResponse?> GetUserSafe(string userId)
{
    try
    {
        return await _userClient.GetResponse<GetUserResponse>(
            new GetUserRequest { UserId = userId },
            timeout: TimeSpan.FromSeconds(10));
    }
    catch (DistributionTimeoutException ex)
    {
        _logger.LogWarning(ex, "Timeout on user query for {UserId}", userId);
        return null;
    }
    catch (DistributedOperationFailedException ex)
    {
        _logger.LogError(ex, "Error on user query for {UserId}", userId);
        throw;
    }
}
```

---

## Recovery after a broker outage

Since AB#11755 the event host (Wolverine) and the command host (own AMQP code) supervise their endpoints themselves; there is
no MassTransit bus and no `EndpointRecoverySupervisor` any more. A failing broker may be unreachable or refuse valid
logins (`ACCESS_REFUSED`, for example when its user store is broken); both hosts retry for ever and never restart the
process:

- Each host logs in with **one** connection per round, whatever the number of its endpoints. The pause grows from 5 to
  60 seconds (shortened by up to a quarter at random); there is no last attempt. Wrong credentials therefore cost about
  one login per minute and host.
- The endpoints keep their consumers; endpoints registered later through `IEventHubControl` and the reply endpoint of
  the command clients are covered.
- Nothing is started once the hub stops or the `EndpointHandle` of the endpoint is disposed.
- `IEventHubControl.StartAsync` throws when the first login of a new endpoint is refused; the endpoint recovers later if
  the handle is kept.

Messages: a durable queue keeps what was sent during the outage. Commands to a temporary (exclusive) queue fail or time
out for their sender, and broadcasts sent during the outage are lost, as with every lost connection.

| Signal | Value |
|---|---|
| Log, Error, once per outage and endpoint | `Receive endpoint faulted: {EndpointName} ({Reason})` |
| Log, Information | `Receive endpoint recovered: {EndpointName} after {Duration}` |
| Log, Warning, once per round and host | `Broker login still fails, {EndpointCount} receive endpoints wait for it: {Reason}` |
| Meter | `Meshmakers.Octo.DistributionEventHub`; exported only if the process adds it to its meter provider |
| Gauge | `octo.eventhub.endpoint.faulted`: faulted endpoints now, back to 0 after the recovery |
| Counters | `octo.eventhub.endpoint.faults`, `octo.eventhub.endpoint.recoveries` |
| Health check | `EventHubEndpoints`: Degraded, names the faulted endpoints; tag `eventhub`, not `ready` |
| Health check | `masstransit-bus`: Unhealthy when an endpoint of the event host or command host does not consume, `data.Endpoints` = address -> `{ Status, Description }`; tag `masstransit`, plus `ready` only with `AutomaticallyStartBusDuringStartup` |

The metrics have the label `endpoint`: the queue name without its random part, and `bus` for the reply endpoint.
Alerts match the log texts and metric names: do not change them without the alerts. `EventHubEndpoints` stays Degraded
and without the `ready` tag on purpose: a broker outage must not take a service out of the load balancer or restart it.

**The name `masstransit-bus` is kept for compatibility.** Refinery Studio finds the check by that title and reads
`data.Endpoints` (`service-health-detail.component.ts`); `EventHubBusHealthCheckTests` pins name, tags and data shape.
A hub that is not started reports Unhealthy with `data.Started = false` and an empty `Endpoints` (consumers such as the
adapter's `MessageEndpointMonitor` do not judge it as an outage).

### Persistent messages

A durable queue comes back after a restart of the broker, but only the messages marked as persistent (`delivery_mode` 2)
come back in it. The hub marks every event as persistent, as MassTransit did:

| Message | Marked by |
|---|---|
| `SendAsync`, `PublishAsync`, `SendToExchangeAsync`, a message moved to `<queue>_error` | `PersistentEnvelopeMapper` of the sending endpoint (`WolverineMessagingHost.PrepareSender`) |
| A message Wolverine hands back to its queue: it publishes a copy to the default exchange and acknowledges the original | `PersistentEnvelopeMapper` of the queue (`WolverineMessagingHost.BuildEndpoint`) |
| Command, creation or cancellation of a schedule | the hub's own AMQP code (`MassTransitEnvelopeCodec.Properties`); `CommandSendOptions.Persistent = false` sends a transient command |
| Tick of a schedule | `ScheduledMessagePublisher.SendScheduledAsync` |

The answer and the fault of a command are transient on purpose (`CommandConsumerHost`): the reply queue of the requester
is exclusive and goes with its connection anyway.

The restricted adapter user may not publish to the default exchange, so the broker refuses the copy of a message that is
handed back. The original then stays unacknowledged with the mark it was sent with, and the broker delivers it again when
the listener stops.

There is no option to send a transient event. Events are still lost with a queue that does not survive the broker:
exclusive or not durable, such as the service queue of an instance that receives the broadcasts.

Wolverine's sender marks a message only when its endpoint runs in `EndpointMode.Durable`. The hub does not use that mode,
because it also turns on Wolverine's outbox. The sender calls the envelope mapper after it set the mark, so the mapper
has the last word (read in WolverineFx.RabbitMQ 7.4.2, `RabbitMqSender`). An endpoint added to the event host needs the
mapper as well.

Tests: `EventPersistenceTests` (the mark of every way to send, read from the queue) and `EventBrokerRestartTests` (the
broker restarts while events wait; none is lost).

### Who restores what after a lost connection

The event host has one connection for all its listeners. After a loss three parts work one after the other:

| Part | Restores |
|---|---|
| RabbitMQ client | only the connection, 5 s after the loss and then every 5 s (`TopologyRecoveryEnabled = false` in `WolverineMessagingHost`) |
| Wolverine | the listeners: a new channel and a new consumer for each, one after the other |
| Supervisor | the queues that went away with the connection (next section), and the whole event host when the connection stays dead |

The client must not restore queues and consumers as well. With its topology recovery on, every queue first gets its old
consumer back, which takes a message Wolverine then hands back while it closes that channel; the broker can answer that
with the end of the new connection. And a lost exclusive queue makes the recovery fail, whose abort waits without a limit for
handlers that still run on the old connection, so no queue has a consumer until they end.

**A dead connection is replaced** (`LostConnectionWatch`). The client starts a recovery only when none is running, and its
recovery ends only after Wolverine has rebuilt all listeners. When the connection is lost again before that, nobody recovers
it: every event queue of the process stays without a consumer. The supervisor sees it as
`ListeningConnectionAlive = false` in Wolverine's public health check while its own probe reaches the broker. After 3 such
rounds in a row, and 15 s at the least, it logs the warning `Replacing the event host, because its listening connection has
been dead ...`, ends the host and starts a new one with all endpoints in the same round.

- **Why 15 s:** a normal recovery takes 5 to 6 s, one whose first attempt failed 10 to 12 s. At the default round pause the
  host is replaced 15 to 20 s after the loss.
- **A slow rebuild does not count.** The connection is reported as alive before the rebuild starts, and the supervisor does
  not look at the listeners here.
- **An unstable broker** causes at most one replacement per minute; the pause doubles up to 5 minutes while the connection
  keeps dying, and starts over when a replacement held for 5 minutes. A round that does not reach the broker starts the
  count again.
- **Running handlers are not cancelled.** They cannot acknowledge any more, so the broker delivers their messages again, as
  after every lost connection. The end of the old host waits up to 20 s for them (5 s for the endpoints, 15 s for the
  host), then the new one starts beside them.

What remains: when the connection is lost in the few milliseconds after the client reconnected and before it tells Wolverine,
the health check says "alive" for a dead connection, and the supervisor does not see it. The state of the listeners cannot
replace that signal: Wolverine can report a listener as not connected for good although it consumes.

Tests: `QueueRecoveryTests` (`ConnectionLostAgainDuringItsRecovery_…`, `RebuildAfterALossIsOnlySlow_…`,
`ConnectionLostDuringTwoLongRunsBesideAnExclusiveQueue_…`), `LostConnectionWatchTests`.

### Event queues that go away while the broker runs

Wolverine alone does not bring back a queue that goes away with its connection (exclusive, auto-delete or not durable) when
its listening connection is lost and recovered, or when the queue is deleted at the broker. The supervisor of the
event host finds such queues and restarts their endpoint, which declares queue and bindings again. An exclusive queue can be
declared only on the listening connection, so its restart waits until that is back.

An exclusive auto-delete queue (a consumer on a topic exchange) is a special case: after a lost connection Wolverine does
declare the queue again, but the bind that follows fails with 404, because the queue's own exchange is gone as well. The
channel closes, nothing consumes, and every further attempt ends the same way. The supervisor then declares exchange, queue
and bindings again; queue and consumer were back about 11 s after the loss. Events published until then are lost for this
queue. Test: `QueueRecoveryTests.ConnectionLost_ATopicConsumerHasItsBindingsBackAndReceivesEachEventOnce`.

| Queue | Found by | Why |
|---|---|---|
| non-exclusive (auto-delete or not durable) | a passive declare from the probe connection (`octo-eventhub-topology`) every round (5 s): a missing queue answers 404 | the passive declare answers without a channel exception while the queue is there |
| exclusive (the service queue of an instance, routed queues with a random name) | its own listener: when it reports its channel as `Disconnected` or `Reconnecting` (Wolverine's public `IReportConnectionState`) in 2 rounds in a row (`LostListenerRounds`) while the broker is reachable | an exclusive queue belongs to Wolverine's listening connection: a passive declare from any other connection is a RESOURCE_LOCKED (405) channel exception, which the broker logs as an error. The supervisor therefore never probes an exclusive queue |

A listener whose exclusive queue is gone cannot consume again: after the broker's consumer cancel (`basic.cancel`, the
queue was deleted) or a reconnect, Wolverine keeps rebuilding its channel, and its `ConnectionState` stays off
`Connected` until it consumes. Two rounds keep a rebuild that succeeds within one round from causing a restart; a
listener that reports no state (`Unknown`) is left alone. The exclusive queues stay exclusive: they belong
to one process and go with its connection.

When the state of the listeners cannot be read in a round (the read throws), that round falls back to a
passive declare of the exclusive queues from the probe connection. A RESOURCE_LOCKED answer means the queue is there; a
missing queue (404) is declared again at once. The first failure of a streak is logged as a warning. The broker logs the
locked answers of such rounds as errors, which is accepted for this rare case so that a lost listener is never left
unnoticed. The counters of the listener check are left as they are in such a round.

The round pause is `BrokerTransportOptions.SupervisorPause` (default 5 s, not read from configuration; tests shorten it).

Tests (`EndpointRecoveryTests`):

- `ServiceQueueDeletedWhileConnectionsStayUp_RestartedWithinTwoRoundsAndBroadcastsArriveAgain`: the deleted service queue
  is declared again within 2 rounds plus the round that sees it, and broadcasts arrive again.
- `ExclusiveQueueLostWithItsConnection_DeclaredAgainAndConsumedWithoutResourceLocked`: every connection of the process is
  closed at the broker; afterwards each queue has one consumer and the messages arrive.
- `SteadyState_MoreRoundsThanTheOldFallbackInterval_NoExclusiveProbeAndNoResourceLocked`: with a 100 ms round pause, 180
  rounds (three times the 60 rounds the old 5-minute fallback held) send no passive declare of an exclusive queue and the
  broker log has no `resource_locked`.
- `SupervisorProbe_QueuesOfTheProcess_NoChannelExceptionAndGoneWithTheProcess`: the steady state at the default pause.
- `EndpointHealthUnreadable_ExclusiveQueueFoundByTheFallbackProbeAndDeclaredAgain`: the endpoint health read throws in
  every round. The supervisor logs a warning, probes the exclusive queues instead, declares a deleted service queue
  again, and broadcasts arrive again.

### Listeners of a failed start

The start of an endpoint can fail after Wolverine created its listener: the listening connection was just lost, or the
broker refuses the consumer. Wolverine registers a listener with its connection in the constructor and does not dispose it
when the start fails. Nobody gets a reference to it, but the next recovery of the connection brings it back, with the
handler of its registration: every failed start left one more consumer on the queue. The public API does not hand out such a listener.

`WolverineListenerTracker` finds it: it is the logger factory of the Wolverine host and takes the listener from the log
entries in which Wolverine passes it as a value. After a failed start every listener of the queue whose start did not
succeed is disposed, before the next start. This works at every configured log level; the real loggers get only what their
level allows. A disposed listener can still open a channel when a rebuild of it was running at that moment. It is watched
for 65 s, and again from every channel it opens, and its consumer is cancelled within about 200 ms. Until then the old
handler may take a message.

**On an upgrade of Wolverine** check this against its source. Read in WolverineFx.RabbitMQ **7.4.2**: `RabbitMqChannelAgent`
(category `Wolverine.RabbitMQ.Internal.RabbitMqListener`) logs `Opened a new channel for Wolverine endpoint {Endpoint}` or
`Error trying to start a new Rabbit MQ channel for {Endpoint}` with the listener itself as `Endpoint`. Text and name do not
matter for this, only that the listener is a value of an entry of a `Wolverine.RabbitMQ` category (`NextChannel` needs the
beginning of the first text). If Wolverine disposes the listener
of a failed start by itself, the class can go. `FailedStartTests` fails when neither holds.

When the listener of a failed start is not found, the host logs a warning (`The listener of the failed start of {Queue} was
not found`), does not start that queue again on this Wolverine host, and the supervisor replaces the whole host: at once the
first time, then with a pause of 1 minute that doubles up to 30 minutes. A replacement interrupts every event queue of the
process for a moment; a message whose handler runs longer than about 45 s from then on may be delivered again.

Tests: `FailedStartTests` (consumers counted at the broker), `WolverineListenerTrackerTests`.

### Command endpoints (command consumer host)

Command consumers (`AddCommandConsumer`, `RegisterCommandConsumer`) do not run on MassTransit any more (AB#11755): the
`CommandConsumerHost` consumes them on RabbitMQ.Client with **one connection** for all command endpoints of the process
(one consumer channel and one answer channel per endpoint). Messages are read from and answered in the MassTransit
envelope (`MassTransitEnvelopeCodec`), so requesters and responders of MassTransit 8.5.x and of this library understand
each other. Per delivery: three retries after 1, 5 and 15 seconds (`RetryAttempt` in `CommandDeliveryInfo`), then the
fault goes to the requester and the message to `{queue}_error`; a message of an unhandled type goes to `{queue}_skipped`;
`SuppressFaults` swallows the fault. The host supervises itself as the event host does:

- A lost connection or channel, an unreachable broker or a refused login is retried for ever, pauses 5 to 60 seconds
  (shortened by up to a quarter at random), one login per round for all endpoints; the endpoints keep their handlers.
  After the recovery each queue has exactly one consumer (the old connection is closed before the next login).
- An unreachable broker logs one `Receive endpoint stopped: {EndpointName} (broker not reachable)` (Warning) per
  endpoint and outage; a refused login (or any other failure of an endpoint) one
  `Receive endpoint faulted: {EndpointName} ({Reason})` (Error) and the endpoint is listed by `EventHubEndpoints`.
- `IEventHubControl.StartAsync` returns when every endpoint made its first attempt, like the bus did; it does not fail
  on a broker that is down. `EndpointHandle.DisposeAsync` removes an endpoint for good, also during an outage.
- Tests: `EndpointRecoveryTests` (broker stopped and started, connections lost while the broker runs, refused login,
  endpoint removed during the outage).

---

## Configuration Options

### IDistributionEventHubConfiguration

| Property | Type | Description |
|----------|------|-------------|
| `UniqueServiceAddress` | `string` | **Required.** Unique name of the service |
| `InstancePrefix` | `string` | Prefix for queue/exchange isolation (default `default`; a blank value in appsettings falls back to `default`, a blank value set in code is not checked) |
| `AutomaticallyStartBusDuringStartup` | `bool` | Auto-start bus (Default: `true`) |
| `SchedulerEndpointAddress` | `string` | Scheduler queue address (Default: `queue:scheduler`) |

### DistributionEventHubOptions (appsettings.json)

| Property | Type | Default | Description |
|----------|------|---------|-------------|
| `InstancePrefix` | `string?` | - | Instance prefix (overridable in code) |
| `BrokerHost` | `string` | `localhost` | RabbitMQ host |
| `BrokerPort` | `ushort` | `5672` | RabbitMQ port |
| `BrokerUser` | `string?` | - (RabbitMQ client default `guest`) | RabbitMQ username |
| `BrokerPassword` | `string?` | - (RabbitMQ client default `guest`) | RabbitMQ password |
| `RepositoryHost` | `string` | `localhost` | MongoDB host |
| `SystemDatabaseName` | `string` | `OctoSystem` | MongoDB database name |
| `RepositoryUser` | `string` | `octo-system-admin` | MongoDB username |
| `RepositoryPassword` | `string?` | - | MongoDB password |
| `RepositoryUseTls` | `bool` | `true` | TLS for MongoDB |
| `RepositoryAllowInsecureTls` | `bool` | `false` | Allow insecure TLS |
| `DatabaseAuthenticationSource` | `string` | `admin` | MongoDB auth database |

**Broker credentials.** When `BrokerUser` or `BrokerPassword` is null or whitespace, the library does not
apply it (as MassTransit 8.5.x did) and the RabbitMQ client default stays (`ConnectionFactory.DefaultUser`/`DefaultPass`, both `guest`); user and password
are decided independently. The connections the library opens itself next to the hosts (the legacy command bridge, the Hangfire
legacy binding cleanup) are built by `BrokerConnectionFactory` with exactly this rule, so they always connect as the same user
as the bus. Every new direct `ConnectionFactory` in the library uses `BrokerConnectionFactory.Create`.

### Manual Bus Start/Stop

```csharp
public class StartupService : IHostedService
{
    private readonly IEventHubControl _eventHubControl;

    public StartupService(IEventHubControl eventHubControl)
    {
        _eventHubControl = eventHubControl;
    }

    public async Task StartAsync(CancellationToken cancellationToken)
    {
        // Perform initialization...

        // Start bus manually
        await _eventHubControl.StartAsync(cancellationToken);
    }

    public async Task StopAsync(CancellationToken cancellationToken)
    {
        await _eventHubControl.StopAsync(cancellationToken);
    }
}
```

**Configuration for manual start:**
```csharp
services.AddDistributionEventHub(config =>
{
    config.UniqueServiceAddress = "MyService";
    config.AutomaticallyStartBusDuringStartup = false;  // Manual mode
});
```

### Shutdown and error queues

The hub ends with the service host, also in manual mode, where the service itself does not stop it.
`AddDistributionEventHub` registers `EventHubShutdownService`, an `IHostedLifecycleService`:

| Phase of the host | What the hub does |
|-------------------|-------------------|
| `StoppingAsync` | Marks the hub as stopping. |
| `StopAsync` of the hosted services | Keeps running: messages sent now (for example the heartbeat's `CkMethodHandlerWithdrawn`) are sent and received. |
| `StoppedAsync` | Stops the hub (`IEventHubControl.StopAsync`): the receive endpoints end while the container still exists. |
| Container disposed | Nothing runs any more; a second stop does nothing. |

So no handler runs into a disposed `IServiceProvider` during a graceful shutdown. Send everything a service sends on
shutdown during `StopAsync`: a send after `StoppedAsync` starts the event host again for that send.

The stop waits up to 30 s for the messages that are being handled. A handler that still runs then does not hold the stop
for ever: the hub gives up on it 15 s later and logs a warning, and the broker delivers the message again once the
connection is gone. The stop can take up to 30 s more when it begins while the supervisor restarts a lost queue whose
handler hangs.

**Fallback.** When the container is disposed without a host stop, a message can still reach a handler whose scope cannot be
created. While the hub stops, a handler failure with an `ObjectDisposedException` in its exception chain (also inside an
`AggregateException`) is not retried and not moved to the error queue: after a pause of 1 s the handler throws
`ListenerShutdownException`, and Wolverine hands the message back to the broker (`RequeueIndefinitely`). A shared queue
keeps it for the next instance; a per-instance queue goes away with the process. The requeue ends with the stop of the
listeners. Outside a stop the same exception is a bug of the consumer and takes the normal path: three retries, then the
error queue.

**Error queues.** A message whose retries are used up goes to `<queue>_error` (exchange and queue of that name, bound):

| Queue of the endpoint | Its error queue |
|-----------------------|-----------------|
| Durable and not exclusive (routed events shared by the replicas) | Durable, as before. |
| Exclusive or not durable (the service queue of the instance, topic consumers with a random name) | Not durable, `x-expires` 24 h, auto-delete exchange. Declared again with every fault, which restarts the 24 h. |

A per-instance error queue therefore disappears a day after the last fault of the process, or with a broker restart,
without a cleanup. When a durable error queue of that name already exists (an earlier version), the message goes there.
Leftover durable `*-octo::service::*-<guid>_error` queues of earlier versions are not removed by the hub.

Tests: `ShutdownTests` (integration: host stop while broadcasts arrive, container disposed without a stop, shared queue
keeps the message, per-instance error queue topology) and `ShutdownAndErrorQueueTests` (unit).

---

## IDistributedContext API

The `IDistributedContext<TMessage>` provides access to the received message and enables interactions:

| Member | Description |
|--------|-------------|
| `Message` | The received message |
| `RespondAsync<T>(T message)` | Send response for request/response pattern |
| `PublishAsync<T>(T message)` | Publish broadcast event from consumer |

---

## Queue Naming Schema

The system uses the following naming schema for queues and exchanges:

| Pattern | Queue Name |
|---------|------------|
| Broadcast | `{InstancePrefix}-octo::service::{ServiceName}-{InstanceId}` |
| Routed | `{InstancePrefix}-{DestinationAddress}` |
| Command | `{InstancePrefix}-{CommandName}` |
| Shared command (options overloads) | queue `{InstancePrefix}-{CommandName}`, send exchange `{InstancePrefix}-{CommandName}::send` |

The prefix is lower-cased. Example with `InstancePrefix = "prod"`:
- Broadcast: `prod-octo::service::UserService-abc123`
- Routed: `prod-data-processor`
- Command: `prod-get-user`

---

## Broker permissions: the restricted adapter user

Adapter pods and edge sites connect with their own broker user (`octo-adapter-mq-user`), not with the core services' user. It can do
everything on vhost `/` except on resources whose **name contains `octo::method::`** (CK method queues, their `::send` exchanges
and the endpoint exchanges of the same name; `CkMethodQueueNames.Prefix`) and except publishing to the default exchange
`amq.default`. Reason: CK method calls carry parameters (for example a new password) and the caller's forwarded access token; whoever
may read a method queue receives a share of the calls.

What this means for code that runs in an adapter (or any process that connects with this user):

* Do not register a command consumer or send a command whose name starts with `octo::method::`; the broker refuses the queue
  (`ACCESS_REFUSED`, the endpoint never becomes ready). Everything else (classic and shared commands, routed events, broadcast
  events, topic exchanges, the `::shared` migration queue, fault suppression) works as with the core user.
* Real names are `{instance prefix}-octo::method::...` (the hub prepends the lower-cased instance prefix and a dash), so a permission
  pattern must not be anchored on `octo::method::` at the start. RabbitMQ matches the patterns unanchored; the deployed patterns are
  `configure`/`read`: `^(?!.*octo::method::).*$` and `write`: `^(?!amq[.]default$)(?!.*octo::method::).*$`.
* Do not publish to the default exchange (empty exchange name, routing key = queue name): it bypasses queue-level checks, which is why
  the adapter user has no write permission on `amq.default`. Always send through a named exchange (`SendToExchangeAsync`, the
  `::send` exchange of shared commands, MassTransit endpoints).

The permissions are deployed by meshmakers-infrastructure (`rabbitmq_adapter_user_defaults`, runbook
there) and by octo-tools (local brokers). `RestrictedAdapterUserTests` proves them on a real
broker: the adapter bus works (shared, exclusive-by-design, routed event), and consume, get, bind, declare, delete, purge and publish
on a method queue, its send exchange and via the default exchange are refused while a core-user handler keeps serving.
`RestrictedAdapterUser` (tests/.../Fixtures) holds the same three patterns; change them in all three places together.

Run the integration suite as the adapter user: `OCTO_DEH_IT_AS_ADAPTER=1 dotnet test tests/DistributionEventHub.IntegrationTests --filter "FullyQualifiedName!~Mongo&FullyQualifiedName!~CommandDeliveryTests&FullyQualifiedName!~CommandSendOptionsTests"`.
`CommandDeliveryTests` and `CommandSendOptionsTests` use `octo::method::` command names on purpose (they test the CK method topology), so
they need the core user and crash the test host as the adapter user. Every other broker test passes as the adapter user (51 tests on
2026-11-07: shared, exclusive, migrating and routed commands, topic exchanges, broadcast events, legacy bridge).

## Breaking changes of the Wolverine migration (AB#11755)

* The MassTransit saga API is gone from the public surface: `IDistributionEventHubConfiguration.AddSagaStateMachine`,
  `TenantSagaStateMachineInstance` and the saga repository of the hub. No repository of the platform used them; the
  `SampleServiceMars` state machine is removed with them.
* `ITenantResolver` (the tenant to repository name mapping of the distributed cache) stays, without the
  `GetRepositoryNameAsync(ConsumeContext)` overload, which needed a MassTransit type.
* The options type of every broker connection the library opens is the hub's own `BrokerTransportOptions`, filled from the
  same `DistributionEventHub` keys as before (`BrokerHost`, `BrokerPort`, `BrokerUser`, `BrokerPassword`); existing
  appsettings and helm values keep working (`BrokerTransportOptionsBindingTests`).
