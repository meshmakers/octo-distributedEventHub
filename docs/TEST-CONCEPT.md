---
description: "Test concept: the unit and integration test projects, their fixtures, categories, the adapter-user run and timing assertions under parallel load"
applies_to: "tests/**"
---
# Test Concept - DistributionEventHub

The library has two test projects under `tests/`, both `net11.0`, xUnit v3 (`xunit.v3.mtp-off`) with FluentAssertions.
Read the tests themselves for the behaviour they pin; this file only says how the suite is organised and run.

| Project | Needs | Mocks and fixtures | Trait |
|---|---|---|---|
| `tests/DistributionEventHub.UnitTests` | nothing | Moq for the bus, the download and tenant seams | partly `Category=Unit` (filter by project) |
| `tests/DistributionEventHub.IntegrationTests` | Docker (Testcontainers) | a real RabbitMQ and MongoDB | `Category=Integration`, plus `RoutedEventExplicitQueue` and `RoutedEventLatestOnly` on two classes |

## Unit tests

Folders follow the namespaces of `src/DistributionEventHub`: `Configuration` (options, topology, broker connection
factory), `Consumers`, `Exceptions`, `Services` (command client, cache service, event hub service, the legacy command
bridge probes and schedule, recurring schedules, send options) and `Utilities` (`CacheCommon`). They run in seconds and
must stay free of a broker. Run them for every change:

```bash
dotnet test tests/DistributionEventHub.UnitTests -c DebugL
```

## Integration tests

They start their own containers, so Docker must run (`rabbitmq:3-management`, `mongo:7`); nothing is shared with a
developer's local broker.

- `Fixtures/RabbitMqFixture.cs` starts one RabbitMQ per test collection `RabbitMQ`, with the user `guest`, and creates the
  restricted adapter user of `Fixtures/RestrictedAdapterUser.cs`. `Fixtures/MongoDbFixture.cs` does the same for the
  collection `MongoDB` (`Caching/MongoDbCachingTests.cs`). `Fixtures/TestHelpers.cs` holds the shared helpers.
- `Messaging/` covers broadcast, routed and topic events, the command client and its delivery and send options, the
  legacy command bridge and the classic-to-shared queue migration, instance isolation (two instances on one broker, also
  for the scheduler queue) and the restricted adapter user.
- `Messaging/EndpointRecoveryTests.cs` breaks its broker, so every test starts a container of its own
  (`Fixtures/ThrowawayRabbitMq.cs`). Stopping the broker does **not** make an endpoint give up; changing the user's
  password and closing the connections does. Its users are its own, so `OCTO_DEH_IT_AS_ADAPTER` does not apply.
- `EventBrokerRestartTests` (in `Messaging/EventPersistenceTests.cs`) stops and starts a broker of its own the same way and
  counts the waiting events. A transient message sent by hand is the control: it must be gone, otherwise the restart
  proves nothing.
- With `OCTO_DEH_IT_AS_ADAPTER=1` the whole suite connects as the restricted adapter user instead of `guest`; every test
  that uses no `octo::method::` name must still pass. Run it once for a new endpoint, binding or publish
  (`AGENTS.md`, `docs/command-endpoints.md`).
- `Messaging/QuickRedeployTests.cs` stops endpoints and hubs just when messages arrive and counts by message that each is
  handled once. It starts a broker of its own per test and reads every publish and delivery from the broker's firehose.
- `Messaging/QueueRecoveryTests.cs` closes all connections while a handler is held and counts the consumers per queue at the
  broker, because the health checks stay healthy while a durable queue has none. A broker of its own per test. To stop a
  queue exactly while Wolverine rebuilds its listener, `RebuildGate` blocks the log entry "Opened a new channel". The same
  gate puts a second loss of the connection into the recovery from the first. When the event host is replaced is decided by
  `LostConnectionWatch`, tested with given times in `LostConnectionWatchTests` (unit). One test loses the connection under a
  topic consumer and compares its consumer and bindings at the broker with those before the loss.
- Long sweeps are marked `Explicit = true`: the sweep of `QuickRedeployTests` and further points in time and log levels
  in `FailedStartTests` (one short representative of each runs always), and the stop of the hub on a frozen broker in
  `QuickRedeployTests` (no representative). They are listed as skipped, also in the CI. Run them after a change of the
  start or stop of an endpoint and on an upgrade of Wolverine or RabbitMQ.Client (about 7 minutes):
  `dotnet test tests/DistributionEventHub.IntegrationTests -c DebugL -- xUnit.Explicit=only`
- `OCTO_DEH_TEST_LOG=/path/file.log` writes the timing diagnostics of `CommandSendOptionsTests` to a file.

```bash
dotnet test tests/DistributionEventHub.IntegrationTests -c DebugL
```

Tests that must inspect or provoke the broker open a raw RabbitMQ connection on purpose (`AGENTS.md`, rule on
`BrokerConnectionFactory`).

## CI

`azure-pipelines.yml` builds `src/**` and every `tests/**/*Tests.csproj` once, then runs `dotnet test --no-build
--no-restore` per project, sequentially (projects named `*SystemTests.csproj` are excluded). A test project outside that
pattern must be added to the build step's project list.

## Timing assertions under parallel load

A wall-clock bound measures the component **and** the test host. Under the full parallel suite the host delivers timer
ticks and `Task.Delay` continuations late and a broker round trip can take seconds, so a tight wall-clock bound fails
without a defect. Rules:

- Prove a time bound of a component on the component's own clock: inject a `TimeProvider` and drive it with
  `FakeTimeProvider` (`Microsoft.Extensions.TimeProvider.Testing`) one tick at a time, with a real-time deadline only as a
  hang guard. The example is `BackgroundLoop_ClassicConsumerAppearsAfterFullBackOff_…` in
  `tests/DistributionEventHub.IntegrationTests/Messaging/LegacyCommandBridgeTests.cs:356`. Do not widen the slack of a
  wall-clock bound to make it pass.
- Keep wall-clock bounds only where the slack is a large multiple of the expected time (for example
  `BackgroundLoop_SharedConsumerCountChanges_…`, same file: under 3 s for a reaction of about one 100 ms tick).
- A flaky timing test is a bug with a root cause (trace the loop, measure, then fix); never "pre-existing".
