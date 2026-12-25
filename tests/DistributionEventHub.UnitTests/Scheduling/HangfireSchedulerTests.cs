using System.Text.Json;
using FluentAssertions;
using Hangfire;
using Hangfire.Common;
using Hangfire.Storage;
using Meshmakers.Octo.Common.DistributionEventHub.Configuration;
using Meshmakers.Octo.Common.DistributionEventHub.Messaging;
using Meshmakers.Octo.Common.DistributionEventHub.Scheduling;
using Meshmakers.Octo.Common.DistributionEventHub.Services;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using Moq;
using Xunit;

namespace Meshmakers.Octo.Common.DistributionEventHub.UnitTests.Scheduling;

/// <summary>AB#11755: the Hangfire scheduler of the command host keeps the jobs and the wire of MassTransit's scheduler.</summary>
[Trait("Category", "Unit")]
public class HangfireSchedulerTests
{
    private const string ScheduleRecurringJson = """
        {
          "correlationId": "6f1e5b4c-8f5b-4c2a-9f43-1f0a5a9b0c11",
          "schedule": {
            "timeZoneId": "Europe/Vienna",
            "startTime": "2026-12-25T10:00:00+01:00",
            "endTime": null,
            "scheduleId": "trigger-1",
            "scheduleGroup": "pipelineTrigger-a",
            "cronExpression": "0 */2 * * * ?",
            "description": "test",
            "misfirePolicy": 1
          },
          "payloadType": [ "urn:message:Test.Messages:Tick" ],
          "destination": "queue:dev-octo::target",
          "payload": { "pipeline": 7 }
        }
        """;

    [Fact]
    public void TheSchedulingMessages_HaveTheNamesOfMassTransitsScheduler()
    {
        MassTransitEnvelopeCodec.Urn(typeof(ScheduleRecurringCommand))
            .Should().Be("urn:message:MassTransit.Scheduling:ScheduleRecurringMessage");
        MassTransitEnvelopeCodec.Urn(typeof(CancelRecurringCommand))
            .Should().Be("urn:message:MassTransit.Scheduling:CancelScheduledRecurringMessage");
        SchedulingNames.ScheduleRecurringExchange("dev")
            .Should().Be("dev-MassTransit.Scheduling:ScheduleRecurringMessage");
        SchedulingNames.CancelRecurringExchange("dev")
            .Should().Be("dev-MassTransit.Scheduling:CancelScheduledRecurringMessage");
    }

    [Fact]
    public void AScheduleRecurringMessageOfMassTransit_IsRead()
    {
        var command = MassTransitEnvelopeCodec.Deserialize(JsonDocument.Parse(ScheduleRecurringJson).RootElement,
            typeof(ScheduleRecurringCommand)).Should().BeOfType<ScheduleRecurringCommand>().Subject;

        command.Schedule.ScheduleId.Should().Be("trigger-1");
        command.Schedule.ScheduleGroup.Should().Be("pipelineTrigger-a");
        command.Schedule.TimeZoneId.Should().Be("Europe/Vienna");
        command.Schedule.CronExpression.Should().Be("0 */2 * * * ?");
        command.Schedule.StartTime.Should().Be(DateTimeOffset.Parse("2026-12-25T10:00:00+01:00"));
        command.PayloadType.Should().Equal("urn:message:Test.Messages:Tick");
        command.Destination.Should().Be("queue:dev-octo::target");
        command.Payload.Should().BeOfType<JsonElement>().Which.GetProperty("pipeline").GetInt32().Should().Be(7);
    }

    [Fact]
    public void TheJobTypes_AreStoredUnderTheNamesOfMassTransitHangfire()
    {
        MassTransitHangfireTypeMap.Install();
        var data = new HangfireRecurringScheduledMessageData { DestinationAddress = "queue:x", Body = "{}" };
        var job = Job.FromExpression<ScheduleJob>(x => x.SendMessage(data, null!));

        var stored = InvocationData.SerializeJob(job);

        stored.Type.Should().Be(
            "MassTransit.HangfireIntegration.ScheduleJob, " + MassTransitHangfireTypeMap.MassTransitAssembly);
        stored.Method.Should().Be("SendMessage");
        JsonSerializer.Deserialize<string[]>(stored.ParameterTypes)![0].Should().Be(
            "MassTransit.HangfireIntegration.HangfireRecurringScheduledMessageData, " +
            MassTransitHangfireTypeMap.MassTransitAssembly);
    }

    [Fact]
    public void AStoredJobOfMassTransit_IsResolvedToTheRebuiltTypes_WhateverItsVersion()
    {
        MassTransitHangfireTypeMap.Install();
        var stored = new InvocationData(
            "MassTransit.HangfireIntegration.ScheduleJob, MassTransit.HangfireIntegration, Version=8.3.1.0, Culture=neutral, PublicKeyToken=null",
            "SendMessage",
            JsonSerializer.Serialize(new[]
            {
                "MassTransit.HangfireIntegration.HangfireRecurringScheduledMessageData, MassTransit.HangfireIntegration, Version=8.3.1.0, Culture=neutral, PublicKeyToken=null",
                typeof(Hangfire.Server.PerformContext).AssemblyQualifiedName
            }),
            JsonSerializer.Serialize(new string?[] { "{\"DestinationAddress\":\"queue:x\",\"Body\":\"{}\"}", null }));

        var job = stored.DeserializeJob();

        job.Type.Should().Be<ScheduleJob>();
        // Hangfire binds by assignability and takes the first overload that fits, in declaration order: like in
        // MassTransit.Hangfire the recurring job runs the overload of the base data type.
        job.Method.GetParameters()[0].ParameterType.Should().Be<HangfireScheduledMessageData>();
        job.Args[0].Should().BeOfType<HangfireScheduledMessageData>()
            .Which.DestinationAddress.Should().Be("queue:x");
    }

    [Fact]
    public void ScheduleRecurring_StoresTheRecurringJobUnderTheKeyOfMassTransit_WithTheScheduleOfTheCommand()
    {
        var (host, manager) = CreateHost();
        var command = (ScheduleRecurringCommand)MassTransitEnvelopeCodec.Deserialize(
            JsonDocument.Parse(ScheduleRecurringJson).RootElement, typeof(ScheduleRecurringCommand))!;

        host.Schedule(command);

        var call = manager.Invocations.Single(i => i.Method.Name == nameof(IRecurringJobManager.AddOrUpdate));
        call.Arguments[0].Should().Be("trigger-1-pipelineTrigger-a");
        call.Arguments[2].Should().Be("0 */2 * * * ?");
        ((RecurringJobOptions)call.Arguments[3]!).TimeZone.Id.Should().Be("Europe/Vienna");
        var job = (Job)call.Arguments[1]!;
        job.Type.Should().Be<ScheduleJob>();
        var data = job.Args[0].Should().BeOfType<HangfireRecurringScheduledMessageData>().Subject;
        data.JobKey.Should().Be("trigger-1-pipelineTrigger-a");
        data.DestinationAddress.Should().Be("queue:dev-octo::target");
        data.StartTime.Should().Be(DateTimeOffset.Parse("2026-12-25T10:00:00+01:00"));
        data.MessageType.Should().Be("urn:message:Test.Messages:Tick");
        data.MessageId.Should().BeNull();
        var envelope = JsonDocument.Parse(data.Body!).RootElement;
        envelope.GetProperty("messageType")[0].GetString().Should().Be("urn:message:Test.Messages:Tick");
        envelope.GetProperty("message").GetProperty("pipeline").GetInt32().Should().Be(7);
        // A complete envelope for Wolverine's interop: an object of headers, the scheduler's endpoint as the source.
        envelope.GetProperty("headers").ValueKind.Should().Be(JsonValueKind.Object);
        envelope.GetProperty("sourceAddress").GetString().Should().Be("rabbitmq://localhost/dev-hangfire");
        data.SourceAddress.Should().Be("rabbitmq://localhost/dev-hangfire");
    }

    [Fact]
    public void CancelRecurring_RemovesTheJobOfTheScheduleIdAndGroup()
    {
        var (host, manager) = CreateHost();

        host.Cancel(new CancelRecurringCommand { ScheduleId = "trigger-1", ScheduleGroup = "pipelineTrigger-a" });

        manager.Verify(m => m.RemoveIfExists("trigger-1-pipelineTrigger-a"), Times.Once);
    }

    [Fact]
    public void CancelRecurring_WithoutAGroup_UsesTheScheduleId()
    {
        var (host, manager) = CreateHost();

        host.Cancel(new CancelRecurringCommand { ScheduleId = "trigger-1" });

        manager.Verify(m => m.RemoveIfExists("trigger-1"), Times.Once);
    }

    [Theory]
    [InlineData("queue:dev-octo::target", "dev-octo::target")]
    [InlineData("exchange:dev-events", "dev-events")]
    [InlineData("queue:dev-octo::target?durable=true&autodelete=false", "dev-octo::target")]
    [InlineData("rabbitmq://localhost/dev-octo::target", "dev-octo::target")]
    [InlineData("rabbitmq://localhost:5673/vh/dev-octo::target?temporary=true", "dev-octo::target")]
    public void TheDestination_NamesTheExchange(string address, string exchange)
    {
        ScheduledMessagePublisher.ExchangeOf(address).Should().Be(exchange);
    }

    [Fact]
    public void ASentMessage_KeepsTheStoredEnvelope_WithANewIdDestinationAndSentTime()
    {
        var data = new HangfireRecurringScheduledMessageData
        {
            DestinationAddress = "queue:dev-x",
            Body = """{"messageType":["urn:message:A:B"],"message":{"v":1},"sentTime":"2020-01-01T00:00:00Z"}"""
        };

        var sent = JsonDocument.Parse(ScheduledMessagePublisher.Rewrite(data, "queue:dev-x", "id-1")).RootElement;

        sent.GetProperty("messageId").GetString().Should().Be("id-1");
        sent.GetProperty("destinationAddress").GetString().Should().Be("queue:dev-x");
        sent.GetProperty("messageType")[0].GetString().Should().Be("urn:message:A:B");
        sent.GetProperty("message").GetProperty("v").GetInt32().Should().Be(1);
        DateTime.Parse(sent.GetProperty("sentTime").GetString()!).Year.Should().BeGreaterThan(2020);
    }

    [Fact]
    public void AMessageStoredWithNullHeadersAndSource_IsSentAsACompleteEnvelope()
    {
        // The stored form of the first build of this release (and the shape of any envelope that leaves them out).
        var data = new HangfireRecurringScheduledMessageData
        {
            DestinationAddress = "queue:dev-x",
            Body = """{"messageType":["urn:message:A:B"],"message":{"v":1},"headers":null,"sourceAddress":null}"""
        };

        var sent = JsonDocument.Parse(ScheduledMessagePublisher.Rewrite(data, "queue:dev-x", "id-1",
            "rabbitmq://broker/dev-hangfire")).RootElement;

        sent.GetProperty("headers").ValueKind.Should().Be(JsonValueKind.Object);
        sent.GetProperty("headers").EnumerateObject().Should().BeEmpty();
        sent.GetProperty("sourceAddress").GetString().Should().Be("rabbitmq://broker/dev-hangfire");
    }

    [Fact]
    public void AMessageWithoutHeadersAndSourceFields_IsSentAsACompleteEnvelope()
    {
        var data = new HangfireRecurringScheduledMessageData
        {
            DestinationAddress = "queue:dev-x", Body = """{"messageType":["urn:message:A:B"],"message":{"v":1}}"""
        };

        var sent = JsonDocument.Parse(ScheduledMessagePublisher.Rewrite(data, "queue:dev-x", "id-1",
            "rabbitmq://broker/dev-hangfire")).RootElement;

        sent.GetProperty("headers").ValueKind.Should().Be(JsonValueKind.Object);
        sent.GetProperty("sourceAddress").GetString().Should().Be("rabbitmq://broker/dev-hangfire");
    }

    [Fact]
    public void AMessageWithHeadersAndSource_KeepsThem()
    {
        var data = new HangfireRecurringScheduledMessageData
        {
            DestinationAddress = "queue:dev-x",
            Body = """{"messageType":["urn:message:A:B"],"message":{"v":1},"headers":{"a":"b"},"sourceAddress":"rabbitmq://old/x"}"""
        };

        var sent = JsonDocument.Parse(ScheduledMessagePublisher.Rewrite(data, "queue:dev-x", "id-1",
            "rabbitmq://broker/dev-hangfire")).RootElement;

        sent.GetProperty("headers").GetProperty("a").GetString().Should().Be("b");
        sent.GetProperty("sourceAddress").GetString().Should().Be("rabbitmq://old/x");
    }

    [Fact]
    public void AStoredSourceAddress_IsUsedWhenTheEnvelopeHasNone()
    {
        var data = new HangfireRecurringScheduledMessageData
        {
            DestinationAddress = "queue:dev-x", SourceAddress = "rabbitmq://stored/dev-hangfire",
            Body = """{"messageType":["urn:message:A:B"],"message":{"v":1},"sourceAddress":null}"""
        };

        var sent = JsonDocument.Parse(ScheduledMessagePublisher.Rewrite(data, "queue:dev-x", "id-1",
            "rabbitmq://broker/dev-hangfire")).RootElement;

        sent.GetProperty("sourceAddress").GetString().Should().Be("rabbitmq://stored/dev-hangfire");
    }

    private static (HangfireSchedulerHost Host, Mock<IRecurringJobManager> Manager) CreateHost()
    {
        var manager = new Mock<IRecurringJobManager>();
        var services = new ServiceCollection();
        services.AddSingleton(manager.Object);
        services.AddSingleton<ITimeZoneResolver, DefaultTimeZoneResolver>();
        var provider = services.BuildServiceProvider();
        var commands = new CommandConsumerHost(Options.Create(new BrokerTransportOptions()),
            new CommandEndpointRegistry(), provider, NullLogger<CommandConsumerHost>.Instance);
        var address = new Mock<IBroadcastServiceAddress>();
        address.SetupGet(a => a.InstancePrefix).Returns("dev");
        var host = new HangfireSchedulerHost(commands, address.Object, Options.Create(new BrokerTransportOptions()),
            provider, NullLogger<HangfireSchedulerHost>.Instance);
        return (host, manager);
    }
}
