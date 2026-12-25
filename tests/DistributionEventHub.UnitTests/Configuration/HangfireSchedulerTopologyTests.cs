using FluentAssertions;
using Meshmakers.Octo.Common.DistributionEventHub.Configuration;
using Meshmakers.Octo.Common.DistributionEventHub.Configuration.Options;
using Meshmakers.Octo.Common.DistributionEventHub.Scheduling;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;
using Xunit;

namespace Meshmakers.Octo.Common.DistributionEventHub.UnitTests.Configuration;

/// <summary>
///     AB#5867: the Hangfire scheduler endpoint must be instance-scoped.
/// </summary>
[Trait("Category", "Unit")]
public class HangfireSchedulerTopologyTests
{
    [Fact]
    public void AddHangfireMessageScheduler_UsesAnInstancePrefixedSchedulerQueue()
    {
        var provider = BuildProvider("dev", setPrefixInCode: null);

        provider.GetRequiredService<IOptions<HangfireSchedulerEndpointOptions>>().Value.QueueName
            .Should().Be("dev-hangfire");
    }

    [Fact]
    public void AddHangfireMessageScheduler_PrefixSetInCodeAfterTheCall_IsStillApplied()
    {
        // config.InstancePrefix "takes precedence" and may be assigned after AddHangfireMessageScheduler;
        // the queue name must follow the final value, not the one at call time.
        var provider = BuildProvider("fromOptions", setPrefixInCode: "Main");

        provider.GetRequiredService<IOptions<HangfireSchedulerEndpointOptions>>().Value.QueueName
            .Should().Be("main-hangfire");
    }

    [Fact]
    public void AddHangfireMessageScheduler_RunsTheSchedulerOnTheCommandHost_OnTheInstanceQueue()
    {
        // AB#11755: no MassTransit endpoint any more; the queue is an endpoint of the command consumer host.
        using var provider = BuildProvider("dev", setPrefixInCode: null);

        var host = provider.GetServices<ISchedulerHost>().Should().ContainSingle().Subject
            .Should().BeOfType<HangfireSchedulerHost>().Subject;
        var spec = host.Spec("dev");

        spec.QueueName.Should().Be("dev-hangfire");
        spec.Durable.Should().BeTrue();
        spec.AutoDelete.Should().BeFalse();
        spec.Exclusive.Should().BeFalse();
        new[] { spec.MessageType }.Concat(spec.AdditionalMessageTypes).Should()
            .BeEquivalentTo([typeof(ScheduleRecurringCommand), typeof(CancelRecurringCommand)]);
        spec.Bindings.Select(b => b.ExchangeName).Should().BeEquivalentTo(
            "dev-MassTransit.Scheduling:ScheduleRecurringMessage",
            "dev-MassTransit.Scheduling:CancelScheduledRecurringMessage");
    }

    [Fact]
    public void SchedulingSourceExchanges_AreTheSixOfMassTransitsScheduler_WithThePrefix()
    {
        SchedulingNames.AllSourceExchanges("dev").Should().BeEquivalentTo(
            "dev-MassTransit.Scheduling:ScheduleMessage",
            "dev-MassTransit.Scheduling:ScheduleRecurringMessage",
            "dev-MassTransit.Scheduling:CancelScheduledMessage",
            "dev-MassTransit.Scheduling:CancelScheduledRecurringMessage",
            "dev-MassTransit.Scheduling:PauseScheduledRecurringMessage",
            "dev-MassTransit.Scheduling:ResumeScheduledRecurringMessage");
    }

    [Fact]
    public void GetQueueName_NeverReturnsTheSharedLegacyName()
    {
        HangfireSchedulerTopology.GetQueueName("main").Should().Be("main-hangfire");
        HangfireSchedulerTopology.GetQueueName("dev").Should().Be("dev-hangfire");
        HangfireSchedulerTopology.GetQueueName("dev").Should().NotBe(HangfireSchedulerTopology.LegacyQueueName);
    }

    private static ServiceProvider BuildProvider(string optionsPrefix, string? setPrefixInCode) =>
        BuildServices(optionsPrefix, setPrefixInCode).BuildServiceProvider();

    private static ServiceCollection BuildServices(string optionsPrefix, string? setPrefixInCode)
    {
        var services = new ServiceCollection();
        services.AddLogging();
        services.Configure<DistributionEventHubOptions>(o =>
        {
            o.InstancePrefix = optionsPrefix;
            o.BrokerHost = "localhost";
        });

        services.AddDistributionEventHub(config =>
        {
            config.UniqueServiceAddress = "BotService";
            config.AddHangfireMessageScheduler();
            if (setPrefixInCode is not null)
            {
                config.InstancePrefix = setPrefixInCode;
            }
        });

        return services;
    }
}
