using FluentAssertions;
using Meshmakers.Octo.Common.DistributionEventHub.Messaging;
using Xunit;

namespace Meshmakers.Octo.Common.DistributionEventHub.UnitTests.Messaging;

public class ListenerSpecMergeTests
{
    [Fact]
    public async Task Merge_TwoConsumersOfOneMessageType_BothHandlersRunInOrder()
    {
        var calls = new List<string>();
        var first = Spec(typeof(string), (_, _) => { calls.Add("a"); return Task.CompletedTask; });
        var second = Spec(typeof(string), (_, _) => { calls.Add("b"); return Task.CompletedTask; });

        var merged = first.Merge(second);

        merged.AllHandlers.Should().HaveCount(1);
        await merged.Handler("x", CancellationToken.None);
        calls.Should().Equal("a", "b");
    }

    [Fact]
    public async Task Merge_DifferentMessageTypes_KeepsBothHandlers()
    {
        var first = Spec(typeof(string), (_, _) => Task.CompletedTask);
        var second = Spec(typeof(int), (_, _) => Task.CompletedTask);

        var merged = first.Merge(second);

        merged.AllHandlers.Select(h => h.MessageType).Should().BeEquivalentTo(new[] { typeof(string), typeof(int) });
        await Task.CompletedTask;
    }

    [Fact]
    public async Task Merge_FirstHandlerThrows_SecondStillRunsAndTheMessageFails()
    {
        var ran = false;
        var first = Spec(typeof(string), (_, _) => throw new InvalidOperationException("boom"));
        var second = Spec(typeof(string), (_, _) => { ran = true; return Task.CompletedTask; });

        var merged = first.Merge(second);

        await FluentActions.Awaiting(() => merged.Handler("x", CancellationToken.None))
            .Should().ThrowAsync<InvalidOperationException>();
        ran.Should().BeTrue();
    }

    private static ListenerSpec Spec(Type type, Func<object, CancellationToken, Task> handler) =>
        new() { QueueName = "q", MessageType = type, Handler = handler };
}
