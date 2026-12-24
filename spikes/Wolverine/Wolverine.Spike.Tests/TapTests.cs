using System.Text;
using FluentAssertions;
using Meshmakers.Octo.Common.DistributionEventHub.Services;
using Meshmakers.Octo.Services.Contracts.DistributionEventHub.Commands;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using Wolverine;
using Wolverine.RabbitMQ;
using Xunit;

namespace WolverineSpike;

/// <summary>Envelope taps: raw consumers record what MassTransit and Wolverine put on the wire.</summary>
[Trait("Category", "Spike")]
public class TapTests
{
    private const string CommandName = "octo::bot::import-ck";

    private static string Dump(BasicDeliverEventArgs ea)
    {
        var p = ea.BasicProperties;
        var sb = new StringBuilder();
        sb.AppendLine($"exchange={ea.Exchange} routingKey={ea.RoutingKey} contentType={p.ContentType} correlationId={p.CorrelationId} messageId={p.MessageId} replyTo={p.ReplyTo} type={p.Type} deliveryMode={p.DeliveryMode}");
        if (p.Headers != null)
            foreach (var h in p.Headers)
                sb.AppendLine($"  header {h.Key}={(h.Value is byte[] b ? Encoding.UTF8.GetString(b) : h.Value)}");
        sb.AppendLine(Encoding.UTF8.GetString(ea.Body.ToArray()));
        return sb.ToString();
    }

    private static async Task<(IConnection, IChannel)> OpenAsync()
    {
        var c = await Broker.ConnectAsync();
        return (c, await c.CreateChannelAsync());
    }

    private static async Task<BasicDeliverEventArgs> TakeOneAsync(IChannel ch, string queue, TimeSpan timeout)
    {
        var tcs = new TaskCompletionSource<BasicDeliverEventArgs>();
        var cons = new AsyncEventingBasicConsumer(ch);
        cons.ReceivedAsync += (_, ea) => { tcs.TrySetResult(ea); return Task.CompletedTask; };
        await ch.BasicConsumeAsync(queue, true, cons);
        var done = await Task.WhenAny(tcs.Task, Task.Delay(timeout));
        if (done != tcs.Task) throw new TimeoutException("nothing on " + queue);
        return tcs.Task.Result;
    }

    private static string Out(string name, string text)
    {
        var dir = "/private/tmp/claude-501/s/566877460455/scratchpad/spike-logs";
        Directory.CreateDirectory(dir);
        File.WriteAllText(Path.Combine(dir, name + ".txt"), text);
        return text;
    }

    [Fact]
    public async Task Tap_all_envelopes()
    {
        var prefix = Broker.NewPrefix();
        var queue = $"{prefix}-{CommandName}";
        var sendExchange = $"{queue}::send";
        await RawTopology.ExchangeAsync(sendExchange, "fanout", true, false);
        await RawTopology.QueueBoundAsync(queue, true, true, sendExchange);

        // 1) real MassTransit request captured by a raw consumer
        var mt = await MtNode.StartAsync(prefix, "MtClient", _ => { }, _ => { });
        var (conn, ch) = await OpenAsync();
        string requestDump;
        string requestBody;
        BasicDeliverEventArgs req;
        try
        {
            var hub = mt.GetRequiredService<IDistributionEventHubService>();
            var sendTask = hub.GetCommandResponseAsync<ImportCkCommandRequest, SpikeEchoResponse>(CommandName,
                new ImportCkCommandRequest("t1", "key-tap"),
                new CommandSendOptions { Mandatory = true, Timeout = TimeSpan.FromSeconds(3) });
            req = await TakeOneAsync(ch, queue, TimeSpan.FromSeconds(10));
            requestDump = Dump(req);
            requestBody = Encoding.UTF8.GetString(req.Body.ToArray());
            try { await sendTask; } catch { /* timeout expected */ }
        }
        finally { await MtNode.StopAsync(mt); }
        Out("TAP1_real_MT_request", requestDump);

        // 2) replay with own reply queue into a Wolverine handler, tap the reply
        var replyQ1 = "tapreply-w-" + Guid.NewGuid().ToString("N")[..8];
        await ch.QueueDeclareAsync(replyQ1, false, false, true);
        var rewritten = System.Text.RegularExpressions.Regex.Replace(requestBody,
            "\"responseAddress\"\\s*:\\s*\"[^\"]*\"", $"\"responseAddress\":\"rabbitmq://localhost/{replyQ1}\"");
        var wq = $"{prefix}-w-{CommandName}";
        await RawTopology.QueueBoundAsync(wq, true, true, "amq.fanout");
        var log = new TestLog();
        using var wolverine = await Host.CreateDefaultBuilder().UseWolverine(opts =>
        {
            opts.Discovery.DisableConventionalDiscovery();
            opts.Discovery.IncludeType<WolverineImportCkHandler>();
            opts.Capture(log);
            opts.UseRabbitMq(f => { f.HostName = Broker.Host; f.Port = Broker.Port; f.UserName = Broker.User; f.Password = Broker.Password; });
            opts.ListenToRabbitQueue(wq).UseMassTransitInterop(i => i.UseSystemTextJsonForSerialization())
                .DefaultIncomingMessage<ImportCkCommandRequest>();
        }).StartAsync();
        await Task.Delay(1000);
        var props = new BasicProperties { ContentType = req.BasicProperties.ContentType, DeliveryMode = DeliveryModes.Persistent };
        await ch.BasicPublishAsync("", wq, false, props, Encoding.UTF8.GetBytes(rewritten));
        string wReply;
        try { wReply = Dump(await TakeOneAsync(ch, replyQ1, TimeSpan.FromSeconds(10))); }
        catch (Exception e) { wReply = "NO REPLY: " + e.Message + "\n" + log.Dump(30); }
        Out("TAP2_Wolverine_reply", wReply);
        await wolverine.StopAsync();

        // 3) replay into a real MassTransit consumer, tap its reply
        var replyQ2 = "tapreply-m-" + Guid.NewGuid().ToString("N")[..8];
        await ch.ExchangeDeclareAsync(replyQ2, "fanout", false, true);
        await ch.QueueDeclareAsync(replyQ2, false, false, true);
        await ch.QueueBindAsync(replyQ2, replyQ2, "");
        var rewritten2 = System.Text.RegularExpressions.Regex.Replace(requestBody,
            "\"responseAddress\"\\s*:\\s*\"[^\"]*\"", $"\"responseAddress\":\"rabbitmq://localhost/{replyQ2}\"");
        var mt2 = await MtNode.StartAsync(prefix, "MtConsumer", _ => { },
            c => c.AddCommandConsumer<MtImportCkConsumer, ImportCkCommandRequest>(CommandName, new CommandConsumerOptions()));
        string mReply;
        try
        {
            await ch.BasicPublishAsync(sendExchange, "", false, props, Encoding.UTF8.GetBytes(rewritten2));
            mReply = Dump(await TakeOneAsync(ch, replyQ2, TimeSpan.FromSeconds(10)));
        }
        catch (Exception e) { mReply = "NO REPLY: " + e.Message; }
        finally { await MtNode.StopAsync(mt2); }
        Out("TAP3_MassTransit_reply", mReply);
        await ch.DisposeAsync(); await conn.DisposeAsync();
        true.Should().BeTrue();
    }
}
