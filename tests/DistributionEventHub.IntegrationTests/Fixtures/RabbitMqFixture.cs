using Testcontainers.RabbitMq;
using Xunit;

namespace Meshmakers.Octo.Common.DistributionEventHub.IntegrationTests.Fixtures;

public class RabbitMqFixture : IAsyncLifetime
{
    private readonly RabbitMqContainer _container;

    public string Host => _container.Hostname;
    public int Port => _container.GetMappedPublicPort(5672);
    /// <summary>
    ///     The user the tests connect as. <c>guest</c> (full permissions, like the core services' <c>octo-mq-user</c>) unless
    ///     the environment variable <c>OCTO_DEH_IT_AS_ADAPTER</c> is <c>1</c>: then the whole suite runs as the restricted
    ///     adapter user (AB#7338) — every test that uses no <c>octo::method::</c> name must still pass.
    /// </summary>
    public string Username => RunAsAdapter ? AdapterUsername : "guest";

    public string Password => RunAsAdapter ? AdapterPassword : "guest";

    /// <summary>A user with full permissions (the core services' broker user), whatever <see cref="Username" /> is.</summary>
    public string CoreUsername => "guest";

    public string CorePassword => "guest";

    /// <summary>The restricted adapter user (permissions of <see cref="RestrictedAdapterUser" />).</summary>
    public string AdapterUsername => RestrictedAdapterUser.Name;

    public string AdapterPassword => "adapter-it-throwaway";

    private static bool RunAsAdapter => Environment.GetEnvironmentVariable("OCTO_DEH_IT_AS_ADAPTER") == "1";

    public RabbitMqFixture()
    {
        _container = new RabbitMqBuilder("rabbitmq:3-management")
            .WithUsername("guest")
            .WithPassword("guest")
            .Build();
    }

    /// <summary>The broker's own log (stdout and stderr of the container), e.g. to count channel exceptions.</summary>
    public async Task<string> GetBrokerLogAsync()
    {
        var (stdout, stderr) = await _container.GetLogsAsync();
        return stdout + stderr;
    }

    /// <summary>
    ///     The exchanges, queues and bindings of the broker whose name starts with <paramref name="prefix" /> (a binding:
    ///     its source or destination does), one line each with every flag and argument, sorted. The lines name the
    ///     prefix as given: normalise it to compare two prefixes.
    /// </summary>
    public async Task<IReadOnlyList<string>> DumpTopologyAsync(string prefix)
    {
        var lines = new List<string>();
        foreach (var row in await ListAsync("list_exchanges", "name", "type", "durable", "auto_delete", "internal", "arguments"))
        {
            if (Text(row, "name").StartsWith(prefix, StringComparison.Ordinal))
            {
                lines.Add($"exchange {Text(row, "name")} type={Text(row, "type")} durable={Text(row, "durable")} " +
                          $"auto_delete={Text(row, "auto_delete")} internal={Text(row, "internal")} args={Text(row, "arguments")}");
            }
        }

        foreach (var row in await ListAsync("list_queues", "name", "durable", "auto_delete", "exclusive", "arguments"))
        {
            if (Text(row, "name").StartsWith(prefix, StringComparison.Ordinal))
            {
                lines.Add($"queue {Text(row, "name")} durable={Text(row, "durable")} auto_delete={Text(row, "auto_delete")} " +
                          $"exclusive={Text(row, "exclusive")} args={Text(row, "arguments")}");
            }
        }

        foreach (var row in await ListAsync("list_bindings", "source_name", "destination_name", "destination_kind",
                     "routing_key", "arguments"))
        {
            if (Text(row, "source_name").StartsWith(prefix, StringComparison.Ordinal) ||
                Text(row, "destination_name").StartsWith(prefix, StringComparison.Ordinal))
            {
                lines.Add($"binding {Text(row, "source_name")} -> {Text(row, "destination_kind")} " +
                          $"{Text(row, "destination_name")} key='{Text(row, "routing_key")}' args={Text(row, "arguments")}");
            }
        }

        lines.Sort(StringComparer.Ordinal);
        return lines;
    }

    /// <summary>The messages in <paramref name="queueName" /> (ready and unacknowledged), or null when it does not exist.</summary>
    public async Task<long?> CountMessagesAsync(string queueName)
    {
        foreach (var row in await ListAsync("list_queues", "name", "messages"))
        {
            if (Text(row, "name") == queueName)
            {
                return long.Parse(Text(row, "messages"), System.Globalization.CultureInfo.InvariantCulture);
            }
        }

        return null;
    }

    private async Task<IReadOnlyList<System.Text.Json.JsonElement>> ListAsync(string command, params string[] columns)
    {
        var result = await _container.ExecAsync(["rabbitmqctl", command, "--formatter", "json", .. columns]);
        var start = result.Stdout.IndexOf('[');
        if (result.ExitCode != 0 || start < 0)
        {
            throw new InvalidOperationException($"'rabbitmqctl {command}' failed ({result.ExitCode}): {result.Stderr}");
        }

        return System.Text.Json.JsonDocument.Parse(result.Stdout[start..]).RootElement.EnumerateArray()
            .Select(e => e.Clone()).ToList();
    }

    private static string Text(System.Text.Json.JsonElement row, string name) =>
        row.TryGetProperty(name, out var value)
            ? value.ValueKind == System.Text.Json.JsonValueKind.String ? value.GetString()! : value.GetRawText()
            : string.Empty;

    public async ValueTask InitializeAsync()
    {
        await _container.StartAsync();
        await RestrictedAdapterUser.CreateAsync(_container, AdapterPassword);
    }

    public async ValueTask DisposeAsync()
    {
        await _container.DisposeAsync();
    }
}

[CollectionDefinition("RabbitMQ")]
public class RabbitMqCollection : ICollectionFixture<RabbitMqFixture>
{
}
