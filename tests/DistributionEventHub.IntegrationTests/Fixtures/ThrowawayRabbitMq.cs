using System.Net;
using System.Net.Sockets;
using Testcontainers.RabbitMq;

namespace Meshmakers.Octo.Common.DistributionEventHub.IntegrationTests.Fixtures;

/// <summary>
///     A RabbitMQ container of one single test that breaks it: refused logins, closed connections, a stopped broker.
///     Never the broker of the collection <c>RabbitMQ</c>, which the other tests share.
/// </summary>
public sealed class ThrowawayRabbitMq : IAsyncDisposable
{
    /// <summary>The user whose login the test refuses. The other side of a test connects as <c>guest</c>.</summary>
    public const string VictimUser = "recovery-it-user";

    public const string VictimPassword = "recovery-it-throwaway";

    private readonly RabbitMqContainer _container;

    private ThrowawayRabbitMq(int port)
    {
        Port = port;
        // A fixed host port, chosen free: Docker assigns a new random one when a container is stopped and started.
        _container = new RabbitMqBuilder("rabbitmq:3-management")
            .WithUsername("guest")
            .WithPassword("guest")
            .WithPortBinding(port, 5672)
            .Build();
    }

    public string Host => _container.Hostname;

    public int Port { get; }

    public static async Task<ThrowawayRabbitMq> StartAsync()
    {
        // The chosen port can be taken by another process between the choice and Docker's bind (a test of another
        // lane, an outgoing connection of this machine): that is no failure of the code under test, so the start
        // chooses another port, up to three times.
        for (var attempt = 1;; attempt++)
        {
            var broker = new ThrowawayRabbitMq(GetFreePort());
            try
            {
                await broker._container.StartAsync();
                await broker.ControlAsync("add_user", VictimUser, VictimPassword);
                await broker.ControlAsync("set_permissions", "-p", "/", VictimUser, ".*", ".*", ".*");
                return broker;
            }
            catch (Exception e) when (attempt < 3 && e.ToString().Contains("address already in use", StringComparison.Ordinal))
            {
                await broker.DisposeAsync();
            }
            catch
            {
                await broker.DisposeAsync();
                throw;
            }
        }
    }

    /// <summary>The broker stays reachable but refuses every login of the victim with ACCESS_REFUSED.</summary>
    public async Task RefuseVictimLoginsAsync()
    {
        await ControlAsync("change_password", VictimUser, "another-password");
        await ControlAsync("close_all_connections", "refused login test");
    }

    /// <summary>Closes every connection of the victim at the broker (as a dropped network does); logins stay accepted.</summary>
    public async Task CloseVictimConnectionsAsync()
    {
        var listed = await _container.ExecAsync(["rabbitmqctl", "list_connections", "user", "pid", "--no-table-headers"]);
        foreach (var line in listed.Stdout.Split('\n', StringSplitOptions.RemoveEmptyEntries))
        {
            var columns = line.Split(['\t', ' '], StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries);
            if (columns.Length == 2 && columns[0] == VictimUser)
            {
                await ControlAsync("close_connection", columns[1], "connection lost test");
            }
        }
    }

    public Task AcceptVictimLoginsAsync() => ControlAsync("change_password", VictimUser, VictimPassword);

    public Task StopBrokerAsync() => _container.StopAsync();

    public async Task StartBrokerAsync()
    {
        await _container.StartAsync();
        await ControlAsync("await_startup");
    }

    /// <summary>Number of logins the broker refused so far.</summary>
    public async Task<int> CountRefusedLoginsAsync()
    {
        var (stdout, stderr) = await _container.GetLogsAsync();
        return (stdout + stderr).Split($"login refused: user '{VictimUser}'").Length - 1;
    }

    /// <summary>Number of logins of the victim the broker accepted so far, that is, of connections it opened for it.</summary>
    public async Task<int> CountVictimConnectionsOpenedAsync()
    {
        var (stdout, stderr) = await _container.GetLogsAsync();
        return (stdout + stderr).Split($"user '{VictimUser}' authenticated").Length - 1;
    }

    /// <summary>How often <paramref name="text" /> occurs in the broker's own log so far (e.g. a channel exception).</summary>
    public async Task<int> CountInBrokerLogAsync(string text)
    {
        var (stdout, stderr) = await _container.GetLogsAsync();
        return (stdout + stderr).Split(text).Length - 1;
    }

    /// <summary>Deletes a queue at the broker (also an exclusive one of another connection), as an operator would.</summary>
    public Task DeleteQueueAsync(string queueName) => ControlAsync("delete_queue", queueName);

    /// <summary>One line per queue: name, durable, auto_delete, exclusive and arguments, separated by tabs.</summary>
    public async Task<IReadOnlyList<string>> ListQueueFlagsAsync()
    {
        var result = await _container.ExecAsync(["rabbitmqctl", "list_queues", "name", "durable", "auto_delete",
            "exclusive", "arguments", "--no-table-headers"]);
        return result.Stdout.Split('\n', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries);
    }

    /// <summary>Name, ready messages and consumers of every queue, to explain a failed assertion.</summary>
    public async Task<string> ListQueuesAsync()
    {
        var result = await _container.ExecAsync(["rabbitmqctl", "list_queues", "name", "messages", "consumers"]);
        return result.Stdout.Replace("\n", " | ");
    }

    public ValueTask DisposeAsync() => _container.DisposeAsync();

    private async Task ControlAsync(params string[] arguments)
    {
        var result = await _container.ExecAsync(["rabbitmqctl", .. arguments]);
        if (result.ExitCode != 0)
        {
            throw new InvalidOperationException(
                $"'rabbitmqctl {arguments[0]}' failed in the broker container (exit {result.ExitCode}): {result.Stderr}");
        }
    }

    private static int GetFreePort()
    {
        // Docker binds the port on every address: the port is chosen the same way.
        using var listener = new TcpListener(IPAddress.Any, 0);
        listener.Start();
        return ((IPEndPoint)listener.LocalEndpoint).Port;
    }
}
