namespace Meshmakers.Octo.Common.DistributionEventHub.Configuration;

/// <summary>
///     Where and how the library connects to the message broker (AB#11755). Owned by the hub; it replaces
///     <c>MassTransit.RabbitMqTransportOptions</c> as the options type of every connection the library opens. The values
///     come from <see cref="Options.DistributionEventHubOptions" /> (<c>BrokerHost</c>, <c>BrokerPort</c>,
///     <c>BrokerUser</c>, <c>BrokerPassword</c>), exactly where they came from before, so existing appsettings and helm
///     values keep working; <see cref="VHost" /> and <see cref="UseSsl" /> keep the defaults of the former type.
/// </summary>
internal sealed class BrokerTransportOptions
{
    /// <summary>Broker host name.</summary>
    public string Host { get; set; } = "localhost";

    /// <summary>Broker port.</summary>
    public ushort Port { get; set; } = 5672;

    /// <summary>Virtual host; an empty value means <c>/</c>.</summary>
    public string VHost { get; set; } = "/";

    /// <summary>Broker user; null or blank keeps the client default (<c>guest</c>).</summary>
    public string? User { get; set; }

    /// <summary>Broker password; null or blank keeps the client default (<c>guest</c>).</summary>
    public string? Pass { get; set; }

    /// <summary>Connect with TLS.</summary>
    public bool UseSsl { get; set; }

    /// <summary>
    ///     Pause between two rounds of the event host's supervisor while all is well (default 5 s, the
    ///     <c>WolverineMessagingHost.InitialPause</c>). Not read from configuration; tests shorten it to run many rounds.
    /// </summary>
    public TimeSpan SupervisorPause { get; set; } = TimeSpan.FromSeconds(5);
}
