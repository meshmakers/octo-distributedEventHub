using System.Diagnostics.Metrics;
using System.Text.RegularExpressions;

namespace Meshmakers.Octo.Common.DistributionEventHub.Services;

/// <summary>
///     Metrics of receive endpoints that gave up and of their recovery, per endpoint. A process exports them only when its
///     meter provider registers <see cref="MeterName" />.
/// </summary>
internal sealed partial class EndpointRecoveryMetrics : IDisposable
{
    public const string MeterName = "Meshmakers.Octo.DistributionEventHub";

    private readonly Lock _lock = new();
    private readonly Dictionary<string, int> _faultedNow = new(StringComparer.Ordinal);
    private readonly Meter _meter = new(MeterName);
    private readonly Counter<long> _faults;
    private readonly Counter<long> _recoveries;

    public EndpointRecoveryMetrics()
    {
        _meter.CreateObservableGauge("octo.eventhub.endpoint.faulted", Observe,
            description: "Receive endpoints that gave up and do not receive messages");
        _faults = _meter.CreateCounter<long>("octo.eventhub.endpoint.faults",
            description: "Receive endpoints that gave up");
        _recoveries = _meter.CreateCounter<long>("octo.eventhub.endpoint.recoveries",
            description: "Receive endpoints that receive again after they gave up");
    }

    public void Faulted(string endpointName)
    {
        Change(endpointName, 1);
        _faults.Add(1, Tag(endpointName));
    }

    public void Recovered(string endpointName)
    {
        Change(endpointName, -1);
        _recoveries.Add(1, Tag(endpointName));
    }

    /// <summary>Removed on purpose or the bus stops: not faulted any more, but not recovered either.</summary>
    public void Removed(string endpointName) => Change(endpointName, -1);

    public void Dispose() => _meter.Dispose();

    /// <summary>The queue name of an endpoint address, for logs and the health result.</summary>
    internal static string GetEndpointName(Uri inputAddress) =>
        Uri.UnescapeDataString(inputAddress.AbsolutePath[(inputAddress.AbsolutePath.LastIndexOf('/') + 1)..]);

    /// <summary>
    ///     The name as a metric label: the random part of temporary queues is cut out, otherwise every process start would
    ///     create new series.
    /// </summary>
    internal static string GetMetricName(string endpointName) =>
        BusEndpoint().IsMatch(endpointName) ? "bus" : RandomId().Replace(endpointName, "*");

    private static KeyValuePair<string, object?> Tag(string endpointName) => new("endpoint", GetMetricName(endpointName));

    private void Change(string endpointName, int difference)
    {
        var name = GetMetricName(endpointName);
        lock (_lock)
        {
            // Stays at 0 afterwards, so that a check on the gauge sees the recovery instead of a missing series.
            _faultedNow[name] = _faultedNow.GetValueOrDefault(name) + difference;
        }
    }

    private List<Measurement<int>> Observe()
    {
        lock (_lock)
        {
            return _faultedNow.Select(e => new Measurement<int>(e.Value, new KeyValuePair<string, object?>("endpoint", e.Key)))
                .ToList();
        }
    }

    [GeneratedRegex("_bus_[a-z0-9]+$", RegexOptions.IgnoreCase)]
    private static partial Regex BusEndpoint();

    [GeneratedRegex("[0-9a-f]{8}-?[0-9a-f]{4}-?[0-9a-f]{4}-?[0-9a-f]{4}-?[0-9a-f]{12}", RegexOptions.IgnoreCase)]
    private static partial Regex RandomId();
}
