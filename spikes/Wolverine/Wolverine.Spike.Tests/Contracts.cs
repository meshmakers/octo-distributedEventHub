// Copies of real OctoMesh wire contracts (octo-common-services, Contracts/DistributionEventHub), same namespaces,
// so the MassTransit message URN (namespace + type name) is identical to production.
namespace Meshmakers.Octo.Services.Contracts.DistributionEventHub.Messages
{
    public record EventBase(Guid CorrelationId, DateTime Timestamp);

    public record PosCreateTenant(string TenantId, Guid CorrelationId, DateTime Timestamp)
        : EventBase(CorrelationId, Timestamp);
}

namespace Meshmakers.Octo.Services.Contracts.DistributionEventHub.Commands
{
    public abstract record CommandBaseRequest
    {
        protected CommandBaseRequest(string tenantId) => TenantId = tenantId;
        public string TenantId { get; }
    }

    public record ImportCkCommandRequest : CommandBaseRequest
    {
        public ImportCkCommandRequest(string tenantId, string cacheFileKey) : base(tenantId) =>
            CacheFileKey = cacheFileKey;

        public string CacheFileKey { get; }
    }

    public record GenericCommandResponse;

    // spike-only response with a payload so the round trip is visible
    public record SpikeEchoResponse(string Echo);

    // spike-only: handler fails a number of times (retry intervals 1/5/15 s)
    public record SpikeFlakyCommand(string Key, int FailTimes);

    // spike-only recurring message (stands for PipelineTriggerSchedule / NotificationScheduleTick)
    public record SpikeScheduleTick(string ScheduleId, string Group);
}
