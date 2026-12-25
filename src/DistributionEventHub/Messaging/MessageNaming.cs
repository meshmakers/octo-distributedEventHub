using System.Collections.Concurrent;
using System.Reflection;

namespace Meshmakers.Octo.Common.DistributionEventHub.Messaging;

/// <summary>
///     Names of the exchanges and URNs that old (MassTransit) and new (Wolverine) instances share on one broker.
///     They derive from the CLR namespace and type name and must never change: a renamed name is a new wire.
/// </summary>
internal static class MessageNaming
{
    private static readonly ConcurrentDictionary<Type, string> EntityNames = new();

    /// <summary>The name of a message type as the exchange and URN carry it: <c>Namespace:Type</c> (nested: <c>Outer+Inner</c>).</summary>
    internal static string GetEntityName(Type messageType)
    {
        return EntityNames.GetOrAdd(messageType, static type =>
        {
            if (type.IsGenericType)
            {
                throw new NotSupportedException(
                    $"The generic message type {type} is not supported on the event endpoints; use a plain message type.");
            }

            if (type.GetCustomAttribute<MessageUrnAttribute>() is { } urn)
            {
                return urn.EntityName;
            }

            var name = type.Name;
            for (var outer = type.DeclaringType; outer != null; outer = outer.DeclaringType)
            {
                name = outer.Name + "+" + name;
            }

            return string.IsNullOrEmpty(type.Namespace) ? name : type.Namespace + ":" + name;
        });
    }

    /// <summary>
    ///     The name a message type carries inside a URN. Unlike <see cref="GetEntityName" /> it accepts closed generic
    ///     types, because command responses are generic (<c>EnumCommandResponse&lt;T&gt;</c>) and travel only as
    ///     a payload with a URN, never as an exchange. MassTransit 8.5.12 writes them as
    ///     <c>Namespace:Name[[ArgNamespace:ArgName],[ArgNamespace:ArgName]]</c>; old instances on the same broker match on exactly that.
    /// </summary>
    internal static string GetUrnEntityName(Type messageType)
    {
        if (!messageType.IsGenericType)
        {
            return GetEntityName(messageType);
        }

        var definition = messageType.GetGenericTypeDefinition();
        var name = definition.Name;
        var tick = name.IndexOf('`');
        if (tick >= 0)
        {
            name = name[..tick];
        }

        for (var outer = definition.DeclaringType; outer != null; outer = outer.DeclaringType)
        {
            name = outer.Name + "+" + name;
        }

        var arguments = string.Join("],[", messageType.GetGenericArguments().Select(GetUrnEntityName));
        var fullName = string.IsNullOrEmpty(definition.Namespace) ? name : definition.Namespace + ":" + name;
        return fullName + "[[" + arguments + "]]";
    }

    /// <summary>The fanout exchange of a message type, with the instance prefix.</summary>
    internal static string GetMessageExchangeName(string instancePrefix, Type messageType)
    {
        return CacheCommon.ApplyInstancePrefix(instancePrefix, GetEntityName(messageType));
    }

    /// <summary>The dead-letter queue (and exchange) of a receive endpoint, as MassTransit names it.</summary>
    internal static string GetErrorQueueName(string queueName)
    {
        return queueName + "_error";
    }
}


/// <summary>
///     Gives a message type of this library the entity name (<c>Namespace:Type</c>) of a type of another library that
///     travels on the same wire, so that the exchange and the URN stay what MassTransit 8.5.12 wrote (the scheduling
///     messages of <c>MassTransit.Scheduling</c>).
/// </summary>
[AttributeUsage(AttributeTargets.Class | AttributeTargets.Interface)]
internal sealed class MessageUrnAttribute(string entityName) : Attribute
{
    public string EntityName { get; } = entityName;
}
