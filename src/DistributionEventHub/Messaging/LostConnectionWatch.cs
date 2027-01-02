namespace Meshmakers.Octo.Common.DistributionEventHub.Messaging;

/// <summary>
///     Decides when the supervisor replaces the event host because its listening connection stays dead although the broker
///     can be reached.
///     <para>
///         Why it is needed: the RabbitMQ client starts a recovery only when none is running, and its recovery includes
///         Wolverine's rebuild of all listeners. A connection that is lost again before that rebuild is through is
///         therefore never recovered, and nothing reports it (RabbitMQ.Client 7.2.2,
///         <c>AutorecoveringConnection.HandleConnectionShutdownAsync</c>).
///     </para>
///     <para>
///         It looks at the connection, never at the listeners: while a rebuild is only slow, the connection is alive.
///     </para>
/// </summary>
internal sealed class LostConnectionWatch
{
    /// <summary>
    ///     In how many rounds in a row the connection must be dead. Together with <see cref="Limit" />: a single late round
    ///     must not join two separate losses, and short rounds must not shorten the limit.
    /// </summary>
    internal const int Rounds = 3;

    /// <summary>
    ///     How long the connection must be dead, from the first round that saw it. The client waits 5 s before every attempt
    ///     and reports the connection as alive before the listeners are rebuilt, so a normal recovery takes 5 to 6 s, and one
    ///     whose first attempt failed 10 to 12 s. At the default pause of 5 s the fourth round acts, 15 to 20 s after the
    ///     loss. Acting too early does no harm beyond one more reconnect: a dead connection has no consumer and can
    ///     acknowledge nothing.
    /// </summary>
    internal static readonly TimeSpan Limit = TimeSpan.FromSeconds(15);

    /// <summary>
    ///     The least time between two replacements. It doubles up to <see cref="MaximumPause" /> while the connection keeps
    ///     dying, so an unstable broker does not cause one replacement after the other. The maximum is short because no
    ///     queue has a consumer during the wait.
    /// </summary>
    internal static readonly TimeSpan InitialPause = TimeSpan.FromMinutes(1);

    internal static readonly TimeSpan MaximumPause = TimeSpan.FromMinutes(5);

    private int _rounds;
    private TimeSpan _deadSince;
    private TimeSpan _pause = InitialPause;
    private TimeSpan? _nextReplacement;

    /// <summary>The broker was not reached in this round: the streak of dead rounds ends.</summary>
    public void Reset() => _rounds = 0;

    /// <summary>One round that reached the broker. True: replace the event host now.</summary>
    /// <param name="dead">The listening connection is reported as lost.</param>
    /// <param name="now">The time of a clock that never goes back.</param>
    public bool Observe(bool dead, TimeSpan now)
    {
        if (!dead)
        {
            _rounds = 0;
            return false;
        }

        if (++_rounds == 1)
        {
            _deadSince = now;
        }

        if (_rounds < Rounds || now - _deadSince < Limit || now < _nextReplacement)
        {
            return false;
        }

        if (now - _nextReplacement >= MaximumPause)
        {
            // The last replacement held for a while: this is a new incident.
            _pause = InitialPause;
        }

        _rounds = 0;
        _nextReplacement = now + _pause;
        _pause = TimeSpan.FromTicks(Math.Min(_pause.Ticks * 2, MaximumPause.Ticks));
        return true;
    }
}
