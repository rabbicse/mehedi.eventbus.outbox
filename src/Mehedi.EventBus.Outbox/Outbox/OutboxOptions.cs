using System.ComponentModel.DataAnnotations;

namespace Mehedi.EventBus.Outbox;

/// <summary>Settings of the outbox relay and the cleanup of old rows.</summary>
public sealed class OutboxOptions
{
    /// <summary>Runs the relay. Turn it off in tests that have no broker.</summary>
    public bool RelayEnabled { get; set; } = true;

    /// <summary>Messages claimed per round.</summary>
    [Range(1, 1000)]
    public int BatchSize { get; set; } = 50;

    /// <summary>How long the relay sleeps when there was nothing to publish.</summary>
    public TimeSpan PollInterval { get; set; } = TimeSpan.FromMilliseconds(500);

    /// <summary>How long a claimed message stays locked. Must exceed the time to publish a batch.</summary>
    public TimeSpan LeaseDuration { get; set; } = TimeSpan.FromSeconds(30);

    /// <summary>Failed attempts after which a message is dead-lettered in the table.</summary>
    [Range(1, 1000)]
    public int MaxAttempts { get; set; } = 10;

    /// <summary>Backoff after the first failure; it doubles each attempt up to <see cref="MaxBackoff"/>.</summary>
    public TimeSpan InitialBackoff { get; set; } = TimeSpan.FromSeconds(2);

    public TimeSpan MaxBackoff { get; set; } = TimeSpan.FromMinutes(2);

    /// <summary>Published outbox rows older than this are deleted. Null keeps them forever.</summary>
    public TimeSpan? PublishedRetention { get; set; } = TimeSpan.FromDays(7);

    /// <summary>
    /// Inbox rows older than this are deleted. Keep it longer than any redelivery can take (consumer lag plus a restore
    /// from backup); a redelivery after that would be handled twice. Null keeps them forever.
    /// </summary>
    public TimeSpan? InboxRetention { get; set; } = TimeSpan.FromDays(30);

    /// <summary>How often old rows are cleaned up.</summary>
    public TimeSpan CleanupInterval { get; set; } = TimeSpan.FromHours(1);

    /// <summary>How often the backlog is measured for the gauges, while something listens to them.</summary>
    public TimeSpan MetricsInterval { get; set; } = TimeSpan.FromSeconds(15);
}
