namespace Mehedi.EventBus.Outbox;

/// <summary>
/// An event waiting to be delivered. It is written in the same database transaction as the change that caused it, and
/// the relay sends it afterwards, so an event is published if, and only if, the change committed.
/// </summary>
public sealed class OutboxMessage
{
    public const int MaxNameLength = 200;
    public const int MaxErrorLength = 2000;
    public const int MaxTraceParentLength = 55;
    public const int MaxTraceStateLength = 512;

    /// <summary>The event id.</summary>
    public Guid Id { get; set; }

    public string Topic { get; set; } = string.Empty;

    /// <summary>The partition key: messages with the same key are delivered in the order they were staged.</summary>
    public string Key { get; set; } = string.Empty;

    /// <summary>The event's wire name.</summary>
    public string EventName { get; set; } = string.Empty;

    /// <summary>The serialized event (UTF-8 text, JSON by default).</summary>
    public string Payload { get; set; } = string.Empty;

    public DateTime OccurredOnUtc { get; set; }

    /// <summary>Set when the broker accepted the message.</summary>
    public DateTime? PublishedOnUtc { get; set; }

    /// <summary>Set when delivery was given up after too many attempts. Needs an operator.</summary>
    public DateTime? DeadLetteredOnUtc { get; set; }

    public int Attempts { get; set; }

    public string? LastError { get; set; }

    /// <summary>The earliest time the next attempt may start (exponential backoff after a failure).</summary>
    public DateTime NextAttemptOnUtc { get; set; }

    /// <summary>Identifies the relay that holds the message while it publishes it.</summary>
    public Guid? LockId { get; set; }

    public DateTime? LockedUntilUtc { get; set; }

    /// <summary>The W3C trace context of the operation that staged the event, so the trace continues through the broker.</summary>
    public string? TraceParent { get; set; }

    public string? TraceState { get; set; }
}
