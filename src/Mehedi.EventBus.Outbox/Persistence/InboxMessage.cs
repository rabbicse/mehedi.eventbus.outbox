namespace Mehedi.EventBus.Outbox;

/// <summary>
/// An event a consumer has handled. Stored in the same transaction as the handler's changes, so a redelivered event is
/// recognised and skipped: the effect happens once even though delivery is at least once.
/// </summary>
public sealed class InboxMessage
{
    public Guid EventId { get; set; }

    /// <summary>The consumer (Kafka consumer group) that handled it. Two consumers in one database keep separate inboxes.</summary>
    public string Consumer { get; set; } = string.Empty;

    public string EventName { get; set; } = string.Empty;

    public DateTime ProcessedOnUtc { get; set; }
}
