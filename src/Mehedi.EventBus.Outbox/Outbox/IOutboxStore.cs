namespace Mehedi.EventBus.Outbox;

/// <summary>The relay's view of the outbox table.</summary>
public interface IOutboxStore
{
    /// <summary>
    /// Locks up to <paramref name="batchSize"/> due, unpublished messages for <paramref name="lease"/> and returns them
    /// oldest first. Several relays can run at once: a message is claimed by at most one.
    /// </summary>
    Task<IReadOnlyList<OutboxMessage>> ClaimBatchAsync(int batchSize, TimeSpan lease, DateTime nowUtc, CancellationToken cancellationToken);

    Task MarkPublishedAsync(OutboxMessage message, DateTime nowUtc, CancellationToken cancellationToken);

    /// <summary>Records a failed attempt and releases the lock. Dead-letters the message at <paramref name="maxAttempts"/>.</summary>
    Task MarkFailedAsync(OutboxMessage message, string error, DateTime nowUtc, DateTime nextAttemptUtc, int maxAttempts, CancellationToken cancellationToken);

    /// <summary>Unlocks the messages of a claim that were not published, so the next round can take them at once.</summary>
    Task ReleaseAsync(Guid lockId, CancellationToken cancellationToken);

    Task<OutboxBacklog> GetBacklogAsync(CancellationToken cancellationToken);

    /// <summary>Deletes published outbox rows and inbox rows older than the cut-offs. Returns how many rows went.</summary>
    Task<int> DeleteOldAsync(DateTime? publishedBeforeUtc, DateTime? processedBeforeUtc, CancellationToken cancellationToken);
}

/// <summary>The outbox's backlog at one moment.</summary>
/// <param name="Pending">Messages not yet published and not dead-lettered.</param>
/// <param name="DeadLettered">Messages given up on; they need an operator.</param>
/// <param name="OldestPendingOccurredOnUtc">When the oldest pending event happened, or null when nothing is pending.</param>
public sealed record OutboxBacklog(long Pending, long DeadLettered, DateTime? OldestPendingOccurredOnUtc);
