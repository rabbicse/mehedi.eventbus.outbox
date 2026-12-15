using System.Data;
using System.Data.Common;
using Microsoft.EntityFrameworkCore;

namespace Mehedi.EventBus.Outbox;

/// <summary>
/// <see cref="IOutboxStore"/> over EF Core. Claiming is one conditional UPDATE that works with any relational provider; a competing relay
/// either waits and then matches no rows, or claims different ones.
/// </summary>
public sealed class EfOutboxStore<TDbContext>(TDbContext dbContext) : IOutboxStore
    where TDbContext : DbContext
{
    private DbSet<OutboxMessage> Messages => dbContext.Set<OutboxMessage>();

    public async Task<IReadOnlyList<OutboxMessage>> ClaimBatchAsync(int batchSize, TimeSpan lease, DateTime nowUtc, CancellationToken cancellationToken)
    {
        // Serializable, because the per-key check reads other rows: two relays claiming at once could otherwise each see
        // "nothing older is leased" and split one key between them, publishing it out of order. The database makes one of
        // them fail instead; that relay simply claims nothing this round.
        var strategy = dbContext.Database.CreateExecutionStrategy();
        try
        {
            return await strategy.ExecuteAsync(async ct =>
            {
                await using var transaction = await dbContext.Database.BeginTransactionAsync(IsolationLevel.Serializable, ct).ConfigureAwait(false);
                var claimed = await ClaimAsync(batchSize, lease, nowUtc, ct).ConfigureAwait(false);
                await transaction.CommitAsync(ct).ConfigureAwait(false);
                return claimed;
            }, cancellationToken).ConfigureAwait(false);
        }
        catch (Exception exception) when (IsLostRace(exception))
        {
            return [];
        }
    }

    private static bool IsLostRace(Exception exception) =>
        exception is DbException { SqlState: "40001" or "40P01" } or DbException { IsTransient: true }
        || (exception.InnerException is { } inner && IsLostRace(inner));

    private async Task<IReadOnlyList<OutboxMessage>> ClaimAsync(int batchSize, TimeSpan lease, DateTime nowUtc, CancellationToken cancellationToken)
    {
        var lockId = Guid.NewGuid();
        var lockedUntil = nowUtc + lease;

        // One UPDATE claims the oldest due rows: WHERE <due> AND Id IN (SELECT Id ... WHERE <due> ORDER BY ... LIMIT n).
        // The outer <due> matters: when two relays race, the database re-checks it on rows the other one just locked.
        var dueIds = Due(nowUtc)
            .OrderBy(m => m.OccurredOnUtc).ThenBy(m => m.Id)
            .Select(m => m.Id)
            .Take(batchSize);

        var claimed = await Due(nowUtc)
            .Where(m => dueIds.Contains(m.Id))
            .ExecuteUpdateAsync(set => set.SetProperty(m => m.LockId, lockId).SetProperty(m => m.LockedUntilUtc, lockedUntil), cancellationToken)
            .ConfigureAwait(false);

        if (claimed == 0)
        {
            return [];
        }

        return await Messages.AsNoTracking()
            .Where(m => m.LockId == lockId && m.PublishedOnUtc == null)
            .OrderBy(m => m.OccurredOnUtc).ThenBy(m => m.Id)
            .ToListAsync(cancellationToken)
            .ConfigureAwait(false);
    }

    // Due: unpublished, not given up on, past its backoff, not leased, and not behind an older message of the same topic
    // and key that cannot go now (backing off, or leased by another relay). That keeps per-key order, which is what Kafka
    // guarantees per partition: a key.s messages go out in one round, oldest first, and a failure holds back only its key.
    private IQueryable<OutboxMessage> Due(DateTime nowUtc) =>
        Messages.Where(m => m.PublishedOnUtc == null
                            && m.DeadLetteredOnUtc == null
                            && m.NextAttemptOnUtc <= nowUtc
                            && (m.LockedUntilUtc == null || m.LockedUntilUtc < nowUtc)
                            && !Messages.Any(older => older.Topic == m.Topic
                                                      && older.Key == m.Key
                                                      && older.PublishedOnUtc == null
                                                      && older.DeadLetteredOnUtc == null
                                                      && older.OccurredOnUtc < m.OccurredOnUtc
                                                      && (older.NextAttemptOnUtc > nowUtc
                                                          || (older.LockedUntilUtc != null && older.LockedUntilUtc >= nowUtc))));

    public Task MarkPublishedAsync(OutboxMessage message, DateTime nowUtc, CancellationToken cancellationToken) =>
        Messages.Where(m => m.Id == message.Id)
            .ExecuteUpdateAsync(
                set => set.SetProperty(m => m.PublishedOnUtc, nowUtc)
                          .SetProperty(m => m.LastError, (string?)null)
                          .SetProperty(m => m.LockId, (Guid?)null)
                          .SetProperty(m => m.LockedUntilUtc, (DateTime?)null),
                cancellationToken);

    public Task MarkFailedAsync(OutboxMessage message, string error, DateTime nowUtc, DateTime nextAttemptUtc, int maxAttempts, CancellationToken cancellationToken)
    {
        var shortError = error.Length <= OutboxMessage.MaxErrorLength ? error : error[..OutboxMessage.MaxErrorLength];

        return Messages.Where(m => m.Id == message.Id)
            .ExecuteUpdateAsync(
                set => set.SetProperty(m => m.Attempts, m => m.Attempts + 1)
                          .SetProperty(m => m.LastError, shortError)
                          .SetProperty(m => m.NextAttemptOnUtc, nextAttemptUtc)
                          .SetProperty(m => m.DeadLetteredOnUtc, m => m.Attempts + 1 >= maxAttempts ? nowUtc : (DateTime?)null)
                          .SetProperty(m => m.LockId, (Guid?)null)
                          .SetProperty(m => m.LockedUntilUtc, (DateTime?)null),
                cancellationToken);
    }

    public Task ReleaseAsync(Guid lockId, CancellationToken cancellationToken) =>
        Messages.Where(m => m.LockId == lockId && m.PublishedOnUtc == null)
            .ExecuteUpdateAsync(set => set.SetProperty(m => m.LockId, (Guid?)null).SetProperty(m => m.LockedUntilUtc, (DateTime?)null), cancellationToken);

    public async Task<OutboxBacklog> GetBacklogAsync(CancellationToken cancellationToken)
    {
        var pending = Messages.Where(m => m.PublishedOnUtc == null && m.DeadLetteredOnUtc == null);

        return new OutboxBacklog(
            await pending.LongCountAsync(cancellationToken).ConfigureAwait(false),
            await Messages.LongCountAsync(m => m.DeadLetteredOnUtc != null, cancellationToken).ConfigureAwait(false),
            await pending.MinAsync(m => (DateTime?)m.OccurredOnUtc, cancellationToken).ConfigureAwait(false));
    }

    public async Task<int> DeleteOldAsync(DateTime? publishedBeforeUtc, DateTime? processedBeforeUtc, CancellationToken cancellationToken)
    {
        var deleted = 0;
        if (publishedBeforeUtc is { } published)
        {
            deleted += await Messages.Where(m => m.PublishedOnUtc != null && m.PublishedOnUtc < published)
                .ExecuteDeleteAsync(cancellationToken).ConfigureAwait(false);
        }

        if (processedBeforeUtc is { } processed && dbContext.Model.FindEntityType(typeof(InboxMessage)) is not null)
        {
            deleted += await dbContext.Set<InboxMessage>().Where(m => m.ProcessedOnUtc < processed)
                .ExecuteDeleteAsync(cancellationToken).ConfigureAwait(false);
        }

        return deleted;
    }
}
