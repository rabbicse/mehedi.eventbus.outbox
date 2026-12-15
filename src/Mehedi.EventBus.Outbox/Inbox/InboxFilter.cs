using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.Logging;

namespace Mehedi.EventBus.Outbox;

/// <summary>
/// The idempotent inbox. Runs the handlers inside a transaction on <typeparamref name="TDbContext"/> and records the
/// event id in that same transaction, so the handlers' changes and the "handled" mark commit together or not at all.
/// A redelivered event finds its mark and is skipped.
/// </summary>
/// <remarks>
/// Handlers must write through the same scoped <typeparamref name="TDbContext"/> (they may call <c>SaveChanges</c>
/// themselves; the filter saves once more at the end). Handlers that stage events with <see cref="IOutbox"/> get
/// consume-and-publish atomically. Two consumers racing on one event both run, but only one commits: the other hits the
/// primary key, rolls back, and on its retry finds the mark.
/// </remarks>
public sealed partial class InboxFilter<TDbContext>(TDbContext dbContext, TimeProvider timeProvider, ILogger<InboxFilter<TDbContext>> logger)
    : IConsumeFilter
    where TDbContext : DbContext
{
    public async Task InvokeAsync(ConsumeContext context, ConsumeDelegate next, CancellationToken cancellationToken)
    {
        var inbox = dbContext.Set<InboxMessage>();
        if (await inbox.AsNoTracking().AnyAsync(m => m.EventId == context.EventId && m.Consumer == context.ConsumerName, cancellationToken).ConfigureAwait(false))
        {
            LogDuplicate(logger, context.EventName, context.EventId, context.ConsumerName);
            return;
        }

        var strategy = dbContext.Database.CreateExecutionStrategy();
        await strategy.ExecuteAsync(async ct =>
        {
            dbContext.ChangeTracker.Clear(); // a retry by the strategy starts from a clean slate
            await using var transaction = await dbContext.Database.BeginTransactionAsync(ct).ConfigureAwait(false);

            await next(context, ct).ConfigureAwait(false);

            inbox.Add(new InboxMessage
            {
                EventId = context.EventId,
                Consumer = context.ConsumerName,
                EventName = context.EventName,
                ProcessedOnUtc = timeProvider.GetUtcNow().UtcDateTime,
            });
            await dbContext.SaveChangesAsync(ct).ConfigureAwait(false);
            await transaction.CommitAsync(ct).ConfigureAwait(false);
        }, cancellationToken).ConfigureAwait(false);
    }

    [LoggerMessage(Level = LogLevel.Information, Message = "Skipped {EventName} {EventId}: {Consumer} already handled it")]
    private static partial void LogDuplicate(ILogger logger, string eventName, Guid eventId, string consumer);
}
