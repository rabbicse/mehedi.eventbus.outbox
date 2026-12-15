using System.Text;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace Mehedi.EventBus.Outbox;

/// <summary>
/// Publishes committed outbox rows to the broker: claims a batch with a lease, sends each message, marks it published,
/// and backs off exponentially after a failure. Order is kept per topic and key: a failed message holds back only the
/// later messages of its own key. Run it in every instance; leases keep them from sending a row twice
/// at the same time. Delivery is at least once (a crash between send and mark sends the message again).
/// </summary>
public sealed partial class OutboxRelay<TDbContext>(
    IServiceScopeFactory scopeFactory,
    IEventProducer producer,
    IOptions<OutboxOptions> options,
    OutboxMetrics metrics,
    TimeProvider timeProvider,
    ILogger<OutboxRelay<TDbContext>> logger) : BackgroundService
    where TDbContext : DbContext
{
    private readonly OutboxOptions _options = options.Value;
    private DateTime _lastCleanupUtc = DateTime.MinValue;

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        if (!_options.RelayEnabled)
        {
            return;
        }

        while (!stoppingToken.IsCancellationRequested)
        {
            var published = 0;
            try
            {
                published = await RelayOnceAsync(stoppingToken).ConfigureAwait(false);
                await CleanUpIfDueAsync(stoppingToken).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                break;
            }
            catch (Exception exception)
            {
                // The database may be down or still migrating: keep the relay alive.
                LogRoundFailed(logger, exception);
            }

            if (published == 0)
            {
                try
                {
                    await Task.Delay(_options.PollInterval, timeProvider, stoppingToken).ConfigureAwait(false);
                }
                catch (OperationCanceledException)
                {
                    break;
                }
            }
        }
    }

    /// <summary>One round: claims a batch and publishes it in order per key. Returns how many messages were published.</summary>
    public async Task<int> RelayOnceAsync(CancellationToken cancellationToken)
    {
        await using var scope = scopeFactory.CreateAsyncScope();
        var store = scope.ServiceProvider.GetRequiredService<IOutboxStore>();

        var batch = await store.ClaimBatchAsync(_options.BatchSize, _options.LeaseDuration, Now(), cancellationToken).ConfigureAwait(false);

        var published = 0;
        var blockedKeys = new HashSet<(string Topic, string Key)>();
        foreach (var message in batch)
        {
            if (blockedKeys.Contains((message.Topic, message.Key)))
            {
                continue; // an older message of this key just failed: this one must wait for it
            }

            var started = timeProvider.GetTimestamp();
            try
            {
                await producer.PublishAsync(ToOutgoing(message), cancellationToken).ConfigureAwait(false);
                await store.MarkPublishedAsync(message, Now(), cancellationToken).ConfigureAwait(false);
                metrics.RecordPublished(message, timeProvider.GetElapsedTime(started));
                published++;
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                throw;
            }
            catch (Exception exception)
            {
                var failedAt = Now();
                var attempt = message.Attempts + 1;
                await store.MarkFailedAsync(message, exception.Message, failedAt, failedAt + Backoff(attempt), _options.MaxAttempts, CancellationToken.None)
                    .ConfigureAwait(false);
                metrics.RecordFailed(message, deadLettered: attempt >= _options.MaxAttempts);
                LogPublishFailed(logger, exception, message.EventName, message.Id, attempt);
                blockedKeys.Add((message.Topic, message.Key));
            }
        }

        if (blockedKeys.Count > 0 && batch[0].LockId is { } lockId)
        {
            // Unlock what was skipped, so it is picked up as soon as the failed message before it goes through.
            await store.ReleaseAsync(lockId, CancellationToken.None).ConfigureAwait(false);
        }

        if (metrics.BacklogObserved && (metrics.BacklogSampledAtUtc is not { } last || Now() - last >= _options.MetricsInterval))
        {
            metrics.RecordBacklog(await store.GetBacklogAsync(cancellationToken).ConfigureAwait(false), Now());
        }

        return published;
    }

    private async Task CleanUpIfDueAsync(CancellationToken cancellationToken)
    {
        var now = Now();
        if (now - _lastCleanupUtc < _options.CleanupInterval)
        {
            return;
        }

        _lastCleanupUtc = now;
        await using var scope = scopeFactory.CreateAsyncScope();
        var deleted = await scope.ServiceProvider.GetRequiredService<IOutboxStore>().DeleteOldAsync(
            now - _options.PublishedRetention, now - _options.InboxRetention, cancellationToken).ConfigureAwait(false);
        if (deleted > 0)
        {
            LogCleanedUp(logger, deleted);
        }
    }

    internal static OutgoingMessage ToOutgoing(OutboxMessage message)
    {
        var headers = new Dictionary<string, string>(2);
        if (message.TraceParent is not null)
        {
            headers[EventHeaders.TraceParent] = message.TraceParent;
            if (message.TraceState is not null)
            {
                headers[EventHeaders.TraceState] = message.TraceState;
            }
        }

        return new OutgoingMessage(message.Topic, message.Key, message.EventName, message.Id,
            DateTime.SpecifyKind(message.OccurredOnUtc, DateTimeKind.Utc), Encoding.UTF8.GetBytes(message.Payload))
        {
            Headers = headers,
        };
    }

    private DateTime Now() => timeProvider.GetUtcNow().UtcDateTime;

    private TimeSpan Backoff(int attempt)
    {
        var seconds = _options.InitialBackoff.TotalSeconds * Math.Pow(2, Math.Min(attempt - 1, 20));
        return TimeSpan.FromSeconds(Math.Min(seconds, _options.MaxBackoff.TotalSeconds));
    }

    [LoggerMessage(Level = LogLevel.Error, Message = "The outbox relay round failed; retrying")]
    private static partial void LogRoundFailed(ILogger logger, Exception exception);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Publishing {EventName} {EventId} failed (attempt {Attempt})")]
    private static partial void LogPublishFailed(ILogger logger, Exception exception, string eventName, Guid eventId, int attempt);

    [LoggerMessage(Level = LogLevel.Information, Message = "Deleted {Count} old outbox and inbox rows")]
    private static partial void LogCleanedUp(ILogger logger, int count);
}
