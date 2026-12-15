using System.Diagnostics;
using System.Text;
using Mehedi.EventBus.Diagnostics;
using Microsoft.EntityFrameworkCore;

namespace Mehedi.EventBus.Outbox;

/// <summary>The <see cref="IOutbox"/> over <typeparamref name="TDbContext"/>: adds rows to its change tracker.</summary>
public sealed class EfOutbox<TDbContext>(TDbContext dbContext, EventMessageFactory messageFactory) : IOutbox
    where TDbContext : DbContext
{
    public void Add<TEvent>(string topic, string key, TEvent @event) where TEvent : IntegrationEvent
    {
        var message = messageFactory.Create(topic, key, @event, Activity.Current);
        var traceParent = message.Headers.GetValueOrDefault(EventHeaders.TraceParent);
        var traceState = message.Headers.GetValueOrDefault(EventHeaders.TraceState);

        dbContext.Set<OutboxMessage>().Add(new OutboxMessage
        {
            Id = message.EventId,
            Topic = message.Topic,
            Key = message.Key,
            EventName = message.EventName,
            Payload = Encoding.UTF8.GetString(message.Payload.Span),
            OccurredOnUtc = message.OccurredOnUtc,
            NextAttemptOnUtc = message.OccurredOnUtc,
            TraceParent = traceParent?.Length <= OutboxMessage.MaxTraceParentLength ? traceParent : null,
            TraceState = traceState?.Length <= OutboxMessage.MaxTraceStateLength ? traceState : null,
        });
    }
}
