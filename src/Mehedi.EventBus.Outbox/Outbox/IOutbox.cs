namespace Mehedi.EventBus.Outbox;

/// <summary>
/// Stages integration events in the service's own database. Call it before <c>SaveChanges</c>: the events are stored in
/// the same transaction as your changes, and the relay publishes them once that transaction has committed.
/// </summary>
public interface IOutbox
{
    /// <summary>Stages <paramref name="event"/> for <paramref name="topic"/> with partition key <paramref name="key"/>.</summary>
    void Add<TEvent>(string topic, string key, TEvent @event) where TEvent : IntegrationEvent;
}
