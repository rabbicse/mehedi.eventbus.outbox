using System.Diagnostics.Metrics;

namespace Mehedi.EventBus.Outbox;

/// <summary>
/// Outbox metrics on the <c>Mehedi.EventBus.Outbox</c> meter: messages published, failed and dead-lettered, publish
/// duration, and backlog gauges (pending, dead-lettered, age of the oldest pending event).
/// </summary>
public sealed class OutboxMetrics : IDisposable
{
    public const string MeterName = "Mehedi.EventBus.Outbox";

    private readonly Meter _meter;
    private readonly Counter<long> _published;
    private readonly Counter<long> _failed;
    private readonly Counter<long> _deadLettered;
    private readonly Histogram<double> _duration;
    private readonly ObservableGauge<long> _pendingGauge;
    private OutboxBacklog? _backlog;
    private DateTime _sampledAtUtc;

    public OutboxMetrics(IMeterFactory? meterFactory = null)
    {
        _meter = meterFactory?.Create(MeterName) ?? new Meter(MeterName);
        _published = _meter.CreateCounter<long>("outbox.messages.published", "{message}", "Messages the broker accepted.");
        _failed = _meter.CreateCounter<long>("outbox.messages.failed", "{message}", "Failed publish attempts.");
        _deadLettered = _meter.CreateCounter<long>("outbox.messages.dead_lettered", "{message}", "Messages given up on.");
        _duration = _meter.CreateHistogram<double>("outbox.publish.duration", "s", "Time to publish one message.");
        _pendingGauge = _meter.CreateObservableGauge("outbox.messages.pending", () => _backlog?.Pending ?? 0, "{message}", "Messages waiting to be published.");
        _meter.CreateObservableGauge("outbox.messages.dead_lettered.current", () => _backlog?.DeadLettered ?? 0, "{message}", "Dead-lettered messages in the table.");
        _meter.CreateObservableGauge("outbox.oldest_pending.age", () =>
            _backlog?.OldestPendingOccurredOnUtc is { } oldest ? Math.Max(0, (_sampledAtUtc - oldest).TotalSeconds) : 0,
            "s", "Age of the oldest pending event.");
    }

    /// <summary>True while a listener collects the backlog gauges, so the relay only counts rows when someone looks.</summary>
    public bool BacklogObserved => _pendingGauge.Enabled;

    public DateTime? BacklogSampledAtUtc => _backlog is null ? null : _sampledAtUtc;

    public void RecordPublished(OutboxMessage message, TimeSpan duration)
    {
        var tags = Tags(message);
        _published.Add(1, tags);
        _duration.Record(duration.TotalSeconds, tags);
    }

    public void RecordFailed(OutboxMessage message, bool deadLettered)
    {
        var tags = Tags(message);
        _failed.Add(1, tags);
        if (deadLettered)
        {
            _deadLettered.Add(1, tags);
        }
    }

    public void RecordBacklog(OutboxBacklog backlog, DateTime sampledAtUtc)
    {
        _backlog = backlog;
        _sampledAtUtc = sampledAtUtc;
    }

    public void Dispose() => _meter.Dispose();

    private static KeyValuePair<string, object?>[] Tags(OutboxMessage message) =>
    [
        new("messaging.destination.name", message.Topic),
        new("event.name", message.EventName),
    ];
}
