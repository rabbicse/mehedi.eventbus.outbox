using Microsoft.EntityFrameworkCore;

namespace Mehedi.EventBus.Outbox.Tests;

[EventName("tests.widget-created.v1")]
public sealed record WidgetCreated(Guid WidgetId, string Name) : IntegrationEvent;

[EventName("tests.widget-ordered.v1")]
public sealed record WidgetOrdered(Guid WidgetId) : IntegrationEvent;

public sealed class Widget
{
    public Guid Id { get; set; }

    public string Name { get; set; } = string.Empty;
}

public sealed class ShopDbContext(DbContextOptions<ShopDbContext> options) : DbContext(options)
{
    public DbSet<Widget> Widgets => Set<Widget>();

    protected override void OnModelCreating(ModelBuilder modelBuilder) =>
        modelBuilder.AddOutboxMessages().AddInboxMessages();
}

/// <summary>A producer that records what it sent and can be told to fail.</summary>
public sealed class FakeProducer : IEventProducer
{
    private readonly object _gate = new(); // not System.Threading.Lock: the tests also run on .NET 8

    public List<OutgoingMessage> Sent { get; } = [];

    public Func<OutgoingMessage, bool> FailWhen { get; set; } = _ => false;

    public Task PublishAsync(OutgoingMessage message, CancellationToken cancellationToken = default)
    {
        if (FailWhen(message))
        {
            throw new EventBusException("broker down");
        }

        lock (_gate)
        {
            Sent.Add(message);
        }

        return Task.CompletedTask;
    }
}

/// <summary>Creates a widget from an event, and stages a follow-up event through the outbox.</summary>
public sealed class CreateWidgetHandler(ShopDbContext db, IOutbox outbox, HandlerLog log) : IIntegrationEventHandler<WidgetCreated>
{
    public async Task HandleAsync(WidgetCreated @event, ConsumeContext context, CancellationToken cancellationToken)
    {
        log.Calls++;
        db.Widgets.Add(new Widget { Id = @event.WidgetId, Name = @event.Name });
        outbox.Add("orders", @event.WidgetId.ToString(), new WidgetOrdered(@event.WidgetId));
        await db.SaveChangesAsync(cancellationToken);
        if (log.FailAfterSave)
        {
            throw new InvalidOperationException("handler failed after saving");
        }
    }
}

public sealed class HandlerLog
{
    public int Calls { get; set; }

    public bool FailAfterSave { get; set; }
}
