using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Hosting;

namespace Mehedi.EventBus.Outbox;

public static class EventBusBuilderExtensions
{
    /// <summary>
    /// Adds a transactional outbox on <typeparamref name="TDbContext"/>: <see cref="IOutbox"/> (scoped) to stage events,
    /// and the relay that publishes them through the registered transport. Map the table with
    /// <c>modelBuilder.AddOutboxMessages()</c> and add a migration.
    /// </summary>
    public static EventBusBuilder AddOutbox<TDbContext>(this EventBusBuilder bus, Action<OutboxOptions>? configure = null)
        where TDbContext : DbContext
    {
        ArgumentNullException.ThrowIfNull(bus);

        var options = bus.Services.AddOptions<OutboxOptions>().ValidateDataAnnotations();
        if (configure is not null)
        {
            options.Configure(configure);
        }

        bus.Services.TryAddSingleton(TimeProvider.System);
        bus.Services.TryAddSingleton(sp => new OutboxMetrics(sp.GetService<System.Diagnostics.Metrics.IMeterFactory>()));
        bus.Services.TryAddScoped<IOutbox, EfOutbox<TDbContext>>();
        bus.Services.TryAddScoped<IOutboxStore, EfOutboxStore<TDbContext>>();
        bus.Services.TryAddEnumerable(ServiceDescriptor.Singleton<IHostedService, OutboxRelay<TDbContext>>());
        return bus;
    }

    /// <summary>
    /// Adds the idempotent inbox on <typeparamref name="TDbContext"/> as the outermost consume filter. Map the table with
    /// <c>modelBuilder.AddInboxMessages()</c> and add a migration. Call it before other consume filters.
    /// </summary>
    public static EventBusBuilder AddInbox<TDbContext>(this EventBusBuilder bus) where TDbContext : DbContext
    {
        ArgumentNullException.ThrowIfNull(bus);

        bus.Services.TryAddSingleton(TimeProvider.System);
        return bus.AddConsumeFilter<InboxFilter<TDbContext>>();
    }
}
