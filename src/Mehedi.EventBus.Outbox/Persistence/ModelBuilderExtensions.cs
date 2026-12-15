using Microsoft.EntityFrameworkCore;

namespace Mehedi.EventBus.Outbox;

/// <summary>Maps the outbox and inbox tables. Call from <c>OnModelCreating</c>, then add a migration.</summary>
public static class ModelBuilderExtensions
{
    public static ModelBuilder AddOutboxMessages(this ModelBuilder modelBuilder, string table = "outbox_messages", string? schema = null)
    {
        ArgumentNullException.ThrowIfNull(modelBuilder);

        modelBuilder.Entity<OutboxMessage>(entity =>
        {
            entity.ToTable(table, schema);
            entity.HasKey(m => m.Id);
            entity.Property(m => m.Id).ValueGeneratedNever();
            entity.Property(m => m.Topic).HasMaxLength(OutboxMessage.MaxNameLength).IsRequired();
            entity.Property(m => m.Key).HasMaxLength(OutboxMessage.MaxNameLength).IsRequired();
            entity.Property(m => m.EventName).HasMaxLength(OutboxMessage.MaxNameLength).IsRequired();
            entity.Property(m => m.Payload).IsRequired();
            entity.Property(m => m.LastError).HasMaxLength(OutboxMessage.MaxErrorLength);
            entity.Property(m => m.TraceParent).HasMaxLength(OutboxMessage.MaxTraceParentLength);
            entity.Property(m => m.TraceState).HasMaxLength(OutboxMessage.MaxTraceStateLength);

            // The relay's query: what is due and unpublished, oldest first.
            entity.HasIndex(m => new { m.PublishedOnUtc, m.DeadLetteredOnUtc, m.NextAttemptOnUtc, m.OccurredOnUtc });

            // The per-key order check: is an older message of this topic and key still pending?
            entity.HasIndex(m => new { m.Topic, m.Key, m.OccurredOnUtc });
        });

        return modelBuilder;
    }

    public static ModelBuilder AddInboxMessages(this ModelBuilder modelBuilder, string table = "inbox_messages", string? schema = null)
    {
        ArgumentNullException.ThrowIfNull(modelBuilder);

        modelBuilder.Entity<InboxMessage>(entity =>
        {
            entity.ToTable(table, schema);
            entity.HasKey(m => new { m.EventId, m.Consumer });
            entity.Property(m => m.Consumer).HasMaxLength(OutboxMessage.MaxNameLength);
            entity.Property(m => m.EventName).HasMaxLength(OutboxMessage.MaxNameLength).IsRequired();
            entity.HasIndex(m => m.ProcessedOnUtc);
        });

        return modelBuilder;
    }
}
