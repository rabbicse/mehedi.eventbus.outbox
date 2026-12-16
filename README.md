# Mehedi.EventBus.Outbox

![.NET 8 | 10](https://img.shields.io/badge/.NET-8%20%7C%2010-512BD4?logo=dotnet)
[![License: GPL v3](https://img.shields.io/badge/license-GPLv3-blue)](LICENSE)

A **transactional outbox and idempotent inbox** for [Mehedi.EventBus](https://github.com/rabbicse/mehedi.eventbus.abstractions)
on **Entity Framework Core**. It works with any transport (for example
[Mehedi.EventBus.Kafka](https://github.com/rabbicse/mehedi.eventbus.kafka)) and any relational provider. It is tested
on PostgreSQL 19 and SQLite.

- **Outbox.** Integration events are saved in the same transaction as your business data. If the transaction rolls
  back, nothing is published. If the broker is down, nothing is lost: a background relay publishes the events later.
- **Inbox.** A consumer records each event it handled in the same transaction as its own changes. A redelivered
  event (Kafka is at least once) is skipped, so handlers run effectively once.

## Install

```bash
dotnet add package Mehedi.EventBus.Outbox
```

Supports **.NET 8 with EF Core 8** and **.NET 10 with EF Core 10** (from 1.1.0), on
[Mehedi.EventBus.Abstractions](https://www.nuget.org/packages/Mehedi.EventBus.Abstractions) 3.2. NuGet picks the
matching build, so a .NET 8 app stays on EF Core 8 and the 8.0 `Microsoft.Extensions.*` packages.

## Outbox: publish with your transaction

1. Map the table and add a migration:

   ```csharp
   protected override void OnModelCreating(ModelBuilder modelBuilder)
   {
       modelBuilder.AddOutboxMessages();   // table outbox_messages
   }
   ```

2. Register the bus, a transport and the outbox:

   ```csharp
   builder.Services.AddEventBus(bus => bus
       .AddEvent<CustomerRegistered>()
       .AddKafka(builder.Configuration.GetSection("Kafka"))
       .AddOutbox<KycDbContext>(o => o.BatchSize = 100));
   ```

3. Stage events before `SaveChanges`:

   ```csharp
   public sealed class RegisterCustomerHandler(KycDbContext db, IOutbox outbox)
   {
       public async Task HandleAsync(RegisterCustomer command, CancellationToken ct)
       {
           var customer = Customer.Register(command.Name);
           db.Customers.Add(customer);
           outbox.Add("kyc.customers", customer.Id.ToString(), new CustomerRegistered(customer.Id));
           await db.SaveChangesAsync(ct);   // customer + outbox row commit together
       }
   }
   ```

`IOutbox.Add` only stages the row on the `DbContext`; it never talks to the broker.

### How the relay works

`OutboxRelay<TDbContext>` is a hosted service. Every `PollInterval` it:

1. **Claims** up to `BatchSize` due messages with a single `UPDATE` inside a serializable transaction, setting a lock id
   and a lease (`LeaseDuration`). Several instances can run the relay; a lost race (serialization failure or deadlock) claims
   nothing and tries again on the next tick.
2. **Publishes** them in `OccurredOnUtc` order and marks each one published.
3. On a failure it records the error, schedules a retry with exponential backoff (`InitialBackoff` to `MaxBackoff`) and
   skips the rest of that **topic + key** in the batch, so per-key order is kept. Other keys carry on. After
   `MaxAttempts` the message is dead-lettered (`DeadLetteredOnUtc`) and the key is unblocked.
4. Releases the lease on anything it did not get to.

A message is held back while an older message for the same topic and key is waiting for a retry or is leased by
another relay. Ordering is therefore per key, matching Kafka's partition ordering.

Published rows are deleted after `PublishedRetention` and inbox rows after `InboxRetention` (checked every
`CleanupInterval`).

### Options

| Option | Default | |
|---|---|---|
| `RelayEnabled` | `true` | Turn the relay off in API hosts when a separate worker publishes. |
| `BatchSize` | 50 | Messages claimed per tick. |
| `PollInterval` | 500 ms | Delay between ticks when there is nothing to do. |
| `LeaseDuration` | 30 s | How long a claim is held. |
| `MaxAttempts` | 10 | Attempts before a message is dead-lettered. |
| `InitialBackoff` / `MaxBackoff` | 2 s / 2 min | Retry backoff range. |
| `PublishedRetention` | 7 days | Age at which published messages are deleted (`null` keeps them). |
| `InboxRetention` | 30 days | Age at which inbox records are deleted (`null` keeps them). |
| `CleanupInterval` | 1 h | How often old rows are deleted. |
| `MetricsInterval` | 15 s | How often the backlog gauges are sampled. |

## Inbox: handle each event once

```csharp
protected override void OnModelCreating(ModelBuilder modelBuilder)
{
    modelBuilder.AddInboxMessages();   // table inbox_messages, key (EventId, Consumer)
}

builder.Services.AddEventBus(bus => bus
    .AddInbox<AuditDbContext>()                 // add it first: it is the outermost filter
    .AddHandler<CustomerRegistered, RecordAuditEntry>()
    .AddKafka(builder.Configuration.GetSection("Kafka"))
    .AddKafkaConsumer(c => { c.GroupId = "audit"; c.Topics = ["kyc.customers"]; }));
```

For each message the inbox filter opens a transaction (through the provider's execution strategy), runs the handlers,
records `(EventId, Consumer)` and commits. Handlers that use the same `DbContext` commit their changes in that
transaction. If the event was already recorded, the handlers are not called. If two consumers race on one event, the
primary key makes one of them fail and roll back; the transport retries it and it is then skipped.

The consumer name comes from the transport (the Kafka consumer group), so two services reading the same topic each keep
their own record.

## Observability

The relay emits metrics on the meter `Mehedi.EventBus.Outbox`: messages published, failed and dead-lettered, publish
duration, and gauges for pending messages and the age of the oldest one. Publishing keeps the W3C trace context
captured when the event was staged, so a trace runs from the request through the broker to the consumer.

## Testing

```bash
dotnet test                                                    # all, on .NET 8 and .NET 10; Testcontainers needs Docker
dotnet test -- --filter-not-trait "Category=Integration"       # SQLite only, no Docker
```

The PostgreSQL tests run four competing relays over 10 keys x 30 messages and check that every message is published
once and in order per key, and that two consumers racing on one event apply it once.

## License

GPL-3.0. See [LICENSE](LICENSE).
