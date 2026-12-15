using System.Text;
using System.Text.Json;
using Microsoft.Data.Sqlite;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Time.Testing;

namespace Mehedi.EventBus.Outbox.Tests;

public sealed class SqliteTests : IAsyncLifetime
{
    private readonly CancellationToken _ct = TestContext.Current.CancellationToken;
    private readonly SqliteConnection _connection = new("Data Source=:memory:");
    private readonly FakeProducer _producer = new();
    private readonly FakeTimeProvider _time = new(DateTimeOffset.UtcNow.AddHours(1)); // ahead of the events the tests create
    private readonly HandlerLog _log = new();
    private ServiceProvider _provider = null!;

    public async ValueTask InitializeAsync()
    {
        await _connection.OpenAsync(_ct);
        var services = new ServiceCollection().AddLogging()
            .AddSingleton<TimeProvider>(_time)
            .AddSingleton(_log)
            .AddSingleton<IEventProducer>(_producer)
            .AddDbContext<ShopDbContext>(o => o.UseSqlite(_connection));
        services.AddEventBus(bus => bus
            .AddOutbox<ShopDbContext>(o =>
            {
                o.MaxAttempts = 3;
                o.InitialBackoff = TimeSpan.FromSeconds(10);
            })
            .AddInbox<ShopDbContext>()
            .AddEvent<WidgetOrdered>()
            .AddHandler<WidgetCreated, CreateWidgetHandler>());
        _provider = services.BuildServiceProvider();

        await using var scope = _provider.CreateAsyncScope();
        await scope.ServiceProvider.GetRequiredService<ShopDbContext>().Database.EnsureCreatedAsync(_ct);
    }

    private OutboxRelay<ShopDbContext> Relay => _provider.GetServices<IHostedService>().OfType<OutboxRelay<ShopDbContext>>().Single();

    private Task StageAsync(params WidgetCreated[] events) => StageAsync(key: null, events);

    private async Task StageAsync(string? key, params WidgetCreated[] events)
    {
        await using var scope = _provider.CreateAsyncScope();
        var db = scope.ServiceProvider.GetRequiredService<ShopDbContext>();
        var outbox = scope.ServiceProvider.GetRequiredService<IOutbox>();
        foreach (var e in events)
        {
            db.Widgets.Add(new Widget { Id = e.WidgetId, Name = e.Name });
            outbox.Add("widgets", key ?? e.WidgetId.ToString(), e);
        }

        await db.SaveChangesAsync(_ct);
    }

    private async Task<T> WithDbAsync<T>(Func<ShopDbContext, Task<T>> query)
    {
        await using var scope = _provider.CreateAsyncScope();
        return await query(scope.ServiceProvider.GetRequiredService<ShopDbContext>());
    }

    private static WidgetCreated NewWidget(string name = "w") => new(Guid.NewGuid(), name);

    [Fact]
    public async Task Staging_an_event_stores_it_with_the_change_and_publishes_nothing_yet()
    {
        var created = NewWidget();

        await StageAsync(created);

        var row = await WithDbAsync(db => db.Set<OutboxMessage>().SingleAsync(_ct));
        row.Id.Should().Be(created.EventId);
        row.Topic.Should().Be("widgets");
        row.Key.Should().Be(created.WidgetId.ToString());
        row.EventName.Should().Be("tests.widget-created.v1");
        JsonDocument.Parse(row.Payload).RootElement.GetProperty("name").GetString().Should().Be("w");
        row.PublishedOnUtc.Should().BeNull();
        _producer.Sent.Should().BeEmpty();
    }

    [Fact]
    public async Task Nothing_is_stored_when_the_change_is_not_saved()
    {
        await using (var scope = _provider.CreateAsyncScope())
        {
            scope.ServiceProvider.GetRequiredService<IOutbox>().Add("widgets", "k", NewWidget());
        }

        (await WithDbAsync(db => db.Set<OutboxMessage>().CountAsync(_ct))).Should().Be(0);
    }

    [Fact]
    public async Task The_relay_publishes_in_order_and_marks_the_rows()
    {
        var first = NewWidget("first");
        var second = NewWidget("second") with { OccurredOnUtc = first.OccurredOnUtc.AddSeconds(1) };
        await StageAsync(second, first);

        (await Relay.RelayOnceAsync(_ct)).Should().Be(2);

        _producer.Sent.Select(m => m.EventId).Should().Equal(first.EventId, second.EventId);
        _producer.Sent[0].EventName.Should().Be("tests.widget-created.v1");
        _producer.Sent[0].Key.Should().Be(first.WidgetId.ToString());
        Encoding.UTF8.GetString(_producer.Sent[0].Payload.Span).Should().Contain("\"first\"");
        (await WithDbAsync(db => db.Set<OutboxMessage>().AllAsync(m => m.PublishedOnUtc != null, _ct))).Should().BeTrue();
        (await Relay.RelayOnceAsync(_ct)).Should().Be(0);
    }

    [Fact]
    public async Task A_failed_publish_backs_off_and_holds_back_later_messages_of_the_same_key()
    {
        var first = NewWidget("first");
        var second = NewWidget("second") with { OccurredOnUtc = first.OccurredOnUtc.AddSeconds(1) };
        await StageAsync("same-customer", first, second);
        _producer.FailWhen = m => m.EventId == first.EventId;

        (await Relay.RelayOnceAsync(_ct)).Should().Be(0);

        _producer.Sent.Should().BeEmpty();
        var failed = await WithDbAsync(db => db.Set<OutboxMessage>().SingleAsync(m => m.Id == first.EventId, _ct));
        failed.Attempts.Should().Be(1);
        failed.LastError.Should().Be("broker down");
        failed.NextAttemptOnUtc.Should().Be(_time.GetUtcNow().UtcDateTime.AddSeconds(10));
        failed.LockId.Should().BeNull();

        (await Relay.RelayOnceAsync(_ct)).Should().Be(0, "the second message waits for the first, even though it is not backing off");

        _producer.FailWhen = _ => false;
        _time.Advance(TimeSpan.FromSeconds(11));
        (await Relay.RelayOnceAsync(_ct)).Should().Be(2);
        _producer.Sent.Select(m => m.EventId).Should().Equal(first.EventId, second.EventId);
    }

    [Fact]
    public async Task A_failing_key_does_not_hold_back_other_keys()
    {
        var stuck = NewWidget("stuck");
        var other = NewWidget("other") with { OccurredOnUtc = stuck.OccurredOnUtc.AddSeconds(1) };
        await StageAsync(stuck, other); // keys are the widget ids: two different keys
        _producer.FailWhen = m => m.EventId == stuck.EventId;

        (await Relay.RelayOnceAsync(_ct)).Should().Be(1);

        _producer.Sent.Select(m => m.EventId).Should().Equal(other.EventId);
    }

    [Fact]
    public async Task A_message_is_dead_lettered_after_the_last_attempt()
    {
        var created = NewWidget();
        await StageAsync(created);
        _producer.FailWhen = _ => true;

        for (var attempt = 0; attempt < 3; attempt++)
        {
            await Relay.RelayOnceAsync(_ct);
            _time.Advance(TimeSpan.FromMinutes(5));
        }

        var row = await WithDbAsync(db => db.Set<OutboxMessage>().SingleAsync(_ct));
        row.Attempts.Should().Be(3);
        row.DeadLetteredOnUtc.Should().NotBeNull();

        _producer.FailWhen = _ => false;
        (await Relay.RelayOnceAsync(_ct)).Should().Be(0);
    }

    [Fact]
    public async Task A_claimed_message_is_not_claimed_again_until_its_lease_expires()
    {
        await StageAsync(NewWidget());
        await using var scope = _provider.CreateAsyncScope();
        var store = scope.ServiceProvider.GetRequiredService<IOutboxStore>();
        var now = _time.GetUtcNow().UtcDateTime;

        (await store.ClaimBatchAsync(10, TimeSpan.FromSeconds(30), now, _ct)).Should().HaveCount(1);
        (await store.ClaimBatchAsync(10, TimeSpan.FromSeconds(30), now.AddSeconds(5), _ct)).Should().BeEmpty();
        (await store.ClaimBatchAsync(10, TimeSpan.FromSeconds(30), now.AddSeconds(31), _ct)).Should().HaveCount(1);
    }

    [Fact]
    public async Task The_published_message_carries_the_trace_context_it_was_staged_in()
    {
        using var activity = new System.Diagnostics.Activity("request").SetIdFormat(System.Diagnostics.ActivityIdFormat.W3C).Start();
        await StageAsync(NewWidget());
        activity.Stop();

        await Relay.RelayOnceAsync(_ct);

        _producer.Sent.Single().Headers[EventHeaders.TraceParent].Should().Be(activity.Id);
    }

    [Fact]
    public async Task Old_published_and_inbox_rows_are_cleaned_up()
    {
        await StageAsync(NewWidget());
        await Relay.RelayOnceAsync(_ct);
        await using (var scope = _provider.CreateAsyncScope())
        {
            var db = scope.ServiceProvider.GetRequiredService<ShopDbContext>();
            db.Add(new InboxMessage { EventId = Guid.NewGuid(), Consumer = "c", EventName = "e", ProcessedOnUtc = _time.GetUtcNow().UtcDateTime });
            await db.SaveChangesAsync(_ct);
        }

        await using var cleanupScope = _provider.CreateAsyncScope();
        var store = cleanupScope.ServiceProvider.GetRequiredService<IOutboxStore>();
        var later = _time.GetUtcNow().UtcDateTime.AddMinutes(1);

        (await store.DeleteOldAsync(later, later, _ct)).Should().Be(2);
    }

    [Fact]
    public async Task The_backlog_counts_pending_and_dead_lettered_messages()
    {
        var created = NewWidget();
        await StageAsync(created, NewWidget());
        await using var scope = _provider.CreateAsyncScope();

        var backlog = await scope.ServiceProvider.GetRequiredService<IOutboxStore>().GetBacklogAsync(_ct);

        backlog.Pending.Should().Be(2);
        backlog.DeadLettered.Should().Be(0);
        backlog.OldestPendingOccurredOnUtc.Should().NotBeNull();
    }

    // ---- inbox ----

    private Task<DispatchOutcome> DeliverAsync(WidgetCreated e, string consumer = "warehouse") =>
        _provider.GetRequiredService<IMessageDispatcher>().DispatchAsync(
            new IncomingMessage("widgets", e.WidgetId.ToString(), new JsonEventSerializer().Serialize(e, typeof(WidgetCreated)),
                new Dictionary<string, string> { [EventHeaders.EventName] = "tests.widget-created.v1" }),
            consumer, _ct);

    [Fact]
    public async Task A_redelivered_event_is_handled_once()
    {
        var created = NewWidget();

        await DeliverAsync(created);
        await DeliverAsync(created);

        _log.Calls.Should().Be(1);
        (await WithDbAsync(db => db.Widgets.CountAsync(_ct))).Should().Be(1);
        var mark = await WithDbAsync(db => db.Set<InboxMessage>().SingleAsync(_ct));
        mark.EventId.Should().Be(created.EventId);
        mark.Consumer.Should().Be("warehouse");
        mark.EventName.Should().Be("tests.widget-created.v1");
    }

    [Fact]
    public async Task A_failing_handler_leaves_no_changes_no_outbox_rows_and_no_inbox_mark()
    {
        _log.FailAfterSave = true;

        var deliver = () => DeliverAsync(NewWidget());

        await deliver.Should().ThrowAsync<InvalidOperationException>();
        (await WithDbAsync(db => db.Widgets.CountAsync(_ct))).Should().Be(0);
        (await WithDbAsync(db => db.Set<OutboxMessage>().CountAsync(_ct))).Should().Be(0);
        (await WithDbAsync(db => db.Set<InboxMessage>().CountAsync(_ct))).Should().Be(0);
    }

    [Fact]
    public async Task Consuming_and_publishing_commit_together()
    {
        var created = NewWidget();

        await DeliverAsync(created);

        var staged = await WithDbAsync(db => db.Set<OutboxMessage>().SingleAsync(_ct));
        staged.EventName.Should().Be("tests.widget-ordered.v1");
        staged.Topic.Should().Be("orders");
        (await WithDbAsync(db => db.Set<InboxMessage>().CountAsync(_ct))).Should().Be(1);
    }

    public async ValueTask DisposeAsync()
    {
        await _provider.DisposeAsync();
        await _connection.DisposeAsync();
    }
}
