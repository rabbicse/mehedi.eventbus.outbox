using System.Collections.Concurrent;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Testcontainers.PostgreSql;

namespace Mehedi.EventBus.Outbox.Tests;

public sealed class PostgresFixture : IAsyncLifetime
{
    private readonly PostgreSqlContainer _container = new PostgreSqlBuilder("postgres:19-alpine").Build();

    public string ConnectionString => _container.GetConnectionString();

    public ValueTask InitializeAsync() => new(_container.StartAsync());

    public ValueTask DisposeAsync() => _container.DisposeAsync();
}

/// <summary>A producer that is safe to call from several relays at once.</summary>
public sealed class ConcurrentProducer : IEventProducer
{
    public ConcurrentQueue<OutgoingMessage> Sent { get; } = new();

    public async Task PublishAsync(OutgoingMessage message, CancellationToken cancellationToken = default)
    {
        await Task.Yield();
        Sent.Enqueue(message);
    }
}

[Trait("Category", "Integration")]
public sealed class PostgresTests(PostgresFixture postgres) : IClassFixture<PostgresFixture>, IAsyncLifetime
{
    private readonly CancellationToken _ct = TestContext.Current.CancellationToken;
    private readonly string _database = $"outbox_{Guid.NewGuid():N}";
    private readonly ConcurrentProducer _producer = new();
    private readonly HandlerLog _log = new();
    private ServiceProvider _provider = null!;

    public async ValueTask InitializeAsync()
    {
        var connectionString = new Npgsql.NpgsqlConnectionStringBuilder(postgres.ConnectionString) { Database = _database }.ConnectionString;
        var services = new ServiceCollection().AddLogging()
            .AddSingleton(_log)
            .AddSingleton<IEventProducer>(_producer)
            .AddDbContext<ShopDbContext>(o => o.UseNpgsql(connectionString));
        services.AddEventBus(bus => bus
            .AddOutbox<ShopDbContext>(o => o.BatchSize = 25)
            .AddInbox<ShopDbContext>()
            .AddEvent<WidgetOrdered>()
            .AddHandler<WidgetCreated, CreateWidgetHandler>());
        _provider = services.BuildServiceProvider();

        await using var scope = _provider.CreateAsyncScope();
        await scope.ServiceProvider.GetRequiredService<ShopDbContext>().Database.EnsureCreatedAsync(_ct);
    }

    private OutboxRelay<ShopDbContext> Relay => _provider.GetServices<IHostedService>().OfType<OutboxRelay<ShopDbContext>>().Single();

    [Fact]
    public async Task Competing_relays_publish_every_message_once_and_keep_each_keys_order()
    {
        const int keys = 10, perKey = 30;
        var baseTime = DateTime.UtcNow.AddMinutes(-5);
        await using (var scope = _provider.CreateAsyncScope())
        {
            var db = scope.ServiceProvider.GetRequiredService<ShopDbContext>();
            var outbox = scope.ServiceProvider.GetRequiredService<IOutbox>();
            for (var i = 0; i < perKey; i++)
            {
                for (var k = 0; k < keys; k++)
                {
                    outbox.Add("widgets", $"key-{k}", new WidgetCreated(Guid.NewGuid(), $"{k}:{i}") { OccurredOnUtc = baseTime.AddMilliseconds(i) });
                }
            }

            await db.SaveChangesAsync(_ct);
        }

        // Four relays share the table, as four instances of a service would.
        var relays = Enumerable.Range(0, 4).Select(_ => Task.Run(async () =>
        {
            while (await Relay.RelayOnceAsync(_ct) > 0 || _producer.Sent.Count < keys * perKey)
            {
                if (_producer.Sent.Count >= keys * perKey)
                {
                    break;
                }
            }
        }, _ct));
        await Task.WhenAll(relays).WaitAsync(TimeSpan.FromSeconds(60), _ct);

        var sent = _producer.Sent.ToList();
        sent.Select(m => m.EventId).Should().OnlyHaveUniqueItems().And.HaveCount(keys * perKey);
        foreach (var group in sent.GroupBy(m => m.Key))
        {
            group.Select(m => m.OccurredOnUtc).Should().BeInAscendingOrder($"messages of {group.Key} must keep their order");
        }
    }

    [Fact]
    public async Task Two_consumers_racing_on_one_event_change_the_database_once()
    {
        var created = new WidgetCreated(Guid.NewGuid(), "raced");
        var message = new IncomingMessage("widgets", created.WidgetId.ToString(), new JsonEventSerializer().Serialize(created, typeof(WidgetCreated)),
            new Dictionary<string, string> { [EventHeaders.EventName] = "tests.widget-created.v1" });
        var dispatcher = _provider.GetRequiredService<IMessageDispatcher>();

        // Both may run the handler; only one may commit. The loser fails and, on its retry, finds the inbox mark.
        var attempts = await Task.WhenAll(Enumerable.Range(0, 2).Select(_ => Task.Run(async () =>
        {
            try
            {
                await dispatcher.DispatchAsync(message, "warehouse", _ct);
                return true;
            }
            catch (DbUpdateException)
            {
                await dispatcher.DispatchAsync(message, "warehouse", _ct); // the transport's retry
                return false;
            }
        }, _ct)));

        attempts.Should().Contain(true);
        await using var scope = _provider.CreateAsyncScope();
        var db = scope.ServiceProvider.GetRequiredService<ShopDbContext>();
        (await db.Widgets.CountAsync(_ct)).Should().Be(1);
        (await db.Set<InboxMessage>().CountAsync(_ct)).Should().Be(1);
        (await db.Set<OutboxMessage>().CountAsync(_ct)).Should().Be(1, "the follow-up event is staged once");
    }

    public async ValueTask DisposeAsync()
    {
        await using (var scope = _provider.CreateAsyncScope())
        {
            await scope.ServiceProvider.GetRequiredService<ShopDbContext>().Database.EnsureDeletedAsync(CancellationToken.None);
        }

        await _provider.DisposeAsync();
    }
}
