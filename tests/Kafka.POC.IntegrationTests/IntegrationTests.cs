using FluentAssertions;
using Kafka.POC.Infrastructure.Persistence;
using Microsoft.EntityFrameworkCore;
using Testcontainers.Kafka;
using Testcontainers.MsSql;

namespace Kafka.POC.IntegrationTests;

public class IntegrationTestFixture : IAsyncLifetime
{
    private MsSqlContainer? _sqlServer;
    private KafkaContainer? _kafka;

    public string SqlConnectionString => _sqlServer!.GetConnectionString();
    public string KafkaBootstrapServers => _kafka!.GetBootstrapAddress();

    public async Task InitializeAsync()
    {
        _sqlServer = new MsSqlBuilder("mcr.microsoft.com/mssql/server:2022-latest")
            .WithPassword("KafkaPoc@12345")
            .Build();

        _kafka = new KafkaBuilder("confluentinc/cp-kafka:7.7.0")
            .Build();

        await Task.WhenAll(_sqlServer.StartAsync(), _kafka.StartAsync());
    }

    public async Task DisposeAsync()
    {
        await Task.WhenAll(
            _sqlServer?.DisposeAsync().AsTask() ?? Task.CompletedTask,
            _kafka?.DisposeAsync().AsTask() ?? Task.CompletedTask);
    }
}

public class DatabaseIntegrationTests(IntegrationTestFixture fixture) : IClassFixture<IntegrationTestFixture>
{
    [Fact]
    public async Task AppDbContext_CreatesOutboxAndInboxTables()
    {
        var options = new DbContextOptionsBuilder<AppDbContext>()
            .UseSqlServer(fixture.SqlConnectionString)
            .Options;

        await using var db = new AppDbContext(options);
        await db.Database.EnsureCreatedAsync();

        (await db.OutboxMessages.AnyAsync()).Should().BeFalse();
        (await db.InboxMessages.AnyAsync()).Should().BeFalse();
    }

    [Fact]
    public void KafkaContainer_ProvidesBootstrapServers()
    {
        fixture.KafkaBootstrapServers.Should().NotBeNullOrWhiteSpace();
    }
}
