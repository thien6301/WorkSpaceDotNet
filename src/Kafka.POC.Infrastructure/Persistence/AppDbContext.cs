using Kafka.POC.Application.Abstractions;
using Kafka.POC.Domain.Entities;
using Microsoft.EntityFrameworkCore;

namespace Kafka.POC.Infrastructure.Persistence;

public sealed class AppDbContext(DbContextOptions<AppDbContext> options) : DbContext(options)
{
    public DbSet<Order> Orders => Set<Order>();
    public DbSet<Member> Members => Set<Member>();
    public DbSet<Commission> Commissions => Set<Commission>();
    public DbSet<OutboxMessage> OutboxMessages => Set<OutboxMessage>();
    public DbSet<InboxMessage> InboxMessages => Set<InboxMessage>();

    protected override void OnModelCreating(ModelBuilder modelBuilder)
    {
        modelBuilder.Entity<Order>(entity =>
        {
            entity.HasKey(x => x.Id);
            entity.HasIndex(x => x.OrderNumber).IsUnique();
        });

        modelBuilder.Entity<Commission>(entity =>
        {
            entity.HasKey(x => x.Id);
            entity.HasIndex(x => x.SourceEventId).IsUnique();
        });

        modelBuilder.Entity<OutboxMessage>(entity =>
        {
            entity.HasKey(x => x.Id);
            entity.HasIndex(x => x.Status);
            entity.HasIndex(x => x.EventId).IsUnique();
        });

        modelBuilder.Entity<InboxMessage>(entity =>
        {
            entity.HasKey(x => x.EventId);
        });
    }
}

public enum OutboxStatus
{
    Pending = 0,
    Published = 1,
    Failed = 2
}

public sealed class OutboxMessage
{
    public Guid Id { get; set; }
    public Guid EventId { get; set; }
    public string EventType { get; set; } = string.Empty;
    public string EventVersion { get; set; } = string.Empty;
    public string Topic { get; set; } = string.Empty;
    public string PayloadJson { get; set; } = string.Empty;
    public string CorrelationId { get; set; } = string.Empty;
    public string PartitionKey { get; set; } = string.Empty;
    public OutboxStatus Status { get; set; } = OutboxStatus.Pending;
    public int RetryCount { get; set; }
    public string? Error { get; set; }
    public DateTime CreatedAt { get; set; } = DateTime.UtcNow;
    public DateTime? PublishedAt { get; set; }
}

public sealed class InboxMessage
{
    public Guid EventId { get; set; }
    public string EventType { get; set; } = string.Empty;
    public string HandlerName { get; set; } = string.Empty;
    public DateTime ProcessedAt { get; set; } = DateTime.UtcNow;
}

public sealed class OutboxRepository(AppDbContext dbContext) : IOutboxRepository
{
    public async Task AddAsync(OutboxMessageDto message, CancellationToken cancellationToken = default)
    {
        dbContext.OutboxMessages.Add(new OutboxMessage
        {
            Id = message.Id,
            EventId = message.EventId,
            EventType = message.EventType,
            EventVersion = message.EventVersion,
            Topic = message.Topic,
            PayloadJson = message.PayloadJson,
            CorrelationId = message.CorrelationId,
            PartitionKey = message.PartitionKey,
            RetryCount = message.RetryCount
        });

        await dbContext.SaveChangesAsync(cancellationToken);
    }

    public async Task<IReadOnlyList<OutboxMessageDto>> GetPendingAsync(int batchSize, CancellationToken cancellationToken = default)
    {
        var messages = await dbContext.OutboxMessages
            .Where(x => x.Status == OutboxStatus.Pending)
            .OrderBy(x => x.CreatedAt)
            .Take(batchSize)
            .ToListAsync(cancellationToken);

        return messages.Select(x => new OutboxMessageDto(
            x.Id,
            x.EventId,
            x.EventType,
            x.EventVersion,
            x.Topic,
            x.PayloadJson,
            x.CorrelationId,
            x.PartitionKey,
            x.CreatedAt,
            x.RetryCount)).ToList();
    }

    public async Task MarkPublishedAsync(Guid id, CancellationToken cancellationToken = default)
    {
        var message = await dbContext.OutboxMessages.FirstOrDefaultAsync(x => x.Id == id, cancellationToken);
        if (message is null)
        {
            return;
        }

        message.Status = OutboxStatus.Published;
        message.PublishedAt = DateTime.UtcNow;
        await dbContext.SaveChangesAsync(cancellationToken);
    }

    public async Task MarkFailedAsync(Guid id, string error, CancellationToken cancellationToken = default)
    {
        var message = await dbContext.OutboxMessages.FirstOrDefaultAsync(x => x.Id == id, cancellationToken);
        if (message is null)
        {
            return;
        }

        message.Status = OutboxStatus.Failed;
        message.Error = error;
        await dbContext.SaveChangesAsync(cancellationToken);
    }
}

public sealed class InboxRepository(AppDbContext dbContext) : IInboxRepository
{
    public Task<bool> ExistsAsync(Guid eventId, CancellationToken cancellationToken = default) =>
        dbContext.InboxMessages.AnyAsync(x => x.EventId == eventId, cancellationToken);

    public async Task AddAsync(InboxMessageDto message, CancellationToken cancellationToken = default)
    {
        dbContext.InboxMessages.Add(new InboxMessage
        {
            EventId = message.EventId,
            EventType = message.EventType,
            HandlerName = message.HandlerName,
            ProcessedAt = message.ProcessedAt
        });

        await dbContext.SaveChangesAsync(cancellationToken);
    }
}

public sealed class CommissionRepository(AppDbContext dbContext) : ICommissionRepository
{
    public async Task AddAsync(Commission commission, CancellationToken cancellationToken = default)
    {
        dbContext.Commissions.Add(commission);
        await dbContext.SaveChangesAsync(cancellationToken);
    }

    public Task<bool> ExistsForEventAsync(Guid eventId, CancellationToken cancellationToken = default) =>
        dbContext.Commissions.AnyAsync(x => x.SourceEventId == eventId, cancellationToken);
}

public sealed class OrderRepository(AppDbContext dbContext) : IOrderRepository
{
    public async Task AddAsync(Order order, CancellationToken cancellationToken = default)
    {
        dbContext.Orders.Add(order);
        await dbContext.SaveChangesAsync(cancellationToken);
    }
}
