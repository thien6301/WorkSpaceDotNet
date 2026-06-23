using Kafka.POC.Shared.Events;

namespace Kafka.POC.Application.Abstractions;

public interface IKafkaEventPublisher
{
    Task PublishAsync<TPayload>(
        IntegrationEvent<TPayload> integrationEvent,
        string topic,
        CancellationToken cancellationToken = default)
        where TPayload : IIntegrationEventPayload;

    Task PublishBatchAsync<TPayload>(
        IReadOnlyList<(IntegrationEvent<TPayload> Event, string Topic)> events,
        CancellationToken cancellationToken = default)
        where TPayload : IIntegrationEventPayload;
}

public interface IEventSerializer
{
    byte[] Serialize<TPayload>(IntegrationEvent<TPayload> integrationEvent)
        where TPayload : IIntegrationEventPayload;

    IntegrationEventEnvelope? DeserializeEnvelope(ReadOnlySpan<byte> data);

    TPayload? DeserializePayload<TPayload>(object payload)
        where TPayload : class, IIntegrationEventPayload;
}

public interface ITopicNameResolver
{
    string Resolve(string eventType, string eventVersion);
    string ResolveRetryTopic(string originalTopic);
    string ResolveDlqTopic(string originalTopic);
}

public interface IEventDispatcher
{
    Task DispatchAsync(IntegrationEventEnvelope envelope, CancellationToken cancellationToken = default);
}

public interface IEventHandler
{
    string EventType { get; }
    string EventVersion { get; }
    Task HandleAsync(IntegrationEventEnvelope envelope, CancellationToken cancellationToken = default);
}

public interface IOutboxRepository
{
    Task AddAsync(OutboxMessageDto message, CancellationToken cancellationToken = default);
    Task<IReadOnlyList<OutboxMessageDto>> GetPendingAsync(int batchSize, CancellationToken cancellationToken = default);
    Task MarkPublishedAsync(Guid id, CancellationToken cancellationToken = default);
    Task MarkFailedAsync(Guid id, string error, CancellationToken cancellationToken = default);
}

public interface IInboxRepository
{
    Task<bool> ExistsAsync(Guid eventId, CancellationToken cancellationToken = default);
    Task AddAsync(InboxMessageDto message, CancellationToken cancellationToken = default);
}

public interface ICommissionRepository
{
    Task AddAsync(Domain.Entities.Commission commission, CancellationToken cancellationToken = default);
    Task<bool> ExistsForEventAsync(Guid eventId, CancellationToken cancellationToken = default);
}

public interface IOrderRepository
{
    Task AddAsync(Domain.Entities.Order order, CancellationToken cancellationToken = default);
}

public sealed record OutboxMessageDto(
    Guid Id,
    Guid EventId,
    string EventType,
    string EventVersion,
    string Topic,
    string PayloadJson,
    string CorrelationId,
    string PartitionKey,
    DateTime CreatedAt,
    int RetryCount);

public sealed record InboxMessageDto(
    Guid EventId,
    string EventType,
    string HandlerName,
    DateTime ProcessedAt);

public enum FailureKind
{
    Transient,
    Permanent
}

public sealed class EventProcessingException : Exception
{
    public EventProcessingException(string message, FailureKind failureKind, Exception? innerException = null)
        : base(message, innerException)
    {
        FailureKind = failureKind;
    }

    public FailureKind FailureKind { get; }
}
