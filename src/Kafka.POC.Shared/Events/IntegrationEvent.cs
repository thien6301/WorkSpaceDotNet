namespace Kafka.POC.Shared.Events;

public interface IIntegrationEventPayload
{
    string GetPartitionKey();
}

public sealed record EventMetadata
{
    public required Guid EventId { get; init; }
    public required string EventType { get; init; }
    public required string EventVersion { get; init; }
    public required string Source { get; init; }
    public required DateTime Timestamp { get; init; }
    public required string CorrelationId { get; init; }
    public string? CausationId { get; init; }
    public string ContentType { get; init; } = "application/json";
}

public sealed record IntegrationEvent<TPayload>(EventMetadata Metadata, TPayload Payload)
    where TPayload : IIntegrationEventPayload;

public sealed record IntegrationEventEnvelope
{
    public required EventMetadata Metadata { get; init; }
    public required object Payload { get; init; }
}
