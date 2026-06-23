using Kafka.POC.Shared.Constants;

namespace Kafka.POC.Shared.Events.Payloads;

public sealed record OrderItemPayloadV1(string ProductId, string ProductName, int Quantity, decimal UnitPrice);

public sealed record OrderCreatedPayloadV1(
    string OrderId,
    string MemberId,
    decimal TotalAmount,
    string Currency,
    IReadOnlyList<OrderItemPayloadV1> Items) : IIntegrationEventPayload
{
    public string GetPartitionKey() => OrderId;
}

public sealed record PaymentCompletedPayloadV1(
    string PaymentId,
    string OrderId,
    string MemberId,
    decimal Amount,
    string Currency,
    string PaymentMethod) : IIntegrationEventPayload
{
    public string GetPartitionKey() => OrderId;
}

public sealed record MemberActivatedPayloadV1(
    string MemberId,
    string MemberCode,
    string FullName,
    DateTime ActivatedAt) : IIntegrationEventPayload
{
    public string GetPartitionKey() => MemberId;
}

public sealed record CommissionCalculatedPayloadV1(
    string CommissionId,
    string OrderId,
    string MemberId,
    decimal Amount,
    decimal Rate,
    string Currency) : IIntegrationEventPayload
{
    public string GetPartitionKey() => MemberId;
}

public static class IntegrationEventFactory
{
    public static IntegrationEvent<OrderCreatedPayloadV1> CreateOrderCreated(
        OrderCreatedPayloadV1 payload,
        string correlationId,
        string? causationId = null)
    {
        return new IntegrationEvent<OrderCreatedPayloadV1>(
            new EventMetadata
            {
                EventId = Guid.NewGuid(),
                EventType = EventTypes.OrderCreated,
                EventVersion = "1.0",
                Source = EventSources.EShopOrderService,
                Timestamp = DateTime.UtcNow,
                CorrelationId = correlationId,
                CausationId = causationId
            },
            payload);
    }
}
