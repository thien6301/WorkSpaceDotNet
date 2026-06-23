using Kafka.POC.Application.Abstractions;
using Kafka.POC.Shared.Events;
using Kafka.POC.Shared.Events.Payloads;

namespace Kafka.POC.Application.Services;

public interface IOrderService
{
    Task<Guid> CreateOrderAsync(CreateOrderRequest request, string correlationId, CancellationToken cancellationToken = default);
}

public sealed record CreateOrderRequest(
    string OrderId,
    string MemberId,
    decimal TotalAmount,
    string Currency,
    IReadOnlyList<OrderItemPayloadV1> Items,
    bool SimulateFailure = false,
    string? FailureMode = null);

public interface ICommissionService
{
    Task CalculateFromOrderAsync(OrderCreatedPayloadV1 payload, Guid eventId, CancellationToken cancellationToken = default);
}

public sealed class OrderService(
    IOutboxRepository outboxRepository,
    IOrderRepository orderRepository,
    IEventSerializer serializer,
    ITopicNameResolver topicNameResolver) : IOrderService
{
    public async Task<Guid> CreateOrderAsync(
        CreateOrderRequest request,
        string correlationId,
        CancellationToken cancellationToken = default)
    {
        var payload = new OrderCreatedPayloadV1(
            request.OrderId,
            request.MemberId,
            request.TotalAmount,
            request.Currency,
            request.Items);

        var integrationEvent = IntegrationEventFactory.CreateOrderCreated(payload, correlationId);
        var topic = topicNameResolver.Resolve(integrationEvent.Metadata.EventType, integrationEvent.Metadata.EventVersion);

        if (request.SimulateFailure && request.FailureMode == "invalid-payload")
        {
            integrationEvent = integrationEvent with
            {
                Metadata = integrationEvent.Metadata with { EventType = string.Empty }
            };
        }
        var payloadJson = System.Text.Encoding.UTF8.GetString(serializer.Serialize(integrationEvent));

        var order = new Domain.Entities.Order
        {
            Id = Guid.NewGuid(),
            OrderNumber = request.OrderId,
            MemberId = request.MemberId,
            TotalAmount = request.TotalAmount,
            Currency = request.Currency
        };

        await orderRepository.AddAsync(order, cancellationToken);

        var outboxMessage = new OutboxMessageDto(
            Guid.NewGuid(),
            integrationEvent.Metadata.EventId,
            integrationEvent.Metadata.EventType,
            integrationEvent.Metadata.EventVersion,
            topic,
            payloadJson,
            correlationId,
            payload.GetPartitionKey(),
            DateTime.UtcNow,
            0);

        await outboxRepository.AddAsync(outboxMessage, cancellationToken);

        if (request.SimulateFailure && request.FailureMode == "outbox-fail")
        {
            await outboxRepository.MarkFailedAsync(outboxMessage.Id, "Simulated outbox failure", cancellationToken);
        }

        return order.Id;
    }
}

public sealed class CommissionService(
    IInboxRepository inboxRepository,
    ICommissionRepository commissionRepository) : ICommissionService
{
    private const decimal DefaultRate = 0.05m;

    public async Task CalculateFromOrderAsync(
        OrderCreatedPayloadV1 payload,
        Guid eventId,
        CancellationToken cancellationToken = default)
    {
        if (await inboxRepository.ExistsAsync(eventId, cancellationToken))
        {
            return;
        }

        if (await commissionRepository.ExistsForEventAsync(eventId, cancellationToken))
        {
            return;
        }

        var commissionAmount = Math.Round(payload.TotalAmount * DefaultRate, 2);
        var commission = new Domain.Entities.Commission
        {
            Id = Guid.NewGuid(),
            OrderId = payload.OrderId,
            MemberId = payload.MemberId,
            Amount = commissionAmount,
            Rate = DefaultRate,
            Currency = payload.Currency,
            SourceEventId = eventId
        };

        await commissionRepository.AddAsync(commission, cancellationToken);
        await inboxRepository.AddAsync(
            new InboxMessageDto(eventId, Shared.Constants.EventTypes.OrderCreated, nameof(CommissionService), DateTime.UtcNow),
            cancellationToken);
    }
}
