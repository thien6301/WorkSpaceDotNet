using Kafka.POC.Application.Abstractions;
using Kafka.POC.Application.Services;
using Kafka.POC.Shared.Constants;
using Kafka.POC.Shared.Events;
using Kafka.POC.Shared.Events.Payloads;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;

namespace Kafka.POC.Application.Handlers;

public sealed class OrderCreatedEventHandler(
    IEventSerializer serializer,
    ICommissionService commissionService,
    ILogger<OrderCreatedEventHandler> logger) : IEventHandler
{
    public string EventType => EventTypes.OrderCreated;
    public string EventVersion => "1.0";

    public async Task HandleAsync(IntegrationEventEnvelope envelope, CancellationToken cancellationToken = default)
    {
        var payload = serializer.DeserializePayload<OrderCreatedPayloadV1>(envelope.Payload)
            ?? throw new EventProcessingException("Invalid OrderCreated payload.", FailureKind.Permanent);

        if (payload.OrderId.StartsWith("FAIL-PERMANENT", StringComparison.OrdinalIgnoreCase))
        {
            throw new EventProcessingException("Simulated permanent failure.", FailureKind.Permanent);
        }

        if (payload.OrderId.StartsWith("FAIL-TRANSIENT", StringComparison.OrdinalIgnoreCase))
        {
            throw new EventProcessingException("Simulated transient failure.", FailureKind.Transient);
        }

        using var scope = logger.BeginScope(new Dictionary<string, object>
        {
            ["EventId"] = envelope.Metadata.EventId,
            ["CorrelationId"] = envelope.Metadata.CorrelationId,
            ["HandlerName"] = nameof(OrderCreatedEventHandler)
        });

        await commissionService.CalculateFromOrderAsync(payload, envelope.Metadata.EventId, cancellationToken);
    }
}

public sealed class EventDispatcher(IEnumerable<IEventHandler> handlers, ILogger<EventDispatcher> logger) : IEventDispatcher
{
    private readonly Dictionary<string, IEventHandler> _handlers = handlers.ToDictionary(
        h => $"{h.EventType}:{h.EventVersion}",
        h => h);

    public async Task DispatchAsync(IntegrationEventEnvelope envelope, CancellationToken cancellationToken = default)
    {
        var key = $"{envelope.Metadata.EventType}:{envelope.Metadata.EventVersion}";

        if (!_handlers.TryGetValue(key, out var handler))
        {
            logger.LogWarning("No handler registered for {EventType} v{EventVersion}", envelope.Metadata.EventType, envelope.Metadata.EventVersion);
            throw new EventProcessingException($"No handler for {key}.", FailureKind.Permanent);
        }

        await handler.HandleAsync(envelope, cancellationToken);
    }
}

public static class ApplicationDependencyInjection
{
    public static IServiceCollection AddApplication(this IServiceCollection services)
    {
        services.AddScoped<IOrderService, OrderService>();
        services.AddScoped<ICommissionService, CommissionService>();
        services.AddScoped<IEventDispatcher, EventDispatcher>();
        services.AddScoped<IEventHandler, OrderCreatedEventHandler>();
        return services;
    }
}
