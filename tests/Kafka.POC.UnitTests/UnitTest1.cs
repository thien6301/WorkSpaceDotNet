using System.Text;
using System.Text.Json;
using Kafka.POC.Application.Abstractions;
using Kafka.POC.Shared.Constants;
using Kafka.POC.Shared.Events;
using Kafka.POC.Shared.Events.Payloads;
using FluentAssertions;
using Kafka.POC.Infrastructure.Serialization;

namespace Kafka.POC.UnitTests;

public class JsonEventSerializerTests
{
    private readonly JsonEventSerializer _serializer = new();

    [Fact]
    public void Serialize_And_DeserializeEnvelope_RoundTrips()
    {
        var payload = new OrderCreatedPayloadV1("ORD-1", "MBR-1", 1000, "VND", []);
        var integrationEvent = IntegrationEventFactory.CreateOrderCreated(payload, "corr-1");
        var bytes = _serializer.Serialize(integrationEvent);

        var envelope = _serializer.DeserializeEnvelope(bytes);

        envelope.Should().NotBeNull();
        envelope!.Metadata.EventType.Should().Be(EventTypes.OrderCreated);
        envelope.Metadata.CorrelationId.Should().Be("corr-1");
    }

    [Fact]
    public void DeserializePayload_ReturnsTypedPayload()
    {
        var payload = new OrderCreatedPayloadV1("ORD-2", "MBR-2", 2000, "VND", []);
        var element = JsonSerializer.SerializeToElement(payload, new JsonSerializerOptions { PropertyNamingPolicy = JsonNamingPolicy.CamelCase });

        var result = _serializer.DeserializePayload<OrderCreatedPayloadV1>(element);

        result.Should().NotBeNull();
        result!.OrderId.Should().Be("ORD-2");
    }
}

public class TopicNameResolverTests
{
    [Fact]
    public void ResolveRetryAndDlqTopics_AppendsSuffix()
    {
        var options = Microsoft.Extensions.Options.Options.Create(new Kafka.POC.Infrastructure.Configuration.KafkaOptions());
        var resolver = new TopicNameResolver(options);

        resolver.ResolveRetryTopic(TopicNames.OrderCreated).Should().Be(TopicNames.OrderCreatedRetry);
        resolver.ResolveDlqTopic(TopicNames.OrderCreated).Should().Be(TopicNames.OrderCreatedDlq);
    }
}

public class EventDispatcherTests
{
    [Fact]
    public async Task DispatchAsync_RoutesToRegisteredHandler()
    {
        var handler = new TestOrderCreatedHandler();
        var dispatcher = new Kafka.POC.Application.Handlers.EventDispatcher([handler], Microsoft.Extensions.Logging.Abstractions.NullLogger<Kafka.POC.Application.Handlers.EventDispatcher>.Instance);

        var envelope = new IntegrationEventEnvelope
        {
            Metadata = new EventMetadata
            {
                EventId = Guid.NewGuid(),
                EventType = EventTypes.OrderCreated,
                EventVersion = "1.0",
                Source = EventSources.EShopOrderService,
                Timestamp = DateTime.UtcNow,
                CorrelationId = "corr"
            },
            Payload = new OrderCreatedPayloadV1("ORD-OK", "MBR-1", 500, "VND", [])
        };

        await dispatcher.DispatchAsync(envelope);

        handler.Handled.Should().BeTrue();
    }

    private sealed class TestOrderCreatedHandler : IEventHandler
    {
        public bool Handled { get; private set; }
        public string EventType => EventTypes.OrderCreated;
        public string EventVersion => "1.0";

        public Task HandleAsync(IntegrationEventEnvelope envelope, CancellationToken cancellationToken = default)
        {
            Handled = true;
            return Task.CompletedTask;
        }
    }
}
