using System.Text.Json;
using System.Text.Json.Serialization;
using Kafka.POC.Application.Abstractions;
using Kafka.POC.Infrastructure.Configuration;
using Microsoft.Extensions.Options;
using Kafka.POC.Shared.Events;

namespace Kafka.POC.Infrastructure.Serialization;

public sealed class JsonEventSerializer : IEventSerializer
{
    private static readonly JsonSerializerOptions SerializerOptions = new()
    {
        PropertyNamingPolicy = JsonNamingPolicy.CamelCase,
        DefaultIgnoreCondition = JsonIgnoreCondition.WhenWritingNull,
        WriteIndented = false
    };

    public byte[] Serialize<TPayload>(IntegrationEvent<TPayload> integrationEvent)
        where TPayload : IIntegrationEventPayload
    {
        return JsonSerializer.SerializeToUtf8Bytes(integrationEvent, SerializerOptions);
    }

    public IntegrationEventEnvelope? DeserializeEnvelope(ReadOnlySpan<byte> data)
    {
        using var document = JsonDocument.Parse(data.ToArray());
        var root = document.RootElement;

        if (!root.TryGetProperty("metadata", out var metadataElement) ||
            !root.TryGetProperty("payload", out var payloadElement))
        {
            return null;
        }

        var metadata = metadataElement.Deserialize<EventMetadata>(SerializerOptions);
        if (metadata is null)
        {
            return null;
        }

        var payload = JsonSerializer.Deserialize<object>(payloadElement.GetRawText(), SerializerOptions);
        if (payload is null)
        {
            return null;
        }

        return new IntegrationEventEnvelope
        {
            Metadata = metadata,
            Payload = payload
        };
    }

    public TPayload? DeserializePayload<TPayload>(object payload)
        where TPayload : class, IIntegrationEventPayload
    {
        if (payload is JsonElement element)
        {
            return element.Deserialize<TPayload>(SerializerOptions);
        }

        var json = JsonSerializer.Serialize(payload, SerializerOptions);
        return JsonSerializer.Deserialize<TPayload>(json, SerializerOptions);
    }
}

public sealed class TopicNameResolver(IOptions<KafkaOptions> options) : ITopicNameResolver
{
    private readonly KafkaOptions _options = options.Value;

    public string Resolve(string eventType, string eventVersion)
    {
        return eventType switch
        {
            Shared.Constants.EventTypes.OrderCreated => _options.Topics.OrderCreated,
            Shared.Constants.EventTypes.PaymentCompleted => _options.Topics.PaymentCompleted,
            Shared.Constants.EventTypes.MemberActivated => _options.Topics.MemberActivated,
            Shared.Constants.EventTypes.CommissionCalculated => _options.Topics.CommissionCalculated,
            _ => throw new InvalidOperationException($"Unknown event type: {eventType}")
        };
    }

    public string ResolveRetryTopic(string originalTopic) =>
        $"{originalTopic}{_options.Retry.RetryTopicSuffix}";

    public string ResolveDlqTopic(string originalTopic) =>
        $"{originalTopic}{_options.Dlq.TopicSuffix}";
}
