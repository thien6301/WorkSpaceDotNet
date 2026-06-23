using System.Diagnostics;
using System.Text;
using Confluent.Kafka;
using Kafka.POC.Application.Abstractions;
using Kafka.POC.Infrastructure.Configuration;
using Kafka.POC.Infrastructure.Observability;
using Kafka.POC.Shared.Constants;
using Kafka.POC.Shared.Events;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Polly;
using Polly.Retry;

namespace Kafka.POC.Infrastructure.Kafka;

public sealed class KafkaEventPublisher : IKafkaEventPublisher, IDisposable
{
    private readonly IProducer<string, byte[]> _producer;
    private readonly IEventSerializer _serializer;
    private readonly KafkaOptions _options;
    private readonly ILogger<KafkaEventPublisher> _logger;
    private readonly AsyncRetryPolicy _retryPolicy;
    private readonly ActivitySource _activitySource = new(KafkaTelemetry.ActivitySourceName);

    public KafkaEventPublisher(
        IProducer<string, byte[]> producer,
        IEventSerializer serializer,
        IOptions<KafkaOptions> options,
        ILogger<KafkaEventPublisher> logger)
    {
        _producer = producer;
        _serializer = serializer;
        _options = options.Value;
        _logger = logger;
        _retryPolicy = Policy
            .Handle<ProduceException<string, byte[]>>(ex => IsTransient(ex.Error.Code))
            .WaitAndRetryAsync(
                _options.Producer.Retries,
                attempt => TimeSpan.FromMilliseconds(Math.Pow(2, attempt) * 100),
                (exception, _, retryCount, _) =>
                {
                    _logger.LogWarning(exception, "Kafka publish retry {RetryCount}", retryCount);
                });
    }

    public Task PublishAsync<TPayload>(
        IntegrationEvent<TPayload> integrationEvent,
        string topic,
        CancellationToken cancellationToken = default)
        where TPayload : IIntegrationEventPayload
    {
        return PublishInternalAsync(integrationEvent, topic, integrationEvent.Payload.GetPartitionKey(), cancellationToken);
    }

    public async Task PublishBatchAsync<TPayload>(
        IReadOnlyList<(IntegrationEvent<TPayload> Event, string Topic)> events,
        CancellationToken cancellationToken = default)
        where TPayload : IIntegrationEventPayload
    {
        foreach (var item in events)
        {
            cancellationToken.ThrowIfCancellationRequested();
            await PublishInternalAsync(item.Event, item.Topic, item.Event.Payload.GetPartitionKey(), cancellationToken);
        }
    }

    public async Task PublishRawAsync(
        string topic,
        string partitionKey,
        byte[] payload,
        Headers headers,
        CancellationToken cancellationToken = default)
    {
        var message = new Message<string, byte[]>
        {
            Key = partitionKey,
            Value = payload,
            Headers = headers
        };

        var stopwatch = Stopwatch.StartNew();

        await _retryPolicy.ExecuteAsync(async () =>
        {
            cancellationToken.ThrowIfCancellationRequested();
            var result = await _producer.ProduceAsync(topic, message, cancellationToken);
            stopwatch.Stop();

            KafkaMetrics.PublishSuccess.Add(1);
            KafkaMetrics.PublishLatency.Record(stopwatch.ElapsedMilliseconds);

            _logger.LogInformation(
                "Kafka.Publish.Success Topic={Topic} Partition={Partition} Offset={Offset} LatencyMs={LatencyMs}",
                result.Topic,
                result.Partition.Value,
                result.Offset.Value,
                stopwatch.ElapsedMilliseconds);
        });
    }

    private async Task PublishInternalAsync<TPayload>(
        IntegrationEvent<TPayload> integrationEvent,
        string topic,
        string partitionKey,
        CancellationToken cancellationToken)
        where TPayload : IIntegrationEventPayload
    {
        using var activity = _activitySource.StartActivity("kafka.publish", ActivityKind.Producer);
        activity?.SetTag("messaging.system", "kafka");
        activity?.SetTag("messaging.destination.name", topic);
        activity?.SetTag("event.id", integrationEvent.Metadata.EventId.ToString());
        activity?.SetTag("correlation.id", integrationEvent.Metadata.CorrelationId);

        var payload = _serializer.Serialize(integrationEvent);
        var headers = BuildHeaders(integrationEvent.Metadata);
        var stopwatch = Stopwatch.StartNew();

        try
        {
            await _retryPolicy.ExecuteAsync(async () =>
            {
                cancellationToken.ThrowIfCancellationRequested();

                var message = new Message<string, byte[]>
                {
                    Key = partitionKey,
                    Value = payload,
                    Headers = headers
                };

                var result = await _producer.ProduceAsync(topic, message, cancellationToken);
                stopwatch.Stop();

                KafkaMetrics.PublishSuccess.Add(1);
                KafkaMetrics.PublishLatency.Record(stopwatch.ElapsedMilliseconds);

                _logger.LogInformation(
                    "Kafka.Publish.Success EventId={EventId} CorrelationId={CorrelationId} Topic={Topic} Partition={Partition} Offset={Offset} LatencyMs={LatencyMs}",
                    integrationEvent.Metadata.EventId,
                    integrationEvent.Metadata.CorrelationId,
                    result.Topic,
                    result.Partition.Value,
                    result.Offset.Value,
                    stopwatch.ElapsedMilliseconds);
            });
        }
        catch (Exception ex)
        {
            KafkaMetrics.PublishFailed.Add(1);
            _logger.LogError(
                ex,
                "Kafka.Publish.Failed EventId={EventId} CorrelationId={CorrelationId} Topic={Topic}",
                integrationEvent.Metadata.EventId,
                integrationEvent.Metadata.CorrelationId,
                topic);
            throw;
        }
    }

    private static Headers BuildHeaders(EventMetadata metadata)
    {
        var headers = new Headers
        {
            { KafkaHeaders.EventId, Encoding.UTF8.GetBytes(metadata.EventId.ToString()) },
            { KafkaHeaders.EventType, Encoding.UTF8.GetBytes(metadata.EventType) },
            { KafkaHeaders.EventVersion, Encoding.UTF8.GetBytes(metadata.EventVersion) },
            { KafkaHeaders.CorrelationId, Encoding.UTF8.GetBytes(metadata.CorrelationId) }
        };

        return headers;
    }

    private static bool IsTransient(ErrorCode code) =>
        code is ErrorCode.NetworkException
            or ErrorCode.RequestTimedOut
            or ErrorCode.NotLeaderForPartition
            or ErrorCode.LeaderNotAvailable
            or ErrorCode.BrokerNotAvailable;

    public void Dispose()
    {
        _producer.Flush(TimeSpan.FromSeconds(10));
        _producer.Dispose();
    }
}

public static class KafkaClientFactory
{
    public static ProducerConfig CreateProducerConfig(KafkaOptions options) =>
        new()
        {
            BootstrapServers = options.BootstrapServers,
            ClientId = $"{options.ClientId}-producer",
            Acks = Acks.All,
            EnableIdempotence = options.Producer.EnableIdempotence,
            MessageTimeoutMs = options.Producer.MessageTimeoutMs,
            CompressionType = Enum.Parse<CompressionType>(options.Producer.CompressionType, true),
            LingerMs = options.Producer.LingerMs,
            BatchSize = options.Producer.BatchSize
        };

    public static ConsumerConfig CreateConsumerConfig(KafkaOptions options) =>
        new()
        {
            BootstrapServers = options.BootstrapServers,
            GroupId = options.Consumer.GroupId,
            ClientId = $"{options.ClientId}-consumer",
            EnableAutoCommit = options.Consumer.EnableAutoCommit,
            AutoOffsetReset = Enum.Parse<AutoOffsetReset>(options.Consumer.AutoOffsetReset, true),
            MaxPollIntervalMs = options.Consumer.MaxPollIntervalMs,
            SessionTimeoutMs = options.Consumer.SessionTimeoutMs,
            FetchMinBytes = options.Consumer.FetchMinBytes,
            PartitionAssignmentStrategy = PartitionAssignmentStrategy.CooperativeSticky
        };
}
