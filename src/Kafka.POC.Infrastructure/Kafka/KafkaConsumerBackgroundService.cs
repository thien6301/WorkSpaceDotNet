using System.Diagnostics;
using System.Text;
using System.Text.Json;
using Confluent.Kafka;
using Kafka.POC.Application.Abstractions;
using Kafka.POC.Infrastructure.Configuration;
using Kafka.POC.Infrastructure.Observability;
using Kafka.POC.Shared.Constants;
using Kafka.POC.Shared.Events;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace Kafka.POC.Infrastructure.Kafka;

public sealed class KafkaConsumerBackgroundService(
    IServiceScopeFactory scopeFactory,
    IConsumer<string, byte[]> consumer,
    IEventSerializer serializer,
    IOptions<KafkaOptions> options,
    ILogger<KafkaConsumerBackgroundService> logger) : BackgroundService
{
    private readonly KafkaOptions _options = options.Value;
    private readonly ActivitySource _activitySource = new(KafkaTelemetry.ActivitySourceName);

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var topics = _options.SubscribeTopics
                    .Where(static t => !string.IsNullOrWhiteSpace(t))
            .Distinct(StringComparer.Ordinal)
                    .ToArray();

        if (topics.Length == 0)
        {
            throw new InvalidOperationException(
                                "Kafka:SubscribeTopics is empty. Check appsettings.json for the Consumer project.");
        }

        logger.LogInformation(
            "Kafka consumer subscribed to {Topics} (group={GroupId})",
            string.Join(", ", topics),
            _options.Consumer.GroupId);

        consumer.Subscribe(topics);

        try
        {
            while (!stoppingToken.IsCancellationRequested)
            {
                try
                {
                    var consumeResult = consumer.Consume(stoppingToken);
                    if (consumeResult is null)
                    {
                        continue;
                    }

                    await ProcessMessageAsync(consumeResult, stoppingToken);
                }
                catch (ConsumeException ex) when (!stoppingToken.IsCancellationRequested)
                {
                    logger.LogError(ex, "Kafka consume error: {Reason}", ex.Error.Reason);
                    await Task.Delay(TimeSpan.FromSeconds(1), stoppingToken);
                }
                catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
                {
                    break;
                }
            }
        }
        finally
        {
            logger.LogInformation("Kafka consumer shutting down gracefully");
            consumer.Close();
        }
    }

    private async Task ProcessMessageAsync(ConsumeResult<string, byte[]> consumeResult, CancellationToken cancellationToken)
    {
        var topic = consumeResult.Topic;
        var partition = consumeResult.Partition.Value;
        var offset = consumeResult.Offset.Value;
        var retryCount = GetHeaderInt(consumeResult.Message.Headers, KafkaHeaders.RetryCount);

        logger.LogDebug(
            "Kafka.Consume.Received Topic={Topic} Partition={Partition} Offset={Offset} RetryCount={RetryCount}",
            topic,
            partition,
            offset,
            retryCount);

        var envelope = serializer.DeserializeEnvelope(consumeResult.Message.Value);
        if (envelope is null || string.IsNullOrWhiteSpace(envelope.Metadata.EventType))
        {
            await HandleInvalidMessageAsync(consumeResult, "Invalid envelope", cancellationToken);
            Commit(consumeResult);
            return;
        }

        if (retryCount > 0)
        {
            var backoffIndex = Math.Min(retryCount - 1, _options.Retry.BackoffMs.Length - 1);
            var delay = _options.Retry.BackoffMs[backoffIndex];
            await Task.Delay(delay, cancellationToken);
        }

        using var activity = _activitySource.StartActivity("kafka.consume", ActivityKind.Consumer);
        activity?.SetTag("messaging.system", "kafka");
        activity?.SetTag("messaging.destination.name", topic);
        activity?.SetTag("event.id", envelope.Metadata.EventId.ToString());
        activity?.SetTag("correlation.id", envelope.Metadata.CorrelationId);

        var stopwatch = Stopwatch.StartNew();

        try
        {
            using var scope = scopeFactory.CreateScope();
            var dispatcher = scope.ServiceProvider.GetRequiredService<IEventDispatcher>();
            await dispatcher.DispatchAsync(envelope, cancellationToken);

            stopwatch.Stop();
            Commit(consumeResult);

            KafkaMetrics.ConsumeSuccess.Add(1);
            KafkaMetrics.ConsumeLatency.Record(stopwatch.ElapsedMilliseconds);

            logger.LogInformation(
                "Kafka.Consume.Success EventId={EventId} CorrelationId={CorrelationId} Topic={Topic} Partition={Partition} Offset={Offset} DurationMs={DurationMs}",
                envelope.Metadata.EventId,
                envelope.Metadata.CorrelationId,
                topic,
                partition,
                offset,
                stopwatch.ElapsedMilliseconds);
        }
        catch (EventProcessingException ex)
        {
            stopwatch.Stop();
            await HandleProcessingFailureAsync(consumeResult, envelope, ex, retryCount, cancellationToken);
        }
        catch (Exception ex)
        {
            stopwatch.Stop();
            await HandleProcessingFailureAsync(
                consumeResult,
                envelope,
                new EventProcessingException(ex.Message, FailureKind.Transient, ex),
                retryCount,
                                cancellationToken);
        }
    }

    private async Task HandleProcessingFailureAsync(
        ConsumeResult<string, byte[]> consumeResult,
        IntegrationEventEnvelope envelope,
        EventProcessingException exception,
        int retryCount,
        CancellationToken cancellationToken)
    {
        var originalTopic = GetHeader(consumeResult.Message.Headers, KafkaHeaders.OriginalTopic) ?? consumeResult.Topic;
        if (originalTopic.EndsWith(_options.Retry.RetryTopicSuffix, StringComparison.Ordinal))
        {
            originalTopic = originalTopic[..^(_options.Retry.RetryTopicSuffix.Length)];
        }

        using var scope = scopeFactory.CreateScope();
        var publisher = scope.ServiceProvider.GetRequiredService<IKafkaEventPublisher>();
        var topicResolver = scope.ServiceProvider.GetRequiredService<ITopicNameResolver>();

        var nextRetryCount = retryCount + 1;
        var shouldRetry = _options.Retry.Enabled &&
                          exception.FailureKind == FailureKind.Transient &&
                          nextRetryCount <= _options.Retry.MaxAttempts;

        if (shouldRetry)
        {
            KafkaMetrics.RetryTotal.Add(1);
            var retryTopic = topicResolver.ResolveRetryTopic(originalTopic);
            var headers = CloneHeaders(consumeResult.Message.Headers);
            SetHeader(headers, KafkaHeaders.RetryCount, nextRetryCount.ToString());
            SetHeader(headers, KafkaHeaders.OriginalTopic, originalTopic);
            SetHeader(headers, KafkaHeaders.ErrorMessage, exception.Message);

            var partitionKey = consumeResult.Message.Key ?? envelope.Metadata.EventId.ToString();

            await ((KafkaEventPublisher)publisher).PublishRawAsync(
                retryTopic,
                partitionKey,
                consumeResult.Message.Value,
                headers,
                cancellationToken);

            logger.LogWarning(
                exception,
                "Kafka.Consume.Retry EventId={EventId} RetryCount={RetryCount} NextTopic={Topic}",
                envelope.Metadata.EventId,
                nextRetryCount,
                retryTopic);

            Commit(consumeResult);
            return;
        }

        if (_options.Dlq.Enabled)
        {
            KafkaMetrics.DlqTotal.Add(1);
            var dlqTopic = topicResolver.ResolveDlqTopic(originalTopic);
            var headers = CloneHeaders(consumeResult.Message.Headers);
            SetHeader(headers, KafkaHeaders.RetryCount, retryCount.ToString());
            SetHeader(headers, KafkaHeaders.OriginalTopic, originalTopic);
            SetHeader(headers, KafkaHeaders.ErrorMessage, exception.Message);

            var dlqPayload = JsonSerializer.SerializeToUtf8Bytes(new
            {
                envelope.Metadata,
                envelope.Payload,
                error = exception.Message,
                stackTrace = _options.Dlq.IncludeStackTrace ? exception.ToString() : null,
                originalTopic,
                partition = consumeResult.Partition.Value,
                offset = consumeResult.Offset.Value
            });

            await ((KafkaEventPublisher)publisher).PublishRawAsync(
                dlqTopic,
                consumeResult.Message.Key ?? envelope.Metadata.EventId.ToString(),
                dlqPayload,
                headers,
                cancellationToken);

            logger.LogError(
                exception,
                "Kafka.Consume.Dlq EventId={EventId} CorrelationId={CorrelationId} OriginalTopic={OriginalTopic}",
                envelope.Metadata.EventId,
                envelope.Metadata.CorrelationId,
                originalTopic);
        }

        Commit(consumeResult);
    }

    private async Task HandleInvalidMessageAsync(
        ConsumeResult<string, byte[]> consumeResult,
        string error,
        CancellationToken cancellationToken)
    {
        if (!_options.Dlq.Enabled)
        {
            return;
        }

        using var scope = scopeFactory.CreateScope();
        var publisher = scope.ServiceProvider.GetRequiredService<IKafkaEventPublisher>();
        var topicResolver = scope.ServiceProvider.GetRequiredService<ITopicNameResolver>();

        var originalTopic = consumeResult.Topic;
        if (originalTopic.EndsWith(_options.Retry.RetryTopicSuffix, StringComparison.Ordinal))
        {
            originalTopic = originalTopic[..^(_options.Retry.RetryTopicSuffix.Length)];
        }

        var dlqTopic = topicResolver.ResolveDlqTopic(originalTopic);
        var headers = new Headers
        {
            { KafkaHeaders.ErrorMessage, Encoding.UTF8.GetBytes(error) },
            { KafkaHeaders.OriginalTopic, Encoding.UTF8.GetBytes(originalTopic) }
        };

        await ((KafkaEventPublisher)publisher).PublishRawAsync(
            dlqTopic,
            consumeResult.Message.Key ?? Guid.NewGuid().ToString(),
            consumeResult.Message.Value,
            headers,
            cancellationToken);

        KafkaMetrics.DlqTotal.Add(1);
        logger.LogError("Kafka.Consume.Dlq Invalid message sent to {DlqTopic}: {Error}", dlqTopic, error);
    }

    private void Commit(ConsumeResult<string, byte[]> consumeResult)
    {
        consumer.Commit(consumeResult);
    }

    private static Headers CloneHeaders(Headers? headers)
    {
        var clone = new Headers();
        if (headers is null)
        {
            return clone;
        }

        foreach (var header in headers)
        {
            clone.Add(header.Key, header.GetValueBytes());
        }

        return clone;
    }

    private static void SetHeader(Headers headers, string key, string value)
    {
        headers.Remove(key);
        headers.Add(key, Encoding.UTF8.GetBytes(value));
    }

    private static string? GetHeader(Headers? headers, string key)
    {
        if (headers is null)
        {
            return null;
        }

        var header = headers.FirstOrDefault(h => h.Key == key);
        return header is null ? null : Encoding.UTF8.GetString(header.GetValueBytes());
    }

    private static int GetHeaderInt(Headers? headers, string key)
    {
        var value = GetHeader(headers, key);
        return int.TryParse(value, out var result) ? result : 0;
    }
}


#region Producer Published
public sealed class OutboxProcessorBackgroundService(
    IServiceScopeFactory scopeFactory,
    ILogger<OutboxProcessorBackgroundService> logger) : BackgroundService
{
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        logger.LogInformation("Outbox processor started");

        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                using var scope = scopeFactory.CreateScope();
                var outboxRepository = scope.ServiceProvider.GetRequiredService<IOutboxRepository>();
                var publisher = scope.ServiceProvider.GetRequiredService<IKafkaEventPublisher>();
                var serializer = scope.ServiceProvider.GetRequiredService<IEventSerializer>();

                var pendingMessages = await outboxRepository.GetPendingAsync(50, stoppingToken);

                foreach (var message in pendingMessages)
                {
                    try
                    {
                        var envelope = serializer.DeserializeEnvelope(Encoding.UTF8.GetBytes(message.PayloadJson));
                        if (envelope is null)
                        {
                            await outboxRepository.MarkFailedAsync(message.Id, "Invalid payload JSON", stoppingToken);
                            continue;
                        }

                        var headers = new Headers
                        {
                            { KafkaHeaders.EventId, Encoding.UTF8.GetBytes(envelope.Metadata.EventId.ToString()) },
                            { KafkaHeaders.EventType, Encoding.UTF8.GetBytes(envelope.Metadata.EventType) },
                            { KafkaHeaders.EventVersion, Encoding.UTF8.GetBytes(envelope.Metadata.EventVersion) },
                            { KafkaHeaders.CorrelationId, Encoding.UTF8.GetBytes(envelope.Metadata.CorrelationId) }
                        };

                        await ((KafkaEventPublisher)publisher).PublishRawAsync(
                            message.Topic,
                            message.PartitionKey,
                            Encoding.UTF8.GetBytes(message.PayloadJson),
                            headers,
                            stoppingToken);

                        await outboxRepository.MarkPublishedAsync(message.Id, stoppingToken);
                    }
                    catch (Exception ex)
                    {
                        logger.LogError(ex, "Failed to publish outbox message {OutboxId}", message.Id);
                        await outboxRepository.MarkFailedAsync(message.Id, ex.Message, stoppingToken);
                    }
                }
            }
            catch (Exception ex) when (!stoppingToken.IsCancellationRequested)
            {
                logger.LogError(ex, "Outbox processor loop error");
            }

            await Task.Delay(TimeSpan.FromSeconds(1), stoppingToken);
        }
    }
}
#endregion
