using System.Diagnostics.Metrics;

namespace Kafka.POC.Infrastructure.Observability;

public static class KafkaTelemetry
{
    public const string ActivitySourceName = "Kafka.POC";
    public const string MeterName = "Kafka.POC";
}

public static class KafkaMetrics
{
    private static readonly Meter Meter = new(KafkaTelemetry.MeterName);

    public static readonly Counter<long> PublishSuccess = Meter.CreateCounter<long>("kafka_producer_publish_success_total");
    public static readonly Counter<long> PublishFailed = Meter.CreateCounter<long>("kafka_producer_publish_failed_total");
    public static readonly Counter<long> ConsumeSuccess = Meter.CreateCounter<long>("kafka_consumer_consume_success_total");
    public static readonly Counter<long> RetryTotal = Meter.CreateCounter<long>("kafka_consumer_retry_total");
    public static readonly Counter<long> DlqTotal = Meter.CreateCounter<long>("kafka_consumer_dlq_total");
    public static readonly Histogram<double> PublishLatency = Meter.CreateHistogram<double>("kafka_producer_latency_ms");
    public static readonly Histogram<double> ConsumeLatency = Meter.CreateHistogram<double>("kafka_consumer_latency_ms");
}
