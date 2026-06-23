namespace Kafka.POC.Infrastructure.Configuration;

public sealed class KafkaOptions
{
    public const string SectionName = "Kafka";

    public string BootstrapServers { get; set; } = "localhost:9092";
    public string ClientId { get; set; } = "kafka-poc";
    public KafkaSecurityOptions Security { get; set; } = new();
    public KafkaProducerOptions Producer { get; set; } = new();
    public KafkaConsumerOptions Consumer { get; set; } = new();
    public KafkaTopicsOptions Topics { get; set; } = new();
    public KafkaRetryOptions Retry { get; set; } = new();
    public KafkaDlqOptions Dlq { get; set; } = new();
    public KafkaSerializationOptions Serialization { get; set; } = new();
    public string[] SubscribeTopics { get; set; } = [];
}

public sealed class KafkaSecurityOptions
{
    public bool Enabled { get; set; }
    public string SaslMechanism { get; set; } = "Plain";
    public string SaslUsername { get; set; } = string.Empty;
    public string SaslPassword { get; set; } = string.Empty;
    public bool SslEnabled { get; set; }
}

public sealed class KafkaProducerOptions
{
    public string Acks { get; set; } = "All";
    public bool EnableIdempotence { get; set; } = true;
    public int MessageTimeoutMs { get; set; } = 30000;
    public int Retries { get; set; } = 3;
    public string CompressionType { get; set; } = "Lz4";
    public int LingerMs { get; set; } = 5;
    public int BatchSize { get; set; } = 16384;
}

public sealed class KafkaConsumerOptions
{
    public string GroupId { get; set; } = "mlm-order-processor";
    public string AutoOffsetReset { get; set; } = "Earliest";
    public bool EnableAutoCommit { get; set; }
    public int MaxPollIntervalMs { get; set; } = 300000;
    public int SessionTimeoutMs { get; set; } = 45000;
    public int FetchMinBytes { get; set; } = 1;
}

public sealed class KafkaTopicsOptions
{
    public string OrderCreated { get; set; } = "eshop.order.created.v1";
    public string PaymentCompleted { get; set; } = "eshop.payment.completed.v1";
    public string MemberActivated { get; set; } = "mlm.member.activated.v1";
    public string CommissionCalculated { get; set; } = "mlm.commission.calculated.v1";
}

public sealed class KafkaRetryOptions
{
    public bool Enabled { get; set; } = true;
    public int MaxAttempts { get; set; } = 3;
    public int[] BackoffMs { get; set; } = [1000, 5000, 30000];
    public string RetryTopicSuffix { get; set; } = ".retry";
}

public sealed class KafkaDlqOptions
{
    public bool Enabled { get; set; } = true;
    public string TopicSuffix { get; set; } = ".dlq";
    public bool IncludeStackTrace { get; set; } = true;
}

public sealed class KafkaSerializationOptions
{
    public string Format { get; set; } = "Json";
    public string PropertyNamingPolicy { get; set; } = "CamelCase";
    public bool WriteIndented { get; set; }
}

public sealed class OpenTelemetryOptions
{
    public const string SectionName = "OpenTelemetry";

    public string ServiceName { get; set; } = "kafka-poc";
    public string OtlpEndpoint { get; set; } = "http://localhost:4317";
}
