namespace Kafka.POC.Shared.Constants;

public static class EventTypes
{
    public const string OrderCreated = "OrderCreated";
    public const string PaymentCompleted = "PaymentCompleted";
    public const string MemberActivated = "MemberActivated";
    public const string CommissionCalculated = "CommissionCalculated";
    public const string InventoryUpdated = "InventoryUpdated";
    public const string OrderCancelled = "OrderCancelled";
}

public static class TopicNames
{
    public const string OrderCreated = "eshop.order.created.v1";
    public const string PaymentCompleted = "eshop.payment.completed.v1";
    public const string MemberActivated = "mlm.member.activated.v1";
    public const string CommissionCalculated = "mlm.commission.calculated.v1";

    public const string OrderCreatedRetry = "eshop.order.created.v1.retry";
    public const string OrderCreatedDlq = "eshop.order.created.v1.dlq";
}

public static class EventSources
{
    public const string EShopOrderService = "eshop.order-service";
    public const string EShopPaymentService = "eshop.payment-service";
    public const string MlmMemberService = "mlm.member-service";
    public const string MlmCommissionService = "mlm.commission-service";
}

public static class KafkaHeaders
{
    public const string CorrelationId = "correlation-id";
    public const string EventType = "event-type";
    public const string EventVersion = "event-version";
    public const string EventId = "event-id";
    public const string RetryCount = "retry-count";
    public const string OriginalTopic = "original-topic";
    public const string ErrorMessage = "error-message";
}
