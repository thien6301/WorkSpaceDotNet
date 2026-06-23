namespace Kafka.POC.Domain.Entities;

public class Order
{
    public Guid Id { get; set; }
    public string OrderNumber { get; set; } = string.Empty;
    public string MemberId { get; set; } = string.Empty;
    public decimal TotalAmount { get; set; }
    public string Currency { get; set; } = "VND";
    public OrderStatus Status { get; set; } = OrderStatus.Created;
    public DateTime CreatedAt { get; set; } = DateTime.UtcNow;
}

public enum OrderStatus
{
    Created = 0,
    Paid = 1,
    Cancelled = 2
}

public class Member
{
    public Guid Id { get; set; }
    public string MemberCode { get; set; } = string.Empty;
    public string FullName { get; set; } = string.Empty;
    public bool IsActive { get; set; }
    public DateTime? ActivatedAt { get; set; }
}

public class Commission
{
    public Guid Id { get; set; }
    public string OrderId { get; set; } = string.Empty;
    public string MemberId { get; set; } = string.Empty;
    public decimal Amount { get; set; }
    public decimal Rate { get; set; }
    public string Currency { get; set; } = "VND";
    public DateTime CalculatedAt { get; set; } = DateTime.UtcNow;
    public Guid SourceEventId { get; set; }
}
