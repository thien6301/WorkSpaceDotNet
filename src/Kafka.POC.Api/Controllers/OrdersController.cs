using Kafka.POC.Api.Middleware;
using Kafka.POC.Application.Services;
using Kafka.POC.Infrastructure.Persistence;
using Microsoft.AspNetCore.Mvc;
using Microsoft.EntityFrameworkCore;

namespace Kafka.POC.Api.Controllers;

[ApiController]
[Route("api/[controller]")]
public sealed class OrdersController(IOrderService orderService, AppDbContext dbContext) : ControllerBase
{
    [HttpPost]
    public async Task<IActionResult> CreateOrder(
        [FromBody] CreateOrderApiRequest request,
        CancellationToken cancellationToken)
    {
        var correlationId = HttpContext.Items[CorrelationIdMiddleware.HeaderName]?.ToString()
            ?? Guid.NewGuid().ToString();

        var orderId = await orderService.CreateOrderAsync(
            new CreateOrderRequest(
                request.OrderId ?? $"ORD-{Guid.NewGuid():N}"[..12].ToUpperInvariant(),
                request.MemberId,
                request.TotalAmount,
                request.Currency ?? "VND",
                request.Items ?? [],
                request.SimulateFailure,
                request.FailureMode),
            correlationId,
            cancellationToken);

        return Accepted(new
        {
            orderId,
            correlationId,
            message = "Order accepted and queued in outbox for Kafka publishing."
        });
    }

    [HttpGet("{orderNumber}/commissions")]
    public async Task<IActionResult> GetCommissions(string orderNumber, CancellationToken cancellationToken)
    {
        var commissions = await dbContext.Commissions
            .Where(x => x.OrderId == orderNumber)
            .ToListAsync(cancellationToken);

        return Ok(commissions);
    }

    [HttpGet("outbox/pending")]
    public async Task<IActionResult> GetPendingOutbox(CancellationToken cancellationToken)
    {
        var pending = await dbContext.OutboxMessages
            .Where(x => x.Status == OutboxStatus.Pending)
            .OrderBy(x => x.CreatedAt)
            .Take(20)
            .ToListAsync(cancellationToken);

        return Ok(pending);
    }
}

public sealed record CreateOrderApiRequest(
    string? OrderId,
    string MemberId,
    decimal TotalAmount,
    string? Currency,
    IReadOnlyList<Kafka.POC.Shared.Events.Payloads.OrderItemPayloadV1>? Items,
    bool SimulateFailure = false,
    string? FailureMode = null);

[ApiController]
[Route("api/scenarios")]
public sealed class ScenariosController(AppDbContext dbContext) : ControllerBase
{
    [HttpGet("health")]
    public IActionResult Health() => Ok(new { status = "ok", service = "kafka-poc-api" });

    [HttpGet("inbox")]
    public async Task<IActionResult> GetInbox(CancellationToken cancellationToken)
    {
        var inbox = await dbContext.InboxMessages
            .OrderByDescending(x => x.ProcessedAt)
            .Take(50)
            .ToListAsync(cancellationToken);

        return Ok(inbox);
    }

    [HttpGet("commissions")]
    public async Task<IActionResult> GetAllCommissions(CancellationToken cancellationToken)
    {
        var commissions = await dbContext.Commissions
            .OrderByDescending(x => x.CalculatedAt)
            .Take(50)
            .ToListAsync(cancellationToken);

        return Ok(commissions);
    }
}
