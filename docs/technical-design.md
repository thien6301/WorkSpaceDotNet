# Technical Design — Kafka POC

This document summarizes the implemented architecture. Full analysis was defined in the project planning phase.

## Solution Structure

| Project | Role |
|---------|------|
| `Kafka.POC.Domain` | Domain entities: Order, Member, Commission |
| `Kafka.POC.Shared` | Event contracts, topic names, payloads |
| `Kafka.POC.Application` | Handlers, services, abstractions |
| `Kafka.POC.Infrastructure` | Kafka producer/consumer, Outbox/Inbox, EF Core, observability (**reusable as `Company.Kafka.Core`**) |
| `Kafka.POC.Api` | REST API → Outbox (no direct Kafka publish) |
| `Kafka.POC.Producer` | Outbox poller worker |
| `Kafka.POC.Consumer` | Kafka consumer worker |

## Event Flow

```
API → Outbox (SQL Server) → Producer → Kafka Topic → Consumer → Dispatcher → Handler → Inbox + Business DB
```

## Kafka Topics

- `eshop.order.created.v1` (6 partitions)
- `eshop.order.created.v1.retry`
- `eshop.order.created.v1.dlq`
- Additional catalog topics pre-created for extension

## Patterns Implemented

- **Outbox Pattern** — atomic DB + event intent
- **Inbox Pattern** — idempotency by `EventId`
- **Manual commit** — after successful handler execution
- **Retry** — transient failures → retry topic with backoff
- **DLQ** — permanent failures / max retries
- **CorrelationId** — HTTP header → logs → Kafka headers

## Configuration

See `src/Kafka.POC.Api/appsettings.json` for full `Kafka:*` section.

## Observability

- Structured Serilog events: `Kafka.Publish.Success`, `Kafka.Consume.Success`, `Kafka.Consume.Retry`, `Kafka.Consume.Dlq`
- OpenTelemetry metrics exported at `/metrics`
- Grafana dashboard: `docker/grafana/provisioning/dashboards/json/kafka-poc-dashboard.json`

## Docker Stack

`docker-compose.yml` includes: Kafka (KRaft), SQL Server, Kafka UI, AKHQ, Prometheus, Grafana, API, Producer, Consumer.

## Packaging

```powershell
dotnet pack src/Kafka.POC.Infrastructure/Kafka.POC.Infrastructure.csproj -c Release
```

Produces NuGet package `Company.Kafka.Core` for reuse across .NET projects.
