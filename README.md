# Kafka POC — MLM & E-Shop Integration (.NET 9)

Proof of Concept for Event-Driven integration between E-Shop and MLM using Apache Kafka.

## Architecture

- **Kafka.POC.Api** — REST API writes orders to Outbox (does not publish to Kafka directly)
- **Kafka.POC.Producer** — Outbox poller publishes events to Kafka
- **Kafka.POC.Consumer** — Consumes events, dispatches handlers, Inbox idempotency, Retry/DLQ
- **Kafka.POC.Infrastructure** — Reusable Kafka library (producer, consumer, outbox, observability)

## Quick Start

### Prerequisites

- .NET 9 SDK
- Docker Desktop

### Run infrastructure + apps

```powershell
cd E:\WorkSpace\Kafka
docker compose up -d sqlserver kafka kafka-init kafka-ui akhq prometheus grafana
dotnet run --project src/Kafka.POC.Api
dotnet run --project src/Kafka.POC.Producer
dotnet run --project src/Kafka.POC.Consumer
```

Or full stack:

```powershell
docker compose up -d --build
```

### Endpoints

| Service | URL |
|---------|-----|
| API | http://localhost:5000 |
| Swagger | http://localhost:5000/swagger |
| Kafka UI | http://localhost:8080 |
| AKHQ | http://localhost:8081 |
| Prometheus | http://localhost:9090 |
| Grafana | http://localhost:3000 (admin/admin) |

### Scenario 1 — Publish OrderCreated

```powershell
curl -X POST http://localhost:5000/api/orders `
  -H "Content-Type: application/json" `
  -H "X-Correlation-Id: demo-001" `
  -d '{"memberId":"MBR-100","totalAmount":1500000,"currency":"VND","items":[]}'
```

Check Kafka UI topic `eshop.order.created.v1` and commissions:

```powershell
curl http://localhost:5000/api/scenarios/commissions
```

### Failure simulation

| FailureMode | OrderId prefix | Behavior |
|-------------|----------------|----------|
| Transient | `FAIL-TRANSIENT-*` | Retry topic → success after backoff |
| Permanent | `FAIL-PERMANENT-*` | DLQ after max retries |
| Invalid payload | `failureMode: invalid-payload` | DLQ (empty event type) |

## Tests

```powershell
dotnet test
```

Load tests (requires running API):

```powershell
dotnet test tests/Kafka.POC.LoadTests --filter "LoadTest_10000"
```

## Package reusable library

```powershell
dotnet pack src/Kafka.POC.Infrastructure/Kafka.POC.Infrastructure.csproj -c Release
```

Output: `Company.Kafka.Core` style package from Infrastructure project.

## Troubleshooting

### `Only one usage of each socket address` (port đã bị chiếm)

**Nguyên nhân:** Producer/Consumer/API cùng bind một port (thường **5000**).

| Project | Port mặc định (sau khi sửa) |
|---------|----------------------------|
| Kafka.POC.Api | **5092** |
| Kafka.POC.Producer | **5093** |
| Kafka.POC.Consumer | **5094** |

**Cách xử lý:**

1. Dừng mọi instance đang chạy (Stop Debugging trong Visual Studio)
2. Hoặc kill process chiếm port:

```powershell
netstat -ano | findstr ":5092"
taskkill /PID <PID> /F
```

3. **Restart** Producer/Consumer sau khi cập nhật `launchSettings.json` (port mới 5093/5094)

**Lưu ý:** Không chạy Docker `app-api` (port 5000) cùng lúc với API local nếu cùng port.

### SQL Server connection errors

**Cách 1 — Windows Authentication (mặc định):**

Connection string mặc định trong `appsettings.Development.json`:

```json
"DefaultConnection": "Server=localhost;Database=KafkaPoc;Integrated Security=True;TrustServerCertificate=True"
```

Tạo database bằng script [`scripts/setup-local-sqlserver.sql`](scripts/setup-local-sqlserver.sql) trong SSMS hoặc Azure Data Studio.

**Cách 2 — SQL Server Express:**

```json
"DefaultConnection": "Server=localhost\\SQLEXPRESS;Database=KafkaPoc;Integrated Security=True;TrustServerCertificate=True"
```

**Cách 3 — SQL Authentication (user `sa`):**

```json
"DefaultConnection": "Server=localhost;Database=KafkaPoc;User Id=sa;Password=YourPassword;TrustServerCertificate=True"
```

**Cách 4 — LocalDB (.NET dev):**

```json
"DefaultConnection": "Server=(localdb)\\mssqllocaldb;Database=KafkaPoc;Integrated Security=True;TrustServerCertificate=True"
```

Sửa connection string trong cả 3 project: Api, Producer, Consumer (`appsettings.Development.json`).

App tự chạy EF migration khi khởi động — chỉ cần database tồn tại và connection string đúng.

## Documentation

- [Technical Design](docs/technical-design.md)
- [POC Scenarios](docs/poc-scenarios.md)
- [Test Plan](docs/test-plan.md)
- [Production Gap Analysis](docs/production-gap-analysis.md)
