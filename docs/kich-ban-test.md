# Kịch bản Test — Kafka POC (MLM & E-Shop)

## 1. Chuẩn bị môi trường

### 1.1 Thành phần cần chạy

| # | Thành phần | Lệnh / URL |
|---|------------|------------|
| 1 | SQL Server + DB `KafkaPoc` | SSMS / script `scripts/setup-local-sqlserver.sql` |
| 2 | Kafka | `docker compose up -d kafka kafka-init` (hoặc Kafka local) |
| 3 | Kafka UI (tùy chọn) | http://localhost:8080 |
| 4 | **Kafka.POC.Api** | `dotnet run --project src/Kafka.POC.Api` |
| 5 | **Kafka.POC.Producer** | `dotnet run --project src/Kafka.POC.Producer` |
| 6 | **Kafka.POC.Consumer** | `dotnet run --project src/Kafka.POC.Consumer` |

### 1.2 Base URL API

- Visual Studio / `dotnet run`: **http://localhost:5092**
- Docker Compose: **http://localhost:5000**
- Swagger: `{baseUrl}/swagger`

### 1.3 Kiểm tra sẵn sàng

```powershell
curl http://localhost:5092/api/scenarios/health
curl http://localhost:5092/health
```

**Kỳ vọng:** HTTP 200, `{"status":"ok","service":"kafka-poc-api"}`

### 1.4 API kiểm tra nhanh

| Method | Endpoint | Mô tả |
|--------|----------|-------|
| GET | `/api/scenarios/health` | Health API |
| GET | `/health` | Health + DB |
| POST | `/api/orders` | Tạo order → Outbox |
| GET | `/api/orders/outbox/pending` | Outbox chưa publish |
| GET | `/api/scenarios/inbox` | Inbox đã xử lý |
| GET | `/api/scenarios/commissions` | Commission đã tính |
| GET | `/api/orders/{orderId}/commissions` | Commission theo order |

---

## 2. Kịch bản chức năng (10 Scenario POC)

> Thay `5092` bằng port thực tế của bạn.

---

### TC-01 — Publish OrderCreated (Happy path)

**Mục tiêu:** E-Shop ghi Outbox → Producer publish Kafka.

**Bước thực hiện:**

```powershell
curl -X POST http://localhost:5092/api/orders `
  -H "Content-Type: application/json" `
  -H "X-Correlation-Id: TC-01" `
  -d '{
    "orderId": "ORD-TC01",
    "memberId": "MBR-100",
    "totalAmount": 1500000,
    "currency": "VND",
    "items": [
      {"productId":"P1","productName":"San pham A","quantity":2,"unitPrice":750000}
    ]
  }'
```

**Kỳ vọng:**

| Bước | Kỳ vọng | Cách kiểm tra |
|------|---------|---------------|
| 1 | API trả `202 Accepted` + `correlationId` | Response body |
| 2 | Bản ghi trong `Orders` | SSMS: `SELECT * FROM Orders WHERE OrderNumber='ORD-TC01'` |
| 3 | Outbox `Pending` → `Published` | `GET /api/orders/outbox/pending` (rỗng sau vài giây) |
| 4 | Message trên Kafka | Kafka UI → topic `eshop.order.created.v1` |
| 5 | Log Producer | `Kafka.Publish.Success` |

---

### TC-02 — Consumer nhận message & tính Commission

**Tiền điều kiện:** TC-01 + Consumer đang chạy.

**Bước thực hiện:** Đợi 5–10 giây sau TC-01.

```powershell
curl http://localhost:5092/api/scenarios/commissions
curl http://localhost:5092/api/scenarios/inbox
curl http://localhost:5092/api/orders/ORD-TC01/commissions
```

**Kỳ vọng:**

| Kiểm tra | Kỳ vọng |
|----------|---------|
| Commission | `amount = 75000` (5% × 1.500.000) |
| Inbox | 1 record, `eventType = OrderCreated` |
| Log Consumer | `Kafka.Consume.Success` |
| Không duplicate | Chạy lại GET → cùng 1 commission |

---

### TC-03 — Consumer lỗi transient (Retry)

**Mục tiêu:** Handler fail tạm thời → retry topic.

```powershell
curl -X POST http://localhost:5092/api/orders `
  -H "Content-Type: application/json" `
  -H "X-Correlation-Id: TC-03" `
  -d '{
    "orderId": "FAIL-TRANSIENT-001",
    "memberId": "MBR-100",
    "totalAmount": 1000000,
    "currency": "VND",
    "items": []
  }'
```

**Kỳ vọng:**

| Bước | Kỳ vọng |
|------|---------|
| Log Consumer | `Kafka.Consume.Retry` |
| Kafka UI | Message xuất hiện trên `eshop.order.created.v1.retry` |
| Sau backoff | Retry thành công HOẶC vào DLQ nếu vẫn fail (xem TC-04) |

> **Lưu ý:** Handler hiện tại fail **mọi lần** với prefix `FAIL-TRANSIENT` → sẽ đi hết retry rồi vào DLQ (giống TC-04). Để test retry thành công cần sửa handler cho fail 1–2 lần rồi pass.

---

### TC-04 — DLQ (Permanent failure)

```powershell
curl -X POST http://localhost:5092/api/orders `
  -H "Content-Type: application/json" `
  -H "X-Correlation-Id: TC-04" `
  -d '{
    "orderId": "FAIL-PERMANENT-001",
    "memberId": "MBR-100",
    "totalAmount": 500000,
    "currency": "VND",
    "items": []
  }'
```

**Kỳ vọng:**

| Kiểm tra | Kỳ vọng |
|----------|---------|
| Log | `Kafka.Consume.Dlq` |
| Kafka UI | Message trong `eshop.order.created.v1.dlq` |
| Commission | **Không** có record cho order này |
| Inbox | **Không** có record |

---

### TC-05 — Invalid payload → DLQ

```powershell
curl -X POST http://localhost:5092/api/orders `
  -H "Content-Type: application/json" `
  -d '{
    "orderId": "ORD-INVALID",
    "memberId": "MBR-100",
    "totalAmount": 100000,
    "currency": "VND",
    "items": [],
    "simulateFailure": true,
    "failureMode": "invalid-payload"
  }'
```

**Kỳ vọng:** Outbox publish message thiếu `eventType` → Consumer/DLQ xử lý.

---

### TC-06 — Idempotency (Duplicate event)

**Mục tiêu:** Cùng event không tạo commission trùng.

**Bước:**

1. Chạy TC-01 với `orderId: "ORD-IDEM-01"`
2. Trong Kafka UI: reset offset consumer group `mlm-order-processor` về **Earliest** cho topic `eshop.order.created.v1`
3. Restart Consumer
4. Gọi lại `GET /api/scenarios/commissions`

**Kỳ vọng:**

- Vẫn **1** commission cho `ORD-IDEM-01`
- Inbox vẫn **1** record (không insert trùng)

---

### TC-07 — Scale nhiều Consumer

**Mục tiêu:** Nhiều instance chia partition.

**Bước:**

1. Mở 3 terminal, chạy `Kafka.POC.Consumer` (hoặc Docker scale)
2. Publish 10 order khác nhau:

```powershell
1..10 | ForEach-Object {
  curl -X POST http://localhost:5092/api/orders `
    -H "Content-Type: application/json" `
    -d "{`"orderId`":`"ORD-SCALE-$_`",`"memberId`":`"MBR-$_`",`"totalAmount`":100000,`"currency`":`"VND`",`"items`":[]}"
}
```

**Kỳ vọng:**

- Kafka UI: consumer group có nhiều member
- 10 commission được tạo
- Log rebalance (nếu start consumer giữa chừng)

---

### TC-08 — Nhiều Consumer Group

**Mục tiêu:** Cùng topic, offset độc lập.

**Bước:**

1. Consumer A: `GroupId = mlm-order-processor` (mặc định)
2. Consumer B: set env `Kafka__Consumer__GroupId=mlm-analytics` rồi chạy
3. Publish 1 order mới

**Kỳ vọng:**

- Cả 2 group đều nhận message (offset riêng)
- Group A tạo commission; Group B cũng chạy handler (có thể duplicate nếu không có inbox riêng per group — ghi nhận behavior POC)

---

### TC-09 — Graceful shutdown

**Bước:**

1. Publish order `ORD-SHUTDOWN-01`
2. Trong lúc Consumer đang xử lý, nhấn **Ctrl+C** (graceful stop)
3. Start lại Consumer

**Kỳ vọng:**

- Không crash corrupt
- Message chưa commit được xử lý lại (at-least-once)
- Idempotency đảm bảo không duplicate DB

---

### TC-10 — Resume offset (kill đột ngột)

**Bước:**

1. Publish order `ORD-RESUME-01`
2. Kill process Consumer (Task Manager / `taskkill /F`)
3. Start lại Consumer

**Kỳ vọng:**

- Message được consume lại từ offset chưa commit
- Inbox chặn duplicate nếu đã xử lý xong trước khi kill

---

## 3. Kiểm tra SQL Server

```sql
USE KafkaPoc;

-- Outbox
SELECT Id, EventId, EventType, Status, CreatedAt, PublishedAt
FROM OutboxMessages ORDER BY CreatedAt DESC;

-- Inbox (idempotency)
SELECT EventId, EventType, HandlerName, ProcessedAt
FROM InboxMessages ORDER BY ProcessedAt DESC;

-- Commission
SELECT OrderId, MemberId, Amount, Rate, SourceEventId, CalculatedAt
FROM Commissions ORDER BY CalculatedAt DESC;

-- Orders
SELECT OrderNumber, MemberId, TotalAmount, Status, CreatedAt
FROM Orders ORDER BY CreatedAt DESC;
```

---

## 4. Kiểm tra Kafka

| Topic | Mục đích |
|-------|----------|
| `eshop.order.created.v1` | Event chính |
| `eshop.order.created.v1.retry` | Retry queue |
| `eshop.order.created.v1.dlq` | Dead letter |

**Consumer group:** `mlm-order-processor`  
**Kiểm tra lag:** Kafka UI → Consumer Groups → Lag = 0 sau khi xử lý xong.

---

## 5. Automated tests

```powershell
cd E:\WorkSpace\Kafka

# Unit tests
dotnet test tests/Kafka.POC.UnitTests

# Integration tests (cần Docker)
dotnet test tests/Kafka.POC.IntegrationTests

# Load test (cần API đang chạy, bỏ [Skip] trong LoadTests)
dotnet test tests/Kafka.POC.LoadTests --filter "LoadTest_10000"
```

---

## 6. Bảng tổng hợp Pass/Fail

| ID | Scenario | Pass? | Ghi chú |
|----|----------|-------|---------|
| TC-01 | Publish OrderCreated | ☐ | |
| TC-02 | Consumer + Commission | ☐ | |
| TC-03 | Transient retry | ☐ | |
| TC-04 | DLQ permanent | ☐ | |
| TC-05 | Invalid payload | ☐ | |
| TC-06 | Idempotency / Replay | ☐ | |
| TC-07 | Scale consumers | ☐ | |
| TC-08 | Multi consumer group | ☐ | |
| TC-09 | Graceful shutdown | ☐ | |
| TC-10 | Resume offset | ☐ | |

---

## 7. Troubleshooting nhanh

| Triệu chứng | Nguyên nhân | Xử lý |
|-------------|-------------|-------|
| Outbox mãi Pending | Producer chưa chạy / Kafka down | Start Producer, check Kafka |
| Không có Commission | Consumer chưa chạy | Start Consumer |
| API 500 DB | Connection string sai | Sửa `appsettings.Development.json` |
| Kafka connection refused | Kafka chưa start | `docker compose up -d kafka` |
| Message trong DLQ | Handler fail permanent | Xem payload + error trong DLQ topic |
