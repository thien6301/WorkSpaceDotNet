# POC Scenarios — Demo Script

## Scenario 1: Publish OrderCreated

```powershell
curl -X POST http://localhost:5000/api/orders `
  -H "Content-Type: application/json" `
  -H "X-Correlation-Id: scenario-1" `
  -d '{"orderId":"ORD-001","memberId":"MBR-100","totalAmount":1500000,"currency":"VND","items":[{"productId":"P1","productName":"Product A","quantity":2,"unitPrice":750000}]}'
```

**Expected:** Outbox pending → Producer publishes → Kafka UI shows message in `eshop.order.created.v1`.

## Scenario 2: Consumer receives message

Ensure Consumer is running. After Scenario 1:

```powershell
curl http://localhost:5000/api/scenarios/commissions
curl http://localhost:5000/api/scenarios/inbox
```

**Expected:** Commission calculated (5% rate), Inbox entry with EventId.

## Scenario 3: Consumer error (no commit → redelivery)

```powershell
curl -X POST http://localhost:5000/api/orders `
  -H "Content-Type: application/json" `
  -d '{"orderId":"FAIL-TRANSIENT-001","memberId":"MBR-100","totalAmount":100000,"currency":"VND","items":[]}'
```

**Expected:** Logs show retry; eventual success or DLQ after max attempts.

## Scenario 4: Retry

Same as Scenario 3. Monitor retry topic `eshop.order.created.v1.retry` in Kafka UI.

## Scenario 5: DLQ

```powershell
curl -X POST http://localhost:5000/api/orders `
  -H "Content-Type: application/json" `
  -d '{"orderId":"FAIL-PERMANENT-001","memberId":"MBR-100","totalAmount":100000,"currency":"VND","items":[]}'
```

**Expected:** Message in `eshop.order.created.v1.dlq`.

## Scenario 6: Replay

Reset consumer group offset in Kafka UI (or create new group `mlm-order-replay`) to `Earliest`.

**Expected:** Events reprocessed; Inbox prevents duplicate commissions.

## Scenario 7: Scale consumers

```powershell
docker compose up -d --scale app-consumer=3
```

**Expected:** Partitions rebalanced across 3 instances.

## Scenario 8: Multiple consumer groups

Run second consumer with `Kafka__Consumer__GroupId=mlm-analytics` (stub handler optional).

## Scenario 9: Graceful shutdown

```powershell
docker stop kafka-poc-consumer
```

**Expected:** In-flight messages complete; consumer closes cleanly.

## Scenario 10: Resume offset

```powershell
docker kill kafka-poc-consumer
docker start kafka-poc-consumer
```

**Expected:** Uncommitted messages redelivered; idempotency via Inbox.
