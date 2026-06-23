# Test Plan

## Unit Tests

| Component | Tests | Location |
|-----------|-------|----------|
| Serializer | Round-trip envelope, payload deserialize | `Kafka.POC.UnitTests` |
| Topic resolver | Retry/DLQ suffix | `Kafka.POC.UnitTests` |
| Dispatcher | Route to handler | `Kafka.POC.UnitTests` |

Run: `dotnet test tests/Kafka.POC.UnitTests`

## Integration Tests

| Test | Requirement |
|------|-------------|
| SQL Server schema | Testcontainers.MsSql |
| Kafka bootstrap | Testcontainers.Kafka |

Run: `dotnet test tests/Kafka.POC.IntegrationTests` (requires Docker)

## Load Tests

| Profile | Events | Command |
|---------|--------|---------|
| Light | 10,000 | `dotnet test tests/Kafka.POC.LoadTests --filter LoadTest_10000` |
| Medium | 50,000 | `--filter LoadTest_50000` |
| Heavy | 100,000 | `--filter LoadTest_100000` |

Requires API running at http://localhost:5000.

## Chaos Tests (manual)

| Action | Validation |
|--------|------------|
| Kill Consumer | Rebalance, no data loss |
| Kill Broker | Producer retry, reconnect |
| Restart Broker | Cluster recovery |
| Restart Consumer | Offset resume |

## Failover Tests

| Test | Expected |
|------|----------|
| Retry | Transient → success |
| DLQ | Permanent → isolated |
| Replay | No duplicate DB writes (Inbox) |
| Duplicate EventId | Handler skipped |

## Metrics validation

- Prometheus: http://localhost:9090
- Grafana: `kafka_producer_publish_success_total`, `kafka_consumer_dlq_total`
