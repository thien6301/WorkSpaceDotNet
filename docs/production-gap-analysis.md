# Production Gap Analysis

## POC vs Production Checklist

| Area | POC Status | Production Requirement |
|------|------------|------------------------|
| Kafka cluster | Single broker KRaft | 3+ brokers, RF=3 |
| Security | PLAINTEXT | SASL/SSL, ACLs |
| Schema | JSON | Schema Registry (Avro/Protobuf) |
| Delivery | At-least-once + Inbox | Evaluate exactly-once / transactional outbox |
| Monitoring | Prometheus + Grafana | Alertmanager, PagerDuty |
| DLQ | Topic-based | DLQ + replay tooling + ops runbook |
| CI/CD | Manual | Pipeline with integration tests |
| Secrets | appsettings | Azure Key Vault / K8s secrets |

## Evaluation Questions (post-POC)

| Question | POC Evidence |
|----------|--------------|
| Kafka suitable for MLM + E-Shop? | Decoupled async integration validated |
| No data loss? | Outbox + acks=all + manual commit (at-least-once) |
| Scale? | Partition-based horizontal scale (Scenario 7) |
| Replay? | Offset reset + Inbox idempotency (Scenario 6) |
| Millions of events? | Load test baseline 100K; extrapolate with broker sizing |
| Reusable platform? | `Kafka.POC.Infrastructure` packable as internal NuGet |

## Recommended Next Steps

1. Multi-broker docker-compose profile for RF=3 failover tests
2. Confluent Schema Registry integration
3. Kubernetes Helm charts
4. Outbox/inbox in production DB with monitoring
5. Formal SLA and lag alerting
