# Test Report Template

Run after completing load/chaos tests.

## Environment

- Date:
- Kafka version: 7.7.0 (KRaft)
- .NET version: 9.0
- Broker count: 1

## Unit Tests

| Result | Count |
|--------|-------|
| Passed | 4 |
| Failed | 0 |

## Load Tests

| Profile | Events | Throughput | p99 Latency | Errors |
|---------|--------|------------|-------------|--------|
| Light | 10,000 | | | |
| Medium | 50,000 | | | |
| Heavy | 100,000 | | | |

## Chaos Tests

| Scenario | Result | Notes |
|----------|--------|-------|
| Kill Consumer | | |
| Kill Broker | | |
| Restart Broker | | |
| Restart Consumer | | |

## Conclusions

- Kafka suitable for MLM/E-Shop integration:
- Data loss observed:
- Scale observations:
- Replay validated:
- Platform reusability:
