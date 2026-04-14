# Deliveroo Kafka Platform POC

A production-grade Kafka platform engineering POC demonstrating expertise in:

- **Kafka cluster management** — multi-broker topology, topic governance, replication health, partition assignment
- **Message reliability** — idempotent delivery, retry policies, DLQ routing, exactly-once semantics
- **Consumer group orchestration** — offset management, lag calculation, rebalance coordination
- **Stream processing** — filtering, mapping, windowed aggregation, exactly-once processing
- **Observability** — Prometheus metrics, Grafana SLO dashboards, automated alerting

## Architecture

```
┌─────────────────────────────────────────────┐
│          Deliveroo Kafka Platform            │
│                                              │
│  KafkaClusterManager                         │
│  ├── Multi-broker topology (EKS + Strimzi)  │
│  ├── Topic governance & schema registry     │
│  └── Partition assignment & health          │
│                                              │
│  MessageReliabilityEngine                    │
│  ├── Idempotent producer (acks=all)         │
│  ├── Exponential backoff retry              │
│  └── Dead-letter queue routing              │
│                                              │
│  ConsumerGroupOrchestrator                   │
│  ├── Offset management                      │
│  ├── Lag monitoring (threshold alerting)    │
│  └── Partition assignment (round-robin)     │
│                                              │
│  StreamProcessingPipeline                    │
│  ├── Filter / Map / Route stages            │
│  ├── Tumbling & sliding window aggregation  │
│  └── State store for stateful processing    │
│                                              │
│  KafkaObservabilityDashboard                 │
│  ├── Prometheus metrics export              │
│  ├── SLO definition & evaluation           │
│  └── Auto alert management                 │
└─────────────────────────────────────────────┘
```

## Stack

- Python 3.11+
- pytest (45+ tests)
- No external dependencies — pure Python simulation

## Run Tests

```bash
pytest tests/ -v
```

## Key Classes

| Class | Purpose |
|---|---|
| `KafkaClusterManager` | Broker/topic/partition lifecycle |
| `MessageReliabilityEngine` | Idempotent delivery, DLQ, retries |
| `ConsumerGroupOrchestrator` | Offset tracking, lag calculation |
| `StreamProcessingPipeline` | Real-time event stream processing |
| `KafkaObservabilityDashboard` | Metrics, SLOs, alerts, Prometheus export |
