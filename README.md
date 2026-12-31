# kafka-patterns

![CI](https://github.com/TushGoel/kafka-patterns/actions/workflows/ci.yml/badge.svg)
![Python](https://img.shields.io/badge/python-3.12-blue)
![Go](https://img.shields.io/badge/go-1.21%2B-blue)
![Tests](https://img.shields.io/badge/tests-68%20passing-brightgreen)
![License](https://img.shields.io/badge/license-MIT-green)

Kafka patterns in **Python and Go** — from reliable producer to LLM inference telemetry streaming and real-time anomaly detection.

The producer, consumer, transactional and schema-registry classes are in-memory simulations: no Kafka client is imported, and the real `confluent_kafka` / `confluent-kafka-go` calls are shown inline as comments where they would go. The tests exercise the simulated control flow.

Patterns built around common Kafka failure modes — delivery guarantees, poison-pill isolation, lag-based autoscaling with slow scale-down to limit rebalances, and cost-aware LLM provider routing.

---

## The Problem → Solution → Impact

| | |
|---|---|
| **Problem** | At-least-once delivery creates duplicates. Auto-commit loses messages on crash. No DLQ means one bad message blocks an entire partition indefinitely. |
| **Solution** | Three composable patterns: idempotent producer with delivery confirmation, consumer group with manual offset commit + retry, and transactional exactly-once for critical paths. |
| **What it shows** | Where message loss and duplicates come from, and the config and control flow that prevent them: commit only after success, retry with backoff, and flag messages for a DLQ after retries instead of blocking the partition. |

---

## System Design

```mermaid
graph TD
    A[Event Source] --> B[ReliableProducer\nidempotent · acks=all\ndelivery confirmation]
    B --> C[(Kafka Topic\npartitioned · replicated)]

    C --> D[ConsumerGroup\nmanual offset commit\nretry + backoff]
    D -->|success| E[Commit offset\nsimulated: commit call is commented out]
    D -->|fail after retries| F[DLQ Topic\nresult flagged routed_to_dlq\nDLQ produce not implemented]

    subgraph Exactly_Once ["Exactly-once — simulated"]
        G[ExactlyOnceProcessor\ntransaction calls commented out\nruns the transform only]
    end

    C -.-> G -.-> H[(Output Topic\natomic visibility once\ntransactions are wired in)]

    subgraph LLM_Telemetry ["LLM telemetry"]
        L[LLMInvocationEvent] --> M[LLMEventStream\nSchemaRegistry validate]
        L --> N[InferenceMonitor\np95 latency · error rate · caller cost]
        L --> O[CostRouter\nprimary / fallback with hysteresis]
    end
    M -->|topic llm-invocations| B

    subgraph Ops
        P[LagMonitor\nconsumer_lag.py · lag thresholds]
        Q[k8s HPA\nexternal metric kafka_consumergroup_group_lag\nmetrics adapter not included] --> R[Consumer Deployment]
    end

    B -.->|span kafka.produce| T[OpenTelemetry tracer\nexporter set by the caller]
    D -.->|span kafka.consume| T
```

`InferenceMonitor` and `CostRouter` are fed `LLMInvocationEvent` objects directly; nothing in the repo consumes them from the topic. `LagMonitor` and the HPA use the same lag signal but are not connected to each other.

---

## Patterns

### 1. Reliable Producer (Python + Go)

```python
from python.patterns.producer import ProducerConfig, Message, ReliableProducer

config = ProducerConfig(
    bootstrap_servers="localhost:9092",
    topic="order-events",
    acks="all",           # all replicas must ack — no data loss
    idempotence=True,     # exactly-once per partition
)
producer = ReliableProducer(config)

report = producer.send(Message(
    key="order-123",
    value={"type": "order_placed", "amount": 99.99},
))
assert report.succeeded   # confirmed by broker, not fire-and-forget
print(f"Delivered to partition {report.partition} offset {report.offset}")
```

**Why `acks=all`:** With `acks=1`, the leader acknowledges before replication (the Java client defaulted to `acks=1` before Kafka 3.0; 3.0+ defaults to `acks=all`). If the leader fails before replication, data is lost. `acks=all` waits for all in-sync replicas.

---

### 2. Consumer Group with Manual Commit (Python + Go)

```python
from python.patterns.consumer import ConsumerConfig, ConsumerGroup, CommitMode

def process_order(msg):
    # Your business logic here
    return save_to_database(msg.value)  # True on success

group = ConsumerGroup(
    ConsumerConfig(
        bootstrap_servers="localhost:9092",
        group_id="order-processor",
        topics=["order-events"],
        commit_mode=CommitMode.MANUAL,   # commit only after processing
    ),
    processor=process_order,
    dlq_topic="order-events-dlq",       # failed messages go here, not stuck
    max_retries=3,
)
group.run()
print(group.stats())
# {'total': 0, 'succeeded': 0, 'failed': 0, 'dlq_routed': 0}
```

In this repo `run()` holds the `confluent_kafka` poll → process → commit loop as comments and returns without polling, so the stats above are what the snippet prints. The tests drive the retry/DLQ logic through `_process_with_retry()`.

**Why manual commit:** Auto-commit advances the offset on a timer regardless of whether processing succeeded. With manual commit, if your process crashes mid-message, the offset stays at the failed message — it's reprocessed on restart. No data loss.

---

### 3. Exactly-Once with Transactions (Python)

```python
from python.patterns.exactly_once import TransactionalConfig, ExactlyOnceProcessor

processor = ExactlyOnceProcessor(
    TransactionalConfig(
        bootstrap_servers="localhost:9092",
        transactional_id="payment-processor-1",  # unique per instance
        input_topic="payments-raw",
        output_topic="payments-processed",
        consumer_group="payment-group",
    ),
    transform=lambda msg: {**msg, "processed": True, "fee": msg["amount"] * 0.02},
)
count = processor.process_batch(messages)
# Simulated: returns len(messages) after running the transform. The transactional
# calls (begin / produce / send_offsets_to_transaction / commit / abort) are shown
# as comments in exactly_once.py. Once wired in, output messages stay invisible to
# read_committed consumers until the transaction commits.
```

**When to use:** Payment processing, inventory updates, anything where duplicate processing causes real-world harm. Cost: meaningfully lower throughput than at-least-once. Use only when idempotent consumers aren't possible.

---

### 4. LLM Inference Event Streaming

```python
from python.patterns.llm_event_stream import LLMInvocationEvent, LLMEventStream
from python.patterns.inference_monitor import InferenceMonitor

stream = LLMEventStream(bootstrap_servers="localhost:9092")
monitor = InferenceMonitor(latency_slo_ms=2000, error_rate_threshold=0.05)

# After every LLM API call — stream the telemetry event
event = LLMInvocationEvent(
    model="claude-3-5-sonnet", provider="bedrock",
    input_tokens=850, output_tokens=320,
    latency_ms=1240, caller_id="support-agent",
    cost_usd=0.0035, trace_id="span-abc123",
)
stream.publish(event)   # True

# Consumer-side: detect anomalies in real time
anomalies = monitor.process(event)   # [] — the latency check needs >= 10 events
for a in anomalies:
    if a.severity == "PAGE":
        alert_oncall(str(a))
# After 10 events at 4200ms, str(a) is:
# [PAGE] LATENCY_SLO bedrock/claude-3-5-sonnet: p95=4200ms exceeds SLO 2000ms

print(stream.stats())
# {'total_events': 1, 'total_cost_usd': 0.0035, 'total_tokens': 1170, 'avg_latency_ms': 1240.0, 'models': ['claude-3-5-sonnet']}

# Highest-p95 provider/model — reroute candidate
slow = monitor.slowest_provider()
# 'bedrock/claude-3-5-sonnet'
```

**Why stream LLM telemetry:** At high call volume, batch analytics are too slow for incident response. Streaming every invocation enables p95 latency SLOs (page before users notice), per-caller cost alerts, and provider health monitoring — all in real time. The per-caller cost check is a `WARN` when a caller's cumulative spend passes `cost_per_caller_limit`; there is no time window.

---

### 5. Distributed Tracing (OpenTelemetry)

| | |
|---|---|
| **Problem** | A message that fails somewhere between produce and consume is hard to debug — logs are scattered across services with no shared identifier, and there's no way to see partition/offset/retry history for one specific message without grepping multiple hosts. |
| **Solution** | Wrap every produce and consume-with-retry call in an OpenTelemetry span carrying `messaging.system`, `messaging.destination.name` (topic), `messaging.kafka.partition`, `messaging.kafka.offset`, and `messaging.kafka.message_key`. The message **value** is never added as a span attribute — payloads may carry PII, and tracing backends are not an appropriate place to persist them. Failed consumes (including DLQ routing) set an `ERROR` span status so trace-based alerting can pick them up. |
| **Impact** | One trace ID follows a message from produce through every retry to final commit or DLQ routing — no more correlating logs by timestamp across services. Span data feeds directly into existing tracing backends (Jaeger, Tempo, X-Ray, etc.) with zero payload exposure. |

```python
from opentelemetry import trace
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor
from opentelemetry.exporter.otlp.proto.grpc.trace_exporter import OTLPSpanExporter

# Wire a real collector once, at process start
provider = TracerProvider()
provider.add_span_processor(BatchSpanProcessor(OTLPSpanExporter(endpoint="localhost:4317")))
trace.set_tracer_provider(provider)

# producer.py / consumer.py already open spans internally — nothing else to do
producer.send(Message(key="order-123", value={"amount": 99.99}))
# → span "kafka.produce": topic=order-events partition=0 offset=42 message_key=order-123
```

**Why never trace the value:** Span attributes and events are exported to a tracing backend and often retained longer than the message itself. Tracing `message.key` and offsets is enough to locate and replay a specific message from the topic if deeper inspection is needed — there's no reason to duplicate PII-bearing payload content into a system with different (usually weaker) access controls than Kafka itself.

Tests use OpenTelemetry's `InMemorySpanExporter` (see `python/tests/test_tracing.py`) — the standard way to assert on span attributes and status in unit tests without a real collector.

---

### 6. Consumer Autoscaling on Kafka Lag (Kubernetes)

| | |
|---|---|
| **Problem** | CPU-based autoscaling is the wrong signal for a Kafka consumer — a slow downstream dependency (e.g. a database write) causes lag to build while the consumer sits idle waiting on I/O, so CPU utilization stays flat even as the backlog grows unbounded. |
| **Solution** | A `Deployment` + `HorizontalPodAutoscaler` in `k8s/` where the HPA scales on an **external metric** (`kafka_consumergroup_group_lag`) instead of CPU/memory — the same signal `python/patterns/consumer_lag.py` uses to classify partition health. The scale-out target (`averageValue: 5000`) sits below that pattern's `CRITICAL` threshold (lag ≥ 10,000) so capacity is added before a partition is actually degraded; scale-down is deliberately slower to avoid flapping through repeated consumer-group rebalances. |
| **Impact** | Replica count tracks actual backlog instead of a proxy metric — the consumer group scales out under real load and scales back in once lag clears, without the manual toil of watching a lag dashboard and adjusting replicas by hand. |

```
k8s/
├── consumer-deployment.yaml   # Deployment for the ConsumerGroup pattern; readiness/liveness probes, graceful shutdown
├── consumer-service.yaml      # ClusterIP Service exposing a /metrics port for Prometheus scraping
└── consumer-hpa.yaml          # HPA scaling on external metric kafka_consumergroup_group_lag
```

**Metrics-adapter wiring (not included — out of scope for a demo repo):** the Kubernetes External Metrics API doesn't know about Kafka on its own. A real cluster needs a lag exporter (e.g. `kafka-lag-exporter`) scraping committed offset vs. high watermark per consumer group, Prometheus scraping that exporter, and `prometheus-adapter` (or a KEDA `ScaledObject` as an alternative to a raw HPA) mapping the resulting series into `external.metrics.k8s.io`. `k8s/consumer-hpa.yaml` documents this chain inline as a comment next to the metric it expects. Same scope note applies to `k8s/consumer-deployment.yaml`'s `/healthz`/`/ready` probes and `consumer-service.yaml`'s `/metrics` port — the manifests declare them, but neither `consumer.py` nor `consumer.go` runs an HTTP server; wiring a real health/metrics endpoint is part of the same integration work.

Validate manifests with `python3 -c "import yaml; yaml.safe_load(open(f))"` per file, or `kubectl apply --dry-run=client -f k8s/` if you have a cluster context configured.

---

### 7. Cost-Aware Provider Routing

| | |
|---|---|
| **Problem** | `inference_monitor.py` can *detect* that a provider is degraded (`slowest_provider()`), but detection alone doesn't stop the bleeding — someone still has to notice the alert and flip a config. And a naive "reroute on the first bad sample" auto-remediation flaps constantly, since individual LLM calls are noisy (one slow request doesn't mean the provider is actually down). |
| **Solution** | `CostRouter` consumes the same per-invocation telemetry (cost, latency, tokens) and tracks rolling p95 latency and cost-per-1k-tokens against configured SLOs. A route change — primary to fallback, or back — requires several **consecutive** breaching (or recovering) samples, not one, plus a minimum cooldown between switches. This is the same idempotent-decision philosophy as the rest of the repo: don't act on unconfirmed signals. |
| **Impact** | Sustained degradation is routed around automatically within a few samples; a single slow outlier request is not enough to move traffic. Every switch is recorded with a human-readable reason (`history()` / `summary()`), so the routing decision is auditable after the fact instead of being an opaque runtime side effect. |

```python
from python.patterns.cost_router import CostRouter, RoutingSLO

router = CostRouter(
    primary="bedrock", fallback="openai",
    slo=RoutingSLO(
        p95_latency_ms=2000,          # generic illustrative SLO, not tied to any real deployment
        cost_per_1k_tokens_usd=5.0,
        breach_streak_to_reroute=3,   # 3 consecutive breaches before switching away
        recovery_streak_to_restore=5, # 5 consecutive healthy samples before switching back
        cooldown_seconds=30,          # minimum time between switches, regardless of streaks
    ),
)

for event in consume_llm_invocations():
    active_provider = router.process(event)
    # Send the *next* request to `active_provider`. Route a small slice of
    # canary traffic to the non-active provider and feed those events back
    # in too, so recovery can be detected without fully committing first.

print(router.summary())
# (illustrative — after one switch)
# {'active_provider': 'openai', 'primary': 'bedrock', 'fallback': 'openai',
#  'switch_count': 1, 'last_switch_reason': 'bedrock breached SLO 3 times in a row'}
```

**Why hysteresis, not a single threshold check:** A route flip has its own cost — cold caches, a different tokenizer, an unfamiliar latency profile while the new provider warms up. Requiring a streak of breaches before switching away, a longer streak of healthy samples before switching back, and a cooldown between switches trades a few extra degraded requests for not thrashing between providers on every noisy sample.

---

## Project Structure

```
kafka-patterns/
├── python/
│   ├── patterns/
│   │   ├── producer.py          # Reliable producer, idempotent delivery
│   │   ├── consumer.py          # Consumer group, manual commit, DLQ routing
│   │   ├── exactly_once.py      # Transactional exactly-once processing
│   │   ├── consumer_lag.py      # Partition lag monitoring, trend detection
│   │   ├── schema_registry.py   # Schema registration, wire format, compatibility
│   │   ├── llm_event_stream.py  # LLM invocation telemetry streaming
│   │   ├── inference_monitor.py # Real-time anomaly detection, SLO enforcement
│   │   └── cost_router.py       # Cost/latency SLO-based provider routing with hysteresis
│   └── tests/
│       ├── test_producer.py     # 7 tests
│       ├── test_consumer.py     # 7 tests
│       ├── test_consumer_lag.py # 8 tests
│       ├── test_schema_registry.py # 9 tests
│       ├── test_llm_inference.py   # 11 tests
│       ├── test_tracing.py         # 7 tests — OpenTelemetry span assertions
│       └── test_cost_router.py     # 8 tests — SLO breach/recovery/hysteresis
├── go/
│   ├── producer/
│   │   ├── producer.go
│   │   └── producer_test.go     # 6 tests
│   └── consumer/
│       ├── consumer.go
│       └── consumer_test.go     # 5 tests
├── k8s/
│   ├── consumer-deployment.yaml # Deployment for the consumer pattern
│   ├── consumer-service.yaml    # Service exposing /metrics for Prometheus
│   └── consumer-hpa.yaml        # HPA scaling on Kafka consumer lag
└── go.mod
```

---

## Design Decisions & Trade-offs

**Manual commit over auto-commit:**
Auto-commit risks message loss — offset advances before processing completes. Manual commit ensures offset advances only after successful processing. The tradeoff: you must handle duplicate delivery (at-least-once) in your processing logic.

**DLQ over infinite retry:**
Without a DLQ, one malformed "poison pill" message blocks an entire partition indefinitely — all subsequent messages wait behind it. DLQ routes the bad message to a separate topic for inspection, unblocking the partition immediately.

**Idempotent producer by default:**
Idempotence (enable.idempotence=true) ensures the broker deduplicates retried produce requests. Without it, a network timeout causes the producer to retry, potentially writing the message twice. Cost: negligible. Benefit: no duplicates from producer retries.

**Transactional ID uniqueness:**
Each transactional producer instance must have a unique transactional ID. Reusing the same ID across instances causes a fence — the old instance is killed when the new one initializes. This prevents split-brain in exactly-once scenarios.

---

## Running Tests

```bash
pip install pytest opentelemetry-api opentelemetry-sdk
pytest python/tests/ -v
```

```bash
cd go && go test ./... -v
```

---

## Part of the Agentic Infrastructure Stack

| Repo | What it is |
|------|-----------|
| **[production-mcp-server](https://github.com/TushGoel/production-mcp-server)** | Identity, Cedar policy, single-use approvals and a hash-chained audit log around MCP tool calls (Python) |
| **[agent-eval-framework](https://github.com/TushGoel/agent-eval-framework)** | Agent evaluation: accuracy, baseline regression checks, CI gate (Python) |
| **[agent-observability](https://github.com/TushGoel/agent-observability)** | Per-run record of model calls, tool calls, eval scores and estimated cost (Python) |
| **[agent-sop-framework](https://github.com/TushGoel/agent-sop-framework)** | Define and run Standard Operating Procedures for AI agents (Python) |
| **[llm-orchestration](https://github.com/TushGoel/llm-orchestration)** | LLM gateway: failover and round-robin routing, similarity cache, RAG injection (Python) |
| **[rag-patterns](https://github.com/TushGoel/rag-patterns)** | Retrieval: multimodal ingestion, chunking, hybrid search, role-filtered retrieval, evaluation (Python) |
| **[iam-policy-scanner](https://github.com/TushGoel/iam-policy-scanner)** | Scanner that flags over-permissive IAM policies, with SARIF output (Go) |
| **[platform-observability](https://github.com/TushGoel/platform-observability)** | SLO and error-budget tracking, burn-rate alerts, tracing and metrics (Python) |
| **[kafka-patterns](https://github.com/TushGoel/kafka-patterns)** | ← You are here: Kafka producer and consumer patterns and LLM inference telemetry, with simulated clients (Python, Go) |
| **[terraform-patterns](https://github.com/TushGoel/terraform-patterns)** | Terraform modules, remote state with locking, CI/CD gates with production approval |
| **[workflow-orchestration-patterns](https://github.com/TushGoel/workflow-orchestration-patterns)** | CDK stack (Step Functions, SQS, Lambda, DynamoDB) and Python resilience primitives (TypeScript, Python) |

---

## License

MIT
