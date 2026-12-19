# Orchestration-Stream-Processing-Observability

> **New here? Start with the [step-by-step guide](docs/STEP-BY-STEP.md)** and the **[hands-on walkthrough](docs/WALKTHROUGH.md).** The guide walks through prerequisites, setup, building each component, deploying, verifying, troubleshooting and adapting the project to your own.

A small event-streaming pipeline with real monitoring: a producer publishes order events to Kafka, a stream processor keeps tumbling-window aggregates and validates every event, and the whole thing is observable through Prometheus, Grafana and Alertmanager (Slack webhook) with alert rules for lag, error rate and a stalled stream.

![Architecture](docs/architecture.svg)

## Components

| Component | Role |
|---|---|
| `producer/` | Generates order events (with a configurable share of malformed ones) to `orders.v1` |
| `processor/` | Consumer group `order-processor`: validates, aggregates per 10-second tumbling window, routes bad events to `orders.dlq`, exposes Prometheus metrics on `:8000/metrics` |
| Kafka (KRaft, single broker) | Event backbone, no ZooKeeper |
| Prometheus + Alertmanager | Scrapes the processor, evaluates `monitoring/alerts.yml`, routes to Slack |
| Grafana | Provisioned datasource and dashboard (throughput, error ratio, processing latency, window revenue) |

## Run it

```bash
cp monitoring/slack_webhook_url.example monitoring/slack_webhook_url   # put your Slack webhook URL in it (git-ignored)
docker compose up -d --build
open http://localhost:3000      # Grafana (admin / admin on first login: change it)
open http://localhost:9090      # Prometheus
docker compose logs -f processor
```

Make it misbehave to see the alerts work:

```bash
docker compose exec producer env BAD_RATIO=0.6 python -m producer.main   # error-rate alert
docker compose stop producer                                               # stalled-stream alert
```

## Design notes

- **Pure core, thin I/O.** `processor/core.py` (validation, windowing, DLQ decisions) has no Kafka import, so it is unit tested without a broker. `processor/main.py` is the only place that talks to Kafka.
- **At-least-once** delivery: offsets are committed after the window state is updated and DLQ messages are produced, so a crash re-processes rather than loses events. Aggregation is idempotent per `(window, order_id)`.
- **Dead-letter queue** instead of dropping or crashing on bad data; the DLQ message carries the original payload and the reason.
- **Alerts are symptoms, not causes**: error ratio, consumer lag, no events processed for 2 minutes, processor down.

## Alert rules

| Alert | Condition |
|---|---|
| `ProcessorDown` | `up{job="processor"} == 0` for 1m |
| `HighInvalidEventRatio` | invalid / total > 5 % over 5m |
| `StreamStalled` | no events processed for 2m while the processor is up |
| `HighProcessingLatency` | p95 per-event latency above 250 ms for 5m |

## Layout

```
producer/        event generator
processor/       core logic, metrics, Kafka wrapper
monitoring/      prometheus.yml, alerts.yml, alertmanager.yml, grafana provisioning
tests/           unit tests for the core
docker-compose.yml
```

## License

MIT
