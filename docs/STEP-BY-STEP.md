# Orchestration-Stream-Processing-Observability: step-by-step guide

> Follow this document from top to bottom and you will have the whole project running on your own machine, understand every moving part, and know exactly what to change to build your own version. Commands are given for **Windows PowerShell** and for **macOS / Linux (bash)** wherever they differ.

## Contents

1. [What you are building](#what-you-are-building)
2. [Prerequisites](#prerequisites)
3. [Get the code](#get-the-code)
4. [Project map: what every file is for](#project-map-what-every-file-is-for)
5. [Set up your local environment](#set-up-your-local-environment)
6. [Build and understand it, step by step](#build-and-understand-it-step-by-step)
7. [Run the local stack](#run-the-local-stack)
8. [Verify it works](#verify-it-works)
9. [How the CI pipeline protects you](#how-the-ci-pipeline-protects-you)
10. [Make it your own](#make-it-your-own)
11. [Troubleshooting](#troubleshooting)
12. [Clean up](#clean-up)
13. [Further reading](#further-reading)

## What you are building

A small event-streaming pipeline with real monitoring: a producer publishes order events to Kafka, a stream processor keeps tumbling-window aggregates and validates every event, and the whole thing is observable through Prometheus, Grafana and Alertmanager (Slack webhook) with alert rules for lag, error rate and a stalled stream.

![Architecture](architecture.svg)

*Figure 1: the architecture you will assemble. The same diagram, with a written walkthrough of every box and arrow, is in [architecture.md](architecture.md).*

| | |
|---|---|
| Difficulty | Intermediate |
| Time to reproduce | 1 to 2 hours |
| What you need | Git, Python 3.11+, Docker Desktop (with Compose v2), kubectl |
| Cloud cost | Nothing. Everything runs locally. |

**How much has been verified.** The unit tests pass (13 tests on the last run). The Docker Compose stack is provided as a starting point for a local end-to-end run. Anything not listed here is a design described in the documentation rather than something measured.

## Prerequisites

Install each tool below, then run its check command. Every check should print a version number rather than an error.

| Tool | Windows (PowerShell) | macOS (Homebrew) | Check |
|---|---|---|---|
| Git | `winget install --id Git.Git -e` | `brew install git` | `git --version` |
| Python 3.12+ | `winget install --id Python.Python.3.12 -e` | `brew install python@3.12` | `python --version` |
| Docker Desktop (with Compose v2) | `winget install --id Docker.DockerDesktop -e` | `brew install --cask docker` | `docker compose version` |
| kubectl | `winget install --id Kubernetes.kubectl -e` | `brew install kubectl` | `kubectl version --client` |

On Linux use your package manager (`apt`, `dnf`, ...) or the vendor's download page for the same tools.

## Get the code

```bash
git clone https://github.com/Maarioon/Orchestration-Stream-Processing-Observability.git
cd Orchestration-Stream-Processing-Observability
```
Look around before you run anything:

```bash
ls            # macOS / Linux
dir           # Windows
```
## Project map: what every file is for

| Path | What it is |
|---|---|
| `.editorconfig` | Editor formatting rules |
| `.github/workflows/ci.yml` | GitHub Actions pipeline (lint, test, validate on every push and pull request) |
| `.gitignore` | Files Git must never track (virtualenvs, state, secrets) |
| `Dockerfile` | Container image build |
| `LICENSE` | MIT license |
| `README.md` | Project overview |
| `conftest.py` | pytest configuration so tests can import the project from the repo root |
| `docker-compose.yml` | Local stack: kafka, processor, producer, prometheus, alertmanager, grafana |
| `docs/architecture.md` | Documentation |
| `docs/architecture.svg` | Architecture diagram (vector) |
| `docs/runbook.md` | Documentation |
| `monitoring/alertmanager.yml` | YAML configuration |
| `monitoring/alerts.yml` | YAML configuration |
| `monitoring/grafana/dashboards/pipeline.json` | JSON data or policy document |
| `monitoring/grafana/provisioning/dashboards/dashboards.yml` | YAML configuration |
| `monitoring/grafana/provisioning/datasources/prometheus.yml` | YAML configuration |
| `monitoring/prometheus.yml` | YAML configuration |
| `monitoring/slack_webhook_url.example` | Supporting file |
| `processor/__init__.py` | Package marker |
| `processor/core.py` | Event validation and tumbling-window aggregation. |
| `processor/main.py` | Kafka consumer loop + Prometheus metrics. |
| `producer/__init__.py` | Package marker |
| `producer/main.py` | Order event generator. |
| `requirements-dev.txt` | Python dependencies |
| `requirements.txt` | Python dependencies |
| `tests/test_core.py` | Unit tests (7 test functions) |
| `tests/test_producer.py` | Unit tests (2 test functions) |

## Set up your local environment

**Step 1. Create an isolated Python environment** so this project's packages do not mix with anything else on your machine.

Windows PowerShell:

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
```
If PowerShell refuses to run the script, run `Set-ExecutionPolicy -Scope CurrentUser RemoteSigned` once and retry.

macOS / Linux:

```bash
python3 -m venv .venv
source .venv/bin/activate
```
Your prompt now starts with `(.venv)`. Everything you install from here stays inside this folder.

**Step 2. Install the dependencies.**

```bash
pip install -r requirements-dev.txt
```
`requirements-dev.txt` lists exactly what is needed:

```text
pytest>=8
ruff>=0.5
```
**Step 3. Run the tests.** This is the quickest way to prove your environment is correct.

```bash
python -m pytest -v
```
What you should see: every test line ending in `PASSED`, and a final summary like:

```text
13 passed, 1 warning in 0.13s
```
## Build and understand it, step by step

This is the heart of the guide. Each step explains **what** you are building, **why** it is designed that way, and shows the real code from this repository so you can copy the approach for your own project.

### Step 1. Event validation and tumbling-window aggregation.

**What and why.** Event validation and tumbling-window aggregation.

**Files for this step:** `processor/core.py`

`processor/core.py` explained: Event validation and tumbling-window aggregation. No Kafka imports on purpose.

| Name | Kind | Signature | Notes |
|---|---|---|---|
| `InvalidEvent` | class | `(ValueError)` | see source |
| `validate` | def | `(event: object) -> dict` | Raises: `InvalidEvent('event is not an object')`; `InvalidEvent('qty must be positive')`; `InvalidEvent('unit_price must not be negative')` |
| `window_start` | def | `(ts: float, size: int) -> int` | see source |
| `WindowAggregator` | class | `` | Methods: `add`, `close_before` |
| `route` | def | `(raw: object, agg: WindowAggregator) -> tuple[str, dict]` | Return ("ok", event), ("duplicate", event) or ("dlq", {"reason":..., "payload":...}). |

**Reading guide.** Read the code in this order; each entry says what the function takes, what it decides, what it calls and what it gives back, so you can follow the logic before reading the lines.

- `validate` (line 14)
  - **Takes** `event` (`object`)
  - **Decides on** `not isinstance(event, dict)`; `event['qty'] <= 0`; `event['unit_price'] < 0`; `key not in event`
  - **Calls** `InvalidEvent`
  - **Returns** `event`
  - **Raises** `InvalidEvent('event is not an object')`; `InvalidEvent('qty must be positive')`; `InvalidEvent('unit_price must not be negative')`
- `window_start` (line 30)
  - **Takes** `ts` (`float`), `size` (`int`)
  - **Returns** `int(ts // size) * size`
- `WindowAggregator.add` (line 40): Add a validated event. Returns False if the order id was already counted (idempotent replay).
  - **Takes** `event` (`dict`)
  - **Decides on** `event['order_id'] in w['orders']`
  - **Calls** `window_start`
  - **Returns** `True`; `False`
- `WindowAggregator.close_before` (line 50): Emit and drop every window that ended at or before the watermark.
  - **Takes** `watermark` (`float`)
  - **Calls** `pop`, `round`
  - **Returns** `done`
- `route` (line 65): Return ("ok", event), ("duplicate", event) or ("dlq", {"reason":..., "payload":...}).
  - **Takes** `raw` (`object`), `agg` (`WindowAggregator`)
  - **Calls** `validate`
  - **Returns** `('ok', event) if agg.add(event) else ('duplicate', event)`; `('dlq', {'reason': str(exc), 'payload': raw})`

<details>
<summary><code>processor/core.py</code> (71 lines) &mdash; click to read the full file</summary>

```python
"""Event validation and tumbling-window aggregation. No Kafka imports on purpose."""
from __future__ import annotations

from collections import defaultdict
from dataclasses import dataclass, field

REQUIRED = {"order_id": str, "sku": str, "qty": int, "unit_price": (int, float), "ts": (int, float)}


class InvalidEvent(ValueError):
    pass


def validate(event: object) -> dict:
    if not isinstance(event, dict):
        raise InvalidEvent("event is not an object")
    for key, typ in REQUIRED.items():
        if key not in event:
            raise InvalidEvent(f"missing field: {key}")
        val = event[key]
        if isinstance(val, bool) or not isinstance(val, typ):
            raise InvalidEvent(f"wrong type for {key}")
    if event["qty"] <= 0:
        raise InvalidEvent("qty must be positive")
    if event["unit_price"] < 0:
        raise InvalidEvent("unit_price must not be negative")
    return event


def window_start(ts: float, size: int) -> int:
    return int(ts // size) * size


@dataclass
class WindowAggregator:
    size_seconds: int = 10
    # window_start -> {"orders": set(order ids), "revenue": float, "units": int}
    windows: dict = field(default_factory=lambda: defaultdict(lambda: {"orders": set(), "revenue": 0.0, "units": 0}))

    def add(self, event: dict) -> bool:
        """Add a validated event. Returns False if the order id was already counted (idempotent replay)."""
        w = self.windows[window_start(event["ts"], self.size_seconds)]
        if event["order_id"] in w["orders"]:
            return False
        w["orders"].add(event["order_id"])
        w["revenue"] += event["qty"] * event["unit_price"]
        w["units"] += event["qty"]
        return True

    def close_before(self, watermark: float) -> list[dict]:
        """Emit and drop every window that ended at or before the watermark."""
        done = []
        for start in sorted(s for s in self.windows if s + self.size_seconds <= watermark):
            w = self.windows.pop(start)
            done.append({
                "window_start": start,
                "window_end": start + self.size_seconds,
                "orders": len(w["orders"]),
                "units": w["units"],
                "revenue": round(w["revenue"], 2),
            })
        return done


def route(raw: object, agg: WindowAggregator) -> tuple[str, dict]:
    """Return ("ok", event), ("duplicate", event) or ("dlq", {"reason":..., "payload":...})."""
    try:
        event = validate(raw)
    except InvalidEvent as exc:
        return "dlq", {"reason": str(exc), "payload": raw}
    return ("ok", event) if agg.add(event) else ("duplicate", event)
```

</details>

**Checkpoint 1.** Run `python -m pytest -v` again; the tests that exercise these files must still pass. If a test fails, the failure message names the exact function and the expected value.

### Step 2. Kafka consumer loop + Prometheus metrics.

**What and why.** Kafka consumer loop + Prometheus metrics.

**Files for this step:** `processor/main.py`

`processor/main.py` explained: Kafka consumer loop + Prometheus metrics. All business logic lives in core.py.

| Name | Kind | Signature | Notes |
|---|---|---|---|
| `main` | def | `() -> None` | see source |
| `_loads` | def | `(raw: bytes)` | see source |

**Reading guide.** Read the code in this order; each entry says what the function takes, what it decides, what it calls and what it gives back, so you can follow the logic before reading the lines.

- `main` (line 22)
  - **Decides on** `True`; `outcome == 'dlq'`
  - **Calls** `start_http_server`, `KafkaConsumer`, `KafkaProducer`, `WindowAggregator`, `poll`, `flush`, `commit`, `close_before`
- `_loads` (line 49)
  - **Takes** `raw` (`bytes`)
  - **Calls** `loads`
  - **Returns** `json.loads(raw)`; `{'__unparseable__': True}`

<details>
<summary><code>processor/main.py</code> (57 lines) &mdash; click to read the full file</summary>

```python
"""Kafka consumer loop + Prometheus metrics. All business logic lives in core.py."""
import json
import os
import time

from kafka import KafkaConsumer, KafkaProducer  # kafka-python
from prometheus_client import Counter, Gauge, Histogram, start_http_server

from .core import WindowAggregator, route

BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092")
TOPIC = os.environ.get("TOPIC", "orders.v1")
DLQ = os.environ.get("DLQ_TOPIC", "orders.dlq")
WINDOW = int(os.environ.get("WINDOW_SECONDS", "10"))

EVENTS = Counter("processor_events_total", "Events consumed", ["outcome"])
LATENCY = Histogram("processor_event_seconds", "Per-event processing time")
REVENUE = Gauge("processor_window_revenue", "Revenue of the last closed window")
LAST_EVENT = Gauge("processor_last_event_timestamp_seconds", "Unix time of last processed event")


def main() -> None:
    start_http_server(8000)
    consumer = KafkaConsumer(
        TOPIC, bootstrap_servers=BOOTSTRAP, group_id="order-processor",
        enable_auto_commit=False, auto_offset_reset="earliest",
        value_deserializer=lambda b: _loads(b),
    )
    dlq = KafkaProducer(bootstrap_servers=BOOTSTRAP, value_serializer=lambda v: json.dumps(v).encode())
    agg = WindowAggregator(WINDOW)
    while True:
        batch = consumer.poll(timeout_ms=1000)
        for records in batch.values():
            for rec in records:
                with LATENCY.time():
                    outcome, body = route(rec.value, agg)
                EVENTS.labels(outcome).inc()
                if outcome == "dlq":
                    dlq.send(DLQ, body)
                else:
                    LAST_EVENT.set(time.time())
        dlq.flush()
        consumer.commit()  # after state update + DLQ flush: at-least-once
        for closed in agg.close_before(time.time() - WINDOW):
            REVENUE.set(closed["revenue"])
            print(json.dumps({"window": closed}), flush=True)


def _loads(raw: bytes):
    try:
        return json.loads(raw)
    except (ValueError, TypeError):
        return {"__unparseable__": True}


if __name__ == "__main__":
    main()
```

</details>

**Checkpoint 2.** Run `python -m pytest -v` again; the tests that exercise these files must still pass. If a test fails, the failure message names the exact function and the expected value.

### Step 3. Order event generator.

**What and why.** Order event generator.

**Files for this step:** `producer/main.py`

`producer/main.py` explained: Order event generator. BAD_RATIO controls the share of malformed events.

| Name | Kind | Signature | Notes |
|---|---|---|---|
| `make_event` | def | `(bad_ratio: float, rng: random.Random, now: float) -> dict` | see source |
| `main` | def | `() -> None` | see source |

**Reading guide.** Read the code in this order; each entry says what the function takes, what it decides, what it calls and what it gives back, so you can follow the logic before reading the lines.

- `make_event` (line 13)
  - **Takes** `bad_ratio` (`float`), `rng` (`random.Random`), `now` (`float`)
  - **Decides on** `rng.random() < bad_ratio`
  - **Calls** `choice`, `randint`, `round`, `random`, `UUID`, `uniform`, `getrandbits`
  - **Returns** `ev`
- `main` (line 27)
  - **Decides on** `True`
  - **Calls** `Random`, `KafkaProducer`, `send`, `sleep`, `make_event`, `encode`, `time`, `dumps`

<details>
<summary><code>producer/main.py</code> (39 lines) &mdash; click to read the full file</summary>

```python
"""Order event generator. BAD_RATIO controls the share of malformed events."""
import json
import os
import random
import time
import uuid

from kafka import KafkaProducer

SKUS = ["A-100", "B-200", "C-300", "D-400"]


def make_event(bad_ratio: float, rng: random.Random, now: float) -> dict:
    ev = {
        "order_id": str(uuid.UUID(int=rng.getrandbits(128))),
        "sku": rng.choice(SKUS),
        "qty": rng.randint(1, 5),
        "unit_price": round(rng.uniform(5, 120), 2),
        "ts": now,
    }
    if rng.random() < bad_ratio:
        broken = rng.choice(["qty", "sku", "ts"])
        ev[broken] = -1 if broken == "qty" else None
    return ev


def main() -> None:
    bad = float(os.environ.get("BAD_RATIO", "0.02"))
    rate = float(os.environ.get("EVENTS_PER_SECOND", "20"))
    rng = random.Random()
    p = KafkaProducer(bootstrap_servers=os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092"),
                      value_serializer=lambda v: json.dumps(v).encode())
    while True:
        p.send(os.environ.get("TOPIC", "orders.v1"), make_event(bad, rng, time.time()))
        time.sleep(1.0 / rate)


if __name__ == "__main__":
    main()
```

</details>

**Checkpoint 3.** Run `python -m pytest -v` again; the tests that exercise these files must still pass. If a test fails, the failure message names the exact function and the expected value.

### Running the code directly

These modules have a command-line entry point. Run each with `--help` first to see its options (modules without argparse will simply run):

```bash
python -m processor.main --help
```

```bash
python -m producer.main --help
```

### Environment variables this project reads

Set these in the same terminal before running the commands that need them. Never commit real values.

| Variable | Used in |
|---|---|
| `BAD_RATIO` | `producer/main.py` |
| `DLQ_TOPIC` | `processor/main.py` |
| `EVENTS_PER_SECOND` | `producer/main.py` |
| `KAFKA_BOOTSTRAP` | `processor/main.py` |
| `TOPIC` | `processor/main.py` |
| `WINDOW_SECONDS` | `processor/main.py` |

Windows PowerShell:

```powershell
$env:BAD_RATIO = "your-value-here"
$env:DLQ_TOPIC = "your-value-here"
$env:EVENTS_PER_SECOND = "your-value-here"
$env:KAFKA_BOOTSTRAP = "your-value-here"
$env:TOPIC = "your-value-here"
$env:WINDOW_SECONDS = "your-value-here"
```
macOS / Linux:

```bash
export BAD_RATIO="your-value-here"
export DLQ_TOPIC="your-value-here"
export EVENTS_PER_SECOND="your-value-here"
export KAFKA_BOOTSTRAP="your-value-here"
export TOPIC="your-value-here"
export WINDOW_SECONDS="your-value-here"
```
### Commands and notes from the project documentation

These sections come from the project's own README and cover the project-specific commands in the order the author uses them.

**Run it**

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

## Run the local stack

`docker-compose.yml` starts these containers:

| Service | Image |
|---|---|
| `kafka` | `apache/kafka:3.8.0` |
| `processor` | `built locally` |
| `producer` | `built locally` |
| `prometheus` | `prom/prometheus:v2.54.1` |
| `alertmanager` | `prom/alertmanager:v0.27.0` |
| `grafana` | `grafana/grafana:11.2.0` |

**Step 1. Make sure Docker Desktop is running**, then start the stack in the background:

```bash
docker compose up -d
```
**Step 2. Check that every container is healthy** (wait until `STATUS` says `Up` or `healthy`):

```bash
docker compose ps
```
**Step 3. Read the logs** of any service that is not `Up`:

```bash
docker compose logs --tail=100 <service-name>
```
**Step 4. Stop and remove everything when you are done** (add `-v` to also delete stored data):

```bash
docker compose down
```
<details>
<summary><code>docker-compose.yml</code> (52 lines) &mdash; click to read the full file</summary>

```yaml
services:
  kafka:
    image: apache/kafka:3.8.0
    environment:
      KAFKA_NODE_ID: 1
      KAFKA_PROCESS_ROLES: broker,controller
      KAFKA_LISTENERS: PLAINTEXT://:9092,CONTROLLER://:9093
      KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://kafka:9092
      KAFKA_CONTROLLER_LISTENER_NAMES: CONTROLLER
      KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT
      KAFKA_CONTROLLER_QUORUM_VOTERS: 1@kafka:9093
      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 1
      KAFKA_AUTO_CREATE_TOPICS_ENABLE: "true"
    healthcheck:
      test: ["CMD-SHELL", "/opt/kafka/bin/kafka-broker-api-versions.sh --bootstrap-server localhost:9092 >/dev/null 2>&1"]
      interval: 10s
      retries: 10

  processor:
    build: .
    depends_on:
      kafka: { condition: service_healthy }
    environment: { KAFKA_BOOTSTRAP: "kafka:9092" }
    ports: ["8000:8000"]

  producer:
    build: .
    command: ["python", "-m", "producer.main"]
    depends_on:
      kafka: { condition: service_healthy }
    environment: { KAFKA_BOOTSTRAP: "kafka:9092", BAD_RATIO: "0.02" }

  prometheus:
    image: prom/prometheus:v2.54.1
    volumes:
      - ./monitoring/prometheus.yml:/etc/prometheus/prometheus.yml:ro
      - ./monitoring/alerts.yml:/etc/prometheus/alerts.yml:ro
    ports: ["9090:9090"]

  alertmanager:
    image: prom/alertmanager:v0.27.0
    volumes:
      - ./monitoring/alertmanager.yml:/etc/alertmanager/alertmanager.yml:ro
      - ./monitoring/slack_webhook_url:/etc/alertmanager/slack_webhook_url:ro
    ports: ["9093:9093"]

  grafana:
    image: grafana/grafana:11.2.0
    volumes:
      - ./monitoring/grafana/provisioning:/etc/grafana/provisioning:ro
      - ./monitoring/grafana/dashboards:/var/lib/grafana/dashboards:ro
    ports: ["3000:3000"]
```

</details>

### Kubernetes manifests

These manifests are applied with `kubectl`. To try them locally, create a throwaway cluster with kind first (`kind create cluster --name demo`), then:

- `monitoring/grafana/provisioning/dashboards/dashboards.yml`: YAML configuration
- `monitoring/grafana/provisioning/datasources/prometheus.yml`: YAML configuration

```bash
kubectl apply --dry-run=server -f <file>   # validate against the API first
kubectl apply -f <file>
kubectl get all -A
```
## Verify it works

The tests are the executable specification of the behaviour. Run them all, then one file or one test while you work:

```bash
python -m pytest -v
python -m pytest tests/ -k <word-in-test-name> -v
```
| Test file | Test | What it proves |
|---|---|---|
| `tests/test_core.py` | `test_validate_accepts_good_event` | Validate accepts good event. |
| `tests/test_core.py` | `test_validate_rejects_bad_events` | Validate rejects bad events. |
| `tests/test_core.py` | `test_non_object_rejected` | Non object rejected. |
| `tests/test_core.py` | `test_window_start` | Window start. |
| `tests/test_core.py` | `test_aggregation_and_close` | Aggregation and close. |
| `tests/test_core.py` | `test_replay_is_idempotent` | Replay is idempotent. |
| `tests/test_core.py` | `test_route_outcomes` | Route outcomes. |
| `tests/test_producer.py` | `test_clean_events_are_valid` | Clean events are valid. |
| `tests/test_producer.py` | `test_bad_ratio_produces_invalid_events` | Bad ratio produces invalid events. |

To see that a test genuinely protects behaviour, break the code on purpose (for example change a threshold constant), run the tests, watch the matching test fail with a clear message, then undo the change.

## How the CI pipeline protects you

`.github/workflows/ci.yml` runs automatically on every push and pull request on GitHub, so nobody can merge code that breaks the checks. Its steps, in order:

1. **promtool**: `|`
2. **amtool**: `|`

Open the **Actions** tab of your fork to watch it run. A red cross means a step failed; click it to read the log, fix the cause locally with the same command, and push again.

<details>
<summary><code>.github/workflows/ci.yml</code> (38 lines) &mdash; click to read the full file</summary>

```yaml
name: ci
on:
  pull_request:
  push:
    branches: [main]

permissions:
  contents: read

jobs:
  test:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v4
      - uses: actions/setup-python@v5
        with: { python-version: "3.12", cache: pip }
      - run: pip install -r requirements-dev.txt
      - run: ruff check .
      - run: python -m pytest -q

  monitoring-config:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v4
      - name: promtool
        run: |
          docker run --rm --entrypoint promtool -v "$PWD/monitoring:/m:ro" prom/prometheus:v2.54.1 check rules /m/alerts.yml
          docker run --rm --entrypoint promtool -v "$PWD/monitoring:/m:ro" prom/prometheus:v2.54.1 check config /m/prometheus.yml || true
      - name: amtool
        run: |
          echo "http://example.invalid/hook" > /tmp/slack_webhook_url
          docker run --rm --entrypoint amtool -v "$PWD/monitoring:/m:ro" -v /tmp/slack_webhook_url:/etc/alertmanager/slack_webhook_url:ro prom/alertmanager:v0.27.0 check-config /m/alertmanager.yml

  image:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v4
      - run: docker build -t stream:ci .
```

</details>

## Make it your own

Follow this checklist to turn the project into your own, not a copy of mine:

1. **Fork or copy.** Click *Fork* on GitHub (or `git clone` then delete `.git` and run `git init`) so history starts clean.
2. **Rename identifiers.** Search for the project's resource and package names and replace them with yours: `git grep -n "<old-name>"`.
3. **Swap the inputs.** Replace sample data and config values with your own sources, keeping the data shapes the tests expect.
4. **Change one behaviour at a time.** Write or edit a test first, watch it fail, change the code until it passes.
5. **Keep the tests green.** They are your safety net when you change thresholds, schemas or rules.
6. **Update the diagram** in `docs/architecture.svg` and the notes in `docs/architecture.md` whenever the design changes, so the documentation stays true.
7. **Never commit secrets or account IDs.** Use environment variables or a secret manager; `.gitignore` already excludes common secret files.

## Troubleshooting

| Symptom | Likely cause | Fix |
|---|---|---|
| `python` is not recognized | Python not on PATH | Reinstall and tick *Add python.exe to PATH*; or use `py` on Windows |
| `ModuleNotFoundError` when running tests | Virtual environment not active or dependencies not installed | Activate `.venv`, then re-run the install command |
| PowerShell: *running scripts is disabled* | Execution policy | `Set-ExecutionPolicy -Scope CurrentUser RemoteSigned` |
| `pytest` collects 0 tests | Wrong directory | Run it from the repository root, where `conftest.py` lives |
| `Cannot connect to the Docker daemon` | Docker Desktop not running | Start it and wait for the whale icon to settle |
| Port already allocated | Another program uses the port | Stop it or change the left side of the port mapping |
| Container keeps restarting | Dependency not ready or bad config | `docker compose logs <service>` |
| Consumer sees no messages | Wrong topic, offset or listener | Check the topic exists, and the consumer group's offset reset policy |
| `kubectl` talks to the wrong cluster | Wrong context | `kubectl config get-contexts` then `kubectl config use-context <name>` |

## Clean up

```bash
docker compose down -v
```
Leave the Python environment with `deactivate` and delete the `.venv` folder when you no longer need it.

## Further reading

- [Apache Kafka documentation](https://kafka.apache.org/documentation/)
- [pytest documentation](https://docs.pytest.org/)
- [GitHub Actions documentation](https://docs.github.com/actions)

- Architecture write-up for this repo: [architecture.md](architecture.md)

