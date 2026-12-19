# Hands-on walkthrough: a Kafka stream processor with a dead-letter queue and full observability

You will build the pattern behind most real-time pipelines: a **producer** emits order events, a **processor** validates them, aggregates revenue in 10-second windows, sends bad events to a **dead-letter queue (DLQ)**, and exposes metrics that Prometheus scrapes, Grafana draws and Alertmanager turns into Slack messages. First you run the logic with no Kafka at all, then the whole stack in Docker.

Time: about 2 hours. You need Python 3.11+, Git, Docker Desktop (about 4 GB RAM free).

---

## Step 1. The key design decision: keep logic out of Kafka code

Open `processor/core.py`. Its first line says: *"Event validation and tumbling-window aggregation. No Kafka imports on purpose."* Everything that decides **what is correct** lives here as plain Python; `processor/main.py` only moves messages. This lets you test the business rules in milliseconds and change the transport later (Kinesis, Pulsar) without touching them.

Install and run the tests:

```powershell
git clone https://github.com/Maarioon/Orchestration-Stream-Processing-Observability.git
cd Orchestration-Stream-Processing-Observability
python -m venv .venv; .\.venv\Scripts\Activate.ps1
pip install -r requirements.txt pytest
pytest -q
```

---

## Step 2. Run the core logic by hand (real output)

Paste this into a Python shell started in the repo:

```python
from processor.core import WindowAggregator, route

agg = WindowAggregator(10)                       # 10-second tumbling windows
events = [
  {"order_id": "o1", "sku": "A", "qty": 2,  "unit_price": 5.0,  "ts": 100},
  {"order_id": "o1", "sku": "A", "qty": 2,  "unit_price": 5.0,  "ts": 101},   # same order again
  {"order_id": "o2", "sku": "B", "qty": 1,  "unit_price": 20,   "ts": 104},
  {"order_id": "o3", "sku": "B", "qty": -1, "unit_price": 20,   "ts": 105},   # invalid quantity
  "garbage",                                                                    # not even an object
  {"order_id": "o4", "sku": "C", "qty": 3,  "unit_price": 1.5,  "ts": 112},
]
for e in events:
    outcome, body = route(e, agg)
    print(outcome, body if outcome == "dlq" else body["order_id"])
print(agg.close_before(110))
print(agg.close_before(130))
```

What a real run prints:

```text
ok o1
duplicate o1
ok o2
dlq {'reason': 'qty must be positive', 'payload': {'order_id': 'o3', ... 'qty': -1, ...}}
dlq {'reason': 'event is not an object', 'payload': 'garbage'}
ok o4
[{'window_start': 100, 'window_end': 110, 'orders': 2, 'units': 3, 'revenue': 30.0}]
[{'window_start': 110, 'window_end': 120, 'orders': 1, 'units': 3, 'revenue': 4.5}]
```

Now read the code that produced each line:

- `validate(event)` rejects non-objects, missing fields, wrong types (note `isinstance(val, bool)` is excluded so `True` is not accepted as a quantity), `qty <= 0` and negative prices. It raises `InvalidEvent` with a message that becomes the DLQ `reason`.
- `route(raw, agg)` returns one of three outcomes: `dlq` (with reason **and the original payload**, so you can fix and replay), `duplicate` (order id already counted in this window: an at-least-once redelivery is harmless because `add` is **idempotent**), or `ok`.
- `WindowAggregator.add` assigns the event to `window_start(ts, size) = int(ts // size) * size`, accumulates `revenue += qty * unit_price` and `units`.
- `close_before(watermark)` emits and **deletes** every window that ended at or before the watermark, so memory stays bounded. First call: window 100-110 holds orders o1 and o2: 2 orders, 3 units, revenue 2x5 + 1x20 = 30.0. Second call: window 110-120 holds o4: 3 x 1.5 = 4.5.

This is the whole concept of stream processing in 40 lines: validate, deduplicate, window, emit, discard.

---

## Step 3. Read the Kafka wrapper (`processor/main.py`)

- Consumes the orders topic, calls `route`, and for `dlq` outcomes publishes `{"reason", "payload"}` to the topic named by `DLQ_TOPIC` (default `orders.dlq`) with a separate `KafkaProducer`.
- **Commit order matters:** the offset is committed only after the aggregate state is updated and the DLQ producer is flushed (`dlq.flush()` then `consumer.commit()`). A crash in between causes redelivery, never loss: this is **at-least-once** delivery, and that is exactly why `add` must be idempotent.
- Four Prometheus metrics are defined: `processor_events_total{outcome}` (a counter by `ok`, `duplicate`, `dlq`), `processor_event_seconds` (a latency histogram), `processor_window_revenue` (a gauge of the last closed window) and `processor_last_event_timestamp_seconds` (heartbeat). They are served on port 8000 by `start_http_server`.

`producer/main.py` generates fake orders; `BAD_RATIO` (default 0.02 in compose) is the fraction of deliberately invalid events so your DLQ and alerts have something to catch.

---

## Step 4. Start the full stack

```powershell
docker compose up -d --build
docker compose ps
```

Services and why each exists:

| Service | Role |
|---|---|
| `kafka` (apache/kafka 3.8, KRaft: no ZooKeeper) | Broker and controller in one container; health check calls `kafka-broker-api-versions.sh` |
| `processor` | Your consumer plus metrics on :8000; waits for Kafka to be **healthy** |
| `producer` | Traffic generator |
| `prometheus` :9090 | Scrapes `processor:8000` every 15 s; evaluates `alerts.yml` |
| `alertmanager` :9093 | Routes alerts to Slack |
| `grafana` :3000 | Dashboard auto-provisioned from `monitoring/grafana/` |

Prepare the Slack webhook **before** starting if you want real notifications: copy `monitoring/slack_webhook_url.example` to `monitoring/slack_webhook_url` and put your own webhook URL in it. Alertmanager reads the URL from a file (`api_url_file`), so the secret never appears in YAML in the repo. The file is git-ignored. Without a real URL everything else still works; only delivery to Slack fails.

---

## Step 5. See it work

1. **Prometheus** <http://localhost:9090>: query `rate(processor_events_total[1m])`. You should see series for `outcome="ok"` and a small one for `outcome="dlq"`.
2. **Grafana** <http://localhost:3000> (default login `admin` / `admin`, change it): folder *Pipeline*, dashboard *Order stream pipeline* with four panels: events per second by outcome, invalid ratio, p95 latency, last window revenue. It refreshes every 10 s.
3. **Inspect the DLQ:**

   ```powershell
   docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:9092 --topic orders.dlq --from-beginning --max-messages 3
   ```

   Each message carries the `reason` and the raw payload.

---

## Step 6. Understand and trigger the alerts

`monitoring/alerts.yml` defines four rules. For each: the question, the expression and how to trigger it.

| Alert | Question | Trigger it |
|---|---|---|
| `ProcessorDown` | Is Prometheus unable to scrape the processor for 1 min? | `docker compose stop processor` |
| `HighInvalidEventRatio` | Are more than 5 % of events going to the DLQ for 5 min? | Restart the producer with `BAD_RATIO=0.2` |
| `StreamStalled` | No event processed for 2 min while the processor is up? | `docker compose stop producer` |
| `HighProcessingLatency` | p95 per-event time above 250 ms for 5 min? | Hard to trigger on purpose; add a `time.sleep` in the processor to try |

Open <http://localhost:9090/alerts> and watch an alert go from *inactive* to *pending* (condition true, waiting out the `for:` period) to *firing*. Look at the `StreamStalled` expression: `... and on() up{job="processor"} == 1` stops it firing when the processor is down, because then `ProcessorDown` is the right alert. Avoiding duplicate pages for one root cause is an important alerting habit.

---

## Step 7. Make it yours

- Change the event schema in `REQUIRED`, update `validate`, and add tests first (`tests/test_core.py` shows the style).
- Add a window type: sliding or session windows by changing `window_start` and `close_before`.
- Replace the print of closed windows with a sink (a database, S3, another topic).
- Run two processor containers in one consumer group to see partitions rebalance; the idempotent `add` protects the counts, but remember the in-memory windows are lost on restart: for durable state use a state store or a checkpoint.

## Clean up

```powershell
docker compose down -v
```

## Troubleshooting

| Symptom | Cause | Fix |
|---|---|---|
| `processor` restarts repeatedly | Kafka not ready or wrong `KAFKA_BOOTSTRAP` | `docker compose logs processor kafka` |
| Grafana shows "No data" | Prometheus not scraping | Open Prometheus > Status > Targets and check `processor` is UP |
| No DLQ messages | `BAD_RATIO` too low or topic auto-created later | Raise the ratio; wait a minute |
| Alertmanager error about the webhook file | `monitoring/slack_webhook_url` missing | Create it from the example |
