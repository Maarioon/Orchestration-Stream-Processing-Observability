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
