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
