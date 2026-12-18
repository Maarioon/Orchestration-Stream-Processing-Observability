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
