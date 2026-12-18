import pytest

from processor.core import InvalidEvent, WindowAggregator, route, validate, window_start

GOOD = {"order_id": "o1", "sku": "A", "qty": 2, "unit_price": 10.0, "ts": 105.0}


def test_validate_accepts_good_event():
    assert validate(GOOD) == GOOD


@pytest.mark.parametrize(
    "mutate",
    [
        lambda e: e.pop("sku"),
        lambda e: e.update(qty=0),
        lambda e: e.update(qty=True),
        lambda e: e.update(unit_price=-1),
        lambda e: e.update(ts="now"),
    ],
)
def test_validate_rejects_bad_events(mutate):
    ev = dict(GOOD)
    mutate(ev)
    with pytest.raises(InvalidEvent):
        validate(ev)


def test_non_object_rejected():
    with pytest.raises(InvalidEvent):
        validate([1, 2])


def test_window_start():
    assert window_start(105, 10) == 100
    assert window_start(100, 10) == 100
    assert window_start(99.9, 10) == 90


def test_aggregation_and_close():
    agg = WindowAggregator(10)
    agg.add({**GOOD, "order_id": "a", "ts": 101})
    agg.add({**GOOD, "order_id": "b", "ts": 109, "qty": 1, "unit_price": 5})
    agg.add({**GOOD, "order_id": "c", "ts": 111})
    assert agg.close_before(105) == []          # window [100,110) not finished yet
    closed = agg.close_before(110)
    assert closed == [{"window_start": 100, "window_end": 110, "orders": 2, "units": 3, "revenue": 25.0}]
    assert agg.close_before(120)[0]["window_start"] == 110


def test_replay_is_idempotent():
    agg = WindowAggregator(10)
    assert agg.add(GOOD) is True
    assert agg.add(GOOD) is False
    assert agg.close_before(200)[0]["orders"] == 1


def test_route_outcomes():
    agg = WindowAggregator(10)
    assert route(GOOD, agg)[0] == "ok"
    assert route(GOOD, agg)[0] == "duplicate"
    kind, body = route({"order_id": "x"}, agg)
    assert kind == "dlq" and "missing field" in body["reason"] and body["payload"] == {"order_id": "x"}
