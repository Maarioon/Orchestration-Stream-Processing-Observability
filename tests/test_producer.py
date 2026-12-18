import random
import sys
import types

# kafka-python is not needed to test event generation
sys.modules.setdefault("kafka", types.SimpleNamespace(KafkaProducer=object))

from processor.core import InvalidEvent, validate  # noqa: E402
from producer.main import make_event  # noqa: E402


def test_clean_events_are_valid():
    rng = random.Random(1)
    for _ in range(200):
        validate(make_event(0.0, rng, 1000.0))


def test_bad_ratio_produces_invalid_events():
    rng = random.Random(2)
    bad = 0
    for _ in range(500):
        try:
            validate(make_event(0.5, rng, 1000.0))
        except InvalidEvent:
            bad += 1
    assert 150 < bad < 350
