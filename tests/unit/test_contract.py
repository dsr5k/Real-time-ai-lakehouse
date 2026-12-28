import json
import pytest
from ingestion.producers.rides import events
from streaming.spark.pipeline import validate, contract


def test_generator():
    contract.check_schema(contract.schema)
    rows = list(events("unit"))
    assert all(validate(json.dumps(row)) is None for row in rows)
    assert sum(row["status"] == "cancelled" for row in rows) == 6
    assert sum(row["fare_cents"] for row in rows) == 42000


@pytest.mark.parametrize("raw", ["{", None, "null", "{}", '{"city":1}'])
def test_malformed(raw):
    assert validate(raw)


@pytest.mark.parametrize(
    "change",
    [
        dict(event_time="2026-02-30T00:00:00Z"),
        dict(fare_cents=-1),
        dict(fare_cents=2),
        dict(duration_min=True),
        dict(extra="private"),
        dict(city=""),
    ],
)
def test_invalid(change):
    assert validate(json.dumps(next(events("test")) | change))
