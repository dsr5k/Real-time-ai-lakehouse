"""Check real Kafka micro-batches against a complete Bronze replay."""

from datetime import datetime, timedelta, timezone
from ingestion.producers.rides import events, publish
from streaming.spark.pipeline import ROOT, session, refresh
from streaming.spark.incremental import candidates, classify, winners, totals


def main():
    spark = session()

    def read(layer):
        return spark.read.format("delta").load(str(ROOT / layer))

    try:
        now = datetime.now(timezone.utc).replace(minute=0, second=0, microsecond=0)
        first, second = list(events("sequence", 2))

        def event(row, version, hours, **fields):
            stamp = (now - timedelta(hours=hours)).strftime("%Y-%m-%dT%H:%M:%SZ")
            return dict(
                row, schema_version=2, version=version, event_time=stamp, **fields
            )

        requested = event(first, 1, 4, status="requested")
        accepted = event(first, 2, 3, status="accepted")
        completed = event(
            first, 3, 2, status="completed", fare_cents=2100, duration_min=18
        )
        corrected = event(first, 4, 0, city="Pune")
        publish([requested, completed, completed, dict(second, fare_cents=-1)])
        refresh(spark)
        assert read("gold").first().revenue_cents == 2100
        publish([accepted, corrected, second, completed])
        refresh(spark)
        publish([corrected, second])
        refresh(spark)
        expected = winners(candidates(classify(read("bronze"))))
        for layer, frame in [("silver", expected), ("gold", totals(expected))]:
            actual = read(layer)
            assert sorted(actual.collect()) == sorted(
                frame.select(*actual.columns).collect()
            )
        assert {r.city: r.revenue_cents for r in read("gold").collect()} == {
            "Mumbai": 1050,
            "Pune": 0,
        }
        assert read("quarantine").count() == 1
        assert read("bronze").count() == 10
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
