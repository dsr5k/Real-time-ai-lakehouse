"""Run against an empty topic and lake with a real Kafka broker."""

import json
from datetime import datetime, timedelta, timezone

from ingestion.producers.rides import events, publish
from streaming.spark.pipeline import ROOT, refresh, session


def main():
    good = list(events("p0", 2))
    good[1]["event_time"] = good[1]["event_time"].replace("Z", ".123456789Z")
    future = (datetime.now(timezone.utc) + timedelta(hours=1)).strftime(
        "%Y-%m-%dT%H:%M:%SZ"
    )
    hostile = [
        (dict(event_time="2026-01-01t00:00:00Z"), "event_time: pattern"),
        (dict(ride_id="p0-0\n"), "ride_id: pattern"),
        (dict(event_time=good[0]["event_time"] + "\n"), "event_time: pattern"),
        (dict(event_time="2019-12-31T23:59:59Z"), "event_time: before 2020"),
        (dict(event_time=future), "event_time: ahead of Kafka timestamp"),
        (dict(event_time="2026-02-30T00:00:00Z"), "event_time: format"),
        (dict(fare_cents=-1), "fare_cents: minimum"),
    ]
    publish(good + [good[1]] + [good[0] | changes for changes, _ in hostile])
    spark = session()
    try:
        assert spark.conf.get("spark.sql.ansi.enabled") == "true"
        refresh(spark)

        def read(name):
            return spark.read.format("delta").load(str(ROOT / name))

        assert read("bronze").count() == 10
        rejects = {
            json.dumps(json.loads(row.raw), sort_keys=True): row.reason
            for row in read("quarantine").collect()
        }
        assert read("quarantine").count() == len(hostile)
        assert rejects == {
            json.dumps(good[0] | changes, sort_keys=True): reason
            for changes, reason in hostile
        }, rejects
        assert sorted(
            row.ride_id for row in read("silver").select("ride_id").collect()
        ) == ["p0-0", "p0-1"]
        gold = {
            row.city: (row.demand, row.revenue_cents, row.cancellations)
            for row in read("gold").collect()
        }
        assert gold == {"Delhi": (1, 0, 1), "Mumbai": (1, 1050, 0)}, gold
        print(json.dumps({"bronze": 10, "quarantine": rejects, "gold": gold}))
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
