import json
from ingestion.producers.rides import events
from streaming.spark.incremental import classify
from streaming.spark.pipeline import session

if __name__ == "__main__":
    spark = session()
    try:
        ride = next(events("probe"))
        rows = [json.dumps(ride | dict(ride_id=value)) for value in ("123", 123, True)]
        rows.append('{"ride_id":"dupe",' + rows[0][1:])
        frame = spark.createDataFrame([(v,) for v in rows], ["raw"]).selectExpr(
            "raw", "current_timestamp() as timestamp"
        )
        assert [r.reason for r in classify(frame).collect()] == [
            None,
            "ride_id: type",
            "ride_id: type",
            "duplicate property",
        ]
    finally:
        spark.stop()
