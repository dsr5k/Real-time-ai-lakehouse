import os
import uuid
from ingestion.producers.rides import events, publish
from streaming.spark.pipeline import session, refresh, ROOT
from pyspark.sql import functions as F


def run() -> None:
    prefix = uuid.uuid4().hex
    rows = list(events(prefix))
    publish(rows + [rows[1], dict(rows[0], fare_cents=-1)])
    spark = session()
    try:
        refresh(spark)

        def count(layer: str) -> int:
            frame = spark.read.format("delta").load(str(ROOT / layer))
            field = "ride_id" if layer == "silver" else "raw"
            return frame.where(F.col(field).contains(prefix)).count()

        counts = [count(name) for name in ("bronze", "silver", "quarantine")]
        if counts != [32, 30, 1]:
            raise RuntimeError(counts)
        print("Verified bronze, silver, quarantine", counts)
        if os.getenv("REPLAY") == "1":
            before = spark.read.format("delta").load(str(ROOT / "bronze")).count()
            refresh(spark)
            after = spark.read.format("delta").load(str(ROOT / "bronze")).count()
            if before != after or count("silver") != 30:
                raise RuntimeError("Replay mismatch")
            print("Verified replay", before, after)
    finally:
        spark.stop()


if __name__ == "__main__":
    run()
