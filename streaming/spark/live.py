"""Follow local Bronze commits while Spark continues to consume Kafka."""

import os
import subprocess
from streaming.spark.pipeline import ROOT, ingest, rebuild, session


def follow(spark):
    query = ingest(spark, live=True)
    previous = None
    try:
        while not query.awaitTermination(5):
            latest = max(
                (ROOT / "bronze" / "_delta_log").glob("[0-9]*.json"), default=None
            )
            if latest is None or latest == previous:
                continue
            rebuild(spark)
            subprocess.run(["make", "analytics"], check=True)
            previous = latest
            if os.getenv("LIVE_ONCE") == "1":
                break
    finally:
        query.stop()


if __name__ == "__main__":
    spark = session()
    try:
        follow(spark)
    finally:
        spark.stop()
