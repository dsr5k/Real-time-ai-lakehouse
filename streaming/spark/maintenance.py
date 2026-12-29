"""Explicit local Delta maintenance. Vacuum defaults to a dry run."""

import argparse
from streaming.spark.pipeline import ROOT, session

if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--vacuum", action="store_true")
    args = parser.parse_args()
    spark = session()
    try:
        for layer in ("silver", "gold"):
            table = f"delta.`{ROOT / layer}`"
            spark.sql(f"OPTIMIZE {table}")
            suffix = "" if args.vacuum else " DRY RUN"
            spark.sql(f"VACUUM {table} RETAIN 168 HOURS{suffix}").show()
    finally:
        spark.stop()
