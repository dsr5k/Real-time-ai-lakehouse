"""Republish a corrected JSON object after matching its quarantine position."""

import argparse
import json
from pathlib import Path
from streaming.spark.pipeline import ROOT, session, validate
from ingestion.producers.rides import publish

if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("partition", type=int)
    parser.add_argument("offset", type=int)
    parser.add_argument("correction", type=Path)
    args = parser.parse_args()
    raw = args.correction.read_text()
    if validate(raw):
        raise ValueError("Invalid correction")
    spark = session()
    try:
        bad = spark.read.format("delta").load(str(ROOT / "quarantine"))
        if not bad.where(
            (bad.partition == args.partition) & (bad.offset == args.offset)
        ).take(1):
            raise ValueError("Unknown quarantine record")
        publish([json.loads(raw)])
    finally:
        spark.stop()
