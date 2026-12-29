from typing import Any
import json
import os
from pathlib import Path
from datetime import datetime, timezone
import duckdb

ROOT = Path(os.getenv("LAKE", "data")).resolve()


def snapshot() -> dict[str, Any]:
    return dict(json.loads((ROOT / "metrics.json").read_text()))


def publish() -> None:
    with duckdb.connect(str(ROOT / "rides.duckdb"), read_only=True) as db:
        query = db.execute("select * from city_metrics order by city")
        rows = [
            dict(zip([d[0] for d in query.description], row))
            for row in query.fetchall()
        ]
        total = sum(row["demand"] for row in rows)
        hourly = db.execute(
            "select city, cast(hour_utc as varchar) as hour_utc, demand, "
            "revenue_cents, cancellations from hourly order by hour_utc, city"
        ).fetchall()
        if (
            not total
            or total != db.execute("select sum(demand) from hourly").fetchall()[0][0]
        ):
            raise ValueError("Empty or inconsistent mart")
    report = dict(
        updated=datetime.now(timezone.utc).isoformat(),
        cities=rows,
        demand=total,
        hourly=[
            dict(
                zip(
                    ("city", "hour_utc", "demand", "revenue_cents", "cancellations"),
                    row,
                )
            )
            for row in hourly
        ],
    )
    operations = ROOT / "operations.json"
    if operations.exists():
        report["pipeline"] = json.loads(operations.read_text())
    tmp = ROOT / "metrics.tmp"
    tmp.write_text(json.dumps(report))
    tmp.replace(ROOT / "metrics.json")
    print(json.dumps(report))


if __name__ == "__main__":
    publish()
