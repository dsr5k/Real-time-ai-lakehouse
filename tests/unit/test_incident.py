import json
import runpy
from pathlib import Path
from ingestion.producers import rides
from warehouse import publish


def test_replay_has_valid_comparison_cities(monkeypatch, tmp_path):
    rows = []
    monkeypatch.setattr(rides, "TOPIC", "incident-check")
    monkeypatch.setattr(rides, "publish", rows.extend)
    runpy.run_module("scripts.incident", run_name="__main__")
    valid = {r["ride_id"]: r for r in rows if r["fare_cents"] >= 0}
    assert len(rows) == 3640 and len(valid) == 3600
    hours = sorted({r["event_time"] for r in valid.values()})
    hourly = []
    for city in ("Delhi", "Mumbai", "Pune"):
        for hour in hours:
            group = [
                r
                for r in valid.values()
                if r["event_time"] == hour and r["city"] == city
            ]
            hourly.append(
                dict(
                    city=city,
                    hour_utc=hour,
                    demand=len(group),
                    cancellations=sum(r["status"] == "cancelled" for r in group),
                )
            )
    report = dict(
        pipeline=dict(
            bronze=len(rows), silver=len(valid), quarantine=10, gold=len(hourly)
        ),
        demand=len(valid),
        hourly=hourly,
    )
    monkeypatch.setattr(publish, "snapshot", lambda: report)
    monkeypatch.chdir(tmp_path)
    folder = Path("serving/dashboards")
    folder.mkdir(parents=True)
    (folder / "template.html").write_text("__CASE_DATA__")
    runpy.run_module("scripts.case_report", run_name="__main__")
    assert json.loads((folder / "index.html").read_text()) == report
