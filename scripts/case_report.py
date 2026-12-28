"""Publish the verified synthetic case independently of the operational snapshot."""

import json
from pathlib import Path
from warehouse.publish import snapshot

data = snapshot()
p = data["pipeline"]
assert [p[k] for k in ("bronze", "silver", "quarantine", "gold")] == [
    3640,
    3600,
    10,
    36,
]
assert data["demand"] == 3600
hours = sorted({r["hour_utc"] for r in data["hourly"]})
assert len(hours) == 12
for city in ("Delhi", "Mumbai", "Pune"):
    rows = [r for r in data["hourly"] if r["city"] == city]
    assert [r["hour_utc"] for r in rows] == hours
    assert all(r["demand"] == 100 for r in rows)
    assert [r["cancellations"] for r in rows] == [20] * 10 + (
        [60] * 2 if city == "Mumbai" else [20] * 2
    )
folder = Path("serving/dashboards")
page = (folder / "template.html").read_text()
assert "__CASE_DATA__" in page
tmp = folder / "index.tmp"
tmp.write_text(page.replace("__CASE_DATA__", json.dumps(data).replace("<", r"\u003c")))
tmp.replace(folder / "index.html")
print("Verified incident, 12 hours, 3 cities, 30 duplicates, 10 rejects")
