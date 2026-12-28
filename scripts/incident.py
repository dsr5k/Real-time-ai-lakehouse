"""Replay twelve synthetic event hours into a dedicated topic."""

from datetime import datetime, timedelta, timezone
from ingestion.producers.rides import events, publish, TOPIC

if __name__ == "__main__":
    if not TOPIC.startswith("incident-"):
        raise ValueError("Use a fresh incident- topic")
    end = datetime.now(timezone.utc).replace(minute=0, second=0, microsecond=0)
    batch = []
    for hour in range(12):
        for i, row in enumerate(events(f"case-{hour}", 300)):
            row["event_time"] = (end - timedelta(hours=11 - hour)).strftime(
                "%Y-%m-%dT%H:%M:%SZ"
            )
            if hour >= 10 and row["city"] == "Mumbai" and i // 3 % 5 in (1, 2):
                row.update(status="cancelled", fare_cents=0, duration_min=0)
            batch.append(row)
    publish(batch + batch[-30:] + [dict(r, fare_cents=-1) for r in batch[:10]])
