from typing import Any
import json
import os
from datetime import datetime
from time import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from warehouse.publish import ROOT, snapshot


def fresh(report: dict[str, Any], now: float) -> bool:
    pipeline = report.get("pipeline")
    latest = pipeline.get("latest_event_us") if isinstance(pipeline, dict) else None
    if type(latest) is not int:
        return False
    age = now - latest / 1_000_000
    return -300 <= age <= 900


class Handler(BaseHTTPRequestHandler):
    def do_GET(self) -> None:
        mime = "application/json"
        try:
            report = snapshot()
        except (OSError, ValueError):
            return self.send_error(503)
        if self.path == "/":
            mime = "text/html"
            body = Path("serving/dashboards/index.html").read_text()
        elif self.path == "/metrics":
            mime = "text/plain; version=0.0.4"
            body = f"ride_demand {report['demand']}\n"
            updated = datetime.fromisoformat(report["updated"]).timestamp()
            body += f"ride_snapshot_timestamp_seconds {updated}\n"
            info = report.get("pipeline", {})
            if info.get("latest_event_us"):
                body += (
                    f"ride_latest_event_seconds {info['latest_event_us'] / 1000000}\n"
                )
            if info.get("bronze"):
                body += f"ride_reject_ratio {info['quarantine'] / info['bronze']}\n"
            consumer = ROOT / "consumer.json"
            if consumer.exists():
                for name, value in json.loads(consumer.read_text()).items():
                    body += f"ride_consumer_{name} {value}\n"
            for row in report["cities"]:
                body += f'ride_cancellations{{city="{row["city"]}"}} {row["cancellations"]}\n'
        elif self.path == "/health":
            if not isinstance(report, dict) or not fresh(report, time()):
                return self.send_error(503, "No fresh ride data")
            body = json.dumps({"updated": report["updated"]})
        elif self.path == "/api/rides":
            body = json.dumps(report)
        else:
            return self.send_error(404)
        data = body.encode()
        self.send_response(200)
        self.send_header("Content-Type", mime + "; charset=utf-8")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)


if __name__ == "__main__":
    ThreadingHTTPServer(
        (os.getenv("HOST", "127.0.0.1"), int(os.getenv("PORT", "8080"))), Handler
    ).serve_forever()
