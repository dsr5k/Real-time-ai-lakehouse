import json
import threading
from urllib.error import HTTPError
from urllib.request import urlopen

import pytest

from serving.api import server


@pytest.mark.parametrize(
    ("pipeline", "expected"),
    [
        ({"latest_event_us": 1_000_000_000}, 200),
        ({"latest_event_us": 99_000_000}, 503),
        ({"latest_event_us": 1_301_000_000}, 503),
        ({"latest_event_us": None}, 503),
        ({}, 503),
    ],
)
def test_health_uses_event_time(monkeypatch, pipeline, expected):
    report = {"updated": "1970-01-01T00:16:40+00:00", "pipeline": pipeline}
    monkeypatch.setattr(server, "snapshot", lambda: report)
    monkeypatch.setattr(server, "time", lambda: 1000)
    with server.ThreadingHTTPServer(("127.0.0.1", 0), server.Handler) as httpd:
        threading.Thread(target=httpd.serve_forever, daemon=True).start()
        try:
            url = f"http://127.0.0.1:{httpd.server_port}"
            with urlopen(url + "/api/rides", timeout=5) as response:
                assert json.load(response) == report
            if expected == 503:
                with pytest.raises(HTTPError) as exc:
                    urlopen(url + "/health", timeout=5)
                assert exc.value.code == 503
            else:
                with urlopen(url + "/health", timeout=5) as response:
                    assert response.status == 200
                    assert json.load(response)["updated"] == report["updated"]
        finally:
            httpd.shutdown()
