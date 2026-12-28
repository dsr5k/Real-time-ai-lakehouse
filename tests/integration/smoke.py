import json
import threading
from urllib.request import urlopen
from serving.api.server import Handler, ThreadingHTTPServer
from warehouse.publish import snapshot


def smoke():
    with ThreadingHTTPServer(("127.0.0.1", 0), Handler) as server:
        threading.Thread(target=server.serve_forever, daemon=True).start()
        try:

            def fetch(path):
                with urlopen(
                    f"http://127.0.0.1:{server.server_port}/{path}", timeout=5
                ) as response:
                    return response.read()

            assert json.loads(fetch("api/rides")) == snapshot()
            assert b"Ride operations" in fetch("")
            assert b"ride_demand" in fetch("metrics")
            assert b"ride_snapshot_timestamp_seconds" in fetch("metrics")
            assert json.loads(fetch("health"))["updated"]
        finally:
            server.shutdown()


if __name__ == "__main__":
    smoke()
