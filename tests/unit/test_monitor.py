import json
from unittest.mock import Mock
from streaming.spark import monitor


def test_offsets_and_heartbeat(tmp_path, monkeypatch):
    query = Mock()
    query.lastProgress.durationMs = {"triggerExecution": 500}
    query.lastProgress.sources = [
        Mock(endOffset=json.dumps({monitor.TOPIC: {"0": 10, "1": 4}}))
    ]
    client = Mock()
    client.get_watermark_offsets.side_effect = [(0, 11), (0, 9)]
    monkeypatch.setattr(monitor, "Consumer", lambda conf: client)
    monitor.heartbeat(query, tmp_path)
    data = json.loads((tmp_path / "consumer.json").read_text())
    assert data["lag"] == 6 and data["batch_seconds"] == 0.5
    assert data["heartbeat"] > 0
    client.close.assert_called_once()
