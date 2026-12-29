from unittest.mock import Mock
from subprocess import CalledProcessError

from streaming.spark import live


def test_retries_without_stopping_ingestion(tmp_path, monkeypatch):
    query = Mock()
    query.awaitTermination.side_effect = [False, False, False]
    log = tmp_path / "bronze" / "_delta_log"
    log.mkdir(parents=True)
    (log / "0001.json").touch()
    monkeypatch.setattr(live, "ROOT", tmp_path)
    monkeypatch.setattr(live, "ingest", lambda *args, **kwargs: query)
    monkeypatch.setattr(live, "rebuild", Mock())
    run = Mock(side_effect=[CalledProcessError(1, "dbt"), OSError(), None])
    monkeypatch.setattr(live.subprocess, "run", run)
    delays = []
    monkeypatch.setattr(live.time, "sleep", delays.append)
    monkeypatch.setenv("LIVE_ONCE", "1")
    live.follow(Mock())
    assert delays == [1, 2]
    assert run.call_count == 3
    query.stop.assert_called_once()


def test_watermarks_retry_leader_election(monkeypatch):
    from confluent_kafka import KafkaError, KafkaException
    from scripts import kafka_verify

    consumer = Mock()
    consumer.get_watermark_offsets.side_effect = [
        KafkaException(KafkaError(KafkaError.NOT_LEADER_FOR_PARTITION)),
        (0, 12),
    ]
    monkeypatch.setattr(kafka_verify.time, "sleep", Mock())
    assert kafka_verify.watermarks(consumer, [0]) == {0: 12}
    consumer.list_topics.assert_called_once()
