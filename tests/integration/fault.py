"""Abruptly terminate the driver after its first Silver commit."""
import os
import signal
from ingestion.producers.rides import events, publish
from streaming.spark import incremental
from streaming.spark.pipeline import ROOT, refresh, session


def crash(rows):
    (ROOT / "fault-injected").touch()
    os.kill(os.getpid(),signal.SIGKILL)


if __name__ == "__main__":
    publish(list(events("fault")))
    incremental.totals = crash
    refresh(session())
