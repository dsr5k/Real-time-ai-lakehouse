#!/bin/bash
set -eu
export PATH="$PWD/.venv/bin:$PATH"
export SPARK_LOCAL_IP=127.0.0.1 PYTHONPATH="$PWD"
export SPARK_LOCAL_DIRS=/dev/shm/spark-bench
export PYSPARK_SUBMIT_ARGS="--driver-memory 2g pyspark-shell"
export TOPIC=bench-$1-$(date +%s)
export LAKE=/dev/shm/$TOPIC
export MAX_OFFSETS=$2
python -m bench.load
