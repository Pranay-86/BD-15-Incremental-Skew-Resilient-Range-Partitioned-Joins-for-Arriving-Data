#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."

export PYTHONPATH="$PWD/src:$PWD/.venv/phase2-libs:$PWD/.venv/Lib/site-packages${PYTHONPATH:+:$PYTHONPATH}"
export PYSPARK_PYTHON=/usr/bin/python3
export PYSPARK_DRIVER_PYTHON=/usr/bin/python3
export OPENBLAS_NUM_THREADS=1
export SPARK_LOCAL_IP=127.0.0.1

mkdir -p results/spark-events
event_link="/tmp/spark-join-events-$(printf '%s' "$PWD" | cksum | cut -d' ' -f1)"
ln -sfn "$PWD/results/spark-events" "$event_link"
event_uri="file://$event_link"
export SPARK_HOME="${event_link}-spark-3.5.8"
if [[ ! -d "$SPARK_HOME/jars" ]]; then
    staging=$(mktemp -d)
    cp -a "$PWD/.venv/Lib/site-packages/pyspark/." "$staging/"
    mv -T "$staging" "$SPARK_HOME"
fi
build="${event_link}-tasks"
mkdir -p "$build/classes"
if [[ ! -f "$build/tasks.jar" || src/RangeJoinTasks.java -nt "$build/tasks.jar" ]]; then
    javac -cp "$SPARK_HOME/jars/*" -d "$build/classes" src/RangeJoinTasks.java
    jar cf "$build/tasks.jar" -C "$build/classes" .
fi

if ! curl -fs http://127.0.0.1:18082/api/v1/applications >/dev/null; then
    SPARK_HISTORY_OPTS="-Dspark.history.fs.logDirectory=$event_uri -Dspark.history.ui.port=18082" \
        SPARK_DAEMON_MEMORY=384m nohup "$SPARK_HOME/bin/spark-class" \
        org.apache.spark.deploy.history.HistoryServer > results/history_server.log 2>&1 < /dev/null &
fi

entry=src/benchmark_joins.py
if [[ "${1:-}" == fixture ]]; then
    entry=src/verify_incremental_join.py
    shift
fi

exec bash "$SPARK_HOME/bin/spark-submit" --master 'local[8]' --driver-memory 2g \
    --jars "$build/tasks.jar" --conf spark.join.range.jvm=true \
    --conf spark.eventLog.enabled=true --conf "spark.eventLog.dir=$event_uri" \
    "$entry" "$@"
