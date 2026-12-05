#!/usr/bin/env bash
# Serve a warehouse over Spark Connect and read it with stock PySpark.
#
# The warehouse is written by PyIceberg (tools/make_fixture.py, the same table
# the Flight gate reads, and tools/make_spark_fixture.py, a table of every
# type and one large enough to measure memory with) and the answers are checked against PyIceberg, so
# neither end of the comparison is ours. CONDA_PREFIX for the same reason as
# verify_iceberg.sh: flare finds its FFI shims through it.
set -euo pipefail

WAREHOUSE="$PWD/build/warehouse"
python tools/make_fixture.py "$WAREHOUSE" > /dev/null
python tools/make_spark_fixture.py "$WAREHOUSE"
: "${CONDA_PREFIX:?run this through pixi so the FFI shims resolve}"

LOG="build/spark-server.log"
./build/serve_spark "$WAREHOUSE" --port 15002 > "$LOG" 2>&1 &
SRV=$!
trap 'kill $SRV 2>/dev/null || true' EXIT
# Wait for the port, not a guessed number of seconds; see verify_iceberg.sh.
wait_for_port() {
  for _ in $(seq 1 60); do
    if command -v nc >/dev/null 2>&1; then
      nc -z 127.0.0.1 15002 2>/dev/null && return 0
    else
      (exec 3<>/dev/tcp/127.0.0.1/15002) 2>/dev/null && return 0
    fi
    kill -0 "$SRV" 2>/dev/null || break
    sleep 1
  done
  echo "--- server did not come up; its log:" >&2
  cat "$LOG" >&2
  return 1
}

wait_for_port
# A hang is a failure too: every refusal must come back as an error, and a
# client left waiting would otherwise stall the job until GitHub kills it.
# SERVER_PID: the memory check samples the server's resident size.
SERVER_PID=$SRV timeout 300 python tools/verify_spark.py "$WAREHOUSE" \
  || { echo "--- server log:" >&2; cat "$LOG" >&2; exit 1; }
