#!/usr/bin/env bash
# Regenerate src/flight/spark_connect_pb.mojo from proto/spark_connect.proto.
#
# The generator is flare's own (tests/tools/proto_gen.py), the one that wrote
# flight_pb.mojo. Two fix-ups follow it:
#
# - for a message with no fields (ResultComplete, ReleaseAll, SparkVersion)
#   it emits an `__init__` with an empty body, which Mojo refuses, so those
#   get a `pass`. Spark Connect uses empty messages as oneof markers, so they
#   cannot be dropped from the proto;
# - it imports every streaming adapter type whether a service uses it or not,
#   and customs refuses unused imports, so the ones never named are dropped.
#
#   pixi run gen-spark-pb            # flare checked out at ../flare_mlake
#   FLARE=/path/to/flare pixi run gen-spark-pb
set -euo pipefail

FLARE="${FLARE:-../flare_mlake}"
OUT=src/flight/spark_connect_pb.mojo

python3 "$FLARE/tests/tools/proto_gen.py" proto/spark_connect.proto -o "$OUT" \
  --doc "Spark Connect protocol messages (Apache Spark 4.3.0), trimmed and wire-compatible."

python3 - "$OUT" <<'PY'
import sys

path = sys.argv[1]
lines = open(path).read().split("\n")
out = []
for i, line in enumerate(lines):
    out.append(line)
    if line == "    def __init__(out self):":
        nxt = lines[i + 1] if i + 1 < len(lines) else ""
        if not nxt.startswith("        "):
            out.append("        pass")
text = "\n".join(out)

# Drop `    Name,` lines of the flare.grpc import that nothing else names.
import re

lines = text.split("\n")
keep = []
for line in lines:
    m = re.fullmatch(r"    (Grpc\w+),", line)
    if m and len(re.findall(r"\b" + m.group(1) + r"\b", text)) == 1:
        continue
    keep.append(line)
open(path, "w").write("\n".join(keep))
PY
