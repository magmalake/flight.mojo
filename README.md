# flight.mojo

[![Used by](https://mojourney.dev/badge/magmalake/flight.mojo/used-by.svg)](https://mojourney.dev/repos/magmalake/flight.mojo#used-by) [![Mojo version](https://mojourney.dev/badge/magmalake/flight.mojo/mojo.svg)](https://mojourney.dev/repos/magmalake/flight.mojo)

Apache Arrow Flight for Mojo: an Arrow **IPC writer** and a **Flight server**
built on [flare](https://github.com/ehsanmok/flare)'s gRPC.

Both halves are verified against stock `pyarrow` — a library nobody here wrote.
A writer checked only against our own reader would prove the two agree and
nothing about whether either matches Arrow.

```
GetFlightInfo:  total_records: 5  endpoints: 1
  schema: id: int64, amount: double, flag: bool, name: string
DoGet: 5 rows x 4 cols
FLIGHT INTEROP OK
```

## Why this is a separate tin

The IPC writer could have lived in `arrow-mlake.mojo`, which already carries the
Arrow memory layout and the C Data Interface. It does not, because `arrow-mlake`
is a stopgap meant to be deleted once the community's `marrow` is usable — and
`marrow` does not cover Flight. Putting IPC there would tie a component with a
future to one built to be thrown away.

The two are also solving different problems. The C Data Interface hands pointers
to another library *in the same process*; IPC is a byte format for sending data
between processes. Flight needs the second and cannot use the first.

## What is here

| file | what it does |
|---|---|
| `src/flight/flatbuf.mojo` | A FlatBuffers **writer**. Write-only on purpose: reading arbitrary flatbuffers means honouring whatever layout a producer chose, but writing means we choose it, so the encoder only has to be self-consistent and spec-legal. |
| `src/flight/ipc.mojo` | `Schema` and `RecordBatch` messages, plus the stream framing (continuation marker, padded metadata length, 8-byte-aligned body). |
| `src/flight/writer.mojo` | Columns to body buffers, in Arrow's exact per-type buffer counts and order. |
| `src/flight/server.mojo` | The Flight service over flare's gRPC. |
| `src/flight/flight_pb.mojo` | Generated from `proto/flight.proto`; do not edit. |
| `src/flight/spark_connect.mojo` | A Spark Connect service over the same gRPC; see [Spark Connect](#spark-connect). |
| `src/flight/spark_plan.mojo` | Spark Connect plans read into a scan: table, projection, filter, limit. |
| `src/flight/spark_connect_pb.mojo` | Generated from `proto/spark_connect.proto` by `pixi run gen-spark-pb`; do not edit. |

Supported types are `int64`, `float64`, `bool`, `utf8` and `timestamp`.
Dictionaries, nested types and compression are not implemented, and a batch
using them is rejected rather than half-written.

A timestamp is an `int64` on the wire; only the schema knows it means a moment,
which is why `FieldSpec` carries `unit` and `tz` and the other types ignore
them. arrow-mlake's `TU_*` are Arrow's own `TimeUnit` values, so a unit read
off a scanned column passes through untranslated.

## The proto is trimmed, not different

`proto/flight.proto` uses `int32` where the official Flight uses enums, and
omits `google.protobuf.Timestamp`. This is **wire-compatible**: proto3 encodes
an enum as a varint `int32`, so a client generated from the official
`flight.proto` and this server agree on the bytes — which the pyarrow test
demonstrates. The trimming exists because flare's `proto_gen` supports scalars,
nested messages and services, but not enums, maps or `oneof`.

The generated gRPC paths are byte-identical to real Flight
(`/arrow.flight.protocol.FlightService/DoGet` and friends), which is what lets
an unmodified client connect.

## Two things worth knowing before changing this

**`FlightInfo.schema` is an encapsulated IPC message**, not a bare flatbuffer —
the continuation marker and length prefix are part of it. A bare one fails on
the client as "Invalid flatbuffers message", because the reader takes the first
four bytes as the length prefix.

**flare resolves its FFI shims through `$CONDA_PREFIX/lib` first**, falling back
to `./build`. Running a server binary outside `pixi run` leaves that unset, and
the missing `libflare_zlib.so` does not fail loudly: gRPC clients advertise
gzip, flare selects it, the encode fails, and the connection is torn down after
the response headers. It looks like a transport bug and is not one. `pixi run
verify-flight` sets it.

## Running the gates

```sh
pixi run -e verify verify-ipc       # pyarrow reads an IPC stream we wrote
pixi run -e verify verify-flight    # pyarrow.flight drives the in-memory server
pixi run -e verify verify-iceberg   # pyarrow.flight reads a real Iceberg table
pixi run -e verify verify-cluster   # ...from two worker processes behind a coordinator
pixi run -e spark verify-spark     # stock PySpark reads it over Spark Connect
pixi run test                       # the status each bad request is answered with
```

`verify-iceberg` compares rows **keyed by id**, not by position: neither
Iceberg nor Flight promises an order, and pinning the one a run happens to
produce would fail the first time scan planning changed without anything being
wrong. Its expected values were confirmed by reading the fixture's Parquet
directly rather than transcribed from this server's output, which would only
prove it agrees with itself.

## Tickets are the unit of work

`GetFlightInfo` advertises **one endpoint per Iceberg scan task**, and a ticket
names the snapshot, the file and the byte range to read. That split is not
invented here: Iceberg's planner has already decided where the seams are —
pruning partitions, attaching delete files, computing a residual per task, and
cutting a large file at row-group boundaries — so the endpoints are its plan,
handed out.

The invariant a client depends on is that the union of every ticket is the
whole table, with nothing repeated and nothing lost. That is what entitles a
client to fetch endpoints in parallel and concatenate, and `verify-iceberg`
asserts it rather than assuming it: 6 endpoints over the fixture's 3 data
files, row counts 175+175+175+75+3+4, union of 607 rows with no duplicate
ids.

`total_records` comes from the manifests via `TableScan.count`, so an
unfiltered table is counted without opening a data file.

## A bad ticket is the client's mistake, and is answered as one

A ticket is whatever bytes a client sends, so the server says *whose* mistake
a failure was, with a status a client can act on. INTERNAL means the server
itself failed, and nothing else:

| ticket | status | pyarrow raises |
|---|---|---|
| not a `Ticket` message, or not UTF-8 | INVALID_ARGUMENT | `ArrowInvalid` |
| not `<snapshot>\|<start>\|<length>\|<path>`: missing fields, a non-integer, a negative start or length, an empty path | INVALID_ARGUMENT | `ArrowInvalid` |
| a snapshot the table does not have, or no longer has | NOT_FOUND | `ArrowKeyError` |
| a snapshot the table has, and a split its plan does not contain | OK, an empty stream | — |
| well formed, and the server then fails reading the table | INTERNAL | `FlightInternalError` |

The middle two rows are the distinction worth having. A ticket for a snapshot
that is still there reads that snapshot, however many commits have landed
since, and a split that snapshot does not have holds none of its rows: the
stream is empty, which is Iceberg's own rule for a stale ticket
(`to_batches_for_splits`), so that a worker holding one does not fail a query.
A snapshot that is gone has nothing to be read against, and answering it with
nothing would let a client that fans out assemble a table with that part
silently missing; NOT_FOUND tells it to plan again.

A `FlightSource` picks these by raising `invalid_argument` or `not_found`
(`flight.server`). Anything else it raises is INTERNAL with a fixed message;
the text goes to the server's stderr, not to the client, because it can hold
paths and whatever else the exception carried. A `FlightDescriptor` to
`GetFlightInfo` or `GetSchema` that does not parse is INVALID_ARGUMENT too.
`verify-flight` and `verify-iceberg` assert each row through pyarrow, and
`pixi run test` the cases pyarrow cannot send.

## Where the work happens

A server given worker URIs advertises them as the endpoints' `Location`, which
is the whole difference between one process handing out several tickets and a
fan-out across machines:

```sh
./build/serve_ice <table> --port 8816                    # a worker
./build/serve_ice <table> --port 8817                    # another
./build/serve_ice <table> --port 8815 \
    --worker grpc+tcp://127.0.0.1:8816 \
    --worker grpc+tcp://127.0.0.1:8817                   # the coordinator
```

Same binary in every role, because nothing about the protocol differs between
them. The coordinator plans the scan and answers `GetFlightInfo`; the client
connects to the locations it names and fetches from the workers directly, so
the rows never pass through the coordinator. With no `--worker` the field stays
empty, which Flight defines as "fetch from the server you asked" — still the
right answer for a single process.

Endpoints are dealt **round-robin, one location each**. Flight reads a list of
locations as "any of these can serve this ticket", and a stock client takes the
first, so advertising every worker on every endpoint would send the whole
fan-out to whichever sorted first. There is no locality to preserve — the
workers read the same object store, so any of them can serve any ticket, which
`verify-cluster` checks by reading one ticket from both and comparing.

What this is **not** is a scheduler. Nothing here retries a failed worker,
notices a slow one, or decides how many there should be. The coordinator deals
out a plan Iceberg already made, and the client does the fetching.

## Spark Connect

The same read stack also speaks [Spark Connect](https://spark.apache.org/docs/latest/spark-connect-overview.html),
the protocol PySpark uses for a remote engine, so a stock client reads an
Iceberg warehouse with no code on its side:

```sh
pixi run serve-spark && ./build/serve_spark build/warehouse   # sc://127.0.0.1:15002
```

```python
spark = SparkSession.builder.remote("sc://127.0.0.1:15002").getOrCreate()
spark.read.table("db.t").select("a", "b").where("a > 5").limit(10).toPandas()
spark.read.format("iceberg").load("db/t")       # a table directory in the warehouse
```

`pixi run -e spark verify-spark` runs that against tables PyIceberg wrote
(one of every type, with a null in each, and one large enough to measure the
server's memory with) and compares every answer with PyIceberg's own scan; the
client is `pyspark-client`, PySpark's connect-only package, which needs no JVM.

**What a plan may contain.** `Read` of a named table or a path, `Project` of
plain columns, `Filter` and `Limit`. A filter compares a column with a literal
(`= == != <> < <= > >=`, either way round) and combines with `AND`, `OR`,
`NOT`, `IS NULL` and `IS NOT NULL`, whether written as functions
(`col("a") > 5`) or as SQL text (`.where("a > 5")`, parsed here for that
grammar). The plan becomes one iceberg.mojo scan: `select`, `filter` in its
JSON DSL, `ScanOptions.limit`, pinned to one snapshot. Columns are resolved
case-insensitively, as Spark does by default.

A filter above a limit (`limit(9).where(...)`) is applied as Spark applies it:
the limited rows are read, then filtered, with iceberg.mojo's own row
evaluation; a further limit above that is the server's. One such filter per
plan: a filter above a limit above a filter above a limit is refused.

**Types.**

| Iceberg | Spark |
|---|---|
| `boolean`, `int`, `long`, `float`, `double` | `boolean`, `integer`, `long`, `float`, `double` |
| `decimal(p, s)` | `decimal(p, s)` |
| `date` | `date` |
| `timestamp`, `timestamptz` | `timestamp_ntz`, `timestamp` |
| `string`, `uuid` | `string` (a uuid as its 36-character text) |
| `binary`, `fixed(n)` | `binary` |
| `list`, `struct`, `map` of those | `array`, `struct`, `map` |

Nulls come through in every one. `time`, the nanosecond timestamps, `variant`,
`unknown` and the geo types are refused when selected. Filters work on every
primitive above; a filter on an `array`, `struct` or `map` column is refused.

**Literals are typed against their column**, as Spark's analyzer types them:
a string compared with a date, timestamp or number is cast to it, a number
compared with a column of another numeric type is compared exactly (`i > 2.5`
on an `int` is `i >= 3`, `i < 3000000000` is true for every non-null `int`),
and a uuid column compares as its text. A literal that cannot be cast is
Spark's `CAST_INVALID_INPUT` (`NumberFormatException` or `DateTimeException`
in PySpark), and one of a type that does not compare with the column
(`date > 5`) is `AnalysisException` `DATATYPE_MISMATCH.BINARY_OP_DIFF_TYPES`.

**Everything else is refused, by name.** SQL text (`spark.sql`), joins,
aggregation (`count()` included), sorting, functions and expressions beyond
the filter grammar, `show()`, `createDataFrame`, writes, UDFs and streaming
answer with an `AnalysisException` that names the relation, expression or
function: `does not support the relation Aggregate`. The error carries a
`google.rpc.ErrorInfo`, which is how PySpark knows to raise that class rather
than a bare gRPC error.

**The RPCs.** `ExecutePlan`, `AnalyzePlan` (`schema`, `explain`,
`tree_string`, `is_local`, `is_streaming`, `spark_version`), `Config` (all
operations, over Spark's defaults for the keys PySpark reads, with the session
time zone fixed to UTC), `ReattachExecute`, `ReleaseExecute`, `ReleaseSession`
and `Interrupt`.

`ExecutePlan` streams: each batch is read, encoded and sent when the
connection has room for it, and an `ArrowBatch` is kept to about 2 MiB, so
the server holds a data file's worth of the scan and a batch, not the result.
On a 4-million-row table (a 258 MiB result, 40 data files) its resident size
grows by about 35 MiB. `Interrupt` stops a running execution before its next
batch; PySpark, reattaching, raises `OPERATION_CANCELED`. A client that goes
away takes its stream, and the scan behind it, with it.

A reattach does not replay a buffer: the server keeps each
operation's plan and snapshot until it is released, runs it again, and skips
the responses the client already has. Response ids are `<operation>:<n>`, so a
second run hands out the same ones. `AddArtifacts`, `ArtifactStatus`,
`FetchErrorDetails`, `CloneSession` and `GetStatus` are UNIMPLEMENTED.

**The proto.** `proto/spark_connect.proto` is trimmed from Apache Spark
4.3.0's `spark/connect/*.proto` (Apache-2.0; the file keeps the license
header and NOTICE). It is wire-compatible in the way `flight.proto` is:
oneofs become their member fields, maps become repeated entries, and a field
that would make a message contain itself is `bytes`, decoded when needed.
Members not declared are skipped by the decoder and named from their field
number when refused, so a newer client is answered, not crashed.

## Status

Early, but real. `GetFlightInfo`, `GetSchema` and `DoGet` work against a stock
client, over both a fixed in-memory source and a live Iceberg table — nulls,
timestamps and a per-file split intact. `Handshake` and `ListFlights` answer
UNIMPLEMENTED, which is a legal response a client tolerates. `FlightSource` is
the seam: a schema, a row count, the tickets, and the batches behind one
ticket.

Endpoints can be placed on other processes, and a gate proves a client reads
one table from two of them. What is missing above that is everything a
scheduler does: no retries, no straggler handling, no membership, and no
shuffle — so joins and high-cardinality group-by are out of scope rather than
slow.
