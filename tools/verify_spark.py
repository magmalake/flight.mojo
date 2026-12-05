"""Read an Iceberg table through the Mojo Spark Connect server, with stock
PySpark, and check every answer against PyIceberg reading the same table.

PySpark is the client and nothing here speaks the protocol by hand, except
the checks at the end: `ReattachExecute` only happens when a stream breaks,
which a healthy local run never does, and an interrupt has to land while a
stream is part read, so those drive PySpark's own generated stub directly.

The client runs in UTC, as the server's session does, so a naive datetime
literal means the same instant on both sides.

Rows are compared as sets keyed by id where order is not promised (Iceberg
does not promise one), and a `limit(n)` result is checked as n distinct rows
that all belong to the unlimited answer.

    pixi run -e spark verify-spark
"""

import datetime
import decimal
import math
import os
import subprocess
import sys
import threading
import time
import uuid

os.environ["TZ"] = "UTC"
time.tzset()

from pyspark.errors import (
    AnalysisException,
    DateTimeException,
    NumberFormatException,
    PySparkException,
)
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, lit
from pyiceberg.catalog.sql import SqlCatalog

warehouse = sys.argv[1]
TABLE = "db.flightgate"
URL = "sc://127.0.0.1:15002"

spark = SparkSession.builder.remote(URL).getOrCreate()
catalog = SqlCatalog(
    "gate",
    **{"uri": f"sqlite:///{warehouse}/catalog.db", "warehouse": f"file://{warehouse}"},
)
ice = catalog.load_table(TABLE)

ok = True


def fail(msg):
    global ok
    print("MISMATCH:", msg)
    ok = False


def norm(v):
    """NaN and NaT (pandas' nulls) as None, numpy scalars as Python ones."""
    if v is None:
        return None
    if hasattr(v, "item"):
        v = v.item()
    if isinstance(v, float) and math.isnan(v):
        return None
    if type(v).__name__ == "NaTType":
        return None
    if hasattr(v, "to_pydatetime"):
        v = v.to_pydatetime()
    return v


def spark_rows(df):
    return sorted(tuple(norm(x) for x in r) for r in df.collect())


def pandas_rows(pdf):
    return sorted(tuple(norm(x) for x in r) for r in pdf.itertuples(index=False))


def iceberg_rows(row_filter="True", columns=("*",)):
    t = ice.scan(row_filter=row_filter, selected_fields=columns).to_arrow()
    if columns != ("*",):
        t = t.select(list(columns))  # PyIceberg keeps the table's order
    return sorted(zip(*[t.column(i).to_pylist() for i in range(t.num_columns)]))


def same(name, got, want):
    if got != want:
        fail(f"{name}: got {len(got)} rows, PyIceberg {len(want)}\n"
             f"  only here:    {sorted(set(got) - set(want))[:5]}\n"
             f"  only Iceberg: {sorted(set(want) - set(got))[:5]}")
    else:
        print(f"{name}: {len(got)} rows, as PyIceberg")


# ── connecting ──────────────────────────────────────────────────────────────
print("spark.version:", spark.version)
if spark.version != "4.3.0":
    fail(f"spark.version {spark.version}")

df = spark.read.table(TABLE)
print("columns:", df.columns)
if df.columns != ["id", "region", "amount", "ok", "ts"]:
    fail(f"columns {df.columns}")
dtypes = dict(df.dtypes)
want_types = {"id": "bigint", "region": "string", "amount": "double",
              "ok": "boolean", "ts": "timestamp_ntz"}
if dtypes != want_types:
    fail(f"dtypes {dtypes}")
nullable = {f.name: f.nullable for f in df.schema.fields}
if nullable != {"id": False, "region": False, "amount": True, "ok": False, "ts": True}:
    fail(f"nullability {nullable}")

# ── the issue's "done when" ─────────────────────────────────────────────────
pdf = (spark.read.table(TABLE).select("id", "region").where("id > 5")
       .limit(10).toPandas())
print(pdf.head(3).to_string())
universe = set(iceberg_rows("id > 5", ("id", "region")))
got = pandas_rows(pdf)
if list(pdf.columns) != ["id", "region"]:
    fail(f"toPandas columns {list(pdf.columns)}")
if len(got) != 10 or len(set(got)) != 10 or not set(got) <= universe:
    fail(f"select/where/limit(10): {got}")
else:
    print("select/where/limit(10).toPandas(): 10 distinct rows, all in PyIceberg's answer")

# ── the same reads, unlimited, row for row ──────────────────────────────────
same("whole table, collect()", spark_rows(df), iceberg_rows())
same("whole table, toPandas()", pandas_rows(df.toPandas()), iceberg_rows())
same("select + SQL filter",
     spark_rows(df.select("id", "region").where("id > 5")),
     iceberg_rows("id > 5", ("id", "region")))

# Filters as SQL text and as Column functions, each against PyIceberg's own
# parse of the equivalent filter.
filters = [
    ("amount IS NULL OR id = 3", (col("amount").isNull()) | (col("id") == 3),
     "amount IS NULL OR id = 3"),
    ("NOT (region = 'eu') AND ts IS NOT NULL",
     ~(col("region") == "eu") & col("ts").isNotNull(),
     "NOT region = 'eu' AND ts IS NOT NULL"),
    ("amount >= 4.5 AND ok", (col("amount") >= 4.5) & (col("ok") == True),  # noqa: E712
     "amount >= 4.5 AND ok = true"),
    ("region <> 'split' AND (id < 3 OR id >= 6)",
     (col("region") != "split") & ((col("id") < 3) | (col("id") >= 6)),
     "region != 'split' AND (id < 3 OR id >= 6)"),
    ("3 > id", lit(3) > col("id"), "id < 3"),
    ("ts >= '2023-12-01T00:00:00'", col("ts") >= "2023-12-01T00:00:00",
     "ts >= '2023-12-01T00:00:00'"),
    ("`ID` = 4", col("ID") == 4, "id = 4"),
]
for sql, column, pyiceberg in filters:
    want = iceberg_rows(pyiceberg)
    same(f"where({sql!r})", spark_rows(df.where(sql)), want)
    same(f"where(Column for {sql!r})", spark_rows(df.where(column)), want)

# Projection order is the caller's, not the table's.
proj = df.select("ts", "id")
if proj.columns != ["ts", "id"]:
    fail(f"select order {proj.columns}")
same("select('ts', 'id')", spark_rows(proj), iceberg_rows("True", ("ts", "id")))

# Nested projections and limits: the innermost select, the smallest limit.
nested = df.select("id", "region", "ok").select("region", "id").limit(50).limit(7)
rows = spark_rows(nested)
if len(rows) != 7 or len(set(rows)) != 7 or not set(rows) <= set(iceberg_rows("True", ("region", "id"))):
    fail(f"nested select/limit: {rows}")
else:
    print("select().select().limit(50).limit(7): 7 rows, all in PyIceberg's answer")
if spark_rows(df.limit(0)) != []:
    fail("limit(0) returned rows")
empty = df.where("id > 100000").toPandas()
if len(empty) != 0 or list(empty.columns) != df.columns:
    fail(f"an empty result: {empty}")
else:
    print("an empty result: 0 rows, the table's columns")

# ── reads by path ───────────────────────────────────────────────────────────
same("format('iceberg').load(<table dir>)",
     spark_rows(spark.read.format("iceberg").load(f"{warehouse}/db/flightgate")),
     iceberg_rows())
same("load('db/flightgate') relative to the warehouse",
     spark_rows(spark.read.load("db/flightgate", format="iceberg").where("id < 4")),
     iceberg_rows("id < 4"))

# ── AnalyzePlan ─────────────────────────────────────────────────────────────
# printSchema() renders the tree itself from `schema`; the tree_string RPC
# is asked for directly.
tree = spark.client._analyze(
    method="tree_string", plan=df.select("id", "ts")._plan.to_proto(spark.client)
).tree_string
if tree != "root\n |-- id: long (nullable = false)\n |-- ts: timestamp_ntz (nullable = true)\n":
    fail(f"printSchema: {tree!r}")
plan = df.where("id > 5").limit(3)._explain_string()
if "IcebergScan" not in plan or '[">","id",5]' not in plan or "limit=3" not in plan:
    fail(f"explain: {plan!r}")
else:
    print("explain():", plan.strip().splitlines()[-1])
if df.isStreaming or df.isLocal():
    fail("isStreaming / isLocal")

# ── Config ──────────────────────────────────────────────────────────────────
spark.conf.set("flight.test.key", "41")
spark.conf.set("flight.test.key", "42")
if spark.conf.get("flight.test.key") != "42":
    fail(f"conf.get after set: {spark.conf.get('flight.test.key')}")
if spark.conf.get("spark.sql.session.timeZone") != "UTC":
    fail("session time zone")
if spark.conf.get("flight.absent", "fallback") != "fallback":
    fail("conf.get with a default")
if "flight.test.key" not in spark.conf.getAll:
    fail("conf.getAll")
spark.conf.unset("flight.test.key")
try:
    spark.conf.get("flight.test.key")
    fail("conf.get of an unset key did not raise")
except PySparkException as e:
    print("conf.get of an unset key:", type(e).__name__)
print("Config: set, get, get with default, getAll, unset")

# ── a filter above a limit: the limit first, as Spark does ──────────────────
# Iceberg promises no order, so the reference is the same server's own
# limit(n) (its scan order is fixed for a snapshot), filtered here.
# The cut is the middle id of the limited rows, so the filter keeps some and
# drops some whatever order the scan has.
first9 = df.limit(9).collect()
cut = sorted(r.id for r in first9)[4]
if len(first9) != 9:
    fail(f"limit(9): {len(first9)} rows")
want = sorted(tuple(r) for r in first9 if r.id > cut)
got = sorted(tuple(r) for r in df.limit(9).where(f"id > {cut}").collect())
if got != want or len(got) != 4:
    fail(f"limit(9).where('id > {cut}'): {got}, want {want}")
else:
    print(f"limit(9).where('id > <middle id>'): the {len(got)} of limit(9)'s rows that pass")
first30 = df.where("region <> 'eu'").limit(30).collect()
cut30 = sorted(r.id for r in first30)[10]
kept = set(tuple(r) for r in first30 if r.id > cut30)
got = df.where("region <> 'eu'").limit(30).where(col("id") > cut30).limit(4).collect()
if len(got) != 4 or not set(map(tuple, got)) <= kept:
    fail(f"where().limit(30).where().limit(4): {got}")
else:
    print(f"where().limit(30).where().limit(4): 4 of the {len(kept)} rows the filter keeps")
# The filter may name a column the projection above the limit dropped.
got = sorted(r.region for r in df.select("region", "id").limit(9).where(f"id > {cut}").select("region").collect())
if got != sorted(r.region for r in first9 if r.id > cut):
    fail(f"select().limit().where() on a dropped column: {got}")

# ── every type Spark is sent ────────────────────────────────────────────────
types = spark.read.table("db.types")
ice_types = catalog.load_table("db.types")
want_types = [("id", "bigint"), ("i", "int"), ("f", "float"), ("d", "date"),
              ("dec", "decimal(10,2)"), ("bin", "binary"), ("ntz", "timestamp_ntz"),
              ("tz", "timestamp"), ("fx", "binary"), ("u", "string"),
              ("tags", "array<string>"), ("pt", "struct<x:int,y:string>"),
              ("attrs", "map<string,bigint>")]
if types.dtypes != want_types:
    fail(f"db.types dtypes {types.dtypes}")


def typed_value(v):
    """One PyIceberg value the way PySpark hands it back: a uuid as its
    text, a timestamptz as naive UTC (the session's zone), a fixed as bytes,
    a map as a dict, a struct as a dict, a list as a list."""
    if v is None:
        return None
    if isinstance(v, uuid.UUID):
        return str(v)
    if isinstance(v, datetime.datetime) and v.tzinfo is not None:
        return v.astimezone(datetime.timezone.utc).replace(tzinfo=None)
    if isinstance(v, (bytes, bytearray)):
        return bytes(v)
    if isinstance(v, dict):
        return tuple(sorted((k, typed_value(x)) for k, x in v.items()))
    if isinstance(v, list):
        if v and all(isinstance(x, tuple) and len(x) == 2 for x in v):
            return tuple(sorted((k, typed_value(x)) for k, x in v))  # a map
        return tuple(typed_value(x) for x in v)
    return v


def spark_value(v):
    if hasattr(v, "asDict"):
        v = v.asDict()
    if isinstance(v, bytearray):
        return bytes(v)
    if isinstance(v, dict):
        return tuple(sorted((k, spark_value(x)) for k, x in v.items()))
    if isinstance(v, list):
        return tuple(spark_value(x) for x in v)
    return v


ice_arrow = ice_types.scan().to_arrow()
ice_by_id = {}
for r in ice_arrow.to_pylist():
    if r["u"] is not None and not isinstance(r["u"], uuid.UUID):
        r["u"] = uuid.UUID(bytes=bytes(r["u"]))
    # PyIceberg's struct is a dict and its map a list of pairs; PySpark's
    # struct is a Row and its map a dict. Both sides become sorted pairs,
    # and the struct is told apart from the map by its field names.
    if r["pt"] is not None:
        r["pt"] = {"x": r["pt"]["x"], "y": r["pt"]["y"]}
    ice_by_id[r["id"]] = tuple(typed_value(r[c]) for c, _ in want_types)
got_by_id = {}
for r in types.collect():
    got_by_id[r.id] = tuple(spark_value(r[c]) for c, _ in want_types)
if got_by_id != ice_by_id:
    for k in sorted(set(got_by_id) | set(ice_by_id)):
        if got_by_id.get(k) != ice_by_id.get(k):
            fail(f"db.types row {k}:\n  Spark     {got_by_id.get(k)}\n  PyIceberg {ice_by_id.get(k)}")
else:
    print(f"db.types, every type and a null in each: {len(got_by_id)} rows, as PyIceberg")
pdf = types.toPandas()
if len(pdf) != len(ice_by_id) or list(pdf.columns) != [c for c, _ in want_types]:
    fail(f"db.types toPandas: {pdf.shape}")
nulls = {c: sum(1 for r in ice_by_id.values() if r[i] is None) for i, (c, _) in enumerate(want_types)}
if not all(n >= 1 for c, n in nulls.items() if c != "id"):
    fail(f"the fixture lost a null: {nulls}")

# Filters on the new types, each with a literal of the column's own type as
# PySpark builds it, against the same predicate over PyIceberg's rows. A
# null compares false, as in Spark.
D = decimal.Decimal
utc = datetime.timezone.utc
COLS = [c for c, _ in want_types]


def rows_where(pred):
    out = []
    for k, r in ice_by_id.items():
        row = dict(zip(COLS, r))
        try:
            if pred(row):
                out.append(k)
        except TypeError:  # a null in the comparison
            pass
    return sorted(out)


typed_filters = [
    ("i > 2", col("i") > 2, lambda r: r["i"] > 2),
    ("f < 2.0", col("f") < 2.0, lambda r: r["f"] < 2.0),
    ("f = 1.1 (a float column, a double literal)", col("f") == 1.1, lambda r: False),
    ("d >= date(2024, 1, 1)", col("d") >= datetime.date(2024, 1, 1),
     lambda r: r["d"] >= datetime.date(2024, 1, 1)),
    ("dec > Decimal('1.00')", col("dec") > D("1.00"), lambda r: r["dec"] > D("1.00")),
    ("dec > Decimal('1.005')", col("dec") > D("1.005"), lambda r: r["dec"] > D("1.005")),
    ("bin = b'abc'", col("bin") == lit(bytearray(b"abc")), lambda r: r["bin"] == b"abc"),
    ("bin < b'b'", col("bin") < lit(bytearray(b"b")), lambda r: r["bin"] < b"b"),
    ("ntz < datetime(2024, 1, 1)", col("ntz") < datetime.datetime(2024, 1, 1),
     lambda r: r["ntz"] < datetime.datetime(2024, 1, 1)),
    ("tz >= datetime(2024, 1, 1, 12, UTC)",
     col("tz") >= datetime.datetime(2024, 1, 1, 12, tzinfo=utc),
     lambda r: r["tz"] >= datetime.datetime(2024, 1, 1, 12)),
    ("fx = b'wxyz'", col("fx") == lit(bytearray(b"wxyz")), lambda r: r["fx"] == b"wxyz"),
    ("u = '12345678-...'", col("u") == "12345678-1234-5678-1234-567812345678",
     lambda r: r["u"] == "12345678-1234-5678-1234-567812345678"),
    ("u < '1'", col("u") < "1", lambda r: r["u"] < "1"),
    ("SQL: d = DATE '2024-01-01'", "d = DATE '2024-01-01'",
     lambda r: r["d"] == datetime.date(2024, 1, 1)),
    ("SQL: dec >= 1.5", "dec >= 1.5", lambda r: r["dec"] >= D("1.5")),
    ("SQL: ntz >= TIMESTAMP_NTZ '2024-01-01 00:00:00'",
     "ntz >= TIMESTAMP_NTZ '2024-01-01 00:00:00'",
     lambda r: r["ntz"] >= datetime.datetime(2024, 1, 1)),
    ("SQL: tz < TIMESTAMP '2024-01-02 00:00:00'", "tz < TIMESTAMP '2024-01-02 00:00:00'",
     lambda r: r["tz"] < datetime.datetime(2024, 1, 2)),
    ("SQL: bin = X'616263'", "bin = X'616263'", lambda r: r["bin"] == b"abc"),
    ("SQL: NOT (i > 2), nulls stay out", "NOT (i > 2)", lambda r: not (r["i"] > 2)),
    # A literal of another type, coerced as Spark coerces it.
    ("i = '5' (a string, cast to int)", col("i") == "5", lambda r: r["i"] == 5),
    ("i > 2.5 (a double)", col("i") > 2.5, lambda r: r["i"] > 2.5),
    ("i < 3000000000 (past int's range)", col("i") < 3000000000, lambda r: r["i"] < 3000000000),
    ("d = '2024-01-01' (a string, cast to date)", col("d") == "2024-01-01",
     lambda r: r["d"] == datetime.date(2024, 1, 1)),
    ("dec = 1.5 (a double)", col("dec") == 1.5, lambda r: r["dec"] == D("1.5")),
    ("ntz = '2024-01-01 12:00:00' (a string)", col("ntz") == "2024-01-01 12:00:00",
     lambda r: r["ntz"] == datetime.datetime(2024, 1, 1, 12)),
    ("u = 'x' (not a uuid)", col("u") == "x", lambda r: r["u"] == "x"),
    ("u != 'x' (not a uuid)", col("u") != "x", lambda r: r["u"] is not None and r["u"] != "x"),
]
for name, cond, pred in typed_filters:
    want = rows_where(pred)
    got = sorted(r.id for r in types.where(cond).select("id").collect())
    if got != want:
        fail(f"db.types where {name}: {got}, PyIceberg's rows give {want}")
    else:
        print(f"db.types where {name}: ids {got}, as PyIceberg")

# A literal that cannot be the column's type: the error Spark raises.
typed_errors = [
    ("id = 'abc'", col("id") == "abc", NumberFormatException, "CAST_INVALID_INPUT"),
    ("d = 'bad'", col("d") == "bad", DateTimeException, "CAST_INVALID_INPUT"),
    ("d > 5", col("d") > 5, AnalysisException, "DATATYPE_MISMATCH.BINARY_OP_DIFF_TYPES"),
    ("bin = 3", col("bin") == 3, AnalysisException, "DATATYPE_MISMATCH.BINARY_OP_DIFF_TYPES"),
]
for name, cond, kind, cls in typed_errors:
    try:
        types.where(cond).collect()
        fail(f"where {name}: no error")
    except PySparkException as e:
        if not isinstance(e, kind) or e.getCondition() != cls:
            fail(f"where {name}: {type(e).__name__} {e.getCondition()}, expected {kind.__name__} {cls}")
        else:
            print(f"where {name}: {type(e).__name__} {cls}")

# ── refusals: each one an exception naming what is not supported ────────────
refusals = [
    ("groupBy().count()", lambda: df.groupBy("region").count().collect(), "Aggregate"),
    ("count()", lambda: df.count(), "Aggregate"),
    ("spark.sql", lambda: spark.sql("SELECT 1").collect(), "sql_command"),
    ("join", lambda: df.join(df, "id").collect(), "Join"),
    ("orderBy", lambda: df.orderBy("id").collect(), "Sort"),
    ("select(id + 1)", lambda: df.select(col("id") + 1).collect(), "'+'"),
    ("alias", lambda: df.select(col("id").alias("x")).collect(), "Alias"),
    ("where IN", lambda: df.where("id IN (1, 2)").collect(), "'IN'"),
    ("where arithmetic", lambda: df.where("id + 1 > 3").collect(), "'+'"),
    ("where LIKE", lambda: df.where("region LIKE 'e%'").collect(), "'LIKE'"),
    ("where function", lambda: df.where(col("region").startswith("e")).collect(), "startsWith"),
    ("column vs column", lambda: df.where(col("id") > col("amount")).collect(), "two columns"),
    ("NULL literal", lambda: df.where(col("amount") == lit(None)).collect(), "NULL"),
    ("where after limit after where after limit",
     lambda: df.limit(9).where("id > 1").limit(3).where("id > 2").collect(),
     "a filter after a limit after a filter after a limit"),
    ("filter on an array", lambda: types.where(col("tags").isNull()).collect(), "array column"),
    ("show()", lambda: df.show(), "ShowString"),
    ("createDataFrame", lambda: spark.createDataFrame([(1,)], ["a"]).collect(), "ToDF"),
    ("csv", lambda: spark.read.csv("/tmp/x.csv").collect(), "'csv' format"),
    ("path outside the warehouse", lambda: spark.read.format("iceberg").load("/etc").collect(), "outside"),
    ("unknown table", lambda: spark.read.table("db.nope").collect(), "TABLE_OR_VIEW_NOT_FOUND"),
    ("unknown column", lambda: df.select("nope").collect(), "UNRESOLVED_COLUMN"),
    ("unknown column in a filter", lambda: df.where("nope > 1").collect(), "UNRESOLVED_COLUMN"),
    ("schema of unsupported", lambda: df.groupBy("region").count().schema, "Aggregate"),
]
for name, thunk, needle in refusals:
    try:
        thunk()
        fail(f"{name}: no error")
    except AnalysisException as e:
        text = str(e)
        if needle not in text:
            fail(f"{name}: the error does not name {needle!r}: {text}")
        else:
            print(f"refused {name}: {text.splitlines()[0][:110]}")
    except Exception as e:  # noqa: BLE001
        fail(f"{name}: {type(e).__name__}, expected AnalysisException naming {needle!r}: {e}")

# ── ReattachExecute, ReleaseExecute, Interrupt, through PySpark's own stub ──
import grpc  # noqa: E402
import pyspark.sql.connect.proto as pb2  # noqa: E402
from pyspark.sql.connect.proto import base_pb2_grpc  # noqa: E402

stub = base_pb2_grpc.SparkConnectServiceStub(grpc.insecure_channel("127.0.0.1:15002"))
session = str(uuid.uuid4())
op = str(uuid.uuid4())
req = pb2.ExecutePlanRequest(session_id=session, operation_id=op)
req.plan.CopyFrom(df.where("id < 400")._plan.to_proto(spark.client))
req.request_options.add().reattach_options.reattachable = True
first = list(stub.ExecutePlan(req))
kinds = [r.WhichOneof("response_type") or "schema" for r in first]
if kinds[0] != "schema" or kinds[-1] != "result_complete" or "arrow_batch" not in kinds:
    fail(f"ExecutePlan responses: {kinds}")
again = list(stub.ReattachExecute(pb2.ReattachExecuteRequest(
    session_id=session, operation_id=op, last_response_id=first[0].response_id)))
if [r.SerializeToString() for r in again] != [r.SerializeToString() for r in first[1:]]:
    fail("ReattachExecute did not resume with the same responses")
else:
    print(f"ReattachExecute after response 0: the remaining {len(again)} responses, byte-identical")
stub.ReleaseExecute(pb2.ReleaseExecuteRequest(
    session_id=session, operation_id=op, release_all=pb2.ReleaseExecuteRequest.ReleaseAll()))
try:
    list(stub.ReattachExecute(pb2.ReattachExecuteRequest(session_id=session, operation_id=op)))
    fail("ReattachExecute after ReleaseExecute succeeded")
except grpc.RpcError as e:
    if "INVALID_HANDLE.OPERATION_NOT_FOUND" not in e.details():
        fail(f"ReattachExecute after release: {e.details()}")
    else:
        print("ReattachExecute after ReleaseExecute: OPERATION_NOT_FOUND")
op2 = str(uuid.uuid4())
req.operation_id = op2
req.tags.append("flight-tag")
list(stub.ExecutePlan(req))
hit = stub.Interrupt(pb2.InterruptRequest(
    session_id=session, interrupt_type=pb2.InterruptRequest.INTERRUPT_TYPE_TAG,
    operation_tag="flight-tag"))
if list(hit.interrupted_ids) != [op2]:
    fail(f"Interrupt by tag: {list(hit.interrupted_ids)}")
else:
    print("Interrupt by tag: the tagged operation")
print("interruptAll():", spark.interruptAll())

# ── streaming: memory, interrupt, disconnect ────────────────────────────────
# db.big's result is several times what the server holds at once (a data
# file and a batch): its resident size has to stay well under the result.
pid = os.environ.get("SERVER_PID")


def rss():
    return int(subprocess.check_output(["ps", "-o", "rss=", "-p", pid]).strip()) * 1024


def cpu_seconds():
    t = subprocess.check_output(["ps", "-o", "time=", "-p", pid]).decode().strip()
    secs = 0.0
    for part in t.replace("-", ":").split(":"):
        secs = secs * 60 + float(part)
    return secs


big = spark.read.table("db.big")
ice_big = catalog.load_table("db.big")
if pid:
    base = rss()
    peak = [base]
    done = [False]

    def sample():
        while not done[0]:
            peak[0] = max(peak[0], rss())
            time.sleep(0.01)

    sampler = threading.Thread(target=sample)
    sampler.start()
    table = big._to_table()[0]
    done[0] = True
    sampler.join()
    rows = ice_big.scan().to_arrow()
    grew = peak[0] - base
    if table.num_rows != rows.num_rows or table.column("id").to_pylist() != rows.column("id").to_pylist():
        fail(f"db.big: {table.num_rows} rows, PyIceberg {rows.num_rows}")
    elif grew * 4 > table.nbytes:
        fail(f"db.big: the server grew by {grew >> 20} MiB for a {table.nbytes >> 20} MiB result")
    else:
        print(f"db.big: {table.num_rows} rows, as PyIceberg; the server grew by "
              f"{grew >> 20} MiB for a {table.nbytes >> 20} MiB result")

# Interrupt from PySpark while a result is being read: the iterator raises.
# How much of the result the client has already taken in when the interrupt
# lands is up to its gRPC buffers and the machine, and a fast one can have
# all of it, so a complete read is a race lost, not a failure; the stub check
# below is the one that holds the stream still and asserts it stops.
spark.addTag("flight-stop")
n = 0
stopped = []
try:
    for _ in big.toLocalIterator():
        n += 1
        if n == 1000:
            stopped = spark.interruptTag("flight-stop")
    if len(stopped) != 1:
        fail(f"interruptTag during toLocalIterator: {stopped}")
    else:
        print(f"interruptTag during toLocalIterator: all {n} rows had arrived first")
except PySparkException as e:
    if e.getCondition() != "OPERATION_CANCELED" or len(stopped) != 1:
        fail(f"interruptTag: {type(e).__name__} {e.getCondition()} {stopped}")
    else:
        print(f"interruptTag during toLocalIterator: {type(e).__name__} OPERATION_CANCELED "
              f"after {n} of {ice_big.scan().to_arrow().num_rows} rows")
spark.removeTag("flight-stop")

# The same through the stub, to see the stream itself: it stops short, with
# no ResultComplete, and the reattach the client then makes is told why.
big_req = pb2.ExecutePlanRequest(session_id=session, operation_id=str(uuid.uuid4()))
big_req.plan.CopyFrom(big._plan.to_proto(spark.client))
big_req.request_options.add().reattach_options.reattachable = True
stream = stub.ExecutePlan(big_req)
seen = [next(stream), next(stream)]
stub.Interrupt(pb2.InterruptRequest(
    session_id=session, interrupt_type=pb2.InterruptRequest.INTERRUPT_TYPE_OPERATION_ID,
    operation_id=big_req.operation_id))
seen += list(stream)
kinds = [r.WhichOneof("response_type") or "schema" for r in seen]
batches = kinds.count("arrow_batch")
full = sum(1 for _ in ice_big.scan().to_arrow().to_batches())
if "result_complete" in kinds or batches >= full:
    fail(f"Interrupt mid-stream: {batches} batches, complete={'result_complete' in kinds}")
try:
    list(stub.ReattachExecute(pb2.ReattachExecuteRequest(
        session_id=session, operation_id=big_req.operation_id,
        last_response_id=seen[-1].response_id)))
    fail("ReattachExecute after Interrupt succeeded")
except grpc.RpcError as e:
    if "OPERATION_CANCELED" not in e.details():
        fail(f"ReattachExecute after Interrupt: {e.details()}")
    else:
        print(f"Interrupt mid-stream: ended after {batches} batches, no ResultComplete; "
              f"the reattach is OPERATION_CANCELED")

# A client that goes away: the server stops reading for it. Its CPU time
# stays still once the stream is cancelled, and it still answers.
if pid:
    cancel_req = pb2.ExecutePlanRequest(session_id=session, operation_id=str(uuid.uuid4()))
    cancel_req.plan.CopyFrom(big._plan.to_proto(spark.client))
    stream = stub.ExecutePlan(cancel_req)
    next(stream)
    next(stream)
    stream.cancel()
    time.sleep(1.0)
    before = cpu_seconds()
    time.sleep(2.0)
    after = cpu_seconds()
    if after - before > 0.2:
        fail(f"the server kept working after the client left: {after - before:.2f}s of CPU in 2s")
    elif len(spark.read.table("db.types").collect()) != len(ice_by_id):
        fail("the server after a client left")
    else:
        print(f"client gone mid-stream: {after - before:.2f}s of server CPU in the next 2s, "
              "and it still answers")

spark.stop()  # ReleaseSession
print("SPARK CONNECT OK" if ok else "SPARK CONNECT FAILED")
sys.exit(0 if ok else 1)
