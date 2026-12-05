"""Read an Iceberg table through the Mojo Spark Connect server, with stock
PySpark, and check every answer against PyIceberg reading the same table.

PySpark is the client and nothing here speaks the protocol by hand, except
one check at the end: `ReattachExecute` only happens when a stream breaks,
which a healthy local run never does, so that one drives PySpark's own
generated stub directly.

Rows are compared as sets keyed by id where order is not promised (Iceberg
does not promise one), and a `limit(n)` result is checked as n distinct rows
that all belong to the unlimited answer.

    pixi run -e spark verify-spark
"""

import math
import sys
import uuid

from pyspark.errors import AnalysisException, PySparkException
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
    ("limit then where", lambda: df.limit(3).where("id > 1").collect(), "after a limit"),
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

spark.stop()  # ReleaseSession
print("SPARK CONNECT OK" if ok else "SPARK CONNECT FAILED")
sys.exit(0 if ok else 1)
