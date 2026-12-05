"""Serve a warehouse directory of Iceberg tables over Spark Connect.

    pixi run serve-spark
    ./build/serve_spark <warehouse-dir> [--port 15002] [--workers N]

and from stock PySpark, with nothing installed on the server side:

    spark = SparkSession.builder.remote("sc://127.0.0.1:15002").getOrCreate()
    spark.read.table("db.t").select("a", "b").where("a > 5").limit(10).toPandas()

## Which table a name means

There is no catalog service here, only the directory. `db.t` is looked up
where the usual filesystem layouts put it — `<warehouse>/db.db/t` (Hive's
and Spark's), then `<warehouse>/db/t` (PyIceberg's `SqlCatalog`, Iceberg's
Hadoop catalog) — and a bare `t` in `default` the same way, then at
`<warehouse>/t`. A path read (`spark.read.format("iceberg").load("db/t")`)
names a table directory,
relative to the warehouse or absolute inside it; a path that leaves the
warehouse is refused, because the client is on the other end of a socket.

## What a scan is

The plan becomes one iceberg.mojo `TableScan`, pinned to the snapshot that
was current when the plan arrived: the projection is `select`, the filter is
`filter` in the DSL `spark_plan` renders, the limit is `ScanOptions.limit`.
Partition pruning, file pruning by column statistics, the row-level residual
and delete files are all iceberg.mojo's, exactly as for `serve_iceberg`.

It is read with a `BatchReader`, one task at a time, and a task is one data
file, or `SPLIT_BYTES` of one where its row groups allow: that, and one batch
being encoded, is what the server holds for a scan, however many files the
table has. (A single file much larger than that is read a split at a time,
but iceberg.mojo gives each task a buffer the size of the whole file, filled
only where the split is; on macOS the pages it touched stay resident across
tasks, so there the server's size still follows the file's.)
A filter above the limit (`limit(n).where(...)`) is applied here, to each
batch the limited scan returns, with iceberg.mojo's own row evaluation.

## Types

| Iceberg | Spark | sent as Arrow |
|---|---|---|
| boolean, int, long, float, double | boolean, integer, long, float, double | bool, int32, int64, float32, float64 |
| decimal(p, s) | decimal(p, s) | decimal128(p, s) |
| date | date | date32 |
| timestamp, timestamptz | timestamp_ntz, timestamp | timestamp(us), timestamp(us, UTC) |
| string, uuid | string | utf8 (a uuid in its 36-character form) |
| binary, fixed(n) | binary | binary |
| list, struct, map | array, struct, map | list, struct, map |

`time`, the nanosecond timestamps, `variant`, `unknown` and the geo types
have no Spark type here; a column of one, or a nested column holding one,
is refused if selected.
"""

from std.os.path import isdir
from std.pathlib import cwd
from std.sys import argv
from std.sys.info import num_logical_cores

from flare.http import HttpServer
from flare.http import ServerConfig
from flare.net import SocketAddr
from arrow_mlake.arrow import ArrayArena
from iceberg.catalog.filesystem import find_latest_metadata
from iceberg.expressions import Expr, bind, parse_filter, rewrite_not
from iceberg.io import FileIO
from iceberg.kernels import extract_datum
from iceberg.metadata import TableMetadata
from iceberg.nested import filter_tree
from iceberg.read import ScanOptions, eval_row
from iceberg.scan import BatchReader, TableScan
from iceberg.schema import Schema
from iceberg.types import (
    P_BINARY,
    P_BOOLEAN,
    P_DATE,
    P_DECIMAL,
    P_DOUBLE,
    P_FIXED,
    P_FLOAT,
    P_INT,
    P_LONG,
    P_STRING,
    P_TIMESTAMP,
    P_TIMESTAMPTZ,
    P_UUID,
    TK_LIST,
    TK_MAP,
    TK_PRIMITIVE,
    TypeStore,
    primitive_name,
)
from iceberg.values import Datum

from flight.ipc import (
    DT_BINARY,
    DT_BOOL,
    DT_DATE32,
    DT_FLOAT32,
    DT_FLOAT64,
    DT_INT32,
    DT_INT64,
    DT_LIST,
    DT_STRUCT,
    DT_TIMESTAMP,
    DT_UTF8,
    TU_MICRO,
    FieldSpec,
)
from flight.spark_connect import (
    SparkBatchReader,
    SparkConnectServer,
    SparkTableSource,
)
from flight.spark_plan import (
    ResolvedScan,
    TableColumn,
    TableInfo,
    TableRef,
    analysis_error,
    unsupported,
)
from flight.writer import Column
from iceberg_columns import spark_column

comptime SPLIT_BYTES = 8 << 20
"""The most of a data file one scan task covers, when its row groups allow:
the unit a scan holds in memory at a time."""
comptime BATCH_ROWS = 65536
"""Rows per `ArrowBatch` at most."""


def _read_text(path: String) raises -> String:
    with open(path, "r") as f:
        return f.read()


def _strip_ticks(part: String) -> String:
    if part.byte_length() >= 2 and part.startswith("`") and part.endswith("`"):
        return String(part[byte = 1 : part.byte_length() - 1])
    return part


def _not_found(table: TableRef) -> Error:
    var what = (
        String("at path '")
        + table.name
        + "'" if table.is_path else String("`")
        + table.name
        + "`"
    )
    return analysis_error(
        "TABLE_OR_VIEW_NOT_FOUND",
        String("The table or view ")
        + what
        + " cannot be found in the warehouse.",
    )


struct IcebergTables(Copyable, Movable, SparkTableSource):
    """Every Iceberg table under one warehouse directory."""

    comptime Reader = IcebergReader

    var warehouse: String

    def __init__(out self, var warehouse: String):
        while warehouse.byte_length() > 1 and warehouse.endswith("/"):
            var trimmed = String(
                warehouse[byte = : warehouse.byte_length() - 1]
            )
            warehouse = trimmed^
        self.warehouse = warehouse^

    def _candidates(self, table: TableRef) raises -> List[String]:
        var out = List[String]()
        var w = self.warehouse
        if table.is_path:
            var p = table.name
            for part in p.split("/"):
                if part == "..":
                    raise unsupported("a path with '..' in it")
            if p.startswith("/"):
                if p != w and not p.startswith(w + "/"):
                    raise unsupported(
                        "a path outside the server's warehouse directory"
                    )
                out.append(p)
            else:
                out.append(w + "/" + p)
            return out^
        var parts = List[String]()
        for part in table.name.split("."):
            parts.append(_strip_ticks(String(part)))
        # spark_catalog.db.t is db.t: there is one catalog, the directory.
        if len(parts) == 3 and parts[0] == "spark_catalog":
            _ = parts.pop(0)
        if len(parts) == 1:
            out.append(w + "/default.db/" + parts[0])
            out.append(w + "/default/" + parts[0])
            out.append(w + "/" + parts[0])
        elif len(parts) == 2:
            out.append(w + "/" + parts[0] + ".db/" + parts[1])
            out.append(w + "/" + parts[0] + "/" + parts[1])
        return out^

    def table(self, table: TableRef, snapshot_id: Int64) raises -> TableInfo:
        var dir = String("")
        for c in self._candidates(table):
            if isdir(c + "/metadata"):
                dir = c
                break
        if dir.byte_length() == 0:
            raise _not_found(table)
        var io = FileIO.local()
        var meta_path: String
        try:
            meta_path = find_latest_metadata(io, dir)
        except:
            raise _not_found(table)
        var scan = TableScan(TableMetadata.parse(_read_text(meta_path)), io^)
        if snapshot_id >= 0:
            if scan.metadata.snapshot_index(snapshot_id) < 0:
                raise analysis_error(
                    "INVALID_HANDLE.OPERATION_NOT_FOUND",
                    String("snapshot ")
                    + String(snapshot_id)
                    + " of the table has expired",
                )
            scan = scan.use_snapshot(snapshot_id)
        var sid = Int64(-1)
        if scan.has_any_snapshot():
            sid = scan.snapshot().snapshot_id
            scan = scan.use_snapshot(sid)
        var schema = scan.schema()
        var cols = List[TableColumn]()
        for f in schema.columns():
            var t = _spark_field(schema.store, f.type, f.name, not f.required)
            cols.append(TableColumn(t[0], t[1], t[2]))
        return TableInfo(dir, sid, cols^)

    def open(self, scan: ResolvedScan) raises -> IcebergReader:
        if scan.info.snapshot_id < 0 or scan.limit == 0:
            return IcebergReader.empty(scan)
        var io = FileIO.local()
        var meta = TableMetadata.parse(
            _read_text(find_latest_metadata(io, scan.info.location))
        )
        var options = ScanOptions()
        if scan.limit > 0:
            options.limit = scan.limit
        options.files_at_once = 1
        options.batch_size = BATCH_ROWS
        var read = scan.columns.copy()
        for c in scan.post_columns:
            read.append(c)
        var table = (
            TableScan(meta^, io^)
            .use_snapshot(scan.info.snapshot_id)
            .with_split_size(SPLIT_BYTES)
            .select(read^)
            .filter(scan.filter)
        )
        var schema = table.current_schema()
        return IcebergReader(scan, table.to_batch_reader(options), schema)


def _spark_field(
    store: TypeStore, type: Int, name: String, nullable: Bool
) -> Tuple[FieldSpec, Bool, String]:
    """How an Iceberg type is sent to Spark: the field, whether it can be,
    and the type's name for the error that refuses it when it cannot."""
    ref node = store.nodes[type]
    var spec = FieldSpec.simple(name, DT_INT64, nullable)
    if node.kind == TK_PRIMITIVE:
        var p = node.prim
        var pname = primitive_name(p)
        if p == P_LONG:
            spec.dtype = DT_INT64
        elif p == P_INT:
            spec.dtype = DT_INT32
        elif p == P_DOUBLE:
            spec.dtype = DT_FLOAT64
        elif p == P_FLOAT:
            spec.dtype = DT_FLOAT32
        elif p == P_BOOLEAN:
            spec.dtype = DT_BOOL
        elif p == P_STRING or p == P_UUID:
            spec.dtype = DT_UTF8
        elif p == P_BINARY or p == P_FIXED:
            spec.dtype = DT_BINARY
        elif p == P_DATE:
            spec.dtype = DT_DATE32
        elif p == P_DECIMAL:
            if node.precision > 38:
                return (spec, False, pname)
            spec = FieldSpec.decimal(name, node.precision, node.scale, nullable)
        elif p == P_TIMESTAMP or p == P_TIMESTAMPTZ:
            # Iceberg's timestamptz is an instant stored in UTC.
            spec = FieldSpec(
                name,
                DT_TIMESTAMP,
                nullable,
                TU_MICRO,
                String("UTC") if p == P_TIMESTAMPTZ else String(""),
            )
        else:
            return (spec, False, pname)
        return (spec, True, pname)
    if node.kind == TK_LIST:
        var e = _spark_field(
            store, node.element, "element", not node.element_required
        )
        var kids = List[FieldSpec]()
        kids.append(e[0])
        return (
            FieldSpec.nested(name, DT_LIST, nullable, kids^),
            e[1],
            String("list<") + e[2] + ">",
        )
    if node.kind == TK_MAP:
        var k = _spark_field(store, node.key, "key", False)
        var v = _spark_field(
            store, node.value, "value", not node.value_required
        )
        return (
            FieldSpec.map_of(name, k[0], v[0], nullable),
            k[1] and v[1],
            String("map<") + k[2] + ", " + v[2] + ">",
        )
    var kids = List[FieldSpec]()
    var ok = True
    var tname = String("struct<")
    for i in range(len(node.fields)):
        ref c = node.fields[i]
        var t = _spark_field(store, c.type, c.name, not c.required)
        kids.append(t[0])
        ok = ok and t[1]
        if i > 0:
            tname += ", "
        tname += c.name + ": " + t[2]
    return (
        FieldSpec.nested(name, DT_STRUCT, nullable, kids^),
        ok,
        tname + ">",
    )


struct IcebergReader(Movable, SparkBatchReader):
    """One scan as Spark batches: iceberg.mojo's `BatchReader`, then the
    filter above the limit if there is one, then the Arrow arrays copied into
    the columns Spark is sent."""

    var reader: Optional[BatchReader]
    var columns: List[String]
    var fields: List[FieldSpec]
    var post: Expr
    """The filter above the limit, bound and with every `not` pushed to a
    leaf, so a null compares false either way; empty without one."""
    var has_post: Bool
    var post_ids: List[Int]
    """The field ids of the columns `post` reads, as `eval_row` wants them."""
    var post_names: List[String]
    var post_kinds: List[Tuple[UInt8, Int, Int, Int]]
    """Each of those columns' primitive, precision, scale and length."""

    def __init__(
        out self, scan: ResolvedScan, var reader: BatchReader, schema: Schema
    ) raises:
        self.reader = reader^
        self.columns = scan.columns.copy()
        self.fields = scan.fields.copy()
        self.post = Expr()
        self.has_post = scan.has_post_filter()
        self.post_ids = List[Int]()
        self.post_names = List[String]()
        self.post_kinds = List[Tuple[UInt8, Int, Int, Int]]()
        if self.has_post:
            self.post = rewrite_not(
                bind(parse_filter(scan.post_filter), schema)
            )
            for f in schema.columns():
                var used = False
                for n in self.post.nodes:
                    if n.field_id == f.id:
                        used = True
                if not used:
                    continue
                ref node = schema.store.nodes[f.type]
                self.post_ids.append(f.id)
                self.post_names.append(f.name)
                self.post_kinds.append(
                    (node.prim, node.precision, node.scale, node.length)
                )

    @staticmethod
    def empty(scan: ResolvedScan) -> IcebergReader:
        return IcebergReader(scan.columns.copy(), scan.fields.copy())

    def __init__(
        out self, var columns: List[String], var fields: List[FieldSpec]
    ):
        """A reader with nothing to read."""
        self.reader = None
        self.columns = columns^
        self.fields = fields^
        self.post = Expr()
        self.has_post = False
        self.post_ids = List[Int]()
        self.post_names = List[String]()
        self.post_kinds = List[Tuple[UInt8, Int, Int, Int]]()

    def next_batch(mut self) raises -> Optional[List[Column]]:
        if not self.reader:
            return None
        while True:
            var got = self.reader.value().next_batch()
            if not got:
                self.reader = None
                return None
            var b = got.take()
            var arena = ArrayArena()
            var roots = List[Int]()
            var names = List[String]()
            if self.has_post:
                var keep = self._keep(b.arena, b.roots, b.num_rows)
                var n_keep = 0
                for k in keep:
                    if k:
                        n_keep += 1
                if n_keep == 0:
                    continue
                for r in b.roots:
                    roots.append(filter_tree(b.arena, r, keep, n_keep, arena))
                    names.append(b.arena.nodes[r].name)
            else:
                swap(arena, b.arena)
                roots = b.roots.copy()
                for r in roots:
                    names.append(arena.nodes[r].name)
            var cols = List[Column]()
            # In the order asked for, whatever order the scan produced.
            for i in range(len(self.columns)):
                var found = False
                for k in range(len(names)):
                    if names[k] == self.columns[i]:
                        cols.append(
                            spark_column(arena, roots[k], self.fields[i])
                        )
                        found = True
                        break
                if not found:
                    raise Error(
                        String("serve_spark: the scan did not return ")
                        + self.columns[i]
                    )
            return cols^

    def _keep(
        self, arena: ArrayArena, roots: List[Int], rows: Int
    ) raises -> List[Bool]:
        """Which rows the filter above the limit keeps."""
        var slots = List[Int]()
        for name in self.post_names:
            var at = -1
            for k in range(len(roots)):
                if arena.nodes[roots[k]].name == name:
                    at = roots[k]
            if at < 0:
                raise Error(
                    String("serve_spark: the scan did not return ") + name
                )
            slots.append(at)
        var keep = List[Bool](capacity=rows)
        var row = List[Datum]()
        for i in range(rows):
            row.clear()
            for k in range(len(slots)):
                ref t = self.post_kinds[k]
                row.append(
                    extract_datum(
                        arena.nodes[slots[k]], i, t[0], t[1], t[2], t[3]
                    )
                )
            keep.append(eval_row(self.post, self.post.root, row, self.post_ids))
        return keep^


comptime USAGE = "usage: serve_spark <warehouse-dir> [--port N] [--workers N]"


def main() raises:
    var args = argv()
    if len(args) < 2:
        print(USAGE)
        return
    var warehouse = String(args[1])
    var port = UInt16(15002)
    var num_workers = 0  # 0: one reactor per core
    var i = 2
    while i < len(args):
        var flag = String(args[i])
        if i + 1 >= len(args):
            print(USAGE)
            return
        if flag == String("--port"):
            port = UInt16(atol(String(args[i + 1])))
        elif flag == String("--workers"):
            num_workers = atol(String(args[i + 1]))
        else:
            print(USAGE)
            return
        i += 2
    if not isdir(warehouse):
        print("serve_spark: not a directory:", warehouse)
        return
    # Absolute, so an absolute path in a read can be checked against it.
    if not warehouse.startswith("/"):
        var rel = warehouse
        while rel.startswith("./"):
            var rest = String(rel[byte=2:])
            rel = rest^
        warehouse = String(cwd()) + "/" + rel

    # Same reasoning as serve_iceberg: a scan is not a web page, and flare's
    # 5 s write timeout would reap a large result mid-response.
    var cfg = ServerConfig()
    cfg.write_timeout_ms = 120_000
    cfg.idle_timeout_ms = 60_000
    var srv = HttpServer.bind(SocketAddr.localhost(port), cfg^)
    var reactors = num_workers if num_workers > 0 else num_logical_cores()
    print(
        "spark connect on sc://127.0.0.1:",
        port,
        ", warehouse ",
        warehouse,
        sep="",
        flush=True,
    )
    print("  reactors:", reactors, flush=True)
    # Mounted directly rather than in GrpcStreamingService, so results
    # stream instead of being built whole first.
    srv.serve(SparkConnectServer(IcebergTables(warehouse^)), reactors)
