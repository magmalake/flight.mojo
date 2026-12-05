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
"""

from std.os.path import isdir
from std.pathlib import cwd
from std.sys import argv
from std.sys.info import num_logical_cores

from flare.grpc import GrpcStreamingService
from flare.http import HttpServer
from flare.http import ServerConfig
from flare.net import SocketAddr
from iceberg.catalog.filesystem import find_latest_metadata
from iceberg.io import FileIO
from iceberg.metadata import TableMetadata
from iceberg.read import ScanOptions
from iceberg.scan import TableScan
from iceberg.types import (
    P_BOOLEAN,
    P_DOUBLE,
    P_LONG,
    P_STRING,
    P_TIMESTAMP,
    P_TIMESTAMPTZ,
    TK_LIST,
    TK_MAP,
    TK_PRIMITIVE,
    primitive_name,
)

from flight.ipc import (
    DT_BOOL,
    DT_FLOAT64,
    DT_INT64,
    DT_TIMESTAMP,
    DT_UTF8,
    TU_MICRO,
    FieldSpec,
)
from flight.spark_connect import SparkConnectServer, SparkTableSource
from flight.spark_plan import (
    TableColumn,
    TableInfo,
    TableRef,
    analysis_error,
    unsupported,
)
from flight.writer import Column
from iceberg_columns import to_column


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
            ref node = schema.store.nodes[f.type]
            var nullable = not f.required
            var spec = FieldSpec.simple(f.name, DT_INT64, nullable)
            var ok = node.kind == TK_PRIMITIVE
            var name = String("struct")
            if node.kind == TK_LIST:
                name = "list"
            elif node.kind == TK_MAP:
                name = "map"
            if ok:
                name = primitive_name(node.prim)
                if node.prim == P_LONG:
                    spec.dtype = DT_INT64
                elif node.prim == P_DOUBLE:
                    spec.dtype = DT_FLOAT64
                elif node.prim == P_BOOLEAN:
                    spec.dtype = DT_BOOL
                elif node.prim == P_STRING:
                    spec.dtype = DT_UTF8
                elif node.prim == P_TIMESTAMP or node.prim == P_TIMESTAMPTZ:
                    # Iceberg's timestamptz is an instant stored in UTC.
                    spec = FieldSpec(
                        f.name,
                        DT_TIMESTAMP,
                        nullable,
                        TU_MICRO,
                        String("UTC") if node.prim
                        == P_TIMESTAMPTZ else String(""),
                    )
                else:
                    ok = False
            cols.append(TableColumn(spec, ok, name))
        return TableInfo(dir, sid, cols^)

    def scan(
        self,
        info: TableInfo,
        columns: List[String],
        filter: String,
        limit: Int,
    ) raises -> List[List[Column]]:
        var out = List[List[Column]]()
        if info.snapshot_id < 0 or limit == 0:
            return out^
        var io = FileIO.local()
        var meta = TableMetadata.parse(
            _read_text(find_latest_metadata(io, info.location))
        )
        var options = ScanOptions()
        if limit > 0:
            options.limit = limit
        var batches = (
            TableScan(meta^, io^)
            .use_snapshot(info.snapshot_id)
            .select(columns.copy())
            .filter(filter)
            .to_batches(options)
        )
        for bi in range(len(batches)):
            ref b = batches[bi]
            var cols = List[Column]()
            # In the order asked for, whatever order the scan produced.
            for name in columns:
                var found = False
                for i in range(len(b.roots)):
                    ref a = b.arena.nodes[b.roots[i]]
                    if a.name == name:
                        cols.append(to_column(a))
                        found = True
                        break
                if not found:
                    raise Error(
                        String("serve_spark: the scan did not return ") + name
                    )
            out.append(cols^)
        return out^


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
    srv.serve(
        GrpcStreamingService(SparkConnectServer(IcebergTables(warehouse^))),
        reactors,
    )
