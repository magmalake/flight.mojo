"""A Spark Connect server over flare's gRPC.

Spark Connect is how PySpark talks to a remote engine: plans as protobuf over
gRPC, results as Arrow IPC streams. `SparkConnectServer` answers it for a
`SparkTableSource`, so `SparkSession.builder.remote("sc://host:15002")` reads
a table with no client code. What a plan may contain, and how it becomes a
scan, is `spark_plan`'s business; this module is the protocol.

## The RPCs

| RPC | answer |
|---|---|
| `ExecutePlan` | the result schema, one `ArrowBatch` per batch the source gives (each a whole IPC stream of one record batch; one over about 2 MiB is sent as several), then `ResultComplete`, sent as the scan produces them |
| `ReattachExecute` | the same responses again, after `last_response_id` |
| `AnalyzePlan` | `schema`, `explain`, `tree_string`, `is_local`, `is_streaming`, `spark_version` |
| `Config` | every operation, over a table of Spark defaults plus what the session set |
| `ReleaseExecute`, `ReleaseSession` | forget the operation or the session |
| `Interrupt` | stop the matching operations; see below |

Any other path is UNIMPLEMENTED.

## Streaming

Mounted as a flare `Handler` (`serve`), `ExecutePlan` and `ReattachExecute`
answer with a response whose body is pulled: each `ArrowBatch` is read from
the source, encoded and framed when the connection has room for it, and not
before. HTTP/2 flow control is what bounds it: a client that stops reading
stops the scan, and what the server holds is the batch in hand plus whatever
the source buffers itself (for `serve_spark`, one data file's worth). Every
error up to the first response the client would see is still a gRPC status,
because that first response is produced before the stream is opened.

`serve_server_streaming` answers the same RPCs buffered, for callers (and
tests) that use the server as a `GrpcServerStreaming`.

## Interrupts

`Interrupt` marks the matching operations interrupted. A stream checks its
operation before every batch, so a running scan stops at the next one. A
reattachable stream then ends without `ResultComplete`; the client reattaches,
as PySpark does on a stream that ends early, and the reattach answers
`OPERATION_CANCELED`, which PySpark raises. A stream that cannot be
reattached has no way to report it after its status is sent, so it is cut
off instead (the connection is reset) rather than ending as if complete.

A client that goes away (a reset stream, a closed connection) takes the
stream with it: flare drops the body source and the scan with it.

## Reattaching without buffering

A reattachable execution (PySpark's default) may break mid-stream and be
resumed with `ReattachExecute` from the last response the client saw. Spark
buffers responses for that. This server keeps the *plan* instead, with the
snapshot it read, and runs it again: an Iceberg snapshot is immutable and the
response ids are `<operation>:<n>`, so the second run produces the same
responses with the same ids, and the client's cursor finds its place. What
is kept per operation is the plan's bytes until `ReleaseExecute` (or
`ReleaseSession`) says the client is done, and at most `MAX_OPERATIONS` of
them.

## Shared state

flare copies the handler for every request, so the configuration a session
set and the operations it may reattach to live behind one `ArcPointer`, under
a mutex: the reactors are threads, and a client's calls may land on any.

## Errors

Every refusal carries a `google.rpc.ErrorInfo` naming a Spark exception
class, which PySpark raises as that exception (`AnalysisException` for an
unsupported relation or an unknown column) with the message; see
`spark_plan.spark_status_for`.
"""

from std.collections import Dict
from std.collections.span import Span
from std.memory import ArcPointer
from std.random import random_ui64
from std.sys import stderr

from flare.grpc import (
    GrpcCallContext,
    GrpcServerStreamReply,
    GrpcServerStreaming,
    GrpcStatus,
    GrpcStreamingService,
    emit_trailing_headers_status,
    encode_grpc_message,
    stitch_request_data,
)
from flare.http.body import ChunkSource
from flare.http.cancel import Cancel
from flare.http.handler import Handler
from flare.http.request import Request
from flare.http.response import Response
from flare.http.response_stream import ChunkSourceBox
from threads.mutex import Mutex

from .spark_connect_pb import (
    SPARKCONNECTSERVICE_ANALYZEPLAN_PATH,
    SPARKCONNECTSERVICE_CONFIG_PATH,
    SPARKCONNECTSERVICE_EXECUTEPLAN_PATH,
    SPARKCONNECTSERVICE_INTERRUPT_PATH,
    SPARKCONNECTSERVICE_REATTACHEXECUTE_PATH,
    SPARKCONNECTSERVICE_RELEASEEXECUTE_PATH,
    SPARKCONNECTSERVICE_RELEASESESSION_PATH,
    AnalyzePlanRequest,
    AnalyzePlanResponse,
    AnalyzePlanResponse_Explain,
    AnalyzePlanResponse_IsLocal,
    AnalyzePlanResponse_IsStreaming,
    AnalyzePlanResponse_Schema,
    AnalyzePlanResponse_SparkVersion,
    AnalyzePlanResponse_TreeString,
    ConfigRequest,
    ConfigResponse,
    ExecutePlanRequest,
    ExecutePlanResponse,
    ExecutePlanResponse_ArrowBatch,
    ExecutePlanResponse_ResultComplete,
    InterruptRequest,
    InterruptResponse,
    KeyValue,
    Plan,
    ReattachExecuteRequest,
    ReleaseExecuteRequest,
    ReleaseExecuteResponse,
    ReleaseSessionRequest,
    ReleaseSessionResponse,
)
from .spark_plan import (
    ANALYZE_NAMES,
    SPARK_EXCEPTION,
    ResolvedScan,
    TableInfo,
    TableRef,
    compile_relation,
    explain_string,
    invalid_request,
    oneof_case,
    plan_root,
    resolve,
    spark_error,
    spark_schema,
    spark_status_for,
    tree_string,
    unsupported,
    field_name,
)
from .writer import (
    Column,
    approx_bytes,
    empty_column,
    head,
    slice_rows,
    write_stream,
)

comptime SPARK_VERSION: StaticString = "4.3.0"
"""What `spark.version` reports: the Spark release whose protocol
`proto/spark_connect.proto` was trimmed from."""

comptime MAX_OPERATIONS = 64
"""Operations kept for `ReattachExecute` before the oldest is forgotten."""


trait SparkBatchReader(Deinitable, Movable):
    """One scan, a batch at a time."""

    def next_batch(mut self) raises -> Optional[List[Column]]:
        """The next batch, its columns in the order the scan asked for; None
        once the scan is done. Called only as the client makes room, so what
        a reader holds between calls is what the server holds."""
        ...


trait SparkTableSource(Copyable, Movable):
    """What a Spark Connect server needs from whatever holds the tables.

    **A raise is a server fault unless it says otherwise.** A table that is
    not there is `analysis_error("TABLE_OR_VIEW_NOT_FOUND", ...)`; something
    the source cannot read is `unsupported(...)`. Anything else is answered
    INTERNAL, its text kept in the server's log.
    """

    comptime Reader: SparkBatchReader

    def table(self, table: TableRef, snapshot_id: Int64) raises -> TableInfo:
        """Find `table` and pin the snapshot every read of the plan uses:
        the current one when `snapshot_id` is -1, else that one (a
        reattach reads what the first execution read)."""
        ...

    def open(self, scan: ResolvedScan) raises -> Self.Reader:
        """Start reading `scan`: `scan.columns` in that order, `scan.filter`
        (iceberg.mojo's DSL) applied, at most `scan.limit` rows when it is
        not -1. When `scan.has_post_filter()`, the rows the limit let through
        are then filtered by `scan.post_filter`, which may read the columns
        in `scan.post_columns` as well; those are not returned. The order of
        the rows must be the same every time a scan of the same snapshot is
        opened: a reattach counts its way back to where the client was.
        `scan.post_limit` is the server's to apply."""
        ...


@fieldwise_init
struct _Operation(Copyable, Movable):
    var root: List[UInt8]
    """The plan's relation, as the client sent it."""
    var snapshot_id: Int64
    var tags: List[String]
    var interrupted: Bool
    """Set by `Interrupt`: a running stream stops, a reattach is refused."""


def _canceled(op_id: String) -> Error:
    return spark_error(
        GrpcStatus.CANCELLED,
        "org.apache.spark.SparkSQLException,org.apache.spark.SparkException",
        "HY008",
        "OPERATION_CANCELED",
        String("[OPERATION_CANCELED] Operation ")
        + op_id
        + " has been canceled. SQLSTATE: HY008",
    )


struct _State(Movable):
    """Everything that outlives one request, behind `lock`."""

    var lock: Mutex
    var conf: Dict[String, String]
    """`<session>\\x00<key>` to the value a session set."""
    var ops: Dict[String, _Operation]
    """`<session>\\x00<operation id>` to what a reattach needs."""
    var order: List[String]
    """`ops` keys, oldest first, for the bound."""

    def __init__(out self) raises:
        self.lock = Mutex()
        self.conf = Dict[String, String]()
        self.ops = Dict[String, _Operation]()
        self.order = List[String]()


def _key(session: String, name: String) -> String:
    return session + "\x00" + name


def new_id() -> String:
    """A random UUID (version 4) as text."""
    var hi = random_ui64(0, UInt64.max)
    var lo = random_ui64(0, UInt64.max)
    hi = (hi & ~UInt64(0xF000)) | UInt64(0x4000)
    lo = (lo & ~(UInt64(0xC) << 60)) | (UInt64(0x8) << 60)
    comptime HEX = "0123456789abcdef"
    var out = String("")
    for i in range(32):
        var v = hi if i < 16 else lo
        var shift = UInt64(60 - 4 * (i % 16))
        out += String(HEX[byte=Int((v >> shift) & 0xF)])
        if i == 7 or i == 11 or i == 15 or i == 19:
            out += "-"
    return out


comptime CONFIG_DEFAULTS: StaticString = (
    "spark.sql.session.timeZone=UTC|"
    "spark.sql.ansi.enabled=true|"
    "spark.sql.caseSensitive=false|"
    "spark.sql.timestampType=TIMESTAMP_LTZ|"
    "spark.sql.execution.arrow.maxRecordsPerBatch=10000|"
    "spark.sql.execution.arrow.useLargeVarTypes=false|"
    "spark.sql.execution.arrow.pyspark.selfDestruct.enabled=false|"
    "spark.sql.execution.pandas.structHandlingMode=legacy|"
    "spark.sql.execution.pandas.convertToArrowArraySafely=false|"
    "spark.sql.execution.pandas.inferPandasDictAsMap=false|"
    "spark.sql.pyspark.inferNestedDictAsStruct.enabled=false|"
    "spark.sql.pyspark.legacy.inferArrayTypeFromFirstElement.enabled=false|"
    "spark.sql.pyspark.legacy.inferMapTypeFromFirstPair.enabled=false|"
    "spark.sql.session.localRelationCacheThreshold=67108864|"
    "spark.sql.session.localRelationSizeLimit=2147483647|"
    "spark.sql.session.localRelationChunkSizeRows=10000|"
    "spark.sql.session.localRelationChunkSizeBytes=16777216|"
    "spark.sql.session.localRelationBatchOfChunksSizeBytes=134217728|"
    "spark.sql.repl.eagerEval.enabled=false|"
    "spark.sql.repl.eagerEval.maxNumRows=20|"
    "spark.sql.repl.eagerEval.truncate=20|"
    "spark.connect.session.planCompression.threshold=-1|"
    "spark.connect.session.planCompression.defaultAlgorithm=NONE"
)
"""The settings a session starts with: Spark's own defaults for the keys
PySpark reads, except two. The session time zone is UTC rather than the
server's local zone, so a result does not depend on where the server runs;
plan compression is off (threshold -1), because compressed plans are not
read here and PySpark asks before it compresses."""


def _default(key: String) -> Optional[String]:
    for item in CONFIG_DEFAULTS.split("|"):
        var eq = item.find("=").or_else(-1)
        if eq > 0 and item[byte=:eq] == key:
            return String(item[byte = eq + 1 :])
    return None


def _kv(key: String, value: Optional[String]) -> KeyValue:
    var p = KeyValue()
    p.key = key
    if value:
        p.value = value.value()
    return p^


struct SparkConnectServer[S: Copyable & Deinitable & SparkTableSource](
    Copyable, GrpcServerStreaming, Handler, Movable
):
    """Serves the tables of one `SparkTableSource` over Spark Connect.

    Mount it on flare's `HttpServer` directly (`srv.serve(server)`): as a
    `Handler` it streams `ExecutePlan` and `ReattachExecute` results batch by
    batch and hands every other RPC to flare's `GrpcStreamingService`, a
    unary gRPC call and a server-streaming one being the same frames on the
    wire. Wrapped in `GrpcStreamingService` itself, it answers the same,
    with results built whole before they are sent.
    """

    var source: Self.S
    var server_session_id: String
    """One id for the life of the process. PySpark checks every response
    against the first it saw, so a restarted server is noticed rather than
    silently answering with a different session's state."""
    var state: ArcPointer[_State]

    def __init__(out self, var source: Self.S) raises:
        self.source = source^
        self.server_session_id = new_id()
        self.state = ArcPointer(_State())

    def serve(self, req: Request) raises -> Response:
        """The `Handler` entry point: results stream, the rest is unary."""
        var path = req.url
        var execute = path == String(SPARKCONNECTSERVICE_EXECUTEPLAN_PATH)
        if not execute and path != String(
            SPARKCONNECTSERVICE_REATTACHEXECUTE_PATH
        ):
            return GrpcStreamingService(self.copy()).serve(req)
        var me = self.copy()
        var stream: _ExecStream[Self.S]
        var first: Optional[List[UInt8]]
        try:
            var body = stitch_request_data(
                Span(req.body), req.headers.get("grpc-encoding")
            )
            if execute:
                stream = me._open_execute(Span(body))
            else:
                stream = me._open_reattach(Span(body))
            # The first response is made before anything is sent, so every
            # failure up to it (the plan, the table, the first read, a bad
            # cursor) is still a gRPC status rather than a broken stream.
            first = stream.next_message()
        except e:
            return _status_response(spark_status_for(e))
        var resp = _status_response(GrpcStatus.ok())
        resp.body_stream = Optional[ChunkSourceBox](
            ChunkSourceBox.create[_ExecSource[Self.S]](
                _ExecSource[Self.S](stream^, first^)
            )
        )
        return resp^

    def serve_server_streaming(
        mut self,
        ctx: GrpcCallContext,
        request_bytes: Span[UInt8, _],
    ) raises -> GrpcServerStreamReply:
        var path = ctx.path
        try:
            if path == String(SPARKCONNECTSERVICE_EXECUTEPLAN_PATH):
                return _drain(self._open_execute(request_bytes))
            elif path == String(SPARKCONNECTSERVICE_REATTACHEXECUTE_PATH):
                return _drain(self._open_reattach(request_bytes))
            elif path == String(SPARKCONNECTSERVICE_ANALYZEPLAN_PATH):
                return _one(self._analyze(request_bytes))
            elif path == String(SPARKCONNECTSERVICE_CONFIG_PATH):
                return _one(self._config(request_bytes))
            elif path == String(SPARKCONNECTSERVICE_RELEASEEXECUTE_PATH):
                return _one(self._release_execute(request_bytes))
            elif path == String(SPARKCONNECTSERVICE_RELEASESESSION_PATH):
                return _one(self._release_session(request_bytes))
            elif path == String(SPARKCONNECTSERVICE_INTERRUPT_PATH):
                return _one(self._interrupt(request_bytes))
        except e:
            return GrpcServerStreamReply.err(spark_status_for(e))
        return GrpcServerStreamReply.err(
            GrpcStatus.err(
                GrpcStatus.UNIMPLEMENTED,
                String("spark connect: ")
                + path
                + " is not served by flight.mojo",
            )
        )

    # ── sessions ───────────────────────────────────────────────────────────

    def _check_session(self, session_id: String, observed: String) raises:
        if session_id.byte_length() == 0:
            raise spark_error(
                GrpcStatus.INVALID_ARGUMENT,
                SPARK_EXCEPTION,
                "",
                "INVALID_HANDLE.FORMAT",
                "[INVALID_HANDLE.FORMAT] the request has no session_id",
            )
        if observed.byte_length() > 0 and observed != self.server_session_id:
            raise spark_error(
                GrpcStatus.FAILED_PRECONDITION,
                SPARK_EXCEPTION,
                "",
                "INVALID_HANDLE.SESSION_CHANGED",
                String("[INVALID_HANDLE.SESSION_CHANGED] The handle ")
                + session_id
                + " is invalid. The existing Spark server driver instance"
                + " has restarted. Please reconnect.",
            )

    def _remember(mut self, session: String, op_id: String, var op: _Operation):
        var key = _key(session, op_id)
        ref st = self.state[]
        st.lock.lock()
        if not (key in st.ops):
            st.order.append(key)
        st.ops[key] = op^
        while len(st.order) > MAX_OPERATIONS:
            var old = st.order.pop(0)
            try:
                _ = st.ops.pop(old)
            except:
                pass
        st.lock.unlock()

    def _forget(mut self, key: String) -> Bool:
        """Drop one operation; whether it was there. Call with the lock
        held."""
        ref st = self.state[]
        var had = False
        try:
            _ = st.ops.pop(key)
            had = True
        except:
            pass
        for i in range(len(st.order)):
            if st.order[i] == key:
                _ = st.order.pop(i)
                break
        return had

    # ── ExecutePlan / ReattachExecute ──────────────────────────────────────

    def _scan(
        self, root: List[UInt8], snapshot_id: Int64
    ) raises -> Tuple[ResolvedScan, TableRef]:
        var q = compile_relation(Span(root))
        var info = self.source.table(q.table, snapshot_id)
        return (resolve(q, info^), q.table)

    def _open_execute(
        mut self, data: Span[UInt8, _]
    ) raises -> _ExecStream[Self.S]:
        var req: ExecutePlanRequest
        try:
            req = ExecutePlanRequest.decode(data)
        except:
            raise invalid_request(
                "spark connect: the request is not an ExecutePlanRequest"
            )
        self._check_session(
            req.session_id, req.client_observed_server_side_session_id
        )
        if not req.plan:
            raise invalid_request("spark connect: ExecutePlan without a plan")
        var root = plan_root(req.plan.value())
        var op_id = req.operation_id
        if op_id.byte_length() == 0:
            op_id = new_id()
        var key = _key(req.session_id, op_id)
        ref st = self.state[]
        st.lock.lock()
        var known = st.ops.get(key)
        st.lock.unlock()
        if known and known.value().interrupted:
            # A client retrying an execution that was interrupted.
            raise _canceled(op_id)
        var scanned = self._scan(root, -1)
        var reader = self.source.open(scanned[0])
        self._remember(
            req.session_id,
            op_id,
            _Operation(
                root^, scanned[0].info.snapshot_id, req.tags.copy(), False
            ),
        )
        return _ExecStream[Self.S](
            self.state,
            req.session_id,
            op_id,
            self.server_session_id,
            scanned[0],
            reader^,
            -1,
            _reattachable(req),
        )

    def _open_reattach(
        mut self, data: Span[UInt8, _]
    ) raises -> _ExecStream[Self.S]:
        var req: ReattachExecuteRequest
        try:
            req = ReattachExecuteRequest.decode(data)
        except:
            raise invalid_request(
                "spark connect: the request is not a ReattachExecuteRequest"
            )
        self._check_session(
            req.session_id, req.client_observed_server_side_session_id
        )
        var key = _key(req.session_id, req.operation_id)
        ref st = self.state[]
        st.lock.lock()
        var found = st.ops.get(key)
        st.lock.unlock()
        if not found:
            # The text is what PySpark looks for: before any response
            # arrived it starts the execution again, after one it fails.
            raise spark_error(
                GrpcStatus.NOT_FOUND,
                "org.apache.spark.SparkSQLException",
                "",
                "INVALID_HANDLE.OPERATION_NOT_FOUND",
                String("[INVALID_HANDLE.OPERATION_NOT_FOUND] The handle ")
                + req.operation_id
                + " is invalid. Operation not found.",
            )
        ref op = found.value()
        if op.interrupted:
            raise _canceled(req.operation_id)
        var skip = -1
        var after = req.last_response_id
        if after.byte_length() > 0:
            # Response ids are `<operation>:<n>`; anything else was never
            # handed out for this operation.
            var lead = req.operation_id + ":"
            var n = -1
            if after.startswith(lead):
                try:
                    n = atol(after[byte = lead.byte_length() :])
                except:
                    n = -1
            if n < 0:
                raise _cursor_not_found(after)
            skip = n
        var scanned = self._scan(op.root, op.snapshot_id)
        var reader = self.source.open(scanned[0])
        return _ExecStream[Self.S](
            self.state,
            req.session_id,
            req.operation_id,
            self.server_session_id,
            scanned[0],
            reader^,
            skip,
            True,
        )

    # ── AnalyzePlan ────────────────────────────────────────────────────────

    def _analyze(mut self, data: Span[UInt8, _]) raises -> List[UInt8]:
        var req: AnalyzePlanRequest
        try:
            req = AnalyzePlanRequest.decode(data)
        except:
            raise invalid_request(
                "spark connect: the request is not an AnalyzePlanRequest"
            )
        self._check_session(
            req.session_id, req.client_observed_server_side_session_id
        )
        var resp = AnalyzePlanResponse()
        resp.session_id = req.session_id
        resp.server_side_session_id = self.server_session_id
        if req.spark_version:
            var v = AnalyzePlanResponse_SparkVersion()
            v.version = String(SPARK_VERSION)
            resp.spark_version = v^
        elif req.is_local:
            resp.is_local = AnalyzePlanResponse_IsLocal()
        elif req.is_streaming:
            resp.is_streaming = AnalyzePlanResponse_IsStreaming()
        elif req.schema:
            var scan = self._analyzed(req.schema.value().plan)
            var s = AnalyzePlanResponse_Schema()
            s.schema = spark_schema(scan[0].fields)
            resp.schema = s^
        elif req.tree_string:
            var scan = self._analyzed(req.tree_string.value().plan)
            var t = AnalyzePlanResponse_TreeString()
            t.tree_string = tree_string(scan[0].fields)
            resp.tree_string = t^
        elif req.explain:
            var scan = self._analyzed(req.explain.value().plan)
            var x = AnalyzePlanResponse_Explain()
            x.explain_string = explain_string(scan[0], scan[1])
            resp.explain = x^
        else:
            var k = oneof_case(data, [1, 2, 3, 17])
            raise unsupported(
                String("AnalyzePlan.") + field_name(k, ANALYZE_NAMES)
            )
        return resp.encode()

    def _analyzed(
        self, plan: Optional[Plan]
    ) raises -> Tuple[ResolvedScan, TableRef]:
        if not plan:
            raise invalid_request("spark connect: AnalyzePlan without a plan")
        return self._scan(plan_root(plan.value()), -1)

    # ── Config ─────────────────────────────────────────────────────────────

    def _config(mut self, data: Span[UInt8, _]) raises -> List[UInt8]:
        var req: ConfigRequest
        try:
            req = ConfigRequest.decode(data)
        except:
            raise invalid_request(
                "spark connect: the request is not a ConfigRequest"
            )
        self._check_session(
            req.session_id, req.client_observed_server_side_session_id
        )
        var resp = ConfigResponse()
        resp.session_id = req.session_id
        resp.server_side_session_id = self.server_session_id
        if not req.operation:
            return resp.encode()
        ref op = req.operation.value()
        var sid = req.session_id
        ref st = self.state[]

        if op.set:
            st.lock.lock()
            for p in op.set.value().pairs:
                st.conf[_key(sid, p.key)] = p.value
            st.lock.unlock()
        elif op.unset:
            st.lock.lock()
            for k in op.unset.value().keys:
                try:
                    _ = st.conf.pop(_key(sid, k))
                except:
                    pass
            st.lock.unlock()
        elif op.get:
            for k in op.get.value().keys:
                var v = self._lookup(sid, k)
                if not v:
                    raise spark_error(
                        GrpcStatus.NOT_FOUND,
                        "org.apache.spark.SparkNoSuchElementException",
                        "42K0I",
                        "SQL_CONF_NOT_FOUND",
                        String('[SQL_CONF_NOT_FOUND] The SQL config "')
                        + k
                        + '" cannot be found.',
                    )
                resp.pairs.append(_kv(k, v))
        elif op.get_option:
            for k in op.get_option.value().keys:
                resp.pairs.append(_kv(k, self._lookup(sid, k)))
        elif op.get_with_default:
            for p in op.get_with_default.value().pairs:
                var v = self._session_value(sid, p.key)
                if not v and p.value.byte_length() > 0:
                    v = Optional[String](p.value)
                if not v:
                    v = _default(p.key)
                resp.pairs.append(_kv(p.key, v))
        elif op.get_all:
            var prefix = op.get_all.value().prefix
            var seen = List[String]()
            st.lock.lock()
            var lead = sid + "\x00"
            for e in st.conf.items():
                if e.key.startswith(lead):
                    var k = String(e.key[byte = lead.byte_length() :])
                    if k.startswith(prefix):
                        resp.pairs.append(_kv(k, Optional[String](e.value)))
                        seen.append(k)
            st.lock.unlock()
            for item in CONFIG_DEFAULTS.split("|"):
                var eq = item.find("=").or_else(-1)
                var k = String(item[byte=:eq])
                if k.startswith(prefix) and not (k in seen):
                    resp.pairs.append(
                        _kv(k, Optional[String](String(item[byte = eq + 1 :])))
                    )
        elif op.is_modifiable:
            for k in op.is_modifiable.value().keys:
                resp.pairs.append(_kv(k, Optional[String](String("true"))))
        return resp.encode()

    def _session_value(mut self, sid: String, key: String) -> Optional[String]:
        ref st = self.state[]
        st.lock.lock()
        var v = st.conf.get(_key(sid, key))
        st.lock.unlock()
        return v^

    def _lookup(mut self, sid: String, key: String) -> Optional[String]:
        var v = self._session_value(sid, key)
        if v:
            return v^
        return _default(key)

    # ── releases and interrupts ────────────────────────────────────────────

    def _release_execute(mut self, data: Span[UInt8, _]) raises -> List[UInt8]:
        var req: ReleaseExecuteRequest
        try:
            req = ReleaseExecuteRequest.decode(data)
        except:
            raise invalid_request(
                "spark connect: the request is not a ReleaseExecuteRequest"
            )
        self._check_session(
            req.session_id, req.client_observed_server_side_session_id
        )
        # ReleaseUntil frees responses before a cursor. Nothing is
        # buffered here (a reattach runs the plan again), so only
        # ReleaseAll changes anything.
        if req.release_all:
            ref st = self.state[]
            st.lock.lock()
            _ = self._forget(_key(req.session_id, req.operation_id))
            st.lock.unlock()
        var resp = ReleaseExecuteResponse()
        resp.session_id = req.session_id
        resp.server_side_session_id = self.server_session_id
        resp.operation_id = req.operation_id
        return resp.encode()

    def _release_session(mut self, data: Span[UInt8, _]) raises -> List[UInt8]:
        var req: ReleaseSessionRequest
        try:
            req = ReleaseSessionRequest.decode(data)
        except:
            raise invalid_request(
                "spark connect: the request is not a ReleaseSessionRequest"
            )
        self._check_session(req.session_id, "")
        var lead = req.session_id + "\x00"
        ref st = self.state[]
        st.lock.lock()
        var gone = List[String]()
        for e in st.conf.items():
            if e.key.startswith(lead):
                gone.append(e.key)
        for k in gone:
            try:
                _ = st.conf.pop(k)
            except:
                pass
        gone.clear()
        for k in st.order:
            if k.startswith(lead):
                gone.append(k)
        for k in gone:
            _ = self._forget(k)
        st.lock.unlock()
        var resp = ReleaseSessionResponse()
        resp.session_id = req.session_id
        resp.server_side_session_id = self.server_session_id
        return resp.encode()

    def _interrupt(mut self, data: Span[UInt8, _]) raises -> List[UInt8]:
        """Mark the matching operations interrupted and name them.

        A running stream sees the mark before its next batch and stops; a
        reattach to a marked operation is answered `OPERATION_CANCELED`.
        The operation stays until the client releases it, as Spark keeps an
        interrupted execution until then.
        """
        var req: InterruptRequest
        try:
            req = InterruptRequest.decode(data)
        except:
            raise invalid_request(
                "spark connect: the request is not an InterruptRequest"
            )
        self._check_session(
            req.session_id, req.client_observed_server_side_session_id
        )
        var resp = InterruptResponse()
        resp.session_id = req.session_id
        resp.server_side_session_id = self.server_session_id
        var lead = req.session_id + "\x00"
        ref st = self.state[]
        st.lock.lock()
        var hit = List[String]()
        for k in st.order:
            if not k.startswith(lead):
                continue
            var id = String(k[byte = lead.byte_length() :])
            var take = False
            if req.interrupt_type == 1:  # ALL
                take = True
            elif req.interrupt_type == 3:  # OPERATION_ID
                take = id == req.operation_id
            elif req.interrupt_type == 2:  # TAG
                var op = st.ops.get(k)
                if op:
                    take = req.operation_tag in op.value().tags
            if take:
                hit.append(k)
        for k in hit:
            try:
                st.ops[k].interrupted = True
            except:
                pass
            resp.interrupted_ids.append(String(k[byte = lead.byte_length() :]))
        st.lock.unlock()
        return resp.encode()


def _one(var msg: List[UInt8]) -> GrpcServerStreamReply:
    """A unary answer: one message on the stream.

    Uncompressed, like every answer here: these are a few hundred bytes, and
    gzip would make the zlib shim a dependency of answering at all.
    """
    var msgs = List[List[UInt8]]()
    msgs.append(msg^)
    return GrpcServerStreamReply.ok(msgs^, compress=False)


comptime MAX_BATCH_BYTES = 2 << 20
"""The most of a result one `ArrowBatch` carries, about: half the 4 MiB a
gRPC client accepts in one message by default, so a row-count estimate
that is off by a little still fits."""


def _status_response(status: GrpcStatus) raises -> Response:
    """A gRPC response with no messages yet: the headers, and `status` in the
    trailers. `serve` attaches the body stream to the OK one."""
    var resp = Response(200)
    resp.headers.set("content-type", "application/grpc")
    var trailers = emit_trailing_headers_status(status)
    for i in range(len(trailers)):
        resp.trailers.set(trailers[i][0], trailers[i][1])
    return resp^


def _cursor_not_found(after: String) -> Error:
    return spark_error(
        GrpcStatus.FAILED_PRECONDITION,
        "org.apache.spark.SparkSQLException",
        "",
        "INVALID_CURSOR.POSITION_NOT_FOUND",
        String("[INVALID_CURSOR.POSITION_NOT_FOUND] The cursor position id ")
        + after
        + " is not found.",
    )


def _reattachable(req: ExecutePlanRequest) -> Bool:
    """Whether the client asked for a reattachable execution
    (`request_options { reattach_options { reattachable: true } }`), which
    PySpark does by default."""
    for o in req.request_options:
        if o.reattach_options and o.reattach_options.value().reattachable:
            return True
    return False


struct _ExecStream[S: Copyable & Deinitable & SparkTableSource](Movable):
    """One execution's responses, made one at a time: the schema, a batch
    per batch the reader gives, `ResultComplete`. Responses up to `skip` (a
    reattach's cursor) are counted but neither encoded nor returned."""

    var state: ArcPointer[_State]
    var session: String
    var op_id: String
    var server_session_id: String
    var scan: ResolvedScan
    var reader: Self.S.Reader
    var skip: Int
    var reattachable: Bool
    var n: Int
    """The index of the next response, which is also its id's suffix."""
    var sent: Int
    """Rows in the batches so far, skipped ones included: `start_offset`."""
    var phase: Int
    """0 schema next, 1 batches, 2 `ResultComplete` next, 3 done."""
    var pending: List[List[Column]]
    """The rest of a batch too large to send as one."""

    def __init__(
        out self,
        state: ArcPointer[_State],
        session: String,
        op_id: String,
        server_session_id: String,
        scan: ResolvedScan,
        var reader: Self.S.Reader,
        skip: Int,
        reattachable: Bool,
    ):
        self.state = state
        self.session = session
        self.op_id = op_id
        self.server_session_id = server_session_id
        self.scan = scan.copy()
        self.reader = reader^
        self.skip = skip
        self.reattachable = reattachable
        self.n = 0
        self.sent = 0
        self.phase = 0
        self.pending = List[List[Column]]()

    def _split(mut self, batch: List[Column]) raises:
        """`batch` into `pending` as parts of about `MAX_BATCH_BYTES` each,
        as Spark keeps an `ArrowBatch` under `spark.connect.grpc.arrow.
        maxBatchSize`: a gRPC client refuses a message over its limit, 4 MiB
        unless it says otherwise. The split depends on the rows alone, so a
        reattach that reads them again splits them the same way."""
        var rows = batch[0].length() if len(batch) > 0 else 0
        var size = 0
        for c in batch:
            size += approx_bytes(c)
        var parts = max(1, (size + MAX_BATCH_BYTES - 1) // MAX_BATCH_BYTES)
        if parts == 1 or rows < 2:
            self.pending.append(batch.copy())
            return
        var per = (rows + parts - 1) // parts
        var start = 0
        while start < rows:
            var part = List[Column]()
            for c in batch:
                part.append(slice_rows(c, start, per))
            self.pending.append(part^)
            start += per

    def _base(mut self) -> ExecutePlanResponse:
        var r = ExecutePlanResponse()
        r.session_id = self.session
        r.server_side_session_id = self.server_session_id
        r.operation_id = self.op_id
        # Deterministic, so a reattach that runs the plan again hands out
        # the same ids and the client's cursor still means something.
        r.response_id = self.op_id + ":" + String(self.n)
        self.n += 1
        return r^

    def _interrupted(self) -> Bool:
        ref st = self.state[]
        st.lock.lock()
        var op = st.ops.get(_key(self.session, self.op_id))
        st.lock.unlock()
        return Bool(op) and op.value().interrupted

    def _arrow(
        mut self, batch: List[Column], offset: Int
    ) raises -> List[UInt8]:
        var one = List[List[Column]]()
        one.append(batch.copy())
        var ab = ExecutePlanResponse_ArrowBatch()
        ab.row_count = Int64(batch[0].length()) if len(batch) > 0 else 0
        ab.data = write_stream(self.scan.fields, one)
        ab.start_offset = Int64(offset)
        var r = self._base()
        r.arrow_batch = ab^
        return r.encode()

    def next_message(mut self) raises -> Optional[List[UInt8]]:
        """The next response to send, encoded; None at the end.

        One `ArrowBatch` per record batch: PySpark checks each batch's
        `row_count` against the rows of the stream inside it.
        """
        while True:
            if self.phase == 0:
                self.phase = 1
                var first = self._base()
                first.schema = spark_schema(self.scan.fields)
                if self.n - 1 > self.skip:
                    return first.encode()
                continue
            if self.phase == 1:
                if self._interrupted():
                    self.phase = 3
                    if self.reattachable:
                        # Ended without ResultComplete: the client
                        # reattaches and is told OPERATION_CANCELED.
                        return None
                    raise _canceled(self.op_id)
                var limit = self.scan.row_limit()
                if limit >= 0 and self.sent >= limit and self.sent > 0:
                    self.phase = 2
                    continue
                var got: Optional[List[Column]] = None
                if len(self.pending) > 0:
                    got = self.pending.pop(0)
                elif limit != 0:
                    got = self.reader.next_batch()
                    if got:
                        self._split(got.value())
                        got = self.pending.pop(0)
                if not got:
                    self.phase = 2
                    if self.sent == 0:
                        # An empty result is still one (empty) batch, as
                        # Spark sends it: the client builds its table from
                        # a stream either way.
                        var empty = List[Column]()
                        for f in self.scan.fields:
                            empty.append(empty_column(f))
                        if self.n > self.skip:
                            return self._arrow(empty, 0)
                        self.n += 1
                    continue
                var batch = got.take()
                var rows = batch[0].length() if len(batch) > 0 else 0
                if limit >= 0 and self.sent + rows > limit:
                    rows = limit - self.sent
                    var cut = List[Column]()
                    for c in batch:
                        cut.append(head(c, rows))
                    batch = cut^
                if rows == 0:
                    continue
                var offset = self.sent
                self.sent += rows
                if self.n > self.skip:
                    return self._arrow(batch, offset)
                self.n += 1  # counted, not encoded
                continue
            if self.phase == 2:
                self.phase = 3
                var done = self._base()
                done.result_complete = ExecutePlanResponse_ResultComplete()
                if self.n - 1 > self.skip:
                    return done.encode()
                if self.n - 1 < self.skip:
                    raise _cursor_not_found(
                        self.op_id + ":" + String(self.skip)
                    )
                return None
            return None


struct _ExecSource[S: Copyable & Deinitable & SparkTableSource](
    ChunkSource, Movable
):
    """An execution as flare's pull-based response body: one gRPC message
    frame per `next`, made when the connection asks for it."""

    var stream: _ExecStream[Self.S]
    var first: Optional[List[UInt8]]

    def __init__(
        out self,
        var stream: _ExecStream[Self.S],
        var first: Optional[List[UInt8]],
    ):
        self.stream = stream^
        self.first = first^

    def next(mut self, cancel: Cancel) raises -> Optional[List[UInt8]]:
        if cancel.cancelled():
            return None
        var msg: Optional[List[UInt8]]
        if self.first:
            msg = self.first.take()
            self.first = None
        else:
            try:
                msg = self.stream.next_message()
            except e:
                # The status has gone out already. Say what happened in the
                # log and let flare reset the connection: ending the stream
                # would read as a result that is complete.
                _ = spark_status_for(e)
                print(
                    "spark connect: operation",
                    self.stream.op_id,
                    "ended mid-stream:",
                    String(e).split("\x1f")[len(String(e).split("\x1f")) - 1],
                    file=stderr,
                    flush=True,
                )
                raise e^
        if not msg:
            return None
        var frame = List[UInt8]()
        encode_grpc_message(Span(msg.value()), frame, compressed=False)
        return frame^


def _drain[
    S: Copyable & Deinitable & SparkTableSource
](var stream: _ExecStream[S]) raises -> GrpcServerStreamReply:
    """Every response of an execution, buffered: the `GrpcServerStreaming`
    form. An error part way through is the call's status, nothing sent."""
    var msgs = List[List[UInt8]]()
    while True:
        var m = stream.next_message()
        if not m:
            break
        msgs.append(m.take())
    # Never gzip an Arrow batch; see FlightServer._do_get.
    return GrpcServerStreamReply.ok(msgs^, compress=False)
