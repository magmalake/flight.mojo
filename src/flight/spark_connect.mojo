"""A Spark Connect server over flare's gRPC.

Spark Connect is how PySpark talks to a remote engine: plans as protobuf over
gRPC, results as Arrow IPC streams. `SparkConnectServer` answers it for a
`SparkTableSource`, so `SparkSession.builder.remote("sc://host:15002")` reads
a table with no client code. What a plan may contain, and how it becomes a
scan, is `spark_plan`'s business; this module is the protocol.

## The RPCs

| RPC | answer |
|---|---|
| `ExecutePlan` | the result schema, one `ArrowBatch` per batch (each a whole IPC stream of one record batch), then `ResultComplete` |
| `ReattachExecute` | the same responses again, after `last_response_id` |
| `AnalyzePlan` | `schema`, `explain`, `tree_string`, `is_local`, `is_streaming`, `spark_version` |
| `Config` | every operation, over a table of Spark defaults plus what the session set |
| `ReleaseExecute`, `ReleaseSession`, `Interrupt` | forget the operation, the session, or the matching operations |

Any other path is UNIMPLEMENTED.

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

from flare.grpc import (
    GrpcCallContext,
    GrpcServerStreamReply,
    GrpcServerStreaming,
    GrpcStatus,
)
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
from .writer import Column, write_stream

comptime SPARK_VERSION: StaticString = "4.3.0"
"""What `spark.version` reports: the Spark release whose protocol
`proto/spark_connect.proto` was trimmed from."""

comptime MAX_OPERATIONS = 64
"""Operations kept for `ReattachExecute` before the oldest is forgotten."""


trait SparkTableSource(Copyable, Movable):
    """What a Spark Connect server needs from whatever holds the tables.

    **A raise is a server fault unless it says otherwise.** A table that is
    not there is `analysis_error("TABLE_OR_VIEW_NOT_FOUND", ...)`; something
    the source cannot read is `unsupported(...)`. Anything else is answered
    INTERNAL, its text kept in the server's log.
    """

    def table(self, table: TableRef, snapshot_id: Int64) raises -> TableInfo:
        """Find `table` and pin the snapshot every read of the plan uses:
        the current one when `snapshot_id` is -1, else that one (a
        reattach reads what the first execution read)."""
        ...

    def scan(
        self,
        info: TableInfo,
        columns: List[String],
        filter: String,
        limit: Int,
    ) raises -> List[List[Column]]:
        """The rows: `columns` in that order, `filter` in iceberg.mojo's
        DSL already applied, at most `limit` rows when it is not -1."""
        ...


@fieldwise_init
struct _Operation(Copyable, Movable):
    var root: List[UInt8]
    """The plan's relation, as the client sent it."""
    var snapshot_id: Int64
    var tags: List[String]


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
    Copyable, GrpcServerStreaming, Movable
):
    """Serves the tables of one `SparkTableSource` over Spark Connect.

    Mount it the way a `FlightServer` is mounted, wrapped in flare's
    `GrpcStreamingService`: a unary gRPC call and a server-streaming one
    are the same frames on the wire, so one streaming handler answers every
    RPC.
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

    def serve_server_streaming(
        mut self,
        ctx: GrpcCallContext,
        request_bytes: Span[UInt8, _],
    ) raises -> GrpcServerStreamReply:
        var path = ctx.path
        try:
            if path == String(SPARKCONNECTSERVICE_EXECUTEPLAN_PATH):
                return self._execute_plan(request_bytes)
            elif path == String(SPARKCONNECTSERVICE_REATTACHEXECUTE_PATH):
                return self._reattach(request_bytes)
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

    def _execute_plan(
        mut self, data: Span[UInt8, _]
    ) raises -> GrpcServerStreamReply:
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
        var scanned = self._scan(root, -1)
        var msgs = self._responses(req.session_id, op_id, scanned[0], "")
        self._remember(
            req.session_id,
            op_id,
            _Operation(root^, scanned[0].info.snapshot_id, req.tags.copy()),
        )
        # Never gzip an Arrow batch; see FlightServer._do_get.
        return GrpcServerStreamReply.ok(msgs^, compress=False)

    def _reattach(
        mut self, data: Span[UInt8, _]
    ) raises -> GrpcServerStreamReply:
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
        var scanned = self._scan(op.root, op.snapshot_id)
        var msgs = self._responses(
            req.session_id, req.operation_id, scanned[0], req.last_response_id
        )
        return GrpcServerStreamReply.ok(msgs^, compress=False)

    def _base(
        self, session: String, op_id: String, n: Int
    ) -> ExecutePlanResponse:
        var r = ExecutePlanResponse()
        r.session_id = session
        r.server_side_session_id = self.server_session_id
        r.operation_id = op_id
        # Deterministic, so a reattach that runs the plan again hands out
        # the same ids and the client's cursor still means something.
        r.response_id = op_id + ":" + String(n)
        return r^

    def _responses(
        self,
        session: String,
        op_id: String,
        scan: ResolvedScan,
        after: String,
    ) raises -> List[List[UInt8]]:
        """Schema, batches, `ResultComplete`; those after `after` if given.

        One record batch per `ArrowBatch`: PySpark checks each batch's
        `row_count` against the rows of the stream inside it.
        """
        var batches = self.source.scan(
            scan.info, scan.columns, scan.filter, scan.limit
        )
        var out = List[ExecutePlanResponse]()
        var first = self._base(session, op_id, 0)
        first.schema = spark_schema(scan.fields)
        out.append(first^)

        var sent = 0
        for i in range(len(batches)):
            var rows = batches[i][0].length() if len(batches[i]) > 0 else 0
            if scan.limit >= 0 and sent + rows > scan.limit:
                rows = scan.limit - sent
                if rows <= 0:
                    break
                batches[i] = _head(batches[i], rows)
            if rows == 0:
                continue
            out.append(
                self._arrow(session, op_id, len(out), scan, batches[i], sent)
            )
            sent += rows
        if sent == 0:
            # An empty result is still one (empty) batch, as Spark sends it:
            # the client builds its table from a stream either way.
            var empty = List[Column]()
            for f in scan.fields:
                empty.append(Column(f.dtype))
            out.append(self._arrow(session, op_id, len(out), scan, empty, 0))

        var done = self._base(session, op_id, len(out))
        done.result_complete = ExecutePlanResponse_ResultComplete()
        out.append(done^)

        var start = 0
        if after.byte_length() > 0:
            start = -1
            for i in range(len(out)):
                if out[i].response_id == after:
                    start = i + 1
                    break
            if start < 0:
                raise spark_error(
                    GrpcStatus.FAILED_PRECONDITION,
                    "org.apache.spark.SparkSQLException",
                    "",
                    "INVALID_CURSOR.POSITION_NOT_FOUND",
                    String("[INVALID_CURSOR.POSITION_NOT_FOUND] The cursor")
                    + " position id "
                    + after
                    + " is not found.",
                )
        var msgs = List[List[UInt8]]()
        for i in range(start, len(out)):
            msgs.append(out[i].encode())
        return msgs^

    def _arrow(
        self,
        session: String,
        op_id: String,
        n: Int,
        scan: ResolvedScan,
        batch: List[Column],
        offset: Int,
    ) raises -> ExecutePlanResponse:
        var one = List[List[Column]]()
        one.append(batch.copy())
        var ab = ExecutePlanResponse_ArrowBatch()
        ab.row_count = Int64(batch[0].length()) if len(batch) > 0 else 0
        ab.data = write_stream(scan.fields, one)
        ab.start_offset = Int64(offset)
        var r = self._base(session, op_id, n)
        r.arrow_batch = ab^
        return r^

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
        """Forget the matching operations and name them.

        A plan runs to completion inside one request, so there is never a
        scan in flight to stop from another; what an interrupt can do is end
        the operations a client could still reattach to.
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
            _ = self._forget(k)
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


def _head(cols: List[Column], n: Int) raises -> List[Column]:
    """The first `n` rows of a batch."""
    var out = List[Column]()
    for c in cols:
        var h = Column(c.dtype)
        for i in range(min(n, len(c.valid))):
            h.valid.append(c.valid[i])
        for i in range(min(n, len(c.i64))):
            h.i64.append(c.i64[i])
        for i in range(min(n, len(c.f64))):
            h.f64.append(c.f64[i])
        for i in range(min(n, len(c.b))):
            h.b.append(c.b[i])
        for i in range(min(n, len(c.s))):
            h.s.append(c.s[i])
        out.append(h^)
    return out^
