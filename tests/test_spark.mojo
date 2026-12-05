"""The Spark Connect server without a socket: plans into scans, the SQL
filter grammar, and the status every refusal is answered with.

`tools/verify_spark.sh` checks the same through stock PySpark against a real
table; this reaches what PySpark will not send (a relation from a newer
Spark, bytes that are not a message) and checks the DSL each filter becomes
exactly, which an end-to-end row count would not.

    pixi run test
"""

from flare.grpc import GrpcCallContext, GrpcMetadata, GrpcStatus
from flare.grpc.proto import ProtoWriter
from std.testing import TestSuite, assert_equal, assert_false, assert_true

from flight.ipc import DT_INT64, DT_UTF8, FieldSpec
from flight.spark_connect import SparkConnectServer, SparkTableSource
from flight.spark_connect_pb import (
    SPARKCONNECTSERVICE_ANALYZEPLAN_PATH,
    SPARKCONNECTSERVICE_CONFIG_PATH,
    SPARKCONNECTSERVICE_EXECUTEPLAN_PATH,
    SPARKCONNECTSERVICE_REATTACHEXECUTE_PATH,
    SPARKCONNECTSERVICE_RELEASEEXECUTE_PATH,
    AnalyzePlanRequest,
    AnalyzePlanRequest_Schema,
    AnalyzePlanResponse,
    ConfigRequest,
    ConfigRequest_Get,
    ConfigRequest_Operation,
    ConfigResponse,
    ErrorInfo,
    ExecutePlanRequest,
    ExecutePlanResponse,
    Expression,
    Expression_ExpressionString,
    Expression_UnresolvedAttribute,
    Filter,
    Limit,
    Plan,
    Project,
    Read,
    Read_NamedTable,
    ReattachExecuteRequest,
    Relation,
    ReleaseExecuteRequest,
    ReleaseExecuteRequest_ReleaseAll,
    RpcStatus,
)
from flight.spark_plan import (
    INTERNAL_MESSAGE,
    SparkQuery,
    TableColumn,
    TableInfo,
    TableRef,
    compile_relation,
    filter_dsl,
    parse_predicate,
    spark_error,
    spark_status_for,
    unsupported,
)
from flight.writer import Column


struct ProbeTables(Copyable, Movable, SparkTableSource):
    """One table, `t`: `id` long, `name` string, and `blob` of a type the
    server cannot send. 25 rows in batches of 10."""

    def __init__(out self):
        pass

    def table(self, table: TableRef, snapshot_id: Int64) raises -> TableInfo:
        if table.name != "t":
            raise Error("/secret/warehouse: no table " + table.name)
        var cols = List[TableColumn]()
        cols.append(
            TableColumn(FieldSpec.simple("id", DT_INT64, False), True, "long")
        )
        cols.append(
            TableColumn(FieldSpec.simple("name", DT_UTF8, True), True, "string")
        )
        cols.append(
            TableColumn(
                FieldSpec.simple("blob", DT_INT64, True), False, "binary"
            )
        )
        return TableInfo("t", 7, cols^)

    def scan(
        self, info: TableInfo, columns: List[String], filter: String, limit: Int
    ) raises -> List[List[Column]]:
        var out = List[List[Column]]()
        for start in range(0, 25, 10):
            var cols = List[Column]()
            for c in columns:
                if c == "id":
                    var v = List[Int64]()
                    for i in range(start, min(start + 10, 25)):
                        v.append(Int64(i))
                    cols.append(Column.int64(v^))
                else:
                    var v = List[String]()
                    for i in range(start, min(start + 10, 25)):
                        v.append(String("n") + String(i))
                    cols.append(Column.utf8(v^))
            out.append(cols^)
        return out^


# ── building plans the way PySpark does ─────────────────────────────────────


def _read(name: String) raises -> List[UInt8]:
    var t = Read_NamedTable()
    t.unparsed_identifier = name
    var r = Read()
    r.named_table = t^
    var rel = Relation()
    rel.read_ = r^
    return rel.encode()


def _col(name: String) raises -> List[UInt8]:
    var a = Expression_UnresolvedAttribute()
    a.unparsed_identifier = name
    var e = Expression()
    e.unresolved_attribute = a^
    return e.encode()


def _project(var input: List[UInt8], names: List[String]) raises -> List[UInt8]:
    var p = Project()
    p.input = input^
    for n in names:
        p.expressions.append(_col(n))
    var rel = Relation()
    rel.project = p^
    return rel.encode()


def _where(var input: List[UInt8], sql: String) raises -> List[UInt8]:
    var s = Expression_ExpressionString()
    s.expression = sql
    var e = Expression()
    e.expression_string = s^
    var f = Filter()
    f.input = input^
    f.condition = e.encode()
    var rel = Relation()
    rel.filter = f^
    return rel.encode()


def _limit(var input: List[UInt8], n: Int) raises -> List[UInt8]:
    var l = Limit()
    l.input = input^
    l.limit = Int64(n)
    var rel = Relation()
    rel.limit = l^
    return rel.encode()


def _relation_field(field: Int) raises -> List[UInt8]:
    """A relation whose only member is field `field`, empty."""
    var w = ProtoWriter()
    var empty = List[UInt8]()
    w.write_message(field, Span(empty))
    return w.take()


def _plan(var root: List[UInt8]) -> Plan:
    var p = Plan()
    p.root = root^
    return p^


def _execute(
    mut server: SparkConnectServer[ProbeTables],
    var root: List[UInt8],
    op: String = "op",
) raises -> GrpcServerStreamReplyLike:
    var req = ExecutePlanRequest()
    req.session_id = "s"
    req.operation_id = op
    req.plan = _plan(root^)
    return _call(server, SPARKCONNECTSERVICE_EXECUTEPLAN_PATH, req.encode())


@fieldwise_init
struct GrpcServerStreamReplyLike(Copyable, Movable):
    var status: GrpcStatus
    var messages: List[List[UInt8]]


def _call(
    mut server: SparkConnectServer[ProbeTables],
    path: StaticString,
    var body: List[UInt8],
) raises -> GrpcServerStreamReplyLike:
    var ctx = GrpcCallContext(String(path), 0, GrpcMetadata(), String(""))
    var reply = server.serve_server_streaming(ctx, Span(body))
    return GrpcServerStreamReplyLike(reply.status.copy(), reply.messages.copy())


def _error_class(status: GrpcStatus) raises -> String:
    """The `errorClass` the status details carry, or ""."""
    if not status.details:
        return ""
    var st = RpcStatus.decode(Span(status.details.value()))
    var info = ErrorInfo.decode(Span(st.details[0].value))
    for m in info.metadata:
        if m.key == "errorClass":
            return m.value
    return ""


# ── filters ─────────────────────────────────────────────────────────────────


def _sql(text: String) raises -> String:
    var q = SparkQuery(TableRef(False, "t"))
    q.filters.append(parse_predicate(q, text))
    var names: List[String] = ["id", "Name", "ok", "ts"]
    return filter_dsl(q, names)


def test_sql_filters() raises:
    assert_equal(_sql("id > 5"), '[">","id",5]')
    assert_equal(_sql("5 < id"), '[">","id",5]')
    assert_equal(_sql("id == -2.5e3"), '["=","id",-2.5e3]')
    assert_equal(_sql("name = 'it''s'"), '["=","Name","it\'s"]')
    assert_equal(_sql("`name` <> 'x'"), '["!=","Name","x"]')
    assert_equal(
        _sql("NOT id >= 1 AND (name IS NULL OR ts IS NOT NULL)"),
        '["and",["not",[">=","id",1]],["or",["is-null","Name"],["not-null","ts"]]]',
    )
    assert_equal(_sql("ok"), '["=","ok",true]')
    assert_equal(_sql("ok = FALSE or true"), '["or",["=","ok",false],["true"]]')
    assert_equal(_sql("id < .5"), '["<","id",0.5]')


def _refused(text: String, needle: String) raises:
    try:
        _ = _sql(text)
    except e:
        var s = spark_status_for(e)
        assert_true(needle in s.message, s.message)
        return
    assert_true(False, String("no error for ") + text)


def test_sql_refusals() raises:
    _refused("id IN (1, 2)", "'IN'")
    _refused("name LIKE 'a%'", "'LIKE'")
    _refused("id + 1 > 2", "'+'")
    _refused("upper(name) = 'A'", "'upper'")
    _refused("id = NULL", "NULL")
    _refused("id > ts", "two columns")
    _refused("(id > 1", "unclosed")
    _refused("name = 'x", "unterminated")
    _refused("id >", "ends where a value belongs")
    _refused("nope > 1", "UNRESOLVED_COLUMN")


# ── plans ───────────────────────────────────────────────────────────────────


def test_compile_plan() raises:
    var names: List[String] = ["id", "name"]
    var rel = _limit(_where(_project(_read("t"), names), "id > 5"), 10)
    var q = compile_relation(Span(rel))
    assert_equal(q.table.name, "t")
    assert_equal(len(q.projections), 1)
    assert_equal(q.limit, 10)
    var lim = compile_relation(Span(_limit(_limit(_read("t"), 10), 3)))
    assert_equal(lim.limit, 3)


def _compile_refused(var rel: List[UInt8], needle: String) raises:
    try:
        _ = compile_relation(Span(rel))
    except e:
        var s = spark_status_for(e)
        assert_true(needle in s.message, s.message)
        return
    assert_true(False, String("no error for ") + needle)


def test_unsupported_relations_are_named() raises:
    _compile_refused(_relation_field(5), "Join")
    _compile_refused(_relation_field(9), "Aggregate")
    _compile_refused(_relation_field(10), "SQL")
    # A relation from a Spark newer than the proto: named by number, not a crash.
    _compile_refused(_relation_field(4000), "field 4000")
    _compile_refused(_where(_limit(_read("t"), 3), "id > 1"), "after a limit")


def test_malformed_relation_is_invalid_argument() raises:
    var garbage: List[UInt8] = [0x12, 0x05, 0x01]
    try:
        _ = compile_relation(Span(garbage))
        assert_true(False, "no error")
    except e:
        assert_equal(spark_status_for(e).code, GrpcStatus.INVALID_ARGUMENT)


def test_status_details() raises:
    var s = spark_status_for(unsupported("x"))
    assert_equal(s.code, GrpcStatus.UNIMPLEMENTED)
    assert_true(Bool(s.details))
    var st = RpcStatus.decode(Span(s.details.value()))
    assert_equal(
        st.details[0].type_url, "type.googleapis.com/google.rpc.ErrorInfo"
    )
    var info = ErrorInfo.decode(Span(st.details[0].value))
    assert_equal(info.reason, "org.apache.spark.sql.AnalysisException")
    assert_equal(info.metadata[0].key, "classes")
    # A tag naming OK is the raiser's bug, and a plain raise a server fault.
    assert_equal(
        spark_status_for(spark_error(0, "c", "", "", "m")).code,
        GrpcStatus.INTERNAL,
    )
    var plain = spark_status_for(Error("/secret: boom"))
    assert_equal(plain.code, GrpcStatus.INTERNAL)
    assert_equal(plain.message, String(INTERNAL_MESSAGE))


# ── the server ──────────────────────────────────────────────────────────────


def test_execute_plan_responses() raises:
    var server = SparkConnectServer(ProbeTables())
    var names: List[String] = ["name", "id"]
    var r = _execute(server, _limit(_project(_read("t"), names), 15))
    assert_equal(r.status.code, GrpcStatus.OK)
    # schema, two batches (10 + the 5 the limit leaves), complete
    assert_equal(len(r.messages), 4)
    var first = ExecutePlanResponse.decode(Span(r.messages[0]))
    assert_equal(first.session_id, "s")
    assert_equal(first.operation_id, "op")
    assert_true(Bool(first.schema))
    var b1 = ExecutePlanResponse.decode(Span(r.messages[1]))
    var b2 = ExecutePlanResponse.decode(Span(r.messages[2]))
    assert_equal(b1.arrow_batch.value().row_count, 10)
    assert_equal(b2.arrow_batch.value().row_count, 5)
    assert_equal(b2.arrow_batch.value().start_offset, 10)
    var last = ExecutePlanResponse.decode(Span(r.messages[3]))
    assert_true(Bool(last.result_complete))
    assert_equal(last.response_id, "op:3")


def test_reattach_resumes_and_release_forgets() raises:
    var server = SparkConnectServer(ProbeTables())
    var ids: List[String] = ["id"]
    var full = _execute(server, _project(_read("t"), ids), "op2")
    assert_equal(len(full.messages), 5)
    var req = ReattachExecuteRequest()
    req.session_id = "s"
    req.operation_id = "op2"
    req.last_response_id = "op2:1"
    var again = _call(
        server, SPARKCONNECTSERVICE_REATTACHEXECUTE_PATH, req.encode()
    )
    assert_equal(again.status.code, GrpcStatus.OK)
    assert_equal(len(again.messages), len(full.messages) - 2)
    for i in range(len(again.messages)):
        assert_true(again.messages[i] == full.messages[i + 2])

    var rel = ReleaseExecuteRequest()
    rel.session_id = "s"
    rel.operation_id = "op2"
    rel.release_all = ReleaseExecuteRequest_ReleaseAll()
    assert_equal(
        _call(
            server, SPARKCONNECTSERVICE_RELEASEEXECUTE_PATH, rel.encode()
        ).status.code,
        GrpcStatus.OK,
    )
    var gone = _call(
        server, SPARKCONNECTSERVICE_REATTACHEXECUTE_PATH, req.encode()
    )
    assert_true("INVALID_HANDLE.OPERATION_NOT_FOUND" in gone.status.message)


def test_execute_refusals() raises:
    var server = SparkConnectServer(ProbeTables())
    var blob: List[String] = ["blob"]
    var r = _execute(server, _project(_read("t"), blob))
    assert_equal(r.status.code, GrpcStatus.UNIMPLEMENTED)
    assert_true("`blob` of type binary" in r.status.message)
    # The source's own failure stays on the server.
    r = _execute(server, _read("other"))
    assert_equal(r.status.code, GrpcStatus.INTERNAL)
    assert_false("secret" in r.status.message)
    # No session: the client's fault.
    var req = ExecutePlanRequest()
    req.plan = _plan(_read("t"))
    r = _call(server, SPARKCONNECTSERVICE_EXECUTEPLAN_PATH, req.encode())
    assert_equal(r.status.code, GrpcStatus.INVALID_ARGUMENT)
    # Bytes that are not a message.
    var garbage: List[UInt8] = [0x0A, 0x05, 0x01]
    r = _call(server, SPARKCONNECTSERVICE_EXECUTEPLAN_PATH, garbage^)
    assert_equal(r.status.code, GrpcStatus.INVALID_ARGUMENT)
    # A server-side session the client saw before a restart.
    req.session_id = "s"
    req.client_observed_server_side_session_id = "an-earlier-server"
    r = _call(server, SPARKCONNECTSERVICE_EXECUTEPLAN_PATH, req.encode())
    assert_equal(_error_class(r.status), "INVALID_HANDLE.SESSION_CHANGED")


def _analyze_schema(
    mut server: SparkConnectServer[ProbeTables], var root: List[UInt8]
) raises -> GrpcServerStreamReplyLike:
    var a = AnalyzePlanRequest()
    a.session_id = "s"
    var s = AnalyzePlanRequest_Schema()
    s.plan = _plan(root^)
    a.schema = s^
    return _call(server, SPARKCONNECTSERVICE_ANALYZEPLAN_PATH, a.encode())


def test_analyze_schema() raises:
    var server = SparkConnectServer(ProbeTables())
    var names: List[String] = ["ID", "name"]
    var r = _analyze_schema(server, _project(_read("t"), names))
    assert_equal(r.status.code, GrpcStatus.OK)
    var resp = AnalyzePlanResponse.decode(Span(r.messages[0]))
    ref st = resp.schema.value().schema.value().struct_.value()
    assert_equal(len(st.fields), 2)
    # Resolved case-insensitively, reported as the table spells it.
    assert_equal(st.fields[0].name, "id")
    assert_false(st.fields[0].nullable)
    # Every column includes `blob`, which cannot be sent: refused by name.
    r = _analyze_schema(server, _read("t"))
    assert_equal(r.status.code, GrpcStatus.UNIMPLEMENTED)
    assert_true("`blob`" in r.status.message)


def test_analyze_refuses_unknown_kind() raises:
    var server = SparkConnectServer(ProbeTables())
    var w = ProtoWriter()
    w.write_string(1, "s")
    var empty = List[UInt8]()
    w.write_message(11, Span(empty))  # ddl_parse
    var r = _call(server, SPARKCONNECTSERVICE_ANALYZEPLAN_PATH, w.take())
    assert_equal(r.status.code, GrpcStatus.UNIMPLEMENTED)
    assert_true("AnalyzePlan.ddl_parse" in r.status.message)


def test_config_get() raises:
    var server = SparkConnectServer(ProbeTables())
    var g = ConfigRequest_Get()
    g.keys.append("spark.sql.session.timeZone")
    var op = ConfigRequest_Operation()
    op.get = g^
    var req = ConfigRequest()
    req.session_id = "s"
    req.operation = op^
    var r = _call(server, SPARKCONNECTSERVICE_CONFIG_PATH, req.encode())
    assert_equal(r.status.code, GrpcStatus.OK)
    var resp = ConfigResponse.decode(Span(r.messages[0]))
    assert_equal(resp.pairs[0].value, "UTC")
    var g2 = ConfigRequest_Get()
    g2.keys.append("no.such.key")
    var op2 = ConfigRequest_Operation()
    op2.get = g2^
    req.operation = op2^
    r = _call(server, SPARKCONNECTSERVICE_CONFIG_PATH, req.encode())
    assert_equal(_error_class(r.status), "SQL_CONF_NOT_FOUND")


def test_unserved_rpc() raises:
    var server = SparkConnectServer(ProbeTables())
    var r = _call(
        server,
        "/spark.connect.SparkConnectService/AddArtifacts",
        List[UInt8](),
    )
    assert_equal(r.status.code, GrpcStatus.UNIMPLEMENTED)


def main() raises:
    TestSuite.discover_tests[__functions_in_module()]().run()
