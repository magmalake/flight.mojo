"""Spark Connect plans, read into a scan: a table, a projection, a filter and
a limit.

This is the half of the Spark Connect server that knows nothing about
sockets. It turns the protobuf `Relation` tree PySpark sends into a
`SparkQuery`, resolves that against a table's columns into a `ResolvedScan`,
and renders the filter in iceberg.mojo's JSON filter DSL
(`["and",[">","id",2],["=","region","eu"]]`), the one `TableScan.filter`
reads. It has no dependency on iceberg.mojo: the DSL is a string, and the
table is whatever a `SparkTableSource` says it is.

## What a plan may contain

| relation | read as |
|---|---|
| `Read` of a named table or a path | the table to scan |
| `Project` of plain columns (or `*`) | the columns to read, in order |
| `Filter` | ANDed into the scan's filter |
| `Limit` | the scan's row limit (the smallest, if nested) |

A filter is a comparison of a column with a literal (`=`, `==`, `!=`, `<>`,
`<`, `<=`, `>`, `>=`, either way round), `AND`, `OR`, `NOT`, `IS NULL` and
`IS NOT NULL`. It arrives either as functions (`col("a") > 5`) or as SQL text
(`.where("a > 5")`, an `ExpressionString`); the SQL form is parsed here by
`parse_predicate` for that same grammar.

Everything else is refused with `unsupported(...)`, which names the relation,
expression, function or literal by its Spark name: PySpark raises it as an
exception rather than waiting on an answer that will not come.

A `Filter` above a `Limit` is refused too. It means "limit, then filter",
and a scan applies its filter first, so pushing it down would return
different rows.
"""

from std.collections.span import Span
from std.math import isinf, isnan
from std.sys import stderr

from flare.grpc import GrpcStatus
from flare.grpc.proto import ProtoReader

from .ipc import (
    DT_BOOL,
    DT_FLOAT64,
    DT_INT64,
    DT_TIMESTAMP,
    DT_UTF8,
    TU_MICRO,
    FieldSpec,
)
from .spark_connect_pb import (
    DataType,
    DataType_Boolean,
    DataType_Double,
    DataType_Long,
    DataType_String,
    DataType_Struct,
    DataType_StructField,
    DataType_Timestamp,
    DataType_TimestampNTZ,
    ErrorInfo,
    Expression,
    Expression_Literal,
    MapEntry,
    Plan,
    Relation,
    RpcAny,
    RpcStatus,
)


# ── errors ──────────────────────────────────────────────────────────────────

comptime ANALYSIS_EXCEPTION: StaticString = (
    "org.apache.spark.sql.AnalysisException"
)
comptime SPARK_EXCEPTION: StaticString = "org.apache.spark.SparkException"
comptime SQL_STATE_UNSUPPORTED: StaticString = "0A000"

comptime _SPARK_TAG: StaticString = "spark-status:"
comptime _SEP: StaticString = "\x1f"
"""Between the parts of a tagged error. A unit separator, so no message,
class name or SQL state can contain it."""


def spark_error(
    code: Int,
    java_class: String,
    sql_state: String,
    error_class: String,
    message: String,
) -> Error:
    """An error the server answers with gRPC status `code` and a Spark
    `ErrorInfo` naming `java_class`, so PySpark raises the matching
    exception (`AnalysisException` for the analysis class) with `message`.

    `error_class` and `sql_state` may be empty. `message` goes to the client
    verbatim: name what was wrong with the request, nothing about the
    server's files.
    """
    return Error(
        String(_SPARK_TAG)
        + String(code)
        + _SEP
        + java_class
        + _SEP
        + sql_state
        + _SEP
        + error_class
        + _SEP
        + message
    )


def unsupported(what: String) -> Error:
    """A plan uses something this server does not implement: UNIMPLEMENTED,
    raised by PySpark as an `AnalysisException` naming `what`."""
    return spark_error(
        GrpcStatus.UNIMPLEMENTED,
        ANALYSIS_EXCEPTION,
        SQL_STATE_UNSUPPORTED,
        "",
        String("[UNSUPPORTED_FEATURE] flight.mojo's Spark Connect server does")
        + String(" not support ")
        + what,
    )


def analysis_error(error_class: String, message: String) -> Error:
    """The plan is well formed and names something that is not there."""
    return spark_error(
        GrpcStatus.INVALID_ARGUMENT,
        ANALYSIS_EXCEPTION,
        "42000",
        error_class,
        String("[") + error_class + String("] ") + message,
    )


def invalid_request(message: String) -> Error:
    """The request cannot be read at all: INVALID_ARGUMENT."""
    return spark_error(
        GrpcStatus.INVALID_ARGUMENT, SPARK_EXCEPTION, "", "", message
    )


comptime INTERNAL_MESSAGE: StaticString = (
    "spark connect: the server failed; the cause is in its log"
)


def spark_status_for(e: Error) -> GrpcStatus:
    """The gRPC status for a raise, with the `grpc-status-details-bin`
    PySpark reads.

    A `spark_error` keeps its code and message and carries a
    `google.rpc.ErrorInfo` whose metadata names the Java exception class and
    the SQL state; that is what `pyspark.errors` maps to a Python exception.
    Anything else is a server fault: INTERNAL with a fixed message, the text
    written to stderr, because it can hold paths and whatever the exception
    carried.
    """
    var text = String(e)
    var tag = String(_SPARK_TAG)
    if text.startswith(tag):
        var parts = String(text[byte = tag.byte_length() :]).split(_SEP)
        if len(parts) >= 5:
            try:
                var code = atol(parts[0])
                if code <= GrpcStatus.OK or code > GrpcStatus.UNAUTHENTICATED:
                    raise Error("not a failure code")
                var message = String(parts[4])
                for k in range(5, len(parts)):
                    message += _SEP + parts[k]
                return _with_details(
                    code,
                    String(parts[1]),
                    String(parts[2]),
                    String(parts[3]),
                    message,
                )
            except:
                pass
    print(
        "spark connect: request failed:",
        text.replace(_SEP, " | "),
        file=stderr,
        flush=True,
    )
    return GrpcStatus.err(GrpcStatus.INTERNAL, String(INTERNAL_MESSAGE))


def _json_quote(s: String) -> String:
    """`s` as a JSON string literal."""
    var out = String('"')
    for cp in s.codepoint_slices():
        if cp == '"':
            out += '\\"'
        elif cp == "\\":
            out += "\\\\"
        elif cp == "\n":
            out += "\\n"
        elif cp == "\r":
            out += "\\r"
        elif cp == "\t":
            out += "\\t"
        elif cp.byte_length() == 1 and cp.as_bytes()[0] < 0x20:
            var b = Int(cp.as_bytes()[0])
            comptime HEX = "0123456789abcdef"
            out += "\\u00"
            out += String(HEX[byte=b // 16])
            out += String(HEX[byte=b % 16])
        else:
            out += cp
    return out + '"'


def _entry(key: String, value: String) -> MapEntry:
    var m = MapEntry()
    m.key = key
    m.value = value
    return m^


def _with_details(
    code: Int,
    java_class: String,
    sql_state: String,
    error_class: String,
    message: String,
) raises -> GrpcStatus:
    var info = ErrorInfo()
    info.reason = java_class
    info.domain = "org.apache.spark"
    info.metadata.append(
        _entry("classes", String("[") + _json_quote(java_class) + "]")
    )
    if sql_state.byte_length() > 0:
        info.metadata.append(_entry("sqlState", sql_state))
    if error_class.byte_length() > 0:
        info.metadata.append(_entry("errorClass", error_class))
        info.metadata.append(_entry("messageParameters", "{}"))
    var detail = RpcAny()
    detail.type_url = "type.googleapis.com/google.rpc.ErrorInfo"
    detail.value = info.encode()
    var st = RpcStatus()
    st.code = Int64(code)
    st.message = message
    st.details.append(detail^)
    return GrpcStatus.err(code, message).with_details(st.encode())


# ── the wire ────────────────────────────────────────────────────────────────


def oneof_case(data: Span[UInt8, _], skip: List[Int]) raises -> Int:
    """The field number of the oneof member set in `data`, or 0.

    Every field of the message that is not in `skip` is taken as a member.
    The last one wins, as protobuf says. This reads the wire rather than a
    decoded struct because a decoded proto3 scalar has lost its presence (a
    `false` literal and an absent one decode alike) and a member this file
    does not declare is not in the struct at all.
    """
    var r = ProtoReader(data)
    var found = 0
    while r.has_more():
        var tw = r.read_tag()
        r.skip(tw[1])
        if not (tw[0] in skip):
            found = tw[0]
    return found


def field_name(n: Int, table: StaticString) -> String:
    """The name `table` ("2 Read|3 Project|...") gives field `n`."""
    for item in table.split("|"):
        var sp = item.find(" ").or_else(-1)
        if sp > 0:
            try:
                if atol(item[byte=:sp]) == n:
                    return String(item[byte = sp + 1 :])
            except:
                pass
    return String("field ") + String(n)


# Spark 4.3.0's oneof members, by field number, for naming what is refused.
comptime RELATION_NAMES: StaticString = (
    "2 Read|3 Project|4 Filter|5 Join|6 SetOperation|7 Sort|8 Limit|"
    "9 Aggregate|10 SQL|11 LocalRelation|12 Sample|13 Offset|14 Deduplicate|"
    "15 Range|16 SubqueryAlias|17 Repartition|18 ToDF|19 WithColumnsRenamed|"
    "20 ShowString|21 Drop|22 Tail|23 WithColumns|24 Hint|25 Unpivot|"
    "26 ToSchema|27 RepartitionByExpression|28 MapPartitions|"
    "29 CollectMetrics|30 Parse|31 GroupMap|32 CoGroupMap|33 WithWatermark|"
    "34 ApplyInPandasWithState|35 HtmlString|36 CachedLocalRelation|"
    "37 CachedRemoteRelation|38 CommonInlineUserDefinedTableFunction|"
    "39 AsOfJoin|40 CommonInlineUserDefinedDataSource|41 WithRelations|"
    "42 Transpose|43 UnresolvedTableValuedFunction|44 LateralJoin|"
    "45 ChunkedCachedLocalRelation|46 RelationChanges|47 NearestByJoin|"
    "48 Zip|90 NAFill|91 NADrop|92 NAReplace|100 StatSummary|"
    "101 StatCrosstab|102 StatDescribe|103 StatCov|104 StatCorr|"
    "105 StatApproxQuantile|106 StatFreqItems|107 StatSampleBy|200 Catalog|"
    "300 MlRelation|998 extension|999 Unknown"
)
comptime EXPRESSION_NAMES: StaticString = (
    "1 Literal|2 UnresolvedAttribute|3 UnresolvedFunction|4 ExpressionString|"
    "5 UnresolvedStar|6 Alias|7 Cast|8 UnresolvedRegex|9 SortOrder|"
    "10 LambdaFunction|11 Window|12 UnresolvedExtractValue|13 UpdateFields|"
    "14 UnresolvedNamedLambdaVariable|15 CommonInlineUserDefinedFunction|"
    "16 CallFunction|17 NamedArgumentExpression|19 MergeAction|"
    "20 TypedAggregateExpression|21 SubqueryExpression|"
    "22 DirectShufflePartitionID|999 extension"
)
comptime LITERAL_NAMES: StaticString = (
    "1 null|2 binary|3 boolean|4 byte|5 short|6 integer|7 long|10 float|"
    "11 double|12 decimal|13 string|16 date|17 timestamp|18 timestamp_ntz|"
    "19 calendar_interval|20 year_month_interval|21 day_time_interval|"
    "22 array|23 map|24 struct|25 specialized_array|26 time|"
    "29 timestamp_ntz_nanos|30 timestamp_ltz_nanos"
)
comptime COMMAND_NAMES: StaticString = (
    "1 register_function|2 write_operation|3 create_dataframe_view|"
    "4 write_operation_v2|5 sql_command|6 write_stream_operation_start|"
    "7 streaming_query_command|8 get_resources_command|"
    "9 streaming_query_manager_command|10 register_table_function|"
    "11 streaming_query_listener_bus_command|12 register_data_source|"
    "13 create_resource_profile_command|14 checkpoint_command|"
    "15 remove_cached_remote_relation_command|16 merge_into_table_command|"
    "17 ml_command|18 execute_external_command|19 pipeline_command|"
    "999 extension"
)
comptime ANALYZE_NAMES: StaticString = (
    "4 schema|5 explain|6 tree_string|7 is_local|8 is_streaming|"
    "9 input_files|10 spark_version|11 ddl_parse|12 same_semantics|"
    "13 semantic_hash|14 persist|15 unpersist|16 get_storage_level|"
    "18 json_to_ddl"
)


def plan_root(plan: Plan) raises -> List[UInt8]:
    """The relation a plan reads, or `unsupported` naming the command.

    `spark.sql(...)` arrives here as the `sql_command` command, writes as
    `write_operation`, and so on.
    """
    if len(plan.command) > 0:
        var k = oneof_case(Span(plan.command), List[Int]())
        var name = field_name(k, COMMAND_NAMES)
        if k == 5:
            name += " (spark.sql: SQL text needs a query engine)"
        raise unsupported(String("the command ") + name)
    if len(plan.compressed_operation) > 0:
        raise unsupported("compressed plans")
    if len(plan.root) == 0:
        raise invalid_request("spark connect: the plan has no relation")
    return plan.root.copy()


# ── a query ─────────────────────────────────────────────────────────────────


@fieldwise_init
struct TableRef(Copyable, ImplicitlyCopyable, Movable, Writable):
    """What a `Read` names: a table identifier or a path."""

    var is_path: Bool
    var name: String

    def write_to(self, mut writer: Some[Writer]):
        if self.is_path:
            writer.write("path '", self.name, "'")
        else:
            writer.write("table ", self.name)


comptime P_TRUE = 0
comptime P_FALSE = 1
comptime P_AND = 2
comptime P_OR = 3
comptime P_NOT = 4
comptime P_IS_NULL = 5
comptime P_NOT_NULL = 6
comptime P_CMP = 7


@fieldwise_init
struct PredNode(Copyable, Movable):
    """One node of a filter. `op` is a `P_*`; a comparison keeps its DSL
    operator in `cmp`, the column as the client spelled it, and the literal
    as JSON text. `left`/`right` index the query's `nodes`."""

    var op: Int
    var cmp: String
    var column: String
    var literal: String
    var left: Int
    var right: Int


struct SparkQuery(Copyable, Movable):
    """A plan read into scan form, before the table is looked at."""

    var table: TableRef
    var projections: List[List[String]]
    """Each `Project`, innermost first, as the names the client wrote."""
    var nodes: List[PredNode]
    var filters: List[Int]
    """Roots in `nodes`, ANDed."""
    var limit: Int
    """-1 for no limit."""

    def __init__(out self, table: TableRef):
        self.table = table
        self.projections = List[List[String]]()
        self.nodes = List[PredNode]()
        self.filters = List[Int]()
        self.limit = -1

    def add(mut self, var node: PredNode) -> Int:
        self.nodes.append(node^)
        return len(self.nodes) - 1

    def leaf(mut self, op: Int, column: String) -> Int:
        return self.add(PredNode(op, "", column, "", -1, -1))

    def constant(mut self, value: Bool) -> Int:
        return self.add(
            PredNode(P_TRUE if value else P_FALSE, "", "", "", -1, -1)
        )

    def compare(mut self, cmp: String, column: String, literal: String) -> Int:
        return self.add(PredNode(P_CMP, cmp, column, literal, -1, -1))

    def connective(mut self, op: Int, left: Int, right: Int) -> Int:
        return self.add(PredNode(op, "", "", "", left, right))


def _decode_relation(data: Span[UInt8, _]) raises -> Relation:
    try:
        return Relation.decode(data)
    except:
        raise invalid_request("spark connect: a relation is not well formed")


def _decode_expression(data: Span[UInt8, _]) raises -> Expression:
    try:
        return Expression.decode(data)
    except:
        raise invalid_request("spark connect: an expression is not well formed")


def _unquote(ident: String) -> String:
    """`a`, or a backquoted `` `a b` `` without its quotes."""
    if (
        ident.byte_length() >= 2
        and ident.startswith("`")
        and ident.endswith("`")
    ):
        return String(ident[byte = 1 : ident.byte_length() - 1]).replace(
            "``", "`"
        )
    return ident


def compile_relation(data: Span[UInt8, _]) raises -> SparkQuery:
    """Read a `Relation` tree into a `SparkQuery`, refusing what it cannot
    express."""
    var rel = _decode_relation(data)
    if rel.read_:
        ref r = rel.read_.value()
        if r.is_streaming:
            raise unsupported("streaming reads")
        if r.named_table:
            ref t = r.named_table.value()
            if len(t.options) > 0:
                raise unsupported(
                    String("read options (")
                    + t.options[0].key
                    + ") on a table read"
                )
            return SparkQuery(TableRef(False, t.unparsed_identifier))
        if r.data_source:
            ref s = r.data_source.value()
            var fmt = s.format.lower()
            if fmt.byte_length() > 0 and fmt != "iceberg":
                raise unsupported(
                    String("the '") + s.format + "' format; only Iceberg"
                )
            if s.schema.byte_length() > 0:
                raise unsupported("a user-specified schema on a read")
            if len(s.predicates) > 0:
                raise unsupported("JDBC-style read predicates")
            if len(s.options) > 0:
                raise unsupported(
                    String("read options (") + s.options[0].key + ")"
                )
            if len(s.paths) != 1:
                raise unsupported(
                    String("a read of ")
                    + String(len(s.paths))
                    + " paths; give exactly one table directory"
                )
            return SparkQuery(TableRef(True, s.paths[0]))
        raise unsupported("a Read with neither a table nor a path")

    if rel.project:
        ref p = rel.project.value()
        var q = compile_relation(Span(p.input))
        var names = List[String]()
        var star = False
        for i in range(len(p.expressions)):
            var e = _decode_expression(Span(p.expressions[i]))
            if e.unresolved_attribute:
                ref a = e.unresolved_attribute.value()
                if a.is_metadata_column:
                    raise unsupported("metadata columns")
                names.append(_unquote(a.unparsed_identifier))
            elif e.unresolved_star:
                if e.unresolved_star.value().unparsed_target.byte_length() > 0:
                    raise unsupported("a qualified star (t.*)")
                star = True
            else:
                raise unsupported(
                    _expression_kind(Span(p.expressions[i]))
                    + " in select(); only plain columns"
                )
        if star and len(names) > 0:
            raise unsupported("select() mixing * with named columns")
        if not star:
            if len(names) == 0:
                raise unsupported("select() with no columns")
            q.projections.append(names^)
        return q^

    if rel.filter:
        ref f = rel.filter.value()
        var q = compile_relation(Span(f.input))
        if q.limit >= 0:
            raise unsupported(
                "a filter applied after a limit (limit(n).where(...));"
                " filter first"
            )
        var root = _predicate(q, Span(f.condition))
        q.filters.append(root)
        return q^

    if rel.limit:
        ref l = rel.limit.value()
        var q = compile_relation(Span(l.input))
        if l.limit < 0:
            raise analysis_error(
                "INVALID_LIMIT_LIKE_EXPRESSION.IS_NEGATIVE",
                String("the limit must not be negative, got ")
                + String(l.limit),
            )
        var n = Int(l.limit)
        q.limit = n if q.limit < 0 else min(q.limit, n)
        return q^

    var k = oneof_case(data, [1])
    raise unsupported(String("the relation ") + field_name(k, RELATION_NAMES))


def _expression_kind(data: Span[UInt8, _]) raises -> String:
    """How to name an expression in an error: a function by its name, the
    rest by their kind."""
    var e = _decode_expression(data)
    if e.unresolved_function:
        return (
            String("the function '")
            + e.unresolved_function.value().function_name
            + "'"
        )
    var k = oneof_case(data, [18])
    return String("the expression ") + field_name(k, EXPRESSION_NAMES)


def _literal_json(data: Span[UInt8, _]) raises -> String:
    """A literal as the JSON the filter DSL takes."""
    var k = oneof_case(data, [100])
    var l: Expression_Literal
    try:
        l = Expression_Literal.decode(data)
    except:
        raise invalid_request("spark connect: a literal is not well formed")
    if k == 3:
        return "true" if l.boolean else "false"
    if k == 4:
        return String(l.byte)
    if k == 5:
        return String(l.short)
    if k == 6:
        return String(l.integer)
    if k == 7:
        return String(l.long)
    if k == 10 or k == 11:
        var v = Float64(l.float) if k == 10 else l.double
        if isinf(v) or isnan(v):
            raise unsupported("a NaN or infinite literal in a filter")
        return String(v)
    if k == 13:
        return _json_quote(l.string)
    if k == 1:
        raise unsupported(
            "a comparison with NULL (it is never true; use isNull() or IS NULL)"
        )
    raise unsupported(String("a ") + field_name(k, LITERAL_NAMES) + " literal")


@fieldwise_init
struct _Operand(Copyable, Movable):
    var is_column: Bool
    var text: String
    """The column name, or the literal as JSON."""


def _operand(data: Span[UInt8, _]) raises -> _Operand:
    var e = _decode_expression(data)
    if e.unresolved_attribute:
        return _Operand(
            True, _unquote(e.unresolved_attribute.value().unparsed_identifier)
        )
    if len(e.literal) > 0:
        return _Operand(False, _literal_json(Span(e.literal)))
    raise unsupported(_expression_kind(data) + " as a comparison operand")


def _flip(cmp: String) -> String:
    """`5 < a` is `a > 5`."""
    if cmp == "<":
        return ">"
    if cmp == ">":
        return "<"
    if cmp == "<=":
        return ">="
    if cmp == ">=":
        return "<="
    return cmp


def _dsl_cmp(name: String) -> String:
    """The DSL operator for a Spark comparison, or "" if it is not one."""
    if name == "==" or name == "=":
        return "="
    if name == "!=" or name == "<>":
        return "!="
    if name == "<" or name == "<=" or name == ">" or name == ">=":
        return name
    return ""


def _comparison(
    mut q: SparkQuery, cmp: String, a: _Operand, b: _Operand
) raises -> Int:
    if a.is_column and not b.is_column:
        return q.compare(cmp, a.text, b.text)
    if b.is_column and not a.is_column:
        return q.compare(_flip(cmp), b.text, a.text)
    if a.is_column:
        raise unsupported(
            "comparing two columns; compare a column with a literal"
        )
    raise unsupported("comparing two literals")


def _predicate(mut q: SparkQuery, data: Span[UInt8, _]) raises -> Int:
    """A filter condition into `q.nodes`; returns its root."""
    var e = _decode_expression(data)
    if e.expression_string:
        return parse_predicate(q, e.expression_string.value().expression)
    if len(e.literal) > 0:
        var lit = _literal_json(Span(e.literal))
        if lit == "true" or lit == "false":
            return q.constant(lit == "true")
        raise unsupported("a non-boolean literal as a filter")
    if e.unresolved_attribute:
        # A boolean column on its own: `where(col("ok"))`.
        return q.compare(
            "=",
            _unquote(e.unresolved_attribute.value().unparsed_identifier),
            "true",
        )
    if e.unresolved_function:
        ref f = e.unresolved_function.value()
        var name = f.function_name
        var n = len(f.arguments)
        if f.is_distinct or f.is_user_defined_function:
            raise unsupported(String("the function '") + name + "'")
        var lname = name.lower()
        if (lname == "and" or lname == "or") and n == 2:
            var l = _predicate(q, Span(f.arguments[0]))
            var r = _predicate(q, Span(f.arguments[1]))
            return q.connective(P_AND if lname == "and" else P_OR, l, r)
        if lname == "not" and n == 1:
            var inner = _predicate(q, Span(f.arguments[0]))
            return q.connective(P_NOT, inner, -1)
        if (lname == "isnull" or lname == "isnotnull") and n == 1:
            var a = _operand(Span(f.arguments[0]))
            if not a.is_column:
                raise unsupported("IS NULL on a literal")
            return q.leaf(
                P_IS_NULL if lname == "isnull" else P_NOT_NULL, a.text
            )
        var cmp = _dsl_cmp(name)
        if cmp.byte_length() > 0 and n == 2:
            return _comparison(
                q,
                cmp,
                _operand(Span(f.arguments[0])),
                _operand(Span(f.arguments[1])),
            )
        raise unsupported(String("the function '") + name + "' in a filter")
    raise unsupported(_expression_kind(data) + " as a filter")


# ── the SQL predicate grammar ───────────────────────────────────────────────
#
#   or   := and (OR and)*
#   and  := not (AND not)*
#   not  := NOT not | atom
#   atom := '(' or ')' | operand [IS [NOT] NULL | cmp operand]
#   operand := identifier | `quoted identifier` | number | 'string'
#            | TRUE | FALSE | NULL
#   cmp  := = | == | != | <> | < | <= | > | >=

comptime T_IDENT = 0
comptime T_NUMBER = 1
comptime T_STRING = 2
comptime T_OP = 3
comptime T_LPAREN = 4
comptime T_RPAREN = 5
comptime T_END = 6
comptime T_OTHER = 7


@fieldwise_init
struct _Token(Copyable, Movable):
    var kind: Int
    var text: String
    var quoted: Bool
    """An identifier written in backquotes, which is never a keyword."""


def _sql_unsupported(sql: String, why: String) -> Error:
    return unsupported(
        String("the filter '")
        + sql
        + "': "
        + why
        + " (supported: column-vs-literal comparisons with = == != <> < <="
        + " > >=, AND, OR, NOT, IS [NOT] NULL, parentheses)"
    )


def _is_ident_byte(b: UInt8, first: Bool) -> Bool:
    if (b >= 65 and b <= 90) or (b >= 97 and b <= 122) or b == 95:
        return True
    if b >= 0x80:  # any non-ASCII byte: part of a Unicode identifier
        return True
    if not first and ((b >= 48 and b <= 57) or b == 46):  # digits, '.'
        return True
    return False


def _tokenize(sql: String) raises -> List[_Token]:
    var b = sql.as_bytes()
    var n = len(b)
    var out = List[_Token]()
    var i = 0
    while i < n:
        var c = b[i]
        if c == 32 or c == 9 or c == 10 or c == 13:
            i += 1
            continue
        if c == 40:
            out.append(_Token(T_LPAREN, "(", False))
            i += 1
            continue
        if c == 41:
            out.append(_Token(T_RPAREN, ")", False))
            i += 1
            continue
        # A sign belongs to a number only where an operand can start.
        var operand_pos = len(out) == 0 or (
            out[len(out) - 1].kind == T_OP or out[len(out) - 1].kind == T_LPAREN
        )
        if (
            (c >= 48 and c <= 57)
            or (
                c == 45
                and operand_pos
                and i + 1 < n
                and b[i + 1] >= 48
                and b[i + 1] <= 57
            )
            or (c == 46 and i + 1 < n and b[i + 1] >= 48 and b[i + 1] <= 57)
        ):
            var j = i + 1
            while j < n and (
                (b[j] >= 48 and b[j] <= 57)
                or b[j] == 46
                or b[j] == 101
                or b[j] == 69
                or (
                    (b[j] == 43 or b[j] == 45)
                    and (b[j - 1] == 101 or b[j - 1] == 69)
                )
            ):
                j += 1
            out.append(_Token(T_NUMBER, String(unsafe_from_utf8=b[i:j]), False))
            i = j
            continue
        if c == 39:  # 'string', '' escapes a quote
            var s = List[UInt8]()
            var j = i + 1
            var closed = False
            while j < n:
                if b[j] == 39:
                    if j + 1 < n and b[j + 1] == 39:
                        s.append(39)
                        j += 2
                        continue
                    closed = True
                    break
                s.append(b[j])
                j += 1
            if not closed:
                raise _sql_unsupported(sql, "an unterminated string")
            out.append(
                _Token(T_STRING, String(unsafe_from_utf8=Span(s)), False)
            )
            i = j + 1
            continue
        if c == 96:  # `identifier`, `` escapes a backquote
            var s = List[UInt8]()
            var j = i + 1
            var closed = False
            while j < n:
                if b[j] == 96:
                    if j + 1 < n and b[j + 1] == 96:
                        s.append(96)
                        j += 2
                        continue
                    closed = True
                    break
                s.append(b[j])
                j += 1
            if not closed:
                raise _sql_unsupported(sql, "an unterminated `identifier`")
            out.append(_Token(T_IDENT, String(unsafe_from_utf8=Span(s)), True))
            i = j + 1
            continue
        if _is_ident_byte(c, True):
            var j = i + 1
            while j < n and _is_ident_byte(b[j], False):
                j += 1
            out.append(_Token(T_IDENT, String(unsafe_from_utf8=b[i:j]), False))
            i = j
            continue
        # operators: = == != <> < <= > >=
        var two = String(unsafe_from_utf8=b[i : min(i + 2, n)])
        if (
            two == "=="
            or two == "!="
            or two == "<>"
            or two == "<="
            or two == ">="
        ):
            out.append(_Token(T_OP, two, False))
            i += 2
            continue
        if c == 61 or c == 60 or c == 62:
            out.append(
                _Token(T_OP, String(unsafe_from_utf8=b[i : i + 1]), False)
            )
            i += 1
            continue
        # Anything else (`,`, `+`, `*`, ...) is a token the parser names
        # where it meets it, which says more than "bad character".
        out.append(
            _Token(T_OTHER, String(unsafe_from_utf8=b[i : i + 1]), False)
        )
        i += 1
    out.append(_Token(T_END, "", False))
    return out^


struct _SqlParser:
    var toks: List[_Token]
    var pos: Int
    var sql: String

    def __init__(out self, sql: String) raises:
        self.toks = _tokenize(sql)
        self.pos = 0
        self.sql = sql

    def peek(self) -> _Token:
        return self.toks[self.pos].copy()

    def keyword(self, word: StaticString) -> Bool:
        ref t = self.toks[self.pos]
        return t.kind == T_IDENT and not t.quoted and t.text.upper() == word

    def fail(self, why: String) -> Error:
        return _sql_unsupported(self.sql, why)

    def parse_or(mut self, mut q: SparkQuery) raises -> Int:
        var l = self.parse_and(q)
        while self.keyword("OR"):
            self.pos += 1
            var r = self.parse_and(q)
            l = q.connective(P_OR, l, r)
        return l

    def parse_and(mut self, mut q: SparkQuery) raises -> Int:
        var l = self.parse_not(q)
        while self.keyword("AND"):
            self.pos += 1
            var r = self.parse_not(q)
            l = q.connective(P_AND, l, r)
        return l

    def parse_not(mut self, mut q: SparkQuery) raises -> Int:
        if self.keyword("NOT"):
            self.pos += 1
            var inner = self.parse_not(q)
            return q.connective(P_NOT, inner, -1)
        return self.parse_atom(q)

    def operand(mut self) raises -> _Operand:
        var t = self.peek().copy()
        if t.kind == T_IDENT and not t.quoted:
            var up = t.text.upper()
            if up == "TRUE" or up == "FALSE":
                self.pos += 1
                return _Operand(False, up.lower())
            if up == "NULL":
                raise unsupported(
                    "a comparison with NULL (it is never true; use IS NULL)"
                )
            if (
                up == "AND"
                or up == "OR"
                or up == "NOT"
                or up == "IS"
                or up == "IN"
                or up == "LIKE"
                or up == "BETWEEN"
            ):
                raise self.fail(
                    String("'") + t.text + "' where a value belongs"
                )
        if t.kind == T_IDENT:
            self.pos += 1
            if self.peek().kind == T_LPAREN:
                raise self.fail(String("the function '") + t.text + "'")
            return _Operand(True, t.text)
        if t.kind == T_NUMBER:
            self.pos += 1
            try:
                _ = Float64(t.text)
            except:
                raise self.fail(String("the number '") + t.text + "'")
            var text = t.text
            if text.startswith("."):
                text = "0" + text
            elif text.startswith("-."):
                text = "-0" + String(text[byte=1:])
            return _Operand(False, text)
        if t.kind == T_STRING:
            self.pos += 1
            return _Operand(False, _json_quote(t.text))
        if t.kind == T_END:
            raise self.fail("it ends where a value belongs")
        raise self.fail(String("'") + t.text + "' where a value belongs")

    def parse_atom(mut self, mut q: SparkQuery) raises -> Int:
        if self.peek().kind == T_LPAREN:
            self.pos += 1
            var inner = self.parse_or(q)
            if self.peek().kind != T_RPAREN:
                raise self.fail("an unclosed parenthesis")
            self.pos += 1
            return inner
        var a = self.operand()
        if self.keyword("IS"):
            self.pos += 1
            var negate = False
            if self.keyword("NOT"):
                negate = True
                self.pos += 1
            if not self.keyword("NULL"):
                raise self.fail("IS must be followed by [NOT] NULL")
            self.pos += 1
            if not a.is_column:
                raise self.fail("IS NULL on a literal")
            return q.leaf(P_NOT_NULL if negate else P_IS_NULL, a.text)
        var t = self.peek().copy()
        if t.kind == T_IDENT and not t.quoted:
            var up = t.text.upper()
            if (
                up == "IN"
                or up == "LIKE"
                or up == "ILIKE"
                or up == "RLIKE"
                or up == "BETWEEN"
            ):
                raise self.fail(String("'") + up + "'")
        if t.kind == T_OTHER:
            raise self.fail(String("'") + t.text + "'")
        if t.kind == T_OP:
            self.pos += 1
            var b = self.operand()
            return _comparison(q, _dsl_cmp(t.text), a, b)
        if a.is_column:
            # A boolean column on its own.
            return q.compare("=", a.text, "true")
        if a.text == "true" or a.text == "false":
            return q.constant(a.text == "true")
        if t.kind == T_IDENT:
            raise self.fail(String("'") + t.text + "'")
        raise self.fail("a value with nothing to compare it to")


def parse_predicate(mut q: SparkQuery, sql: String) raises -> Int:
    """A SQL filter string (`.where("a > 5 AND b IS NOT NULL")`) into
    `q.nodes`; returns its root. Anything outside the grammar above is
    refused with an error that quotes the filter and says what it hit."""
    var p = _SqlParser(sql)
    var root = p.parse_or(q)
    if p.peek().kind != T_END:
        raise p.fail(String("unexpected '") + p.peek().text + "'")
    return root


# ── resolving against a table ───────────────────────────────────────────────


@fieldwise_init
struct TableColumn(Copyable, Movable):
    """One column of a table as a `SparkTableSource` reports it.

    `field` is how the column would be written to Arrow. A column whose type
    this server cannot send has `supported` False, and `type_name` says what
    it is, for the error that names it if it is selected.
    """

    var field: FieldSpec
    var supported: Bool
    var type_name: String


@fieldwise_init
struct TableInfo(Copyable, Movable):
    """A table a `SparkTableSource` has found and pinned."""

    var location: String
    """Opaque to the server; handed back to `SparkTableSource.scan`."""
    var snapshot_id: Int64
    """The snapshot every read of this plan uses; -1 for an empty table."""
    var columns: List[TableColumn]


@fieldwise_init
struct ResolvedScan(Copyable, Movable):
    """A query against one table: what to ask the source for."""

    var info: TableInfo
    var fields: List[FieldSpec]
    """The output columns, in order, as they will be written to Arrow."""
    var columns: List[String]
    """Their names as the table spells them."""
    var filter: String
    """iceberg.mojo's filter DSL; `["true"]` for none."""
    var limit: Int


def _find_column(names: List[String], name: String) -> Int:
    """Spark resolves names case-insensitively (spark.sql.caseSensitive is
    false by default): an exact match first, then a case-folded one."""
    for i in range(len(names)):
        if names[i] == name:
            return i
    var low = name.lower()
    for i in range(len(names)):
        if names[i].lower() == low:
            return i
    return -1


def _unresolved(name: String, visible: List[String]) -> Error:
    var listed = String("")
    for i in range(len(visible)):
        if i > 0:
            listed += ", "
        listed += "`" + visible[i] + "`"
    return analysis_error(
        "UNRESOLVED_COLUMN.WITH_SUGGESTION",
        String("A column with name `")
        + name
        + "` cannot be resolved. Did you mean one of: ["
        + listed
        + "]?",
    )


def _dsl(q: SparkQuery, i: Int, names: List[String]) raises -> String:
    ref n = q.nodes[i]
    if n.op == P_TRUE:
        return '["true"]'
    if n.op == P_FALSE:
        return '["false"]'
    if n.op == P_AND or n.op == P_OR:
        return (
            String('["and",' if n.op == P_AND else '["or",')
            + _dsl(q, n.left, names)
            + ","
            + _dsl(q, n.right, names)
            + "]"
        )
    if n.op == P_NOT:
        return String('["not",') + _dsl(q, n.left, names) + "]"
    var k = _find_column(names, n.column)
    if k < 0:
        raise _unresolved(n.column, names)
    var col = _json_quote(names[k])
    if n.op == P_IS_NULL:
        return String('["is-null",') + col + "]"
    if n.op == P_NOT_NULL:
        return String('["not-null",') + col + "]"
    return String("[") + _json_quote(n.cmp) + "," + col + "," + n.literal + "]"


def filter_dsl(q: SparkQuery, names: List[String]) raises -> String:
    """Every `Filter` of `q`, ANDed, in iceberg.mojo's DSL, with column
    names resolved against `names`."""
    if len(q.filters) == 0:
        return '["true"]'
    var out = _dsl(q, q.filters[0], names)
    for k in range(1, len(q.filters)):
        out = String('["and",') + out + "," + _dsl(q, q.filters[k], names) + "]"
    return out


def resolve(q: SparkQuery, var info: TableInfo) raises -> ResolvedScan:
    """`q` against a table: the output columns and the filter.

    A filter may name any column of the table, including one a projection
    below it dropped, as Spark's analyzer allows. A selected column whose
    type cannot be sent is refused by name.
    """
    var all_names = List[String]()
    for c in info.columns:
        all_names.append(c.field.name)
    var visible = all_names.copy()
    for stage in q.projections:
        var next = List[String]()
        for name in stage:
            var k = _find_column(visible, name)
            if k < 0:
                raise _unresolved(name, visible)
            if visible[k] in next:
                raise unsupported(
                    String("selecting the column `") + visible[k] + "` twice"
                )
            next.append(visible[k])
        visible = next^
    if len(visible) == 0:
        raise unsupported("a table with no columns")
    var fields = List[FieldSpec]()
    for name in visible:
        ref c = info.columns[_find_column(all_names, name)]
        if not c.supported:
            raise unsupported(
                String("the column `")
                + name
                + "` of type "
                + c.type_name
                + " (supported: long, double, boolean, string, timestamp,"
                + " timestamptz); select() the others"
            )
        fields.append(c.field)
    var dsl = filter_dsl(q, all_names)
    return ResolvedScan(info^, fields^, visible^, dsl^, q.limit)


# ── Spark types ─────────────────────────────────────────────────────────────


def spark_type_name(f: FieldSpec) -> String:
    """The type as Spark prints it (`printSchema`, `dtypes`)."""
    if f.dtype == DT_INT64:
        return "long"
    if f.dtype == DT_FLOAT64:
        return "double"
    if f.dtype == DT_BOOL:
        return "boolean"
    if f.dtype == DT_UTF8:
        return "string"
    if f.dtype == DT_TIMESTAMP:
        return "timestamp" if f.tz.byte_length() > 0 else "timestamp_ntz"
    return "unknown"


def _spark_type(f: FieldSpec) raises -> DataType:
    var t = DataType()
    if f.dtype == DT_INT64:
        t.long = DataType_Long()
    elif f.dtype == DT_FLOAT64:
        t.double = DataType_Double()
    elif f.dtype == DT_BOOL:
        t.boolean = DataType_Boolean()
    elif f.dtype == DT_UTF8:
        t.string = DataType_String()
    elif f.dtype == DT_TIMESTAMP and f.unit == TU_MICRO:
        # Spark has one timestamp unit, the microsecond. A zone makes it a
        # TimestampType (an instant); none, a TimestampNTZType.
        if f.tz.byte_length() > 0:
            t.timestamp = DataType_Timestamp()
        else:
            t.timestamp_ntz = DataType_TimestampNTZ()
    else:
        raise unsupported(String("the type of column `") + f.name + "`")
    return t^


def spark_schema(fields: List[FieldSpec]) raises -> DataType:
    """The result schema as a Spark `StructType`."""
    var st = DataType_Struct()
    for f in fields:
        var sf = DataType_StructField()
        sf.name = f.name
        sf.data_type = _spark_type(f).encode()
        sf.nullable = f.nullable
        st.fields.append(sf^)
    var t = DataType()
    t.struct_ = st^
    return t^


def tree_string(fields: List[FieldSpec]) -> String:
    """`printSchema()`'s text, in Spark's format."""
    var out = String("root\n")
    for f in fields:
        out += (
            String(" |-- ")
            + f.name
            + ": "
            + spark_type_name(f)
            + " (nullable = "
            + ("true" if f.nullable else "false")
            + ")\n"
        )
    return out


def explain_string(scan: ResolvedScan, table: TableRef) -> String:
    """`explain()`'s text: the one scan this plan becomes."""
    var cols = String("")
    for i in range(len(scan.columns)):
        if i > 0:
            cols += ", "
        cols += scan.columns[i]
    var out = String("== Physical Plan ==\nIcebergScan ")
    out += String(table)
    out += " [" + cols + "]"
    out += " snapshot=" + String(scan.info.snapshot_id)
    out += " filter=" + scan.filter
    if scan.limit >= 0:
        out += " limit=" + String(scan.limit)
    return out + "\n"
