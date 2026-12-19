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

A `Filter` above a `Limit` means "limit, then filter": the filters below the
limit go to the scan, the limit stops it, and the filter above is applied to
the rows the limit let through (`ResolvedScan.post_filter`), never pushed
below it. A `Limit` above that filter limits what it kept. One such step is
supported; a filter above a second limit is refused.

## Literals and their columns

A literal is typed against the column it is compared with the way Spark's
type coercion would (`coerce_literal`): an integer against a `long`,
`double` or `decimal` column, a fraction against an integer column (so
`id > 5.5` is `id >= 6`), a string against a `date` or `timestamp` column
(parsed in the session time zone, UTC), a date against a timestamp and so
on. A literal outside the column's range or finer than its precision becomes
a comparison with the same answer on every row, nulls included. Types Spark
would not compare are refused with `DATATYPE_MISMATCH`, and a string that
does not parse as the column's type with `CAST_INVALID_INPUT`, the error
classes Spark raises for them.
"""

from std.collections.span import Span
from std.math import isinf, isnan
from std.memory import bitcast
from std.sys import stderr

from flare.grpc import GrpcStatus
from flare.grpc.proto import ProtoReader

from .ipc import (
    DT_BINARY,
    DT_BOOL,
    DT_DATE32,
    DT_DECIMAL128,
    DT_FLOAT32,
    DT_FLOAT64,
    DT_INT32,
    DT_INT64,
    DT_LIST,
    DT_MAP,
    DT_STRUCT,
    DT_TIMESTAMP,
    DT_UTF8,
    TU_MICRO,
    FieldSpec,
)
from .spark_connect_pb import (
    DataType,
    DataType_Array,
    DataType_Binary,
    DataType_Boolean,
    DataType_Date,
    DataType_Decimal,
    DataType_Double,
    DataType_Float,
    DataType_Integer,
    DataType_Long,
    DataType_Map,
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
    `java_class` may list several classes, most specific first and separated
    by commas, as Spark lists a class and its parents.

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
    var classes = String("[")
    var first = True
    for c in java_class.split(","):
        if first:
            info.reason = String(c)
        else:
            classes += ","
        classes += _json_quote(String(c))
        first = False
    info.domain = "org.apache.spark"
    info.metadata.append(_entry("classes", classes + "]"))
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


# What a literal is, before it meets a column. `Lit.text` holds:
comptime LK_INT = 0
"""byte, short, int or long: decimal digits."""
comptime LK_DOUBLE = 1
"""float or double: the shortest text that reads back as the same double."""
comptime LK_DECIMAL = 2
"""A decimal, `-12.50`: SQL's `12.5`, Python's `Decimal`."""
comptime LK_STRING = 3
"""The string itself."""
comptime LK_BOOL = 4
"""`true` or `false`."""
comptime LK_DATE = 5
"""Days since 1970-01-01."""
comptime LK_TIMESTAMP = 6
"""Microseconds since the epoch, an instant."""
comptime LK_TIMESTAMP_NTZ = 7
"""Microseconds since 1970-01-01T00:00, no zone."""
comptime LK_BINARY = 8
"""The bytes in lowercase hex."""


@fieldwise_init
struct Lit(Copyable, ImplicitlyCopyable, Movable):
    var kind: Int
    var text: String


@fieldwise_init
struct PredNode(Copyable, Movable):
    """One node of a filter. `op` is a `P_*`; a comparison keeps its DSL
    operator in `cmp`, the column as the client spelled it, and the literal,
    typed only once the column's type is known. `left`/`right` index the
    query's `nodes`."""

    var op: Int
    var cmp: String
    var column: String
    var literal: Lit
    var left: Int
    var right: Int


struct SparkQuery(Copyable, Movable):
    """A plan read into scan form, before the table is looked at."""

    var table: TableRef
    var projections: List[List[String]]
    """Each `Project`, innermost first, as the names the client wrote."""
    var nodes: List[PredNode]
    var filters: List[Int]
    """Roots in `nodes`, ANDed: the filters below any limit, which the scan
    applies."""
    var limit: Int
    """-1 for no limit."""
    var post_filters: List[Int]
    """Roots of the filters above the limit, ANDed: applied to the rows the
    limit lets through."""
    var post_limit: Int
    """A limit above `post_filters`; -1 for none."""

    def __init__(out self, table: TableRef):
        self.table = table
        self.projections = List[List[String]]()
        self.nodes = List[PredNode]()
        self.filters = List[Int]()
        self.limit = -1
        self.post_filters = List[Int]()
        self.post_limit = -1

    def add(mut self, var node: PredNode) -> Int:
        self.nodes.append(node^)
        return len(self.nodes) - 1

    def leaf(mut self, op: Int, column: String) -> Int:
        return self.add(PredNode(op, "", column, Lit(LK_BOOL, ""), -1, -1))

    def constant(mut self, value: Bool) -> Int:
        return self.add(
            PredNode(
                P_TRUE if value else P_FALSE, "", "", Lit(LK_BOOL, ""), -1, -1
            )
        )

    def compare(mut self, cmp: String, column: String, literal: Lit) -> Int:
        return self.add(PredNode(P_CMP, cmp, column, literal, -1, -1))

    def connective(mut self, op: Int, left: Int, right: Int) -> Int:
        return self.add(PredNode(op, "", "", Lit(LK_BOOL, ""), left, right))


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
        if q.post_limit >= 0:
            raise unsupported(
                "a filter after a limit after a filter after a limit;"
                " one filter above a limit is supported"
            )
        var root = _predicate(q, Span(f.condition))
        if q.limit >= 0:
            # Limit first, then this filter: Spark's order, not the scan's.
            q.post_filters.append(root)
        else:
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
        if len(q.post_filters) > 0:
            q.post_limit = n if q.post_limit < 0 else min(q.post_limit, n)
        else:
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


def _hex(data: Span[UInt8, _]) -> String:
    comptime HEX = "0123456789abcdef"
    var out = String("")
    for b in data:
        out += String(HEX[byte=Int(b >> 4)])
        out += String(HEX[byte=Int(b & 0xF)])
    return out


def _literal(data: Span[UInt8, _]) raises -> Lit:
    """A literal, typed by its Spark kind and not yet by any column."""
    var k = oneof_case(data, [100])
    var l: Expression_Literal
    try:
        l = Expression_Literal.decode(data)
    except:
        raise invalid_request("spark connect: a literal is not well formed")
    if k == 3:
        return Lit(LK_BOOL, "true" if l.boolean else "false")
    if k == 4:
        return Lit(LK_INT, String(l.byte))
    if k == 5:
        return Lit(LK_INT, String(l.short))
    if k == 6:
        return Lit(LK_INT, String(l.integer))
    if k == 7:
        return Lit(LK_INT, String(l.long))
    if k == 10 or k == 11:
        var v = Float64(l.float) if k == 10 else l.double
        if isinf(v) or isnan(v):
            raise unsupported("a NaN or infinite literal in a filter")
        return Lit(LK_DOUBLE, String(v))
    if k == 12:
        var text = l.decimal.value().value if l.decimal else String("")
        if not _parse_num(text):
            raise invalid_request(
                String("spark connect: the decimal literal '")
                + text
                + "' is not a number"
            )
        return Lit(LK_DECIMAL, text)
    if k == 13:
        return Lit(LK_STRING, l.string)
    if k == 16:
        return Lit(LK_DATE, String(l.date))
    if k == 17:
        return Lit(LK_TIMESTAMP, String(l.timestamp))
    if k == 18:
        return Lit(LK_TIMESTAMP_NTZ, String(l.timestamp_ntz))
    if k == 2:
        return Lit(LK_BINARY, _hex(Span(l.binary)))
    if k == 1:
        raise unsupported(
            "a comparison with NULL (it is never true; use isNull() or IS NULL)"
        )
    raise unsupported(String("a ") + field_name(k, LITERAL_NAMES) + " literal")


@fieldwise_init
struct _Operand(Copyable, Movable):
    var is_column: Bool
    var text: String
    """The column name."""
    var lit: Lit


def _column_operand(name: String) -> _Operand:
    return _Operand(True, name, Lit(LK_BOOL, ""))


def _literal_operand(lit: Lit) -> _Operand:
    return _Operand(False, "", lit)


def _operand(data: Span[UInt8, _]) raises -> _Operand:
    var e = _decode_expression(data)
    if e.unresolved_attribute:
        return _column_operand(
            _unquote(e.unresolved_attribute.value().unparsed_identifier)
        )
    if len(e.literal) > 0:
        return _literal_operand(_literal(Span(e.literal)))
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
        return q.compare(cmp, a.text, b.lit)
    if b.is_column and not a.is_column:
        return q.compare(_flip(cmp), b.text, a.lit)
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
        var lit = _literal(Span(e.literal))
        if lit.kind == LK_BOOL:
            return q.constant(lit.text == "true")
        raise unsupported("a non-boolean literal as a filter")
    if e.unresolved_attribute:
        # A boolean column on its own: `where(col("ok"))`.
        return q.compare(
            "=",
            _unquote(e.unresolved_attribute.value().unparsed_identifier),
            Lit(LK_BOOL, "true"),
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
#            | TRUE | FALSE | NULL | DATE 'yyyy-mm-dd' | TIMESTAMP '...'
#            | TIMESTAMP_NTZ '...' | X'hex'
#
# A number is an INT (or BIGINT) literal, a DECIMAL with a point, a DOUBLE
# with an exponent, as in Spark SQL.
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
                return _literal_operand(Lit(LK_BOOL, up.lower()))
            if (
                up == "DATE"
                or up == "TIMESTAMP"
                or up == "TIMESTAMP_LTZ"
                or up == "TIMESTAMP_NTZ"
                or up == "X"
            ) and self.toks[self.pos + 1].kind == T_STRING:
                self.pos += 2
                return _literal_operand(
                    _typed_sql_literal(up, self.toks[self.pos - 1].text)
                )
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
            return _column_operand(t.text)
        if t.kind == T_NUMBER:
            self.pos += 1
            try:
                _ = Float64(t.text)
            except:
                raise self.fail(String("the number '") + t.text + "'")
            var text = t.text
            if text.startswith("."):
                var padded = "0" + text
                text = padded^
            elif text.startswith("-."):
                text = "-0" + String(text[byte=1:])
            var kind = LK_INT
            if "e" in text or "E" in text:
                kind = LK_DOUBLE
            elif "." in text:
                kind = LK_DECIMAL
            return _literal_operand(Lit(kind, text))
        if t.kind == T_STRING:
            self.pos += 1
            return _literal_operand(Lit(LK_STRING, t.text))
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
            return q.compare("=", a.text, Lit(LK_BOOL, "true"))
        if a.lit.kind == LK_BOOL:
            return q.constant(a.lit.text == "true")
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


# ── literal values ──────────────────────────────────────────────────────────


@fieldwise_init
struct _Num(Copyable, Movable):
    """An exact decimal: `digits` without leading zeros ("0" for zero),
    with `scale` of them after the point."""

    var neg: Bool
    var digits: String
    var scale: Int


def _is_digit(b: UInt8) -> Bool:
    return b >= 48 and b <= 57


def _parse_num(text: String) -> Optional[_Num]:
    """`-12.50`, `3`, `.5`, `1e+20`, `2.5E-3` as an exact decimal, or None."""
    var b = text.strip().as_bytes()
    var n = len(b)
    var i = 0
    var neg = False
    if i < n and (b[i] == 45 or b[i] == 43):
        neg = b[i] == 45
        i += 1
    var digits = String("")
    var scale = 0
    var seen = False
    while i < n and _is_digit(b[i]):
        digits += String(unsafe_from_utf8=b[i : i + 1])
        seen = True
        i += 1
    if i < n and b[i] == 46:
        i += 1
        while i < n and _is_digit(b[i]):
            digits += String(unsafe_from_utf8=b[i : i + 1])
            scale += 1
            seen = True
            i += 1
    if not seen:
        return None
    if i < n and (b[i] == 101 or b[i] == 69):
        i += 1
        var eneg = False
        if i < n and (b[i] == 45 or b[i] == 43):
            eneg = b[i] == 45
            i += 1
        var e = 0
        var any = False
        while i < n and _is_digit(b[i]):
            e = e * 10 + Int(b[i] - 48)
            any = True
            i += 1
            if e > 400:
                return None
        if not any:
            return None
        scale += -e if not eneg else e
    if i != n:
        return None
    while scale < 0:
        digits += "0"
        scale += 1
    # Leading zeros off, keeping one.
    var lead = 0
    var db = digits.as_bytes()
    while lead < len(db) - 1 and db[lead] == 48:
        lead += 1
    var trimmed = String(digits[byte=lead:])
    var zero = True
    for c in trimmed.as_bytes():
        if c != 48:
            zero = False
    return _Num(neg and not zero, trimmed^, scale)


@fieldwise_init
struct _Scaled(Copyable, Movable):
    """A value on a column's integer grid: `floor` the largest grid point at
    or below it, `exact` whether it is on the grid, `huge` +1 or -1 when it
    is beyond any Int128 (and so beyond every column)."""

    var floor: Int128
    var exact: Bool
    var huge: Int


def _scaled(n: _Num, scale: Int) -> _Scaled:
    """`n` on the grid of `10^-scale`."""
    var digits = n.digits
    var exact = True
    if n.scale <= scale:
        for _ in range(scale - n.scale):
            digits += "0"
    else:
        var cut = n.scale - scale
        var keep = digits.byte_length() - cut
        var rest = String(digits[byte = max(keep, 0) :])
        for c in rest.as_bytes():
            if c != 48:
                exact = False
        digits = String(digits[byte = : max(keep, 0)]) if keep > 0 else "0"
    var db = digits.as_bytes()
    var lead = 0
    while lead < len(db) - 1 and db[lead] == 48:
        lead += 1
    if len(db) - lead > 37:
        return _Scaled(0, False, -1 if n.neg else 1)
    var v = Int128(0)
    for k in range(lead, len(db)):
        v = v * 10 + Int128(Int(db[k] - 48))
    if n.neg:
        v = -v
        if not exact:
            v -= 1  # truncation went up; the floor is one below
    return _Scaled(v, exact, 0)


def _days_from_civil(y: Int, m: Int, d: Int) -> Int:
    """Days since 1970-01-01 of a proleptic Gregorian date (H. Hinnant)."""
    var yy = y - 1 if m <= 2 else y
    var era = (yy if yy >= 0 else yy - 399) // 400
    var yoe = yy - era * 400
    var mp = m - 3 if m > 2 else m + 9
    var doy = (153 * mp + 2) // 5 + d - 1
    var doe = yoe * 365 + yoe // 4 - yoe // 100 + doy
    return era * 146097 + doe - 719468


def _days_in_month(y: Int, m: Int) -> Int:
    if m == 2:
        var leap = (y % 4 == 0 and y % 100 != 0) or y % 400 == 0
        return 29 if leap else 28
    if m == 4 or m == 6 or m == 9 or m == 11:
        return 30
    return 31


struct _Cursor:
    var b: List[UInt8]
    var i: Int

    def __init__(out self, text: String):
        self.b = List[UInt8](text.strip().as_bytes())
        self.i = 0

    def done(self) -> Bool:
        return self.i >= len(self.b)

    def peek(self) -> Int:
        return Int(self.b[self.i]) if self.i < len(self.b) else -1

    def number(mut self, min_digits: Int, max_digits: Int) -> Int:
        """An unsigned number of that many digits, or -1."""
        var start = self.i
        var v = 0
        while (
            self.i < len(self.b)
            and _is_digit(self.b[self.i])
            and self.i - start < max_digits
        ):
            v = v * 10 + Int(self.b[self.i] - 48)
            self.i += 1
        if self.i - start < min_digits:
            return -1
        return v


def _parse_date_part(mut c: _Cursor) -> Optional[Int]:
    """`yyyy[-[m]m[-[d]d]]`, as days."""
    var y = c.number(4, 5)
    if y < 0:
        return None
    var m = 1
    var d = 1
    if c.peek() == 45:
        c.i += 1
        m = c.number(1, 2)
        if m < 1 or m > 12:
            return None
        if c.peek() == 45:
            c.i += 1
            d = c.number(1, 2)
            if d < 1 or d > _days_in_month(y, m):
                return None
    return _days_from_civil(y, m, d)


def parse_date(text: String) -> Optional[Int]:
    """A string as Spark casts it to a date: `yyyy`, `yyyy-[m]m`,
    `yyyy-[m]m-[d]d`, optionally followed by `T` or a space and anything."""
    var c = _Cursor(text)
    var days = _parse_date_part(c)
    if not days:
        return None
    if not c.done() and c.peek() != 84 and c.peek() != 32:
        return None
    return days


def parse_timestamp(text: String) -> Optional[Int64]:
    """A string as Spark casts it to a timestamp in the UTC session zone:
    a date as above, then optionally `T` or a space, `[h]h:[m]m[:[s]s[.f]]`
    with up to six fraction digits, and a zone `Z`, `UTC` or `+hh:mm`."""
    var c = _Cursor(text)
    var days = _parse_date_part(c)
    if not days:
        return None
    var micros = Int64(days.value()) * 86_400_000_000
    if c.done():
        return micros
    if c.peek() != 84 and c.peek() != 32:
        return None
    c.i += 1
    if c.done():
        return micros
    var h = c.number(1, 2)
    if h < 0 or h > 23 or c.peek() != 58:
        return None
    c.i += 1
    var mi = c.number(1, 2)
    if mi < 0 or mi > 59:
        return None
    var sec = 0
    var frac = 0
    if c.peek() == 58:
        c.i += 1
        sec = c.number(1, 2)
        if sec < 0 or sec > 59:
            return None
        if c.peek() == 46:
            c.i += 1
            var start = c.i
            frac = c.number(1, 6)
            if frac < 0:
                return None
            for _ in range(6 - (c.i - start)):
                frac *= 10
            if _is_digit(UInt8(max(c.peek(), 0))):
                return None  # finer than a microsecond
    micros += Int64(((h * 60 + mi) * 60 + sec) * 1_000_000 + frac)
    while c.peek() == 32:
        c.i += 1
    if c.done():
        return micros
    var rest = String(unsafe_from_utf8=Span(c.b)[c.i :]).upper()
    if rest == "Z" or rest == "UTC":
        return micros
    if c.peek() == 43 or c.peek() == 45:
        var sign = 1 if c.peek() == 43 else -1
        c.i += 1
        var oh = c.number(2, 2)
        if oh < 0 or oh > 18:
            return None
        if c.peek() == 58:
            c.i += 1
        var om = 0
        if not c.done():
            om = c.number(2, 2)
            if om < 0 or om > 59:
                return None
        if not c.done():
            return None
        return micros - Int64(sign * (oh * 60 + om) * 60) * 1_000_000
    return None


def _typed_sql_literal(keyword: String, text: String) raises -> Lit:
    """SQL's `DATE '...'`, `TIMESTAMP '...'`, `TIMESTAMP_NTZ '...'`,
    `X'...'`."""
    if keyword == "X":
        var b = text.lower().as_bytes()
        if len(b) % 2 != 0:
            raise _cast_invalid(text, "BINARY")
        for c in b:
            if not (_is_digit(c) or (c >= 97 and c <= 102)):
                raise _cast_invalid(text, "BINARY")
        return Lit(LK_BINARY, text.lower())
    if keyword == "DATE":
        var d = parse_date(text)
        if not d:
            raise _cast_invalid(text, "DATE")
        return Lit(LK_DATE, String(d.value()))
    var t = parse_timestamp(text)
    if not t:
        raise _cast_invalid(text, keyword)
    return Lit(
        LK_TIMESTAMP_NTZ if keyword == "TIMESTAMP_NTZ" else LK_TIMESTAMP,
        String(t.value()),
    )


# ── errors a comparison can raise ───────────────────────────────────────────


def _lit_type_name(lit: Lit) -> String:
    if lit.kind == LK_INT:
        try:
            var v = atol(lit.text)
            if v >= -2147483648 and v <= 2147483647:
                return "INT"
        except:
            pass
        return "BIGINT"
    if lit.kind == LK_DOUBLE:
        return "DOUBLE"
    if lit.kind == LK_DECIMAL:
        return "DECIMAL"
    if lit.kind == LK_STRING:
        return "STRING"
    if lit.kind == LK_BOOL:
        return "BOOLEAN"
    if lit.kind == LK_DATE:
        return "DATE"
    if lit.kind == LK_TIMESTAMP:
        return "TIMESTAMP"
    if lit.kind == LK_TIMESTAMP_NTZ:
        return "TIMESTAMP_NTZ"
    return "BINARY"


def _sql_type_name(f: FieldSpec) -> String:
    """A column's type as Spark's error messages spell it."""
    if f.dtype == DT_DECIMAL128:
        return (
            String("DECIMAL(")
            + String(f.precision)
            + ","
            + String(f.scale)
            + ")"
        )
    if f.dtype == DT_INT64:
        return "BIGINT"
    var name = spark_type_name(f).upper()
    if name == "INTEGER":
        return "INT"
    return name


def _type_mismatch(
    column: String, cmp: String, f: FieldSpec, lit: Lit
) -> Error:
    return spark_error(
        GrpcStatus.INVALID_ARGUMENT,
        ANALYSIS_EXCEPTION,
        "42K09",
        "DATATYPE_MISMATCH.BINARY_OP_DIFF_TYPES",
        String('[DATATYPE_MISMATCH.BINARY_OP_DIFF_TYPES] Cannot resolve "(')
        + column
        + " "
        + cmp
        + " "
        + _sql_literal_text(lit)
        + ')" due to data type mismatch: the left and right operands of the'
        + ' binary operator have incompatible types ("'
        + _sql_type_name(f)
        + '" and "'
        + _lit_type_name(lit)
        + '").',
    )


def _sql_literal_text(lit: Lit) -> String:
    """A literal the way Spark prints it in an expression."""
    var k = lit.kind
    if k == LK_STRING:
        return String("'") + lit.text + "'"
    if k == LK_BINARY:
        return String("X'") + lit.text.upper() + "'"
    if k == LK_DATE:
        try:
            return String("DATE '") + _civil_text(atol(lit.text)) + "'"
        except:
            return lit.text
    return lit.text


def _civil_text(days: Int) -> String:
    """Days since 1970-01-01 as `yyyy-mm-dd` (Hinnant's civil_from_days)."""
    var z = days + 719468
    var era = (z if z >= 0 else z - 146096) // 146097
    var doe = z - era * 146097
    var yoe = (doe - doe // 1460 + doe // 36524 - doe // 146096) // 365
    var doy = doe - (365 * yoe + yoe // 4 - yoe // 100)
    var mp = (5 * doy + 2) // 153
    var d = doy - (153 * mp + 2) // 5 + 1
    var m = mp + 3 if mp < 10 else mp - 9
    var y = yoe + era * 400 + (1 if m <= 2 else 0)

    def pad(v: Int, w: Int) -> String:
        var t = String(v)
        while t.byte_length() < w:
            var padded = "0" + t
            t = padded^
        return t

    return pad(y, 4) + "-" + pad(m, 2) + "-" + pad(d, 2)


def _cast_invalid(value: String, to_type: String) -> Error:
    """A string literal that does not read as the column's type, raised as
    Spark raises it: `CAST_INVALID_INPUT`, a `DateTimeException` for the
    date and time types and a `NumberFormatException` for the numbers."""
    var classes = String(
        "org.apache.spark.SparkRuntimeException,java.lang.RuntimeException"
    )
    if to_type.startswith("DATE") or to_type.startswith("TIMESTAMP"):
        classes = (
            "org.apache.spark.SparkDateTimeException,"
            "java.time.DateTimeException"
        )
    elif to_type != "BOOLEAN" and to_type != "BINARY":
        classes = (
            "org.apache.spark.SparkNumberFormatException,"
            "java.lang.NumberFormatException"
        )
    return spark_error(
        GrpcStatus.INVALID_ARGUMENT,
        classes,
        "22018",
        "CAST_INVALID_INPUT",
        String("[CAST_INVALID_INPUT] The value '")
        + value
        + '\' of the type "STRING" cannot be cast to "'
        + to_type
        + '" because it is malformed. Correct the value as per the syntax,'
        + " or change its target type. Use `try_cast` to tolerate malformed"
        + " input and return NULL instead. SQLSTATE: 22018",
    )


# ── coercion ────────────────────────────────────────────────────────────────


def _cmp_dsl(cmp: String, col: String, value: String) -> String:
    return String("[") + _json_quote(cmp) + "," + col + "," + value + "]"


def _on_grid(
    cmp: String,
    col: String,
    v: _Scaled,
    lo: Int128,
    hi: Int128,
    scale: Int = -1,
) -> String:
    """`col cmp v` for a column whose values are the integers in `[lo, hi]`
    (scaled), with an answer for every row that matches Spark's, including
    null rows under a `NOT`: every rewrite is a comparison, never a constant,
    so a null still compares false and its negation still false."""
    var c = v.floor + 1
    var above: Bool
    var below: Bool
    if v.huge != 0:
        above = v.huge > 0
        below = v.huge < 0
    elif v.exact:
        above = v.floor > hi
        below = v.floor < lo
    else:  # strictly between floor and floor + 1
        above = v.floor >= hi
        below = c <= lo

    def render(x: Int128) {imm scale} -> String:
        return _decimal_text(x, scale) if scale >= 0 else String(x)

    if above:
        if cmp == "=" or cmp == ">" or cmp == ">=":
            return _cmp_dsl(">", col, render(hi))  # never true
        return _cmp_dsl("<=", col, render(hi))  # true unless null
    if below:
        if cmp == "=" or cmp == "<" or cmp == "<=":
            return _cmp_dsl("<", col, render(lo))
        return _cmp_dsl(">=", col, render(lo))
    if v.exact:
        return _cmp_dsl(cmp, col, render(v.floor))
    if cmp == "=":
        return (
            String('["and",')
            + _cmp_dsl(">", col, render(v.floor))
            + ","
            + _cmp_dsl("<", col, render(c))
            + "]"
        )
    if cmp == "!=":
        return (
            String('["or",')
            + _cmp_dsl("<=", col, render(v.floor))
            + ","
            + _cmp_dsl(">=", col, render(c))
            + "]"
        )
    if cmp == "<" or cmp == "<=":
        return _cmp_dsl("<=", col, render(v.floor))
    return _cmp_dsl(">=", col, render(c))


def _decimal_text(v: Int128, scale: Int) -> String:
    """An unscaled value as a JSON string `"-12.50"`."""
    var neg = v < 0
    var digits = String(-v if neg else v)
    while digits.byte_length() <= scale:
        var padded = "0" + digits
        digits = padded^
    var cut = digits.byte_length() - scale
    var out = String("-") if neg else String("")
    out += String(digits[byte=:cut])
    if scale > 0:
        out += "." + String(digits[byte=cut:])
    return _json_quote(out)


def _pow10(n: Int) -> Int128:
    var v = Int128(1)
    for _ in range(n):
        v *= 10
    return v


def _num_of(lit: Lit, to_type: String) raises -> _Num:
    """A numeric literal (or a string Spark would cast to a number)."""
    var n = _parse_num(lit.text)
    if not n:
        raise _cast_invalid(lit.text, to_type)
    return n.value().copy()


def _float32_neighbours(v: Float64) -> Tuple[Float64, Float64]:
    """The float32 values just below and just above `v`, which no float32
    equals."""
    var f = Float32(v)
    var bits = bitcast[DType.uint32](f)
    var up: Float32
    var down: Float32
    # Moving one ulp away from zero is +1 on the bits, towards zero -1.
    if f >= 0:
        up = bitcast[DType.float32](bits + 1)
        down = bitcast[DType.float32](bits - 1) if f > 0 else -bitcast[
            DType.float32
        ](UInt32(1))
    else:
        up = bitcast[DType.float32](bits - 1)
        down = bitcast[DType.float32](bits + 1)
    if Float64(f) < v:
        return (Float64(f), Float64(up))
    return (Float64(down), Float64(f))


def _float_dsl(cmp: String, col: String, v: Float64, single: Bool) -> String:
    """A comparison of a float or double column with `v`, as Spark makes it:
    a float column is widened to double, so a `v` no float32 holds equals
    nothing and orders between its two neighbours."""
    if not single or Float64(Float32(v)) == v:
        return _cmp_dsl(cmp, col, String(v))
    comptime F32_MAX = 3.4028234663852886e38
    if isinf(Float32(v)):
        # Beyond every finite float32: only infinities lie past it.
        var edge = F32_MAX if v > 0 else -F32_MAX
        if cmp == "=":
            # Never true: nothing is both above and below the edge.
            return (
                String('["and",')
                + _cmp_dsl(">", col, String(edge))
                + ","
                + _cmp_dsl("<", col, String(edge))
                + "]"
            )
        if cmp == "!=":
            return (
                String('["or",')
                + _cmp_dsl("<=", col, String(edge))
                + ","
                + _cmp_dsl(">=", col, String(edge))
                + "]"
            )
        if v > 0:
            return _cmp_dsl(
                "<=" if (cmp == "<" or cmp == "<=") else ">", col, String(edge)
            )
        return _cmp_dsl(
            ">=" if (cmp == ">" or cmp == ">=") else "<", col, String(edge)
        )
    var nb = _float32_neighbours(v)
    if cmp == "=":
        return (
            String('["and",')
            + _cmp_dsl(">", col, String(nb[0]))
            + ","
            + _cmp_dsl("<", col, String(nb[1]))
            + "]"
        )
    if cmp == "!=":
        return (
            String('["or",')
            + _cmp_dsl("<=", col, String(nb[0]))
            + ","
            + _cmp_dsl(">=", col, String(nb[1]))
            + "]"
        )
    if cmp == "<" or cmp == "<=":
        return _cmp_dsl("<=", col, String(nb[0]))
    return _cmp_dsl(">=", col, String(nb[1]))


comptime _UUID_MIN = "00000000-0000-0000-0000-000000000000"


def _uuid_dash(i: Int) -> Bool:
    return i == 8 or i == 13 or i == 18 or i == 23


def _uuid_char(i: Int, b: UInt8) -> Bool:
    """Whether `b` can be byte `i` of a uuid as Spark shows it: lowercase."""
    if _uuid_dash(i):
        return b == 45
    return _is_digit(b) or (b >= 97 and b <= 102)


def _uuid_below(i: Int, b: UInt8) -> Optional[UInt8]:
    """The largest byte a uuid can have at `i` that is below `b`."""
    if _uuid_dash(i):
        return Optional[UInt8](UInt8(45)) if b > 45 else None
    if b > 102:
        return UInt8(102)
    if b > 97:
        return b - 1
    if b > 57:
        return UInt8(57)
    if b > 48:
        return b - 1
    return None


def _uuid_floor(text: String) -> Optional[String]:
    """The largest uuid, in the text form Spark compares (lowercase), that is
    at most `text` in string order; None when every uuid is above it. A uuid
    column compared with any string is then a comparison with this one."""
    var b = text.as_bytes()
    var n = min(len(b), 36)
    var i = 0
    while i < n and _uuid_char(i, b[i]):
        i += 1
    if i == 36:
        return String(text[byte=0:36])  # a uuid, or one followed by more
    # Back off from the first byte no uuid can have there (or from the end
    # of a string shorter than a uuid, which every uuid with it as a prefix
    # sorts after), to the last place a smaller byte fits.
    var j = i
    var below = _uuid_below(j, b[j]) if j < len(b) else None
    while not below:
        j -= 1
        if j < 0:
            return None
        below = _uuid_below(j, b[j])
    var out = List[UInt8](capacity=36)
    for k in range(j):
        out.append(b[k])
    out.append(below.value())
    for k in range(j + 1, 36):
        out.append(UInt8(45) if _uuid_dash(k) else UInt8(102))
    return String(unsafe_from_utf8=Span(out))


def _string_bool(text: String) -> Optional[Bool]:
    var t = String(text.strip()).lower()
    if t == "t" or t == "true" or t == "y" or t == "yes" or t == "1":
        return True
    if t == "f" or t == "false" or t == "n" or t == "no" or t == "0":
        return False
    return None


def coerce_literal(
    cmp: String, column: String, c: TableColumn, lit: Lit
) raises -> String:
    """`column cmp lit` in the filter DSL, with `lit` made the column's type
    the way Spark's coercion would, or the error Spark would raise.

    `column` is the resolved name. A column whose type this server cannot
    send (`c.supported` False) is compared untyped, and iceberg.mojo types
    the literal.
    """
    var col = _json_quote(column)
    ref f = c.field
    if not c.supported:
        return _cmp_dsl(cmp, col, _untyped(lit))
    var dt = f.dtype
    if dt == DT_LIST or dt == DT_STRUCT or dt == DT_MAP:
        raise unsupported(
            String("a filter on the ")
            + spark_type_name(f)
            + " column `"
            + column
            + "`"
        )
    var k = lit.kind

    if dt == DT_BOOL:
        if k == LK_BOOL:
            return _cmp_dsl(cmp, col, lit.text)
        if k == LK_STRING:
            var b = _string_bool(lit.text)
            if not b:
                raise _cast_invalid(lit.text, "BOOLEAN")
            return _cmp_dsl(cmp, col, "true" if b.value() else "false")
        raise _type_mismatch(column, cmp, f, lit)

    if dt == DT_INT32 or dt == DT_INT64 or dt == DT_DECIMAL128:
        var scale = f.scale if dt == DT_DECIMAL128 else 0
        var lo: Int128
        var hi: Int128
        if dt == DT_INT32:
            lo = Int128(-2147483648)
            hi = Int128(2147483647)
        elif dt == DT_INT64:
            lo = Int128(Int64.min)
            hi = Int128(Int64.max)
        else:
            hi = _pow10(f.precision) - 1
            lo = -hi
        if k == LK_INT or k == LK_DECIMAL or k == LK_DOUBLE or k == LK_STRING:
            if k == LK_STRING and dt != DT_DECIMAL128:
                # ANSI casts the string to the column's integer type.
                var n0 = _num_of(lit, _sql_type_name(f))
                if n0.scale > 0:
                    raise _cast_invalid(lit.text, _sql_type_name(f))
            var v = _scaled(_num_of(lit, _sql_type_name(f)), scale)
            return _on_grid(
                cmp, col, v, lo, hi, scale if dt == DT_DECIMAL128 else -1
            )
        raise _type_mismatch(column, cmp, f, lit)

    if dt == DT_FLOAT32 or dt == DT_FLOAT64:
        if k == LK_INT or k == LK_DECIMAL or k == LK_DOUBLE or k == LK_STRING:
            var v: Float64
            try:
                v = Float64(String(lit.text.strip()))
            except:
                raise _cast_invalid(lit.text, _sql_type_name(f))
            if isnan(v) or isinf(v):
                raise unsupported("a NaN or infinite literal in a filter")
            return _float_dsl(cmp, col, v, dt == DT_FLOAT32)
        raise _type_mismatch(column, cmp, f, lit)

    if dt == DT_DATE32:
        var lo = Int128(-2147483648)
        var hi = Int128(2147483647)
        if k == LK_DATE:
            return _cmp_dsl(cmp, col, lit.text)
        if k == LK_STRING:
            var d = parse_date(lit.text)
            if not d:
                raise _cast_invalid(lit.text, "DATE")
            return _cmp_dsl(cmp, col, String(d.value()))
        if k == LK_TIMESTAMP or k == LK_TIMESTAMP_NTZ:
            # The date is widened to midnight (UTC, the session zone).
            var t = Int128(atol(lit.text))
            comptime DAY = 86_400_000_000
            var fl = t // DAY
            return _on_grid(cmp, col, _Scaled(fl, t % DAY == 0, 0), lo, hi)
        raise _type_mismatch(column, cmp, f, lit)

    if dt == DT_TIMESTAMP:
        if k == LK_TIMESTAMP or k == LK_TIMESTAMP_NTZ:
            return _cmp_dsl(cmp, col, lit.text)
        if k == LK_DATE:
            return _cmp_dsl(
                cmp, col, String(Int64(atol(lit.text)) * 86_400_000_000)
            )
        if k == LK_STRING:
            var t = parse_timestamp(lit.text)
            if not t:
                raise _cast_invalid(
                    lit.text,
                    "TIMESTAMP" if f.tz.byte_length() > 0 else "TIMESTAMP_NTZ",
                )
            return _cmp_dsl(cmp, col, String(t.value()))
        raise _type_mismatch(column, cmp, f, lit)

    if dt == DT_BINARY:
        if k == LK_BINARY:
            return _cmp_dsl(cmp, col, _json_quote(lit.text))
        if k == LK_STRING:
            # A string is cast to its UTF-8 bytes.
            return _cmp_dsl(cmp, col, _json_quote(_hex(lit.text.as_bytes())))
        raise _type_mismatch(column, cmp, f, lit)

    if dt == DT_UTF8:
        if k != LK_STRING:
            raise _type_mismatch(column, cmp, f, lit)
        if c.type_name == "uuid":
            # Spark compares the uuid's text, so any string goes: one that is
            # not a lowercase uuid is never equal, and orders against the
            # uuids by its place among their texts.
            var fl = _uuid_floor(lit.text)
            if fl and fl.value() == lit.text:
                return _cmp_dsl(cmp, col, _json_quote(lit.text))
            var lowest = _json_quote(String(_UUID_MIN))
            if cmp == "=":
                return _cmp_dsl("<", col, lowest)  # never true
            if cmp == "!=":
                return _cmp_dsl(">=", col, lowest)  # true unless null
            if not fl:
                if cmp == "<" or cmp == "<=":
                    return _cmp_dsl("<", col, lowest)
                return _cmp_dsl(">=", col, lowest)
            var at = _json_quote(fl.value())
            if cmp == "<" or cmp == "<=":
                return _cmp_dsl("<=", col, at)
            return _cmp_dsl(">", col, at)
        return _cmp_dsl(cmp, col, _json_quote(lit.text))
    raise unsupported(String("a filter on the column `") + column + "`")


def _untyped(lit: Lit) -> String:
    """A literal as JSON with no column to type it against: what iceberg.mojo
    is handed for a column this server does not send."""
    if lit.kind == LK_STRING or lit.kind == LK_BINARY:
        return _json_quote(lit.text)
    if lit.kind == LK_DECIMAL:
        return lit.text
    return lit.text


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
    """Opaque to the server; handed back to `SparkTableSource.open`."""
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
    """How many rows the scan stops after; -1 for all."""
    var post_filter: String
    """A filter for the rows the limit let through (`limit(n).where(...)`),
    in the same DSL; `["true"]` for none."""
    var post_columns: List[String]
    """Columns `post_filter` reads that are not among `columns`: the source
    reads them too, and drops them once the filter is applied."""
    var post_limit: Int
    """At most this many of the rows `post_filter` kept; -1 for all."""

    def has_post_filter(self) -> Bool:
        return self.post_filter != '["true"]'

    def row_limit(self) -> Int:
        """How many rows the result may have, whichever limit says it."""
        if self.has_post_filter():
            return self.post_limit
        return self.limit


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


def _dsl(
    q: SparkQuery, i: Int, names: List[String], cols: List[TableColumn]
) raises -> String:
    """Node `i` in the DSL. With `cols` (the table's columns, as `names`)
    every literal is typed against its column; without, it goes as written.
    """
    ref n = q.nodes[i]
    if n.op == P_TRUE:
        return '["true"]'
    if n.op == P_FALSE:
        return '["false"]'
    if n.op == P_AND or n.op == P_OR:
        return (
            String('["and",' if n.op == P_AND else '["or",')
            + _dsl(q, n.left, names, cols)
            + ","
            + _dsl(q, n.right, names, cols)
            + "]"
        )
    if n.op == P_NOT:
        return String('["not",') + _dsl(q, n.left, names, cols) + "]"
    var k = _find_column(names, n.column)
    if k < 0:
        raise _unresolved(n.column, names)
    var col = _json_quote(names[k])
    if n.op == P_IS_NULL or n.op == P_NOT_NULL:
        if len(cols) > 0:
            var dt = cols[k].field.dtype
            if cols[k].supported and (
                dt == DT_LIST or dt == DT_STRUCT or dt == DT_MAP
            ):
                raise unsupported(
                    String("a filter on the ")
                    + spark_type_name(cols[k].field)
                    + " column `"
                    + names[k]
                    + "`"
                )
        return (
            String('["is-null",' if n.op == P_IS_NULL else '["not-null",')
            + col
            + "]"
        )
    if len(cols) > 0:
        return coerce_literal(n.cmp, names[k], cols[k], n.literal)
    return _cmp_dsl(n.cmp, col, _untyped(n.literal))


def _and_all(
    q: SparkQuery,
    roots: List[Int],
    names: List[String],
    cols: List[TableColumn],
) raises -> String:
    if len(roots) == 0:
        return '["true"]'
    var out = _dsl(q, roots[0], names, cols)
    for k in range(1, len(roots)):
        out = (
            String('["and",') + out + "," + _dsl(q, roots[k], names, cols) + "]"
        )
    return out


def filter_dsl(q: SparkQuery, names: List[String]) raises -> String:
    """Every `Filter` of `q` below its limit, ANDed, in iceberg.mojo's DSL,
    with column names resolved against `names` and literals as written."""
    return _and_all(q, q.filters, names, List[TableColumn]())


def _columns_of(
    q: SparkQuery, i: Int, names: List[String], mut out: List[String]
):
    """The resolved columns node `i` reads, added to `out` once each."""
    ref n = q.nodes[i]
    if n.op == P_AND or n.op == P_OR:
        _columns_of(q, n.left, names, out)
        _columns_of(q, n.right, names, out)
    elif n.op == P_NOT:
        _columns_of(q, n.left, names, out)
    elif n.op != P_TRUE and n.op != P_FALSE:
        var k = _find_column(names, n.column)
        if k >= 0 and not (names[k] in out):
            out.append(names[k])


def resolve(q: SparkQuery, var info: TableInfo) raises -> ResolvedScan:
    """`q` against a table: the output columns and the filters, every
    literal typed against its column.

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
                + " (supported: boolean, int, long, float, double, decimal,"
                + " date, timestamp, timestamptz, string, uuid, fixed, binary,"
                + " and list, struct and map of those); select() the others"
            )
        fields.append(c.field)
    var dsl = _and_all(q, q.filters, all_names, info.columns)
    var post = _and_all(q, q.post_filters, all_names, info.columns)
    var read = List[String]()
    for r in q.post_filters:
        _columns_of(q, r, all_names, read)
    var extra = List[String]()
    for name in read:
        if not (name in visible):
            extra.append(name)
    return ResolvedScan(
        info^, fields^, visible^, dsl^, q.limit, post^, extra^, q.post_limit
    )


# ── Spark types ─────────────────────────────────────────────────────────────


def spark_type_name(f: FieldSpec) -> String:
    """The type as Spark prints it (`printSchema`, `dtypes`)."""
    if f.dtype == DT_INT64:
        return "long"
    if f.dtype == DT_INT32:
        return "integer"
    if f.dtype == DT_FLOAT64:
        return "double"
    if f.dtype == DT_FLOAT32:
        return "float"
    if f.dtype == DT_BOOL:
        return "boolean"
    if f.dtype == DT_UTF8:
        return "string"
    if f.dtype == DT_BINARY:
        return "binary"
    if f.dtype == DT_DATE32:
        return "date"
    if f.dtype == DT_DECIMAL128:
        return (
            String("decimal(")
            + String(f.precision)
            + ","
            + String(f.scale)
            + ")"
        )
    if f.dtype == DT_TIMESTAMP:
        return "timestamp" if f.tz.byte_length() > 0 else "timestamp_ntz"
    if f.dtype == DT_LIST:
        return "array"
    if f.dtype == DT_STRUCT:
        return "struct"
    if f.dtype == DT_MAP:
        return "map"
    return "unknown"


def _spark_type(f: FieldSpec) raises -> DataType:
    var t = DataType()
    if f.dtype == DT_INT64:
        t.long = DataType_Long()
    elif f.dtype == DT_INT32:
        t.integer = DataType_Integer()
    elif f.dtype == DT_FLOAT64:
        t.double = DataType_Double()
    elif f.dtype == DT_FLOAT32:
        t.float = DataType_Float()
    elif f.dtype == DT_BOOL:
        t.boolean = DataType_Boolean()
    elif f.dtype == DT_UTF8:
        t.string = DataType_String()
    elif f.dtype == DT_BINARY:
        t.binary = DataType_Binary()
    elif f.dtype == DT_DATE32:
        t.date = DataType_Date()
    elif f.dtype == DT_DECIMAL128:
        var d = DataType_Decimal()
        d.precision = Int64(f.precision)
        d.scale = Int64(f.scale)
        t.decimal = d^
    elif f.dtype == DT_TIMESTAMP and f.unit == TU_MICRO:
        # Spark has one timestamp unit, the microsecond. A zone makes it a
        # TimestampType (an instant); none, a TimestampNTZType.
        if f.tz.byte_length() > 0:
            t.timestamp = DataType_Timestamp()
        else:
            t.timestamp_ntz = DataType_TimestampNTZ()
    elif f.dtype == DT_LIST:
        var a = DataType_Array()
        a.element_type = _spark_type(f.child(0)).encode()
        a.contains_null = f.child(0).nullable
        t.array = a^
    elif f.dtype == DT_MAP:
        var entries = f.child(0)
        var m = DataType_Map()
        m.key_type = _spark_type(entries.child(0)).encode()
        m.value_type = _spark_type(entries.child(1)).encode()
        m.value_contains_null = entries.child(1).nullable
        t.map = m^
    elif f.dtype == DT_STRUCT:
        t.struct_ = _spark_struct(f.children[])
    else:
        raise unsupported(String("the type of column `") + f.name + "`")
    return t^


def _spark_struct(fields: List[FieldSpec]) raises -> DataType_Struct:
    var st = DataType_Struct()
    for f in fields:
        var sf = DataType_StructField()
        sf.name = f.name
        sf.data_type = _spark_type(f).encode()
        sf.nullable = f.nullable
        st.fields.append(sf^)
    return st^


def spark_schema(fields: List[FieldSpec]) raises -> DataType:
    """The result schema as a Spark `StructType`."""
    var t = DataType()
    t.struct_ = _spark_struct(fields)
    return t^


def _tree(mut out: String, f: FieldSpec, prefix: String, note: String):
    """One line of `printSchema()` for `f`, then its children's.

    `note` is what follows the type: `(nullable = ...)` for a field, the
    `containsNull` / `valueContainsNull` Spark prints for an element or a
    value, nothing for a map key.
    """
    out += prefix + "|-- " + f.name + ": " + spark_type_name(f) + note + "\n"
    var inner = prefix + "|    "
    if f.dtype == DT_LIST:
        var e = f.child(0)
        e.name = "element"
        _tree(
            out,
            e,
            inner,
            String(" (containsNull = ")
            + ("true" if e.nullable else "false")
            + ")",
        )
    elif f.dtype == DT_MAP:
        var k = f.child(0).child(0)
        var v = f.child(0).child(1)
        k.name = "key"
        v.name = "value"
        _tree(out, k, inner, "")
        _tree(
            out,
            v,
            inner,
            String(" (valueContainsNull = ")
            + ("true" if v.nullable else "false")
            + ")",
        )
    elif f.dtype == DT_STRUCT:
        for c in f.children[]:
            _tree(out, c, inner, _nullable_note(c))


def _nullable_note(f: FieldSpec) -> String:
    return String(" (nullable = ") + ("true" if f.nullable else "false") + ")"


def tree_string(fields: List[FieldSpec]) -> String:
    """`printSchema()`'s text, in Spark's format."""
    var out = String("root\n")
    for f in fields:
        _tree(out, f, " ", _nullable_note(f))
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
    if scan.has_post_filter():
        out += "\n+- then Filter " + scan.post_filter
        if scan.post_limit >= 0:
            out += "\n+- then Limit " + String(scan.post_limit)
    return out + "\n"
