"""Arrow arrays off an Iceberg scan, as the IPC writer's `Column`s.

Shared by the two servers in `tools/`: `serve_iceberg.mojo` (Flight) uses
`to_column`, `serve_spark.mojo` (Spark Connect) `spark_column`, which covers
every type the Spark server sends. Like them it lives in `tools/` because it
needs iceberg.mojo's read stack, which the library in `src/` does not depend
on.
"""

from std.memory import unsafe_memcpy
from std.sys import size_of

from arrow_mlake.arrow import (
    AT_BOOL,
    AT_FIXED_SIZE_BINARY,
    AT_FLOAT64,
    AT_INT64,
    AT_TIMESTAMP,
    AT_UTF8,
    ArrayArena,
    ArrayData,
    bit_get,
)

from flight.ipc import (
    DT_BINARY,
    DT_BOOL,
    DT_FLOAT64,
    DT_INT64,
    DT_LIST,
    DT_MAP,
    DT_STRUCT,
    DT_TIMESTAMP,
    DT_UTF8,
    FieldSpec,
)
from flight.writer import Column, fixed_width


def dtype_of(a: ArrayData) raises -> Int:
    if a.type.id == AT_INT64:
        return DT_INT64
    elif a.type.id == AT_FLOAT64:
        return DT_FLOAT64
    elif a.type.id == AT_BOOL:
        return DT_BOOL
    elif a.type.id == AT_UTF8:
        return DT_UTF8
    elif a.type.id == AT_TIMESTAMP:
        return DT_TIMESTAMP
    raise Error(
        String("flight: column '")
        + a.name
        + String("' has Arrow type ")
        + String(a.type.id)
        + String(", which this IPC writer does not encode")
    )


def _fill_i64(mut out: List[Int64], buf: Span[UInt8, _], length: Int) raises:
    """`length` int64s out of an Arrow buffer, in one copy."""
    var n = length * size_of[Int64]()
    if n == 0:
        return
    if len(buf) < n:
        raise Error("flight: values buffer is shorter than the array")
    out.resize(unsafe_uninit_length=length)
    unsafe_memcpy(
        dest=out.unsafe_ptr().unsafe_bitcast[UInt8](),
        src=buf.unsafe_ptr(),
        count=n,
    )


def _fill_f64(mut out: List[Float64], buf: Span[UInt8, _], length: Int) raises:
    """`length` float64s out of an Arrow buffer, in one copy.

    Two functions rather than one generic: `resize(unsafe_uninit_length=)`
    wants a concrete element type to prove itself against, and there are
    exactly two fixed-width types this writer encodes.
    """
    var n = length * size_of[Float64]()
    if n == 0:
        return
    if len(buf) < n:
        raise Error("flight: values buffer is shorter than the array")
    out.resize(unsafe_uninit_length=length)
    unsafe_memcpy(
        dest=out.unsafe_ptr().unsafe_bitcast[UInt8](),
        src=buf.unsafe_ptr(),
        count=n,
    )


def to_column(a: ArrayData) raises -> Column:
    """Copy one Arrow array into a `Column`.

    A copy, not a view: `Column` holds typed lists while `ArrayData` holds raw
    buffers. Passing the buffers straight through would avoid this and is the
    obvious optimisation once the shape is settled — the bytes are already in
    Arrow layout, which is the whole point of the format.

    Until then the copy is at least one copy: a fixed-width Arrow buffer and
    the `List` that receives it have the same little-endian layout, so this is
    a `memcpy` rather than a load and an append per value.
    """
    var dt = dtype_of(a)
    var col: Column

    if dt == DT_INT64 or dt == DT_TIMESTAMP:
        var v = List[Int64]()
        _fill_i64(v, Span(a.values), a.length)
        col = Column.int64(v^) if dt == DT_INT64 else Column.timestamp(v^)
    elif dt == DT_FLOAT64:
        var v = List[Float64]()
        _fill_f64(v, Span(a.values), a.length)
        col = Column.float64(v^)
    elif dt == DT_BOOL:
        var v = List[Bool]()
        var buf = Span(a.values)
        for i in range(a.length):
            v.append(bit_get(buf, i))
        col = Column.bool_(v^)
    else:
        # utf8: offsets index into the value bytes; offsets[i+1] - offsets[i]
        # is the length, which is how a zero-length string stays distinct from
        # a null.
        var v = List[String]()
        for i in range(a.length):
            var start = Int(a.offsets[i])
            var end = Int(a.offsets[i + 1])
            var b = List[UInt8]()
            for k in range(start, end):
                b.append(a.values[k])
            v.append(String(unsafe_from_utf8=Span(b)))
        col = Column.utf8(v^)

    # Validity travels with the values: a batch that drops it would report
    # nulls as whatever the value buffer happened to hold.
    if a.null_count > 0:
        var valid = List[Bool]()
        var vb = Span(a.validity)
        for i in range(a.length):
            valid.append(bit_get(vb, i))
        col.valid = valid^
    return col^


# ── the Spark Connect server's columns ─────────────────────────────────────


def _validity(a: ArrayData, mut col: Column):
    if a.null_count > 0 and len(a.validity) > 0:
        var valid = List[Bool](capacity=a.length)
        var vb = Span(a.validity)
        for i in range(a.length):
            valid.append(bit_get(vb, i))
        col.valid = valid^


def _offsets(a: ArrayData) raises -> List[Int32]:
    """`a`'s offsets, 32-bit and starting at 0, whichever width it has."""
    var out = List[Int32](capacity=a.length + 1)
    if len(a.offsets) > 0:
        var base = a.offsets[0]
        for i in range(a.length + 1):
            out.append(a.offsets[i] - base)
    elif len(a.large_offsets) > 0:
        var base = a.large_offsets[0]
        for i in range(a.length + 1):
            var v = a.large_offsets[i] - base
            if v > Int64(Int32.max):
                raise Error("flight: a column is too large for 32-bit offsets")
            out.append(Int32(v))
    else:
        for _ in range(a.length + 1):
            out.append(0)
    return out^


def _value_base(a: ArrayData) -> Int:
    if len(a.offsets) > 0:
        return Int(a.offsets[0])
    if len(a.large_offsets) > 0:
        return Int(a.large_offsets[0])
    return 0


def _uuid_text(b: Span[UInt8, _]) -> String:
    comptime HEX = "0123456789abcdef"
    var out = String("")
    for i in range(16):
        if i == 4 or i == 6 or i == 8 or i == 10:
            out += "-"
        out += String(HEX[byte=Int(b[i] >> 4)])
        out += String(HEX[byte=Int(b[i] & 0xF)])
    return out


def spark_column(
    arena: ArrayArena, node: Int, field: FieldSpec
) raises -> Column:
    """Copy one Arrow array, children included, into a `Column` of `field`'s
    type: the type Spark gives the Iceberg column, which is not always the
    Arrow type the scan produced (a `uuid` is a string, a `fixed` a binary).
    """
    ref a = arena.nodes[node]
    var dt = field.dtype
    var col = Column(dt)
    col.rows = a.length
    _validity(a, col)
    if dt == DT_INT64 or dt == DT_TIMESTAMP:
        _fill_i64(col.i64, Span(a.values), a.length)
    elif dt == DT_FLOAT64:
        _fill_f64(col.f64, Span(a.values), a.length)
    elif dt == DT_BOOL:
        var buf = Span(a.values)
        for i in range(a.length):
            col.b.append(bit_get(buf, i))
    elif fixed_width(dt) > 0:
        var n = a.length * fixed_width(dt)
        if len(a.values) < n:
            raise Error("flight: values buffer is shorter than the array")
        col.data.extend(Span(a.values)[0:n])
    elif dt == DT_UTF8:
        if a.type.id == AT_FIXED_SIZE_BINARY and a.type.byte_width == 16:
            # Iceberg's uuid, which Spark reads as a string.
            for i in range(a.length):
                if len(col.valid) > 0 and not col.valid[i]:
                    col.s.append(String(""))
                else:
                    col.s.append(
                        _uuid_text(Span(a.values)[i * 16 : i * 16 + 16])
                    )
        else:
            var offs = _offsets(a)
            var base = _value_base(a)
            for i in range(a.length):
                var start = base + Int(offs[i])
                var end = base + Int(offs[i + 1])
                col.s.append(String(unsafe_from_utf8=Span(a.values)[start:end]))
    elif dt == DT_BINARY:
        if a.type.id == AT_FIXED_SIZE_BINARY:
            var w = a.type.byte_width
            col.offsets.append(0)
            for i in range(a.length):
                col.offsets.append(Int32((i + 1) * w))
            col.data.extend(Span(a.values)[0 : a.length * w])
        else:
            col.offsets = _offsets(a)
            var base = _value_base(a)
            var end = base + Int(col.offsets[len(col.offsets) - 1])
            col.data.extend(Span(a.values)[base:end])
    elif dt == DT_LIST or dt == DT_MAP:
        if _value_base(a) != 0:
            raise Error("flight: a list whose offsets do not start at 0")
        col.offsets = _offsets(a)
        col.children.append(spark_column(arena, a.children[0], field.child(0)))
    elif dt == DT_STRUCT:
        if len(a.children) != field.num_children():
            raise Error("flight: a struct with other fields than its type")
        for i in range(len(a.children)):
            col.children.append(
                spark_column(arena, a.children[i], field.child(i))
            )
    else:
        raise Error(String("flight: no Spark column for dtype ") + String(dt))
    return col^
