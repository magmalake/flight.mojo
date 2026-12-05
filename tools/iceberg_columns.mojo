"""Arrow arrays off an Iceberg scan, as the IPC writer's `Column`s.

Shared by the two servers in `tools/`: `serve_iceberg.mojo` (Flight) and
`serve_spark.mojo` (Spark Connect). Like them it lives in `tools/` because it
needs iceberg.mojo's read stack, which the library in `src/` does not depend
on.
"""

from std.memory import unsafe_memcpy
from std.sys import size_of

from arrow_mlake.arrow import (
    AT_BOOL,
    AT_FLOAT64,
    AT_INT64,
    AT_TIMESTAMP,
    AT_UTF8,
    ArrayData,
    bit_get,
)

from flight.ipc import DT_BOOL, DT_FLOAT64, DT_INT64, DT_TIMESTAMP, DT_UTF8
from flight.writer import Column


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
