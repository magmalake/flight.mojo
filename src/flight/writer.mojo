"""Turn columns into an Arrow IPC stream.

`ipc.mojo` encodes the metadata; this lays out the body it describes and
drives the framing. The split matters because the metadata has to state each
buffer's offset and length *before* the body exists, so the body is laid out
first and measured, then described.

## Buffer layout

Arrow fixes how many buffers each type contributes, and the order:

| type       | buffers                                  |
|------------|------------------------------------------|
| int64      | validity, values (8 bytes each)          |
| timestamp  | validity, values (8 bytes each)          |
| float64    | validity, values (8 bytes each)          |
| int32      | validity, values (4 bytes each)          |
| date32     | validity, values (4 bytes each)          |
| float32    | validity, values (4 bytes each)          |
| decimal128 | validity, values (16 bytes each)         |
| bool       | validity, values (1 *bit* each)          |
| utf8       | validity, offsets (int32), data          |
| binary     | validity, offsets (int32), data          |
| list, map  | validity, offsets (int32); then the child |
| struct     | validity; then each child                |

Every buffer is padded to 8 bytes, because readers cast them in place. A
nested column's children come right after it, depth first: that is the
order of Arrow's field nodes and of its buffers.

A column carries its values in the list matching its type and leaves the rest
empty. A tagged union would be tidier, but this stays legible in a format
where a misplaced buffer produces silent garbage rather than an error. The
four-byte and sixteen-byte types keep their values as raw little-endian
bytes in `data`, the layout they arrive in from an Arrow array.
"""

from std.memory import bitcast, unsafe_memcpy, unsafe_memset
from std.sys import size_of

from .ipc import (
    BufferSpec,
    DT_BINARY,
    DT_BOOL,
    DT_DATE32,
    DT_DECIMAL128,
    DT_FLOAT32,
    DT_INT32,
    DT_LIST,
    DT_MAP,
    DT_STRUCT,
    DT_TIMESTAMP,
    DT_FLOAT64,
    DT_INT64,
    DT_UTF8,
    FieldSpec,
    build_record_batch_message_nodes,
    build_schema_message,
    frame_message,
    stream_end,
)


def fixed_width(dtype: Int) -> Int:
    """Bytes per value of a type kept in `Column.data`, or 0."""
    if dtype == DT_INT32 or dtype == DT_DATE32 or dtype == DT_FLOAT32:
        return 4
    if dtype == DT_DECIMAL128:
        return 16
    return 0


struct Column(Copyable, Movable):
    """One column: its type, its validity, and values in the matching list."""

    var dtype: Int
    var valid: List[Bool]
    """Per-row validity. Empty means "every row is valid"."""
    var i64: List[Int64]
    var f64: List[Float64]
    var b: List[Bool]
    var s: List[String]
    var data: List[UInt8]
    """Raw little-endian values of the 4- and 16-byte types (see
    `fixed_width`), or the value bytes of a `DT_BINARY`."""
    var offsets: List[Int32]
    """`DT_BINARY`, `DT_LIST`, `DT_MAP`: rows + 1 entries, starting at 0,
    into `data` or into the one child."""
    var children: List[Column]
    var rows: Int
    """The length of a `DT_STRUCT`, which has no buffer to count."""

    def __init__(out self, dtype: Int):
        self.dtype = dtype
        self.valid = List[Bool]()
        self.i64 = List[Int64]()
        self.f64 = List[Float64]()
        self.b = List[Bool]()
        self.s = List[String]()
        self.data = List[UInt8]()
        self.offsets = List[Int32]()
        self.children = List[Column]()
        self.rows = 0

    @staticmethod
    def int64(var values: List[Int64]) -> Column:
        var c = Column(DT_INT64)
        c.i64 = values^
        return c^

    @staticmethod
    def float64(var values: List[Float64]) -> Column:
        var c = Column(DT_FLOAT64)
        c.f64 = values^
        return c^

    @staticmethod
    def bool_(var values: List[Bool]) -> Column:
        var c = Column(DT_BOOL)
        c.b = values^
        return c^

    @staticmethod
    def timestamp(var values: List[Int64]) -> Column:
        """Epoch offsets. The unit and zone are the schema's business, not
        the values' — see `FieldSpec.unit` / `FieldSpec.tz`."""
        var c = Column(DT_TIMESTAMP)
        c.i64 = values^
        return c^

    @staticmethod
    def utf8(var values: List[String]) -> Column:
        var c = Column(DT_UTF8)
        c.s = values^
        return c^

    def length(self) raises -> Int:
        if self.dtype == DT_INT64 or self.dtype == DT_TIMESTAMP:
            return len(self.i64)
        elif self.dtype == DT_FLOAT64:
            return len(self.f64)
        elif self.dtype == DT_BOOL:
            return len(self.b)
        elif self.dtype == DT_UTF8:
            return len(self.s)
        elif (
            self.dtype == DT_BINARY
            or self.dtype == DT_LIST
            or self.dtype == DT_MAP
        ):
            return len(self.offsets) - 1 if len(self.offsets) > 0 else 0
        elif self.dtype == DT_STRUCT:
            return self.rows
        var w = fixed_width(self.dtype)
        if w > 0:
            return len(self.data) // w
        raise Error("writer: unsupported dtype " + String(self.dtype))

    def null_count(self) -> Int:
        var n = 0
        for i in range(len(self.valid)):
            if not self.valid[i]:
                n += 1
        return n


def _pad_to8(mut body: List[UInt8]):
    while len(body) % 8 != 0:
        body.append(0)


def _push_bitmap(mut body: List[UInt8], bits: List[Bool], rows: Int):
    """Write `rows` bits, LSB first within each byte, padded to 8 bytes.

    An empty `bits` means "all set", which is how a column with no nulls gets
    an all-ones validity bitmap rather than an absent one.
    """
    var nbytes = (rows + 7) // 8
    if len(bits) == 0:
        # Every row valid: all ones, with the bits past `rows` in the last
        # byte cleared. Arrow ignores them, but a reader comparing bitmaps
        # byte for byte does not, and neither does anyone reading a hex dump.
        var base = len(body)
        body.resize(unsafe_uninit_length=base + nbytes)
        unsafe_memset(
            ptr=body.unsafe_ptr().unsafe_offset(base), value=0xFF, count=nbytes
        )
        var spare = nbytes * 8 - rows
        if spare > 0 and nbytes > 0:
            body[base + nbytes - 1] = UInt8((1 << (8 - spare)) - 1)
        _pad_to8(body)
        return
    for byte_i in range(nbytes):
        var acc: UInt8 = 0
        for bit in range(8):
            var row = byte_i * 8 + bit
            if row >= rows:
                break
            var set = True if len(bits) == 0 else bits[row]
            if set:
                acc |= UInt8(1 << bit)
        body.append(acc)
    _pad_to8(body)


def _push_i64(mut body: List[UInt8], v: Int64):
    var u = UInt64(v)
    for i in range(8):
        body.append(UInt8((u >> UInt64(i * 8)) & 0xFF))


def _push_i32(mut body: List[UInt8], v: Int):
    var u = UInt32(v)
    for i in range(4):
        body.append(UInt8((u >> UInt32(i * 8)) & 0xFF))


def _push_f64(mut body: List[UInt8], v: Float64):
    _push_i64(body, Int64(bitcast[DType.int64](v)))


def _push_fixed[T: Copyable](mut body: List[UInt8], values: List[T]):
    """A whole fixed-width values buffer, in one copy.

    Arrow IPC is little-endian and so is every platform this builds for, so
    the list is already the buffer: what the shift-per-byte loop above spells
    out, eight times per value, is a `memcpy`. On a million-row batch that is
    the difference between the encoder costing more than the scan and costing
    nothing worth measuring.
    """
    var n = len(values) * size_of[T]()
    if n == 0:
        return
    var base = len(body)
    body.resize(unsafe_uninit_length=base + n)
    unsafe_memcpy(
        dest=body.unsafe_ptr().unsafe_offset(base),
        src=values.unsafe_ptr().unsafe_bitcast[UInt8](),
        count=n,
    )


def empty_column(field: FieldSpec) -> Column:
    """A column of no rows shaped like `field`, children included: what an
    empty batch of a nested type still has to describe."""
    var c = Column(field.dtype)
    if (
        field.dtype == DT_BINARY
        or field.dtype == DT_LIST
        or field.dtype == DT_MAP
    ):
        c.offsets.append(0)
    for i in range(field.num_children()):
        c.children.append(empty_column(field.child(i)))
    return c^


def head(col: Column, n: Int) raises -> Column:
    """The first `n` rows of a column (all of it if it is shorter)."""
    return slice_rows(col, 0, n)


def slice_rows(col: Column, start: Int, n: Int) raises -> Column:
    """Rows `start` to `start + n` of a column (fewer at its end), children
    and offsets included, the offsets rebased to start at 0."""
    var rows = max(0, min(n, col.length() - start))
    var h = Column(col.dtype)
    h.rows = rows
    if len(col.valid) > 0:
        h.valid.extend(Span(col.valid)[start : start + rows])
    if len(col.i64) > 0:
        h.i64.extend(Span(col.i64)[start : start + rows])
    if len(col.f64) > 0:
        h.f64.extend(Span(col.f64)[start : start + rows])
    if len(col.b) > 0:
        h.b.extend(Span(col.b)[start : start + rows])
    for i in range(start, min(start + rows, len(col.s))):
        h.s.append(col.s[i])
    var w = fixed_width(col.dtype)
    if w > 0:
        h.data.extend(Span(col.data)[start * w : (start + rows) * w])
    elif col.dtype == DT_BINARY or col.dtype == DT_LIST or col.dtype == DT_MAP:
        if len(col.offsets) == 0:
            h.offsets.append(0)
            if col.dtype != DT_BINARY:
                h.children.append(slice_rows(col.children[0], 0, 0))
            return h^
        var base = col.offsets[start]
        for i in range(rows + 1):
            h.offsets.append(col.offsets[start + i] - base)
        var end = Int(col.offsets[start + rows])
        if col.dtype == DT_BINARY:
            h.data.extend(Span(col.data)[Int(base) : end])
        else:
            h.children.append(
                slice_rows(col.children[0], Int(base), end - Int(base))
            )
    elif col.dtype == DT_STRUCT:
        for c in col.children:
            h.children.append(slice_rows(c, start, rows))
    return h^


def approx_bytes(col: Column) -> Int:
    """About how many bytes the column takes in an Arrow record batch: what
    deciding how to split a batch needs, without encoding it."""
    var n = len(col.valid) // 8 + len(col.i64) * 8 + len(col.f64) * 8
    n += len(col.b) // 8 + len(col.data) + len(col.offsets) * 4
    for s in col.s:
        n += s.byte_length() + 4
    for c in col.children:
        n += approx_bytes(c)
    return n


@fieldwise_init
struct _Layout(Movable):
    """What laying out a batch's body accumulates: the body, and one entry
    per field node and per buffer, in Arrow's depth-first order."""

    var body: List[UInt8]
    var specs: List[BufferSpec]
    var node_lengths: List[Int]
    var null_counts: List[Int]


def _push_offsets(mut body: List[UInt8], offsets: List[Int32], rows: Int):
    if len(offsets) == 0:
        # No rows, or the column never got its leading 0: one zero offset.
        _push_i32(body, 0)
    else:
        _push_fixed(body, offsets)
    _pad_to8(body)


def _lay_out(mut out: _Layout, field: FieldSpec, col: Column) raises:
    var rows = col.length()
    out.node_lengths.append(rows)
    out.null_counts.append(col.null_count())

    var start = len(out.body)
    _push_bitmap(out.body, col.valid, rows)
    out.specs.append(BufferSpec(start, len(out.body) - start))

    if col.dtype == DT_INT64 or col.dtype == DT_TIMESTAMP:
        # A timestamp is an int64 on the wire; only the schema knows it
        # means a moment rather than a number.
        start = len(out.body)
        _push_fixed(out.body, col.i64)
        _pad_to8(out.body)
        out.specs.append(BufferSpec(start, len(out.body) - start))
    elif col.dtype == DT_FLOAT64:
        start = len(out.body)
        _push_fixed(out.body, col.f64)
        _pad_to8(out.body)
        out.specs.append(BufferSpec(start, len(out.body) - start))
    elif col.dtype == DT_BOOL:
        start = len(out.body)
        _push_bitmap(out.body, col.b, rows)
        out.specs.append(BufferSpec(start, len(out.body) - start))
    elif col.dtype == DT_UTF8:
        # offsets carry rows+1 entries: the trailing one is the total
        # byte length, which is how a reader sizes the last string.
        start = len(out.body)
        var running = 0
        _push_i32(out.body, 0)
        for i in range(rows):
            running += len(col.s[i].as_bytes())
            _push_i32(out.body, running)
        _pad_to8(out.body)
        out.specs.append(BufferSpec(start, len(out.body) - start))

        start = len(out.body)
        for i in range(rows):
            var sb = col.s[i].as_bytes()
            for k in range(len(sb)):
                out.body.append(sb[k])
        _pad_to8(out.body)
        out.specs.append(BufferSpec(start, len(out.body) - start))
    elif fixed_width(col.dtype) > 0:
        start = len(out.body)
        _push_fixed(out.body, col.data)
        _pad_to8(out.body)
        out.specs.append(BufferSpec(start, len(out.body) - start))
    elif col.dtype == DT_BINARY:
        start = len(out.body)
        _push_offsets(out.body, col.offsets, rows)
        out.specs.append(BufferSpec(start, len(out.body) - start))
        start = len(out.body)
        _push_fixed(out.body, col.data)
        _pad_to8(out.body)
        out.specs.append(BufferSpec(start, len(out.body) - start))
    elif col.dtype == DT_LIST or col.dtype == DT_MAP:
        start = len(out.body)
        _push_offsets(out.body, col.offsets, rows)
        out.specs.append(BufferSpec(start, len(out.body) - start))
        if len(col.children) != 1 or field.num_children() != 1:
            raise Error("writer: a list or map needs exactly one child")
        _lay_out(out, field.child(0), col.children[0])
    elif col.dtype == DT_STRUCT:
        if len(col.children) != field.num_children():
            raise Error("writer: struct children do not match its fields")
        for i in range(len(col.children)):
            if col.children[i].length() != rows:
                raise Error("writer: a struct child has a different length")
            _lay_out(out, field.child(i), col.children[i])
    else:
        raise Error("writer: unsupported dtype " + String(col.dtype))


def encode_batch(
    fields: List[FieldSpec], columns: List[Column]
) raises -> Tuple[List[UInt8], List[UInt8]]:
    """Lay out the body and encode the matching `RecordBatch` message.

    Returns `(metadata, body)`, unframed.
    """
    if len(fields) != len(columns):
        raise Error("writer: field/column count mismatch")
    if len(columns) == 0:
        raise Error("writer: a batch needs at least one column")

    var rows = columns[0].length()
    for i in range(len(columns)):
        if columns[i].length() != rows:
            raise Error("writer: columns have differing lengths")

    var out = _Layout(
        List[UInt8](), List[BufferSpec](), List[Int](), List[Int]()
    )
    for ci in range(len(columns)):
        if columns[ci].dtype != fields[ci].dtype:
            raise Error(
                String("writer: column ")
                + fields[ci].name
                + " does not have its field's type"
            )
        _lay_out(out, fields[ci], columns[ci])

    var meta = build_record_batch_message_nodes(
        rows, out.node_lengths, out.null_counts, out.specs, len(out.body)
    )
    var body = List[UInt8]()
    swap(body, out.body)
    return (meta^, body^)


def write_stream(
    fields: List[FieldSpec], batches: List[List[Column]]
) raises -> List[UInt8]:
    """Encode a complete IPC stream: schema, each batch, end marker."""
    var out = List[UInt8]()

    var schema = build_schema_message(fields)
    var empty = List[UInt8]()
    var framed = frame_message(Span(schema), Span(empty))
    for i in range(len(framed)):
        out.append(framed[i])

    for bi in range(len(batches)):
        var pair = encode_batch(fields, batches[bi])
        var meta = pair[0].copy()
        var body = pair[1].copy()
        var f = frame_message(Span(meta), Span(body))
        for i in range(len(f)):
            out.append(f[i])

    var tail = stream_end()
    for i in range(len(tail)):
        out.append(tail[i])
    return out^
