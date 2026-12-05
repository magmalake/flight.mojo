"""Arrow IPC stream writing: `Schema` and `RecordBatch` messages.

This is what Flight actually puts on the wire. `FlightData.data_header` is one
of these flatbuffer `Message`s and `data_body` is the buffers it describes, so
without an IPC writer a Flight server has nothing to send — the C Data
Interface that `arrow-mlake` provides hands pointers to another library *in the
same process*, which is a different problem.

## The framing

Each message in a stream is::

    ffffffff                  continuation marker
    <int32 metadata_size>     little-endian, and a multiple of 8
    <flatbuffer Message>      padded out to metadata_size
    <body>                    RecordBatch only; padded to a multiple of 8

and the stream ends with a continuation marker followed by a zero length. The
8-byte padding is not decoration: readers memory-map the body and cast buffers
in place, so every buffer must land on an 8-byte boundary.

## What is supported

`int32`, `int64`, `float32`, `float64`, `bool`, `utf8`, `binary`, `date32`,
`decimal128` and `timestamp`, and the nested `list`, `struct` and `map` of
any of them. Each column is written as the buffers Arrow specifies: a
validity bitmap, then values, plus offsets for `utf8`, `binary`, `list` and
`map`; a nested column's children follow it, depth first, which is the order
Arrow lists field nodes and buffers in. Nulls are always given a bitmap even
when the column has none, because the alternative — a length-zero buffer —
is legal but has caught readers out.

Dictionaries, unions and compression are not implemented, and a batch using
them is rejected rather than half-written.
"""


from std.memory import ArcPointer, unsafe_memcpy
from .flatbuf import FlatBufferBuilder

# org.apache.arrow.flatbuf.MetadataVersion
comptime METADATA_V5: Int = 4

# org.apache.arrow.flatbuf.MessageHeader union tags
comptime HEADER_SCHEMA: UInt8 = 1
comptime HEADER_RECORD_BATCH: UInt8 = 3

# org.apache.arrow.flatbuf.Type union tags
comptime TYPE_INT: UInt8 = 2
comptime TYPE_FLOATING_POINT: UInt8 = 3
comptime TYPE_BINARY: UInt8 = 4
comptime TYPE_UTF8: UInt8 = 5
comptime TYPE_BOOL: UInt8 = 6
comptime TYPE_DECIMAL: UInt8 = 7
comptime TYPE_DATE: UInt8 = 8
comptime TYPE_TIMESTAMP: UInt8 = 10
comptime TYPE_LIST: UInt8 = 12
comptime TYPE_STRUCT: UInt8 = 13
comptime TYPE_MAP: UInt8 = 17

# org.apache.arrow.flatbuf.Precision
comptime PRECISION_SINGLE: Int = 1
comptime PRECISION_DOUBLE: Int = 2

comptime ENDIANNESS_LITTLE: Int = 0

# The column types this writer understands.
comptime DT_INT64: Int = 0
comptime DT_FLOAT64: Int = 1
comptime DT_BOOL: Int = 2
comptime DT_UTF8: Int = 3
comptime DT_TIMESTAMP: Int = 4
"""Microsecond-or-whatever-unit epoch offsets, stored exactly like `int64`.

The unit and timezone live in the *schema*, not the values, which is why this
needs a `FieldSpec` that carries them while the other types do not.
"""
comptime DT_INT32: Int = 5
comptime DT_FLOAT32: Int = 6
comptime DT_DATE32: Int = 7
"""Days since the epoch, as an `int32`."""
comptime DT_DECIMAL128: Int = 8
"""16-byte little-endian two's complement unscaled values; `FieldSpec`
carries the precision and scale."""
comptime DT_BINARY: Int = 9
comptime DT_LIST: Int = 10
"""One child, the element. Offsets, like `utf8`'s, index the child."""
comptime DT_STRUCT: Int = 11
"""One child per field, each as long as the struct."""
comptime DT_MAP: Int = 12
"""One child, a non-null struct of `key` and `value`, indexed by offsets."""

# Arrow TimeUnit, and identical to arrow-mlake's TU_* — so a unit read off a
# scanned column passes straight through without translation.
comptime TU_SECOND: Int = 0
comptime TU_MILLI: Int = 1
comptime TU_MICRO: Int = 2
comptime TU_NANO: Int = 3


struct FieldSpec(Copyable, ImplicitlyCopyable, Movable):
    """One column's name, type and nullability, as the schema will state it.

    `unit` and `tz` are only read for `DT_TIMESTAMP`, `precision` and `scale`
    only for `DT_DECIMAL128`, `children` only for the nested types; every
    other type ignores them. They are fields rather than separate specs
    because a schema is a list of columns, and a list wants one element type.
    """

    var name: String
    var dtype: Int
    var nullable: Bool
    var unit: Int
    """Arrow `TimeUnit`, read only for `DT_TIMESTAMP`."""
    var tz: String
    """IANA zone name, or empty for a timestamp without one. Iceberg's
    `timestamptz` is UTC and its `timestamp` has no zone; the difference is
    carried here rather than by shifting the values."""
    var precision: Int
    var scale: Int
    var children: ArcPointer[List[FieldSpec]]
    """A list's element, a struct's fields, a map's one `entries` struct.
    Shared rather than owned so a spec stays cheap to copy."""

    def __init__(
        out self,
        name: String,
        dtype: Int,
        nullable: Bool,
        unit: Int,
        tz: String,
    ):
        self.name = name
        self.dtype = dtype
        self.nullable = nullable
        self.unit = unit
        self.tz = tz
        self.precision = 0
        self.scale = 0
        self.children = ArcPointer(List[FieldSpec]())

    @staticmethod
    def decimal(
        name: String, precision: Int, scale: Int, nullable: Bool
    ) -> FieldSpec:
        var f = FieldSpec.simple(name, DT_DECIMAL128, nullable)
        f.precision = precision
        f.scale = scale
        return f

    @staticmethod
    def nested(
        name: String, dtype: Int, nullable: Bool, var children: List[FieldSpec]
    ) -> FieldSpec:
        """A `DT_LIST` (one child), `DT_STRUCT` or `DT_MAP` (one non-null
        struct child of `key` and `value`, see `map_of`)."""
        var f = FieldSpec.simple(name, dtype, nullable)
        f.children = ArcPointer(children^)
        return f

    @staticmethod
    def map_of(
        name: String, key: FieldSpec, value: FieldSpec, nullable: Bool
    ) -> FieldSpec:
        """A map, with the `entries` struct Arrow puts between it and its key
        and value. The key is never null."""
        var k = key
        k.name = "key"
        k.nullable = False
        var v = value
        v.name = "value"
        var kv = List[FieldSpec]()
        kv.append(k)
        kv.append(v)
        var entries = List[FieldSpec]()
        entries.append(FieldSpec.nested("entries", DT_STRUCT, False, kv^))
        return FieldSpec.nested(name, DT_MAP, nullable, entries^)

    def child(self, i: Int) -> FieldSpec:
        return self.children[][i]

    def num_children(self) -> Int:
        return len(self.children[])

    @staticmethod
    def simple(name: String, dtype: Int, nullable: Bool) -> FieldSpec:
        """A column whose type needs no unit or timezone.

        Everything except `DT_TIMESTAMP`. The unit is filled with microseconds
        so the field is never uninitialised, and is ignored for these types.
        """
        return FieldSpec(name, dtype, nullable, TU_MICRO, String(""))


def _pad8(n: Int) -> Int:
    """Round up to the next multiple of 8."""
    return (n + 7) & ~7


def _append(mut out: List[UInt8], src: Span[UInt8, _]):
    """Append `src` whole.

    On the framing path `src` is an entire record-batch body, so a byte at a
    time is a scalar pass over everything the server is about to send — it
    cost more than reading the rows did.
    """
    var n = len(src)
    if n == 0:
        return
    var base = len(out)
    out.resize(unsafe_uninit_length=base + n)
    unsafe_memcpy(
        dest=out.unsafe_ptr().unsafe_offset(base), src=src.unsafe_ptr(), count=n
    )


def _append_i32_le(mut out: List[UInt8], v: Int):
    var u = UInt32(v)
    for i in range(4):
        out.append(UInt8((u >> UInt32(i * 8)) & 0xFF))


def _pad_to8(mut out: List[UInt8]):
    while len(out) % 8 != 0:
        out.append(0)


# ── schema ───────────────────────────────────────────────────────────────


def _build_type(
    mut b: FlatBufferBuilder, dtype: Int, unit: Int, tz: String
) raises -> Int:
    """Write the type table for one column and return its offset."""
    if dtype == DT_TIMESTAMP:
        # Timestamp { unit: TimeUnit, timezone: string }. The string has to be
        # written before the table that points at it — offsets only ever point
        # backwards — and an empty zone is left absent rather than written as
        # "", because absent is how Arrow spells "no timezone" and an empty
        # string would be a zone whose name happens to be blank.
        var tz_off = 0
        if len(tz.as_bytes()) > 0:
            tz_off = b.create_string(tz)
        b.start_table(2)
        b.add_i16(0, unit, TU_SECOND)
        b.add_offset(1, tz_off)
        return b.end_table()
    if dtype == DT_INT64 or dtype == DT_INT32:
        b.start_table(2)  # Int { bitWidth, is_signed }
        b.add_i32(0, 64 if dtype == DT_INT64 else 32)
        b.add_bool(1, True)
        return b.end_table()
    elif dtype == DT_FLOAT64 or dtype == DT_FLOAT32:
        b.start_table(1)  # FloatingPoint { precision }
        b.add_i16(
            0, PRECISION_DOUBLE if dtype == DT_FLOAT64 else PRECISION_SINGLE
        )
        return b.end_table()
    elif dtype == DT_DATE32:
        # Date { unit }. DAY is 0, but the schema's default is MILLISECOND,
        # so the 0 has to be written: left out, the column reads as date64.
        b.start_table(1)
        b.add_i16(0, 0, default=1)
        return b.end_table()
    elif (
        dtype == DT_UTF8
        or dtype == DT_BOOL
        or dtype == DT_BINARY
        or dtype == DT_LIST
        or dtype == DT_STRUCT
    ):
        b.start_table(0)  # Utf8 {}, Bool {}, Binary {}, List {}, Struct_ {}
        return b.end_table()
    elif dtype == DT_MAP:
        b.start_table(1)  # Map { keysSorted }, false
        return b.end_table()
    raise Error("ipc: unsupported dtype " + String(dtype))


def _build_decimal(mut b: FlatBufferBuilder, f: FieldSpec) raises -> Int:
    # Decimal { precision, scale, bitWidth }; bitWidth defaults to 128 and is
    # written anyway, since a reader older than the default would want it.
    b.start_table(3)
    b.add_i32(0, f.precision)
    b.add_i32(1, f.scale)
    b.add_i32(2, 128)
    return b.end_table()


def _type_tag(dtype: Int) raises -> UInt8:
    if dtype == DT_INT64 or dtype == DT_INT32:
        return TYPE_INT
    elif dtype == DT_FLOAT64 or dtype == DT_FLOAT32:
        return TYPE_FLOATING_POINT
    elif dtype == DT_UTF8:
        return TYPE_UTF8
    elif dtype == DT_BOOL:
        return TYPE_BOOL
    elif dtype == DT_TIMESTAMP:
        return TYPE_TIMESTAMP
    elif dtype == DT_DATE32:
        return TYPE_DATE
    elif dtype == DT_DECIMAL128:
        return TYPE_DECIMAL
    elif dtype == DT_BINARY:
        return TYPE_BINARY
    elif dtype == DT_LIST:
        return TYPE_LIST
    elif dtype == DT_STRUCT:
        return TYPE_STRUCT
    elif dtype == DT_MAP:
        return TYPE_MAP
    raise Error("ipc: unsupported dtype " + String(dtype))


def _build_field(mut b: FlatBufferBuilder, f: FieldSpec) raises -> Int:
    """One `Field` table, its children built first: a table cannot be
    started while another is open, and offsets only point backwards."""
    var kids = List[Int]()
    for i in range(f.num_children()):
        kids.append(_build_field(b, f.child(i)))
    var kids_off = b.create_offset_vector(kids) if len(kids) > 0 else 0
    var name_off = b.create_string(f.name)
    var type_off: Int
    if f.dtype == DT_DECIMAL128:
        type_off = _build_decimal(b, f)
    else:
        type_off = _build_type(b, f.dtype, f.unit, f.tz)
    # Field { name, nullable, type_type, type, dictionary, children, ... }
    b.start_table(7)
    b.add_offset(0, name_off)
    b.add_bool(1, f.nullable)
    b.add_u8(2, _type_tag(f.dtype))
    b.add_offset(3, type_off)
    b.add_offset(5, kids_off)
    return b.end_table()


def build_schema_message(fields: List[FieldSpec]) raises -> List[UInt8]:
    """Encode a `Message` wrapping a `Schema`, without stream framing."""
    var b = FlatBufferBuilder()

    # Children first: every offset must already exist before the table that
    # refers to it, because offsets only ever point backwards.
    var field_offsets = List[Int]()
    for i in range(len(fields)):
        field_offsets.append(_build_field(b, fields[i]))

    var fields_vec = b.create_offset_vector(field_offsets)

    # Schema { endianness, fields, custom_metadata, features }
    b.start_table(4)
    b.add_i16(0, ENDIANNESS_LITTLE)
    b.add_offset(1, fields_vec)
    var schema_off = b.end_table()

    # Message { version, header_type, header, bodyLength, custom_metadata }
    b.start_table(5)
    b.add_i16(0, METADATA_V5)
    b.add_u8(1, HEADER_SCHEMA)
    b.add_offset(2, schema_off)
    b.add_i64(3, 0)
    var msg = b.end_table()

    return b.finish(msg)


# ── record batch ─────────────────────────────────────────────────────────


@fieldwise_init
struct BufferSpec(Copyable, ImplicitlyCopyable, Movable):
    """Where one buffer sits in the message body."""

    var offset: Int
    var length: Int


def build_record_batch_message(
    length: Int,
    null_counts: List[Int],
    buffers: List[BufferSpec],
    body_length: Int,
) raises -> List[UInt8]:
    """Encode a `Message` wrapping a `RecordBatch` of flat columns, every
    field node `length` rows long."""
    var lengths = List[Int]()
    for _ in range(len(null_counts)):
        lengths.append(length)
    return build_record_batch_message_nodes(
        length, lengths, null_counts, buffers, body_length
    )


def build_record_batch_message_nodes(
    length: Int,
    node_lengths: List[Int],
    null_counts: List[Int],
    buffers: List[BufferSpec],
    body_length: Int,
) raises -> List[UInt8]:
    """Encode a `Message` wrapping a `RecordBatch`, one field node per entry
    of `node_lengths`: a nested column's children have lengths of their own.

    `nodes` and `buffers` are vectors of *structs*, which FlatBuffers stores
    inline rather than by reference — so they are written directly into the
    vector, back to front, with no child tables.
    """
    var b = FlatBufferBuilder()

    # buffers: [Buffer { offset: long, length: long }]
    b.start_vector(16, len(buffers), 8)
    for i in range(len(buffers) - 1, -1, -1):
        b.prepend_i64(buffers[i].length)
        b.prepend_i64(buffers[i].offset)
    var buffers_vec = b.end_vector()

    # nodes: [FieldNode { length: long, null_count: long }]
    b.start_vector(16, len(null_counts), 8)
    for i in range(len(null_counts) - 1, -1, -1):
        b.prepend_i64(null_counts[i])
        b.prepend_i64(node_lengths[i])
    var nodes_vec = b.end_vector()

    # RecordBatch { length, nodes, buffers, compression, variadic }
    b.start_table(5)
    b.add_i64(0, length)
    b.add_offset(1, nodes_vec)
    b.add_offset(2, buffers_vec)
    var rb_off = b.end_table()

    b.start_table(5)
    b.add_i16(0, METADATA_V5)
    b.add_u8(1, HEADER_RECORD_BATCH)
    b.add_offset(2, rb_off)
    b.add_i64(3, body_length)
    var msg = b.end_table()

    return b.finish(msg)


# ── stream framing ───────────────────────────────────────────────────────


def frame_message(
    metadata: Span[UInt8, _], body: Span[UInt8, _]
) raises -> List[UInt8]:
    """Wrap one encoded message in the stream framing.

    The metadata length written is the *padded* length, so that the body — and
    therefore every buffer in it — starts 8-byte aligned.
    """
    var out = List[UInt8]()
    var padded = _pad8(len(metadata))

    for _ in range(4):
        out.append(0xFF)  # continuation marker
    _append_i32_le(out, padded)
    _append(out, metadata)
    while len(out) % 8 != 0:
        out.append(0)
    if len(body) > 0:
        _append(out, body)
        _pad_to8(out)
    return out^


def stream_end() -> List[UInt8]:
    """The end-of-stream marker: continuation followed by a zero length."""
    var out = List[UInt8]()
    for _ in range(4):
        out.append(0xFF)
    _append_i32_le(out, 0)
    return out^
