"""Write the two extra tables the Spark Connect gate reads, with PyIceberg.

`db.types` has a column of every Iceberg type the server sends to Spark, a
null in each, over two data files. `db.big` is large enough that a result
built whole in memory would show: `BIG_ROWS` rows (about 70 bytes each) in
`BIG_FILES` Parquet files, registered with `add_files`, so the server can
read it a file at a time and hold a small part of it at once.

The warehouse is the one `make_fixture.py` wrote; run that first.
Deterministic: same rows, same order, every run.
"""

import datetime
import decimal
import os
import sys
import uuid

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
from pyiceberg.catalog.sql import SqlCatalog
from pyiceberg.schema import Schema
from pyiceberg.types import (
    BinaryType,
    DateType,
    DecimalType,
    DoubleType,
    FixedType,
    FloatType,
    IntegerType,
    ListType,
    LongType,
    MapType,
    NestedField,
    StringType,
    StructType,
    TimestampType,
    TimestamptzType,
    UUIDType,
)

BIG_ROWS = int(sys.argv[2]) if len(sys.argv) > 2 else 4_000_000
BIG_FILES = 40

warehouse = sys.argv[1]
catalog = SqlCatalog(
    "gate",
    **{"uri": f"sqlite:///{warehouse}/catalog.db", "warehouse": f"file://{warehouse}"},
)
UNCOMPRESSED = {"write.parquet.compression-codec": "uncompressed"}

# ── db.types ────────────────────────────────────────────────────────────────
types = catalog.create_table(
    "db.types",
    schema=Schema(
        NestedField(1, "id", LongType(), required=True),
        NestedField(2, "i", IntegerType()),
        NestedField(3, "f", FloatType()),
        NestedField(4, "d", DateType()),
        NestedField(5, "dec", DecimalType(10, 2)),
        NestedField(6, "bin", BinaryType()),
        NestedField(7, "ntz", TimestampType()),
        NestedField(8, "tz", TimestamptzType()),
        NestedField(9, "fx", FixedType(4)),
        NestedField(10, "u", UUIDType()),
        NestedField(11, "tags", ListType(20, StringType(), element_required=False)),
        NestedField(
            12,
            "pt",
            StructType(NestedField(21, "x", IntegerType()), NestedField(22, "y", StringType())),
        ),
        NestedField(13, "attrs", MapType(23, StringType(), 24, LongType(), value_required=False)),
    ),
    properties=UNCOMPRESSED,
)
utc = datetime.timezone.utc
D = decimal.Decimal
rows = {
    "id": [1, 2, 3, 4, 5, 6],
    "i": [1, None, -3, 2147483647, 5, 2],
    "f": [1.5, 2.25, None, -4.0, 0.0, 1.100000023841858],
    "d": [datetime.date(2024, 1, 1), datetime.date(1969, 12, 31), None,
          datetime.date(2000, 2, 29), datetime.date(2024, 6, 1), datetime.date(2024, 1, 2)],
    "dec": [D("1.50"), D("-2.25"), None, D("99999999.99"), D("0.01"), D("4.50")],
    "bin": [b"\x00\x01", b"", None, b"abc", b"\xff", b"z"],
    "ntz": [datetime.datetime(2024, 1, 1, 12), None, datetime.datetime(1969, 12, 31, 23, 59, 59, 999999),
            datetime.datetime(2024, 1, 1), datetime.datetime(2024, 6, 1, 0, 0, 1), datetime.datetime(2023, 1, 1)],
    "tz": [datetime.datetime(2024, 1, 1, 12, tzinfo=utc), None, datetime.datetime(2024, 1, 2, tzinfo=utc),
           datetime.datetime(2000, 1, 1, tzinfo=utc), datetime.datetime(2024, 6, 1, tzinfo=utc),
           datetime.datetime(2024, 1, 1, tzinfo=utc)],
    "fx": [b"abcd", None, b"\x00\x00\x00\x01", b"wxyz", b"1234", b"zzzz"],
    "u": [uuid.UUID(int=1).bytes, None, uuid.UUID("12345678-1234-5678-1234-567812345678").bytes,
          uuid.UUID(int=2**128 - 1).bytes, uuid.UUID(int=5).bytes, uuid.UUID(int=6).bytes],
    "tags": [["a", "b"], [], None, ["c", None], ["d"], ["e", "f", "g"]],
    "pt": [{"x": 1, "y": "p"}, None, {"x": None, "y": "q"}, {"x": 3, "y": None},
           {"x": 4, "y": "r"}, {"x": 5, "y": "s"}],
    "attrs": [[("k", 1), ("j", 2)], [], None, [("z", None)], [("a", 7)], [("b", 8)]],
}
data = pa.Table.from_pydict(rows, schema=types.schema().as_arrow())
# Two files, so batches from more than one data file are stitched together.
types.append(data.slice(0, 3))
types.append(data.slice(3, 3))

# ── db.big ──────────────────────────────────────────────────────────────────
big = catalog.create_table(
    "db.big",
    schema=Schema(
        NestedField(1, "id", LongType(), required=True),
        NestedField(2, "payload", StringType(), required=True),
        NestedField(3, "x", DoubleType()),
    ),
    properties=UNCOMPRESSED,
)
paths = []
per_file = BIG_ROWS // BIG_FILES
for k in range(BIG_FILES):
    ids = pa.array(range(k * per_file, (k + 1) * per_file), pa.int64())
    part = pa.table(
        {
            "id": ids,
            # 48 bytes a row, distinct, so the bytes are really there.
            "payload": pc.binary_join_element_wise(
                pc.cast(ids, pa.string()), pa.scalar("-" + "p" * 40), ""
            ),
            "x": pc.multiply(pc.cast(ids, pa.float64()), 0.5),
        },
        schema=big.schema().as_arrow(),
    )
    path = os.path.join(warehouse, f"big-{k:03d}.parquet")
    pq.write_table(part, path, compression="none")
    paths.append(path)
big.add_files(paths)
size = sum(os.path.getsize(p) for p in paths)
print(f"db.types: {data.num_rows} rows; db.big: {BIG_ROWS} rows, "
      f"{size >> 20} MiB of Parquet in {BIG_FILES} files")
