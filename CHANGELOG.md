# Changelog

## Unreleased

- A Spark Connect endpoint over Iceberg scans: stock PySpark reads, projects, filters and limits a table (#24).
- Spark Connect sends every Iceberg type Spark has: int, float, decimal, date, binary, fixed, uuid, and list, struct and map, nulls included, and filters on the new primitives (#24).
- Spark Connect types a filter's literal against its column as Spark does, and answers a literal that does not fit with Spark's own error (#24).
- Spark Connect applies `limit(n).where(...)` as Spark does, limit first, instead of refusing it (#24).
- Spark Connect streams results batch by batch with bounded memory; `Interrupt` and a client disconnect stop a running scan (#24).
- The IPC writer encodes int32, float32, date32, decimal128, binary, list, struct and map columns.
