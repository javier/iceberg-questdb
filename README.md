# iceberg-questdb

> [!NOTE]
> This repository is an **example of manual QuestDB to Apache Iceberg
> integration**, not a production-hardened tool. For full context and the
> recommended workflow, see the QuestDB guide:
> https://questdb.com/docs/tutorials/questdb-to-iceberg/

Register QuestDB's S3 cold-storage Parquet as an [Apache Iceberg](https://iceberg.apache.org/)
table **without copying or rewriting any data** (zero-copy). Iceberg metadata is
written to point at the Parquet files QuestDB already exported, so the same data
becomes queryable across the Iceberg ecosystem (Spark, Trino, Athena, DuckDB,
PyIceberg, …) while it stays exactly where QuestDB put it.

The table is partitioned by `hour(timestamp)`, and each re-run syncs it with
QuestDB: new partitions are added, dropped ones removed, and partitions QuestDB
rewrote (for example after compacting late rows) are swapped to their new object
in the same commit. With `--all-tables`, one scheduled command keeps every QuestDB
table with cold partitions in sync, following table renames and, on request,
drops. The files to register come from QuestDB's
`table_cold_partitions()` over QWP rather than from an S3 listing, because from
QuestDB Enterprise 5.0 every version of a partition has its own object key; both
the new keys and the Hive-style keys of older partitions are supported.

> [!CAUTION]
> **The Parquet files belong to QuestDB, not to Iceberg or DuckLake.** Registering
> them hands their references to another catalog, and that catalog's maintenance
> can delete them. Read [Protecting QuestDB's files from deletion](#protecting-questdbs-files-from-deletion)
> before you run any maintenance on these tables.

## Protecting QuestDB's files from deletion

Zero-copy means one copy: the objects these tools register are the only copy of
your cold data, and QuestDB must stay their only writer and deleter. Anything else
that deletes or rewrites one of them causes data loss in QuestDB itself, not just
in the lakehouse table.

**Why this matters more since QuestDB Enterprise 5.0.** Each sync now removes
files from the catalog while the objects still exist: a partition that moved to a
new object leaves its old one in the bucket for QuestDB's garbage collection grace
period, and a QuestDB backup can pin it for much longer. A catalog that deletes
files it no longer references would delete those objects before QuestDB is done
with them.

What deletes QuestDB's files:

| Operation | Effect |
|---|---|
| Iceberg snapshot expiry (`expire_snapshots`, Spark `CALL system.expire_snapshots`, managed maintenance such as AWS Glue's snapshot retention optimizer) | deletes every data file no snapshot still references: the objects each sync removed |
| Iceberg `DROP TABLE ... PURGE` (or `dropTable(id, true)`) | deletes **every** data file of the table: all of QuestDB's live cold data |
| Iceberg orphan file removal pointed at the QuestDB bucket | deletes any object the Iceberg table does not reference, which is most of the bucket |
| DuckLake `ducklake_expire_snapshots` + `ducklake_cleanup_old_files` | deletes the files a sync ended; after a table drop or `--rebuild`, also the live ones (reproduced on DuckDB 1.5.5 and 2.0.1) |
| DuckLake compaction (`merge_adjacent_files`, `rewrite_data_files`, `CHECKPOINT`) | rewrites the files and deletes the originals |
| Object store lifecycle or archive rules on the QuestDB root | expire or move live objects |

How to protect them, strongest first:

1. **Read-only credentials on the QuestDB bucket for everything except QuestDB.**
   Give every engine, catalog service and maintenance job that touches these tables
   only `s3:GetObject` and `s3:ListBucket` on the cold storage root, and no
   `s3:PutObject` or `s3:DeleteObject`. Better still, a bucket policy that denies
   deletes under the root to every principal except QuestDB's. This is the only
   protection that also covers tools and people that do not go through these
   scripts.
2. **`gc.enabled=false` on every Iceberg table.** Both Iceberg tools set it when they
   create a table and on every sync. With it, Iceberg refuses to expire snapshots:
   `Cannot expire snapshots: GC is disabled (deleting files may corrupt other tables)`
   (verified with Iceberg 1.11). Do not remove it, and check that any other engine
   or managed service you use honours it.
3. **Never purge.** Drop these Iceberg tables without purge (the tools' `--rebuild`
   never purges), and never run orphan file removal against the QuestDB bucket.
4. **Keep the Iceberg warehouse in a separate bucket.** Iceberg metadata and any
   maintenance on it then stay away from QuestDB's objects. The tools require
   `--warehouse` and never default it to the data bucket.
5. **DuckLake: no maintenance on these catalogs.** The register script sets
   `auto_compact=false` (blocks rewrites, verified) and `data_inlining_row_limit=0`,
   but nothing in DuckLake blocks expiry and cleanup, so never run
   `ducklake_expire_snapshots`, `ducklake_cleanup_old_files` or `CHECKPOINT` on them.
6. **Enable object versioning on the bucket** and keep QuestDB's own backups, as the
   QuestDB cold storage documentation recommends. They make a mistaken delete
   recoverable; they do not prevent it.

## Supported QuestDB versions

The tools read each table's current objects from `table_cold_partitions()` over QWP,
so they need QuestDB Enterprise with cold storage. Tested end to end against 4.2.1
and against a 4.2.1 database upgraded to 5.0 with late rows enabled:

| QuestDB Enterprise | Object keys | What the tools register |
|---|---|---|
| 5.0 and later | one key per partition version, `<table~id>/<partition ts>-<seqTxn>-<metadata version>/data.parquet`; partitions uploaded earlier keep their Hive-style keys | every `active` partition, in either layout; a partition that moves to a new key is swapped in one commit |
| 4.x | Hive-style, `<table~id>/year=.../data.parquet`, one fixed key per partition | only `sealed` partitions. A `live` one (uploaded, not yet past `DROP LOCAL`) is skipped until it seals, because 4.x re-uploads it to the same key and a sync could not tell that its content changed |

The state names differ between the two (`active` in 5.0, `live`/`sealed` in 4.x),
and both are handled. An unrecognised state stops the run without changing anything.

## Choosing a version

There are two implementations, Python and Java. They do the same zero-copy
registration; the difference is data-type fidelity:

- For **microsecond** timestamps, either version works.
- For **nanosecond** timestamps (Iceberg v3 `timestamp_ns`), **register with Java**.
  Iceberg added nanoseconds in format-version 3, and only the Java reference
  implementation can currently *write* v3 — PyIceberg cannot, so the Python
  *registration* tool downcasts ns to microseconds.
- UUIDs are native in **Java** (Iceberg `uuid`); the Python registration tool
  records them as `fixed[16]`.

**Reading is not limited the same way.** PyIceberg's v3 gap is write-only: it
*reads* a Java-created v3 table with full fidelity — `timestamp_ns` comes back as
nanosecond-precise timestamps and `uuid` as a real UUID type. So a good pattern is
**register once with Java (v3), then query from anywhere**, Python included. The
minimal read-only helper `python/iceberg_reader.py` (`--list` / `--table`) does
exactly that against any catalog, registering nothing.

## Implementations

- **Python** — see [`python/`](python/) ([python/README.md](python/README.md))
  for setup, usage, and the QuestDB ↔ PyIceberg compatibility notes. Downcasts
  nanosecond timestamps to microseconds and registers UUIDs as `fixed[16]`. The
  catalog is pluggable (SQLite by default, or REST/Glue/Hive) via
  `--catalog-type`/`--catalog-prop`, and there's a read-only
  [`iceberg_reader.py`](python/iceberg_reader.py) (`--list` / `--table` /
  `--table-details`) for inspecting any catalog.
- **Java** — see [`java/`](java/) ([java/README.md](java/README.md)). The Iceberg
  reference implementation, so it keeps **native nanosecond timestamps** (v3) and
  **native UUIDs**. Choose `--timestamp-mode v2` (broad compatibility) or `v3`
  (lossless ns); the same data can be registered as both at once for
  mixed-capability readers.

## Not just Iceberg: DuckLake

Iceberg is not the only table format that fits QuestDB's cold storage. The **same
untouched Parquet** also takes a [DuckLake](https://ducklake.select/) layer,
DuckDB-native and zero-copy, via `ducklake_add_data_files`. Tools live in
[`python/ducklake/`](python/ducklake/): a registrar (`ducklake_register.py`) and a
reader (`ducklake_query.py`), with their own [README](python/ducklake/README.md)
and a side-by-side [Iceberg vs DuckLake](python/ducklake/ICEBERG_VS_DUCKLAKE.md)
comparison. Iceberg v3 keeps native nanoseconds, and so does DuckLake on DuckDB
2.0+ (DuckDB 1.5 stored microseconds). Both point at one untouched copy of the
data and can coexist over it.
