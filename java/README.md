# QuestDB cold storage → Apache Iceberg (zero-copy, Java)

> [!NOTE]
> This is an **example of manual QuestDB to Apache Iceberg integration**, not a
> production-hardened tool. For full context and the recommended workflow, see the
> QuestDB guide: https://questdb.com/docs/tutorials/questdb-to-iceberg/

> [!CAUTION]
> **The registered Parquet is the only copy of QuestDB's cold data.** Iceberg
> snapshot expiry, `dropTable(id, true)` / `DROP TABLE ... PURGE` and orphan file
> removal can delete it. This tool sets `gc.enabled=false` on every table it
> manages, but the real protection is read-only S3 credentials on the QuestDB
> bucket for everything except QuestDB. Read
> [Protecting QuestDB's files from deletion](../README.md#protecting-questdbs-files-from-deletion)
> before running any maintenance on these tables.

Java port of the Python cookbook. Same job: register QuestDB's S3 cold-storage
Parquet as an Iceberg table **without copying or rewriting any data**, partitioned
by `hour(timestamp)`, and keep it in sync on re-run. The only writes are Iceberg
metadata (manifests / metadata JSON) to the warehouse bucket; the Parquet files in
cold storage are only ever read.

Like the Python tool, it takes the files to register from QuestDB's
`table_cold_partitions()` over QWP, not from an S3 listing, because QuestDB
Enterprise 5.0 gives every version of a partition its own key and moves partitions
to new keys over time. See
[Why the files come from QuestDB](../python/README.md#why-the-files-come-from-questdb-not-from-an-s3-listing)
in the Python README for the layout, the states, and the sync cadence.

The reason to reach for Java is **native nanosecond timestamps and native UUIDs** -
the two types PyIceberg cannot keep today (it downcasts ns→µs and falls back to
`fixed[16]`). Java is the Iceberg reference implementation and handles both.

## Requirements

- JDK 21+ (built/tested on JDK 25)
- Maven 3.9+
- QuestDB Enterprise with cold storage, 4.x or 5.0+ (see
  [Supported QuestDB versions](../README.md#supported-questdb-versions)), reachable
  over QWP (the WebSocket protocol on the HTTP port, 9000 by default), with a user or
  token that can see the table
- AWS credentials that can read the data bucket and write the warehouse bucket

## Build

```bash
mvn -f java/pom.xml package -DskipTests
# produces java/target/questdb-to-iceberg.jar (a shaded, runnable fat jar)
```

## Usage

```bash
export QDB_CLIENT_CONF='wss::addr=YOUR_QUESTDB_HOST:9000;token=YOUR_TOKEN;'

# sync every QuestDB table that has cold partitions (the command to schedule)
java -jar java/target/questdb-to-iceberg.jar --all-tables \
  --bucket    YOUR_DATA_BUCKET \
  --root      YOUR_COLD_STORAGE_ROOT \
  --region    YOUR_REGION \
  --warehouse s3://YOUR_ICEBERG_BUCKET/warehouse \
  --timestamp-mode v3

# or one table
java -jar java/target/questdb-to-iceberg.jar --table YOUR_TABLE \
  --bucket ... --root ... --region ... --warehouse ... --timestamp-mode v3
```

Flags mirror the Python tool: `--bucket`, `--root`, `--region`, `--warehouse`
(required; `--bucket`/`--root` are the `bucket=`/`root=` of QuestDB's
`cold.storage.object.store`), `--table` or `--all-tables`, `--questdb` (defaults
to `$QDB_CLIENT_CONF`), `--reconcile`, `--drop-missing`, plus `--namespace`
(default `questdb`), `--catalog-db` (default `iceberg_catalog.db`, a local SQLite
file; accepts a full `jdbc:` URI too), `--ts-col` (default `timestamp`),
`--profile`, `--sample-rows`, `--dry-run`, `--allow-empty`, `--rebuild`, and the
Java-only `--timestamp-mode` (`v2` default, or `v3`). The warehouse must be an
`s3://` location. `--prefix PREFIX` replaces `--root` for Parquet you copied
yourself; see the note in the [Python README](../python/README.md#usage).

The Iceberg table is `<namespace>.<table>`.

`--all-tables` is the command to schedule (every 15 minutes is a good default). It
reconciles first, renaming the Iceberg table when QuestDB renames a table and, with
`--drop-missing`, dropping it (never purging) when QuestDB drops one, then syncs
every table with cold partitions. Both this tool and the Python one mark their
tables `questdb.registered-by=questdb`, and either one's reconcile renames or
drops both tools' tables, each keeping its own name suffix (empty here, `_v2` for
Python). Syncing stays per tool: each syncs only the tables it names, and the
Python tool cannot write the format-version 3 tables this one creates in v3 mode.
See [Sync everything on a schedule](../python/README.md#sync-everything-on-a-schedule)
in the Python README for how tables are matched and the safety rules.

### Keeping the table in sync

Every run is a full sync against QuestDB: it adds the files QuestDB now serves and
removes the ones it no longer serves (a partition that moved to a new object after
a re-upload or a compaction of late rows, or one that was dropped or expired), in
**one `OverwriteFiles` snapshot** that names the exact data files. Removing a file
only edits Iceberg metadata; it never deletes an S3 object and never rewrites
data. `--dry-run` prints the plan without committing.

Run it more often than QuestDB's `cold.storage.gc.partition.grace.period` (30
minutes by default): once QuestDB deletes an object that Iceberg still references,
queries over that partition fail until the next sync swaps in the new object.

What gets registered, by QuestDB state (see
[Supported QuestDB versions](../README.md#supported-questdb-versions)):

| `table_cold_partitions()` state | Sync |
|---|---|
| `active` (5.0+) | registered |
| `sealed` (4.x) | registered |
| `live` (4.x) | skipped until sealed: 4.x re-uploads it to the same key, which a sync cannot detect |
| `pending` | skipped until durable |
| `deleting` | removed |
| any other | the run stops, nothing changes |

Partitions uploaded before 5.0 keep their Hive-style keys on a 5.0 server and are
registered like any other; once QuestDB rewrites one (for example after compacting
late rows), it moves to a new key and the sync swaps it.

**`--rebuild`** drops the catalog table and re-registers every current file from
scratch; use it for a clean slate or a schema change. It never deletes S3 data.

## AWS authentication

Credentials come from the AWS SDK v2 **default provider chain** (env vars, shared
config, SSO, instance/role). `--profile NAME` sets the AWS profile so the chain
(including SSO) uses it; run `aws sso login --profile NAME` first. To authenticate
differently, change `applyProfile`/the S3 client setup - that is the only
AWS-specific boundary, mirroring the Python `get_aws_credentials`.

## Timestamp mode: v2 vs v3

QuestDB can store `TIMESTAMP_NS`. Iceberg's nanosecond support is a two-layer story
(see the Python README for the full version detail): the **spec** added
`timestamp_ns`/`timestamptz_ns` in **format-version 3**, and the **Java**
implementation can both write v3 metadata and read/write int64-nanosecond Parquet
natively (Iceberg ≥ 1.10.1; v3 GA in 1.10, hardened in 1.11).

- **`--timestamp-mode v3`** (recommended for ns sources): creates a format-version-3
  table and keeps the column as native `timestamp_ns`. Lossless and zero-copy -
  reads return full nanosecond precision (e.g. `2026-02-10T12:00:00.000296250Z`).
  Caveat: the reader must support Iceberg v3 nanosecond timestamps (recent
  Trino/Spark 4; many engines are still catching up), so only choose v3 once your
  consumers can read it.

- **`--timestamp-mode v2`** (default, broadest compatibility): creates a
  format-version-2 table with microsecond `timestamptz`. This is fully correct and
  zero-copy for sources that are **already microsecond** (e.g. the order-book
  `market_data` table). For an **ns source** it is a compromise: the column is
  labelled microsecond while the Parquet bytes stay nanosecond, so row reads become
  engine-dependent and footer min/max would be written ~1000x too large - the tool
  prints a warning and **drops the ns-timestamp bounds** from the Iceberg manifest
  to avoid corrupting predicate pushdown (the data file is untouched; its own
  Parquet footer stats remain). For ns sources, prefer v3.

**UUID is native in both modes** and needs no v3: QuestDB writes UUID columns as
`fixed_len_byte_array(16)` + the Parquet `UUID` logical type, which maps straight to
Iceberg `uuid` and reads back as a real UUID - no `fixed[16]` fallback.

How the schema is built: `ParquetSchemaUtil.convert` flattens both of these
(it yields `timestamptz`/`fixed[16]`), so the tool inspects the Parquet logical
types itself and overrides the affected columns to `uuid` and (in v3)
`timestamp_ns`. QuestDB files carry no Iceberg field IDs, so the table is created
with a `schema.name-mapping.default` so reads bind by name.

## Register the same data twice (v2 and v3 side by side)

Because registration only writes metadata pointing at the same untouched files, you
can expose one dataset as **two** Iceberg tables for mixed-capability readers - at
zero extra storage. Just run the tool twice with different namespaces and modes:

```bash
# native ns + uuid for v3-capable engines
java -jar .../questdb-to-iceberg.jar --namespace questdb_v3 --timestamp-mode v3 \
  --table fx_trades --bucket ... --root ... --region ... --warehouse ...

# microsecond, broadly readable
java -jar .../questdb-to-iceberg.jar --namespace questdb_v2 --timestamp-mode v2 \
  --table fx_trades --bucket ... --root ... --region ... --warehouse ...
```

Both `questdb_v3.fx_trades` and `questdb_v2.fx_trades` point at the identical
Parquet in cold storage; a reader picks whichever table its engine supports. Sync
both on the same schedule.

## Catalog

Uses Iceberg's `JdbcCatalog` over a local SQLite file - the direct analogue of
PyIceberg's `SqlCatalog`. Swap `--catalog-db` for a `jdbc:postgresql:...` URI, or
change the catalog setup to REST/Glue, without touching the warehouse layout.

## Notes vs the Python version

- No PyIceberg-style `add_files` helper exists in core Java, so the tool assembles
  it from the same primitives: `ParquetUtil.fileMetrics` (with a `NameMapping` for
  the id-less files) + `DataFiles.builder(...).withPartition(...)` +
  `newAppend()` / `newOverwrite()`. The `hour(timestamp)` partition value comes
  from QuestDB's partition start (object keys no longer carry date segments) and is
  checked against the file's own timestamp bounds, so a table partitioned by DAY or
  coarser stops the run instead of being registered under the wrong hour.
- The shaded jar bundles Hadoop + the AWS SDK (it is large, ~150 MB) because
  parquet-hadoop's footer reader and `S3FileIO` pull them in. This is runtime
  packaging only; nothing Hadoop-related runs against a cluster.
