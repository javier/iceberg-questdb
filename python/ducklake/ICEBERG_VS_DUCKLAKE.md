# Iceberg vs DuckLake over QuestDB cold storage

Both are open table formats that turn a pile of Parquet files into a queryable
table with a schema, snapshots, and statistics. This repo puts **both** on top of
the **same untouched QuestDB Parquet** in cold storage, zero-copy. This note is a
high-level comparison, then the specifics of how each behaves with QuestDB data.

## High-level

| | **Apache Iceberg** | **DuckLake** |
|---|---|---|
| Where metadata lives | JSON + Avro manifest files in object storage, plus a catalog pointer | **All** metadata in a SQL database (here a local `.ducklake`/SQLite file; can be Postgres/MySQL) |
| Catalog | Pluggable (SQLite/JDBC, Glue, REST, Nessie, ...) | The SQL database itself |
| Engines that read it | Broad: Spark, Trino, Flink, Snowflake, BigQuery, Athena, DuckDB (iceberg ext), ... | DuckDB-centric today (can mirror out to Iceberg) |
| Write model | append + delete/overwrite, each a new snapshot (manifest set) | append + delete/overwrite, each a SQL transaction |
| Snapshots / time travel | Yes, via metadata files | Yes, via catalog rows |
| Ops complexity | More moving parts (manifest files, catalog, compaction) | Simpler: one SQL DB holds everything |
| Maturity / reach | Battle-tested, wide ecosystem | Newer, simpler, fast to stand up |

Rule of thumb: **Iceberg** when you want the data readable by the whole
lakehouse ecosystem; **DuckLake** when you want fast, low-friction local
analytics and simpler operations.

## Working with QuestDB data: where they differ

QuestDB writes plain Parquet, one object per partition version, with a few type
quirks. From QuestDB Enterprise 5.0 the object keys are
`<table~id>/<partition ts>-<seqTxn>-<metadata version>/data.parquet`; partitions
uploaded earlier keep `year=/month=/day=/hour=/data.parquet`. The two formats
handle the quirks differently.

### Timestamps (the big one)

QuestDB stores designated timestamps as UTC instants and writes the Parquet
column `isAdjustedToUTC=1`. `fx_trades` and `trades` are **nanosecond**;
`market_data` is **microsecond**.

- **Iceberg v3** (the Java tool) keeps native **nanoseconds** — lossless.
  Iceberg v2 downcasts ns to microseconds.
- **DuckLake** depends on the DuckDB version. DuckDB 2.0 has `TIMESTAMPTZ_NS` and
  keeps the nanoseconds (verified on 2.0.1). DuckDB 1.5 had no
  nanosecond-*with-timezone* type, so it read the UTC-adjusted ns column as
  microsecond `TIMESTAMPTZ` and `add_data_files` only accepted that type. The ns
  detail is real (most `fx_trades` rows carry sub-µs digits) and is **never lost
  from storage** — Iceberg v3 and pyarrow surface it either way.

### UUID

QuestDB writes UUID columns (`fx_trades.trade_id`, `order_id`) with the Parquet
UUID logical type.

- **Iceberg via the Java tool (v3)**: native `uuid`, zero-copy.
- **Iceberg via PyIceberg**: lands as `fixed[16]` (a pyarrow/PyIceberg mapping
  gap).
- **DuckLake / DuckDB**: native `UUID` — inferred automatically.

### Nested arrays (order book)

`market_data.bids` / `asks` are `list<list<double>>`.

- **Iceberg**: `list<list<double>>` (name-mapping must bind the nested element
  fields correctly).
- **DuckLake / DuckDB**: `DOUBLE[][]` — inferred automatically.

### Partition churn (drop / add)

QuestDB cold storage gains and loses partitions over time, and from QuestDB
Enterprise 5.0 a partition also **moves** to a new object when it is re-uploaded or
its late rows are compacted. **Both formats support removing data files** (this is
not an Iceberg limitation); the difference is the mechanism:

- **Iceberg**: a file is removed by naming it in an `OverwriteFiles` /
  `DeleteFiles` snapshot, which drops the manifest reference. Metadata only; the
  S3 object is not deleted. The old and new file of a moved partition swap in the
  same snapshot. It works whether or not the object still exists.
- **DuckLake**: there is no per-file deregister function, but a
  `DELETE ... WHERE filename = '<path>'` that covers a whole file ends that file in
  the catalog, provided data inlining is off. DuckDB 2.0 opens the file to do it,
  so it fails once QuestDB has deleted the object; recovery is dropping and
  re-registering the table.

All the registrars in this repo take the file list from QuestDB's
`table_cold_partitions()` and sync both sides on every run, in one commit. None of
them deletes anything from S3. `--rebuild` (Iceberg, DuckLake) and `--fresh`
(DuckLake catalog) remain the blunt full-reset options. On DuckLake, never follow
a sync or a rebuild with `ducklake_expire_snapshots` + `ducklake_cleanup_old_files`:
cleanup deletes the files a sync ended, and after a rebuild also the live ones.

### Auth / tooling

- **Iceberg (Python)**: PyIceberg + boto3; credentials injected into the FileIO.
  The Java tool uses the AWS SDK with a named profile.
- **DuckLake**: credentials read from the environment via DuckDB's
  `credential_chain` (see `duck_with_aws_credentials.sh`); no boto3 in the tool.

## What's the same: both are native over the Parquet

The important part: **neither format copies or rewrites the data.** Both point at
the exact same Parquet files in cold storage and record only metadata —
Iceberg as manifests, DuckLake as catalog rows. QuestDB's plain Parquet is what
makes this possible, and it is not bound to either format.

So the same bytes can be, simultaneously:

- an Iceberg table (native ns via v3, broad engine reach), **and**
- a DuckLake table (simple local querying; ns on DuckDB 2.0+), **and**
- just Parquet (`read_parquet` over the paths `table_cold_partitions()` returns,
  no catalog at all).

Pick the layer per use case; the cold storage underneath is one copy, untouched.
