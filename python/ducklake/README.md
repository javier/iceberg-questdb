# DuckLake over QuestDB cold storage

> [!CAUTION]
> **The registered Parquet is the only copy of QuestDB's cold data.** Never run
> `ducklake_expire_snapshots`, `ducklake_cleanup_old_files`, compaction or
> `CHECKPOINT` on these catalogs: they delete or rewrite QuestDB's files, and after
> a table drop or `--rebuild`, cleanup deletes even the live ones. Give DuckLake
> read-only access to QuestDB's cold storage. See
> [Keeping the source Parquet read-only](#keeping-the-source-parquet-read-only) and
> [Protecting QuestDB's files from deletion](../../README.md#protecting-questdbs-files-from-deletion).

A DuckLake metadata layer on top of the **same untouched QuestDB Parquet** that
`../questdb_to_iceberg.py` registers into Iceberg. Nothing here copies data:
`ducklake_add_data_files` only records references to the existing files in cold
storage.

The point: QuestDB writes plain Parquet and does not bind it to any one table
format. The same bytes can be consumed three ways:

| Consumer | How | Timestamps |
|----------|-----|------------|
| **Iceberg** | `../questdb_to_iceberg.py` (or the Java tool) | native **nanoseconds** (v3) |
| **DuckLake** | `ducklake_register.py` (this folder) | nanoseconds on DuckDB 2.0+, microseconds on 1.5 ([details](#nanosecond-timestamps-depend-on-the-duckdb-version)) |
| **Raw DuckDB** | `read_parquet` over the paths `table_cold_partitions()` returns | same as DuckLake |

Which files make up a table comes from QuestDB, not from listing the bucket: from
QuestDB Enterprise 5.0, every version of a partition has its own key, and a
partition moves to a new key when it is re-uploaded or its late rows are
compacted. See
[Why the files come from QuestDB](../README.md#why-the-files-come-from-questdb-not-from-listing-the-bucket)
in the Python README.

## Setup

```bash
pip install -r requirements.txt
```

The `httpfs` and `ducklake` DuckDB extensions, plus `aws` for S3 or `azure` for Azure
Blob Storage, auto-install on first run (needs network to the DuckDB extension
repository).

Use **DuckDB 1.5 or newer** (Python 3.10+). The register script switches off
DuckLake compaction on the catalog with the `auto_compact` option, which exists
from DuckLake 0.4 / DuckDB 1.5 onwards; see
[Keeping the source Parquet read-only](#keeping-the-source-parquet-read-only).
On an older build the script still runs and simply skips that step with a note,
but the catalog it writes with 1.5+ is DuckLake format version 1.0.

## Storage credentials

The tool never uses credentials from `--store`; `create_secrets()` builds one DuckDB
secret from the environment, and it should give read-only access:

- **S3**: auth is handled outside Python. Source the wrapper to put temporary creds
  for the `questdb-dev` account (337384507863) into your shell; DuckDB reads them via
  its `credential_chain`:

  ```bash
  source duck_with_aws_credentials.sh
  ```

  It does the SSO login (`sso-main`) if needed, then
  `aws configure export-credentials --profile questdb-dev --format env`. After
  that, both the CLI and the scripts here can read S3 with no further auth.
- **Azure Blob Storage**: `AZURE_STORAGE_SAS_TOKEN` (a SAS with read and list
  permissions only, recommended), else `AZURE_STORAGE_KEY`, else DuckDB's
  `credential_chain` (`az login`, managed identity). Files are registered as
  `az://container/...` (the Blob API, which works on every storage account type).
- **Google Cloud Storage**: DuckDB reads GCS through its S3-compatible API with an
  HMAC key, in `GCS_HMAC_KEY_ID` and `GCS_HMAC_SECRET` (a key for a service account
  with *Storage Object Viewer*). `STORAGE_EMULATOR_HOST` points it at an emulator.
- **Filesystem** (NFS): none. Every machine that reads the catalog must mount the
  share at the same path.

## Register

Flags mirror the Iceberg tools; nothing is hardcoded. `--store` is QuestDB's own
`cold.storage.object.store` value (or set `QDB_COLD_STORE`); see
[Storage backends](../../README.md#storage-backends). For S3, `--bucket` and
`--root` (the `bucket=`/`root=` of that setting) still work as a shorthand. Pass
`--table` or `--all-tables`; each DuckLake table has the QuestDB table's name. The
QuestDB connect string (QWP, `wss::addr=HOST:9000;token=...;`) comes from
`--questdb` or `$QDB_CLIENT_CONF`.

```bash
export QDB_CLIENT_CONF='wss::addr=YOUR_QUESTDB_HOST:9000;token=YOUR_TOKEN;'
export QDB_COLD_STORE='s3::bucket=YOUR_BUCKET;root=YOUR_ROOT;region=YOUR_REGION;'
python ducklake_register.py --all-tables              # every table, the command to schedule
python ducklake_register.py --table YOUR_TABLE        # one table
python ducklake_register.py --all-tables --dry-run    # print the plan only
python ducklake_register.py --table ... --fresh       # recreate the catalog file first
python ducklake_register.py --all-tables --bucket YOUR_BUCKET --root YOUR_ROOT   # the S3 shorthand
```

`--all-tables` reconciles first, then syncs every QuestDB table with cold
partitions; a table that fails does not stop the others, and the run exits
non-zero (1 if a table failed, 3 if a table had a stale catalog, see
[Keeping in sync](#keeping-in-sync)). Each table carries its QuestDB directory in its comment
(`questdb-table-dir=fx_trades~701`), which QuestDB keeps across `RENAME TABLE`: a
table renamed in QuestDB is renamed in DuckLake too, and one dropped in QuestDB is
reported, or dropped with `--drop-missing`. A dropped DuckLake table's files become
eligible for `ducklake_cleanup_old_files`, which is one more reason never to run it
on this catalog. `--reconcile` on its own runs only that step. See
[Sync everything on a schedule](../README.md#sync-everything-on-a-schedule) for the
safety rules.

Schema is derived from the Parquet itself: DuckDB infers `UUID`, `DOUBLE[][]`
(the nested order book), `VARCHAR`, etc. Timestamps are declared `TIMESTAMPTZ`
and ns columns are flagged in the output (see below). Array columns are `BLOB`
unless QuestDB wrote them as Parquet lists (see
[Array columns](../../README.md#array-columns)); a table mixing both is refused.
For S3 the region comes from `region=` in the store, or `--region` with the
shorthand, else `AWS_DEFAULT_REGION`, which the wrapper sets; `--catalog` defaults
to `questdb_lake.ducklake` in the working directory. `--prefix PREFIX` lists
Parquet you copied yourself instead of asking QuestDB; see the note in the
[Python README](../README.md#usage).

### Keeping in sync

Every run is a **full sync** against QuestDB, in one DuckLake transaction: files
QuestDB now serves are added with `ducklake_add_data_files`, and files it no longer
serves (a partition that moved to a new object, or was dropped or expired) are
ended with `DELETE FROM lake.<table> WHERE filename = '<path>'`. A delete that
covers a whole file ends that file in the catalog; it writes no delete file and
nothing to the DuckLake data path, and nothing in cold storage is ever touched. The script
sets `data_inlining_row_limit = 0` on the catalog because with inlining on, DuckLake
records such a delete as inlined row deletes and keeps the file referenced, so
scans fail once QuestDB deletes the object. A normal sync never drops the table.

Like the Iceberg tools, it registers `active` partitions (QuestDB Enterprise 5.0+)
and `sealed` ones (4.x), and skips a 4.x `live` partition until it seals, because
4.x re-uploads it to the same key; see
[Supported QuestDB versions](../../README.md#supported-questdb-versions).

**Sync more often than QuestDB's `cold.storage.gc.partition.grace.period`** (30
minutes by default). DuckDB 2.0 opens a file to delete from it, so once QuestDB has
deleted a replaced object the sync can no longer end it: the run stops, changes
nothing, and names the missing files. Recover with **`--rebuild`**, which drops the
table and registers QuestDB's current files again (see the warning in
[Keeping the source Parquet read-only](#keeping-the-source-parquet-read-only)).
DuckDB 1.5 resolved such a delete from metadata alone and did not need this.

Every sync checks that the files it is about to end still exist. If QuestDB already
deleted one, it prints a stale-catalog warning: until then, queries over that
partition read a file that no longer exists. A sync (or `--rebuild`) that then
completes exits with code **3**, so monitoring can tell "synced, but too late" from
a clean run (0) or a failure (1). The check asks the object store, not QuestDB,
because `table_cold_partitions()` shows only each partition's newest object.

The catalog is written to `questdb_lake.ducklake` in the working directory by
default (git-ignored). Point any DuckDB session at it:

```sql
ATTACH 'ducklake:questdb_lake.ducklake' AS lake;
SELECT * FROM lake.trades LIMIT 5;
```

### How long registration takes, and recovering from an interrupted run

`ducklake_add_data_files` reads **every Parquet footer from cold storage** to record
per-file row counts and column stats. Budget roughly **1 second per file**: a
few hundred partitions is a few **minutes**, and the script prints nothing until
a table finishes, so a first-time register looks like it hangs when it is just
grinding through footer reads. This is the DuckLake counterpart to the metrics
scan the Iceberg tools do. An Iceberg sync that finds nothing new is instant
only because it adds zero files; a from-scratch DuckLake register of the same
table pays the full footer-read cost.

Incremental runs are fast: a table that is already populated skips every file
already in the catalog (`add_data_files` is not idempotent, so re-adding would
double-count) and only reads footers for genuinely new files.

**You cannot query the catalog while a sync is running.** The
local `.ducklake` catalog is a single embedded DuckDB file: one writer, or many
readers, but not both. A `ducklake_query.py` run started while a registration
holds the write lock fails with `Could not set lock on file ... Conflicting lock
is held`. Wait for the registration to finish, then query. For the same reason,
register one table at a time into a given catalog rather than in parallel.

**If a run is interrupted** (Ctrl-C, or the session is killed), its transaction
never commits, so the catalog keeps its previous state; a dangling
`questdb_lake.ducklake.wal` may be left next to it. Re-run the sync. If the catalog
file itself is in doubt, rebuild it from scratch:

```bash
python ducklake_register.py --table ... --fresh
```

`--fresh` deletes the catalog file (and its `.wal`) and registers every current
file again. When registering more than one table into the same catalog, pass
`--fresh` on the **first** table only; subsequent tables run without it so they
add alongside rather than wiping it.

## Keeping the source Parquet read-only

When you register a file, DuckLake records it as one of its own data files.
Registering and querying only ever **read** the Parquet, so in normal use nothing
here writes to cold storage. The thing to know is that DuckLake also has optional
*maintenance* operations, compaction (`merge_adjacent_files`, `rewrite_data_files`)
and file cleanup (`expire_snapshots` + `cleanup_old_files`, also bundled into a
single `CHECKPOINT`), which are allowed to rewrite or delete the data files
DuckLake owns. You simply want QuestDB's files left exactly as it wrote them.

The register script handles the rewrite side: it sets `auto_compact = false` on
the catalog (DuckDB 1.5+/DuckLake 0.4+), globally and persisted, which turns off
every rewrite path (`merge_adjacent_files`, `rewrite_data_files`,
`flush_inlined_data`, `delete_orphaned_files`) for all tables in the catalog. With
compaction off your live partitions are never rewritten. This was validated on
real files: with `auto_compact = false`, an explicit `merge_adjacent_files` and a
`CHECKPOINT` left the source files byte-for-byte unchanged; with the default
`auto_compact = true`, the same sequence rewrote and then deleted them.

`auto_compact` does **not** gate the delete side: **never run
`ducklake_expire_snapshots` followed by `ducklake_cleanup_old_files` on this
catalog.** Every file a sync ends (a partition QuestDB moved to a new object, or
dropped) is scheduled for deletion once its snapshots expire, and cleanup would
then delete QuestDB's object before QuestDB's own garbage collection, which can
break lagging QuestDB instances and backups that pin it. After a `--rebuild` it is
worse: the dropped table schedules **every** file it referenced, including the live
files the rebuilt table still uses, and cleanup deletes them. That was reproduced
with local files on DuckDB 1.5.5 and 2.0.1. The scripts here never call either
function; as used, nothing here deletes or rewrites the Parquet.

As an **extra precaution**, and the only one that also covers
access that does *not* go through these scripts (a manual `CHECKPOINT`, an older
client that cannot set `auto_compact`, a future auto-maintenance default, a bug),
you can also make it structural at the storage: give the DuckLake credentials
read-only access to the cold storage (on S3, `s3:GetObject` and `s3:ListBucket`
without `s3:PutObject` / `s3:DeleteObject`; on Azure, a read and list SAS; on GCS,
*Storage Object Viewer*; on NFS, a read-only mount). Then QuestDB is the only
writer and every other client, DuckLake included, can only list and read. The same
posture suits the Iceberg path over the same Parquet.

## Query

`ducklake_query.py` is the reader (the DuckLake counterpart of
`../iceberg_reader.py`):

```bash
python ducklake_query.py --list                        # tables in the catalog
python ducklake_query.py --table-details trades        # schema + row count (no S3)
python ducklake_query.py --table trades --sample-rows 5
python ducklake_query.py --table fx_trades --day 2026-06-19 --sample-rows 5
```

The reader takes table **names** (not prefixes) since it reads the catalog, and
uses the same `--catalog` default (`questdb_lake.ducklake` in the working
directory; pass `--catalog` to point elsewhere). `--list` and `--table-details`
are answered from catalog metadata (no S3 read); `--sample-rows` and `--day` read
the Parquet from cold storage. `--day` filters one UTC day on the `timestamp`
column (override with `--ts-col`).

## Iceberg vs DuckLake

For how this DuckLake path compares to the Iceberg one over the same QuestDB
Parquet, see [ICEBERG_VS_DUCKLAKE.md](ICEBERG_VS_DUCKLAKE.md).

## Nanosecond timestamps depend on the DuckDB version

`fx_trades` and `trades` are **nanosecond** in cold storage; `market_data` is
microsecond. QuestDB writes the timestamp column `isAdjustedToUTC=1`, so DuckDB
needs a nanosecond type *with* time zone to keep the nanoseconds:

- **DuckDB 2.0** infers `TIMESTAMPTZ_NS` and DuckLake keeps full nanoseconds.
  Verified on 2.0.1 with a `TIMESTAMP_NS` QuestDB table: values such as
  `06:53:45.722213360` read back intact.
- **DuckDB 1.5** had no nanosecond-with-time-zone type (its `TIMESTAMP_NS` is
  time-zone naive), so it routed the column to microsecond `TIMESTAMPTZ`,
  truncating ns at read, and `ducklake_add_data_files` rejected a `TIMESTAMP_NS`
  column.

The register script flags each nanosecond column with which of the two applies.
The nanoseconds are **never lost from storage**: the Parquet is untouched, and
Iceberg v3 or pyarrow (`timestamp[ns, tz=UTC]`) surface them either way.
