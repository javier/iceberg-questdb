# QuestDB cold storage → Apache Iceberg (zero-copy)

> [!NOTE]
> This is an **example of manual QuestDB to Apache Iceberg integration**, not a
> production-hardened tool. For full context and the recommended workflow, see the
> QuestDB guide: https://questdb.com/docs/tutorials/questdb-to-iceberg/

Register QuestDB's S3 cold-storage Parquet as an Apache Iceberg table **without
copying or rewriting any data**, and keep it in sync as QuestDB changes it.
PyIceberg writes only Iceberg metadata (manifests) that point at the Parquet files
already in your bucket, and partitions the table by `hour(timestamp)`.

The dataset is an FX order book: `timestamp`, `symbol`, `bids` and `asks` as
`list<list<double>>`, plus `best_bid` / `best_ask`, partitioned by hour in QuestDB.

> [!CAUTION]
> **The registered Parquet is the only copy of QuestDB's cold data.** Iceberg
> snapshot expiry, `DROP TABLE ... PURGE` and orphan file removal can delete it.
> This tool sets `gc.enabled=false` on every table it manages, but the real
> protection is read-only S3 credentials on the QuestDB bucket for everything
> except QuestDB. Read
> [Protecting QuestDB's files from deletion](../README.md#protecting-questdbs-files-from-deletion)
> before running any maintenance on these tables.

> [!NOTE]
> **DuckLake too, not just Iceberg.** The same cold-storage Parquet also takes a
> zero-copy **DuckLake** layer (DuckDB-native). See [`ducklake/`](ducklake/) for
> the register/query tools and an
> [Iceberg vs DuckLake](ducklake/ICEBERG_VS_DUCKLAKE.md) comparison.

## Requirements

- Python 3.10+ (the QuestDB client needs it)
- `pip install -r requirements.txt`
- QuestDB Enterprise with cold storage, 4.x or 5.0+ (see
  [Supported QuestDB versions](../README.md#supported-questdb-versions)), reachable
  over QWP (the WebSocket protocol on the HTTP port, 9000 by default), with a user or
  token that can see the table
- AWS credentials that can read the data bucket and write the warehouse bucket
  (see **AWS authentication** below)

## Usage

Nothing site-specific is hardcoded: `--bucket`, `--root`, `--region` and
`--warehouse` are required, plus `--table` or `--all-tables`. `--bucket` and
`--root` are the `bucket=` and `root=` of QuestDB's `cold.storage.object.store`
setting. Keep `--warehouse` (where Iceberg writes table metadata) in a bucket
**separate from your data bucket**: the script never assumes one. Put the QuestDB
connect string in `QDB_CLIENT_CONF` so the credentials stay off the command line.
Fill in your own values:

```bash
export QDB_CLIENT_CONF='wss::addr=YOUR_QUESTDB_HOST:9000;token=YOUR_TOKEN;'

# sync every QuestDB table that has cold partitions (the command to schedule)
python questdb_to_iceberg.py --all-tables \
  --bucket    YOUR_DATA_BUCKET \
  --root      YOUR_COLD_STORAGE_ROOT \
  --region    YOUR_REGION \
  --warehouse s3://YOUR_ICEBERG_BUCKET/warehouse

# or sync one table
python questdb_to_iceberg.py --table YOUR_TABLE --bucket ... --root ... --region ... --warehouse ...

# print what a sync would change, commit nothing
python questdb_to_iceberg.py --all-tables --bucket ... --root ... --region ... --warehouse ... --dry-run

# drop and re-register one table from scratch (catalog only; S3 data untouched)
python questdb_to_iceberg.py --table ... --bucket ... --root ... --region ... --warehouse ... --rebuild
```

Key flags (`--help` for all): `--bucket`, `--root`, `--region`, `--warehouse`
(required), `--table` or `--all-tables`, `--questdb` (defaults to
`$QDB_CLIENT_CONF`), `--reconcile`, `--drop-missing`, plus `--profile`,
`--sso-profile`, `--namespace`, `--catalog-db`, `--ts-col`, `--dry-run`,
`--allow-empty`, `--rebuild`, `--sample-rows`.

### Sync everything on a schedule

`--all-tables` is the one command to run from cron (every 15 minutes is a good
default, comfortably inside QuestDB's 30-minute garbage collection grace period):

```bash
*/15 * * * * QDB_CLIENT_CONF='wss::addr=...;token=...;' python /path/to/questdb_to_iceberg.py \
  --all-tables --bucket ... --root ... --region ... --warehouse ... --sample-rows 0
```

Each run first reconciles the catalog with QuestDB, then syncs every QuestDB table
that has cold partitions, creating Iceberg tables for new ones. A table that fails
does not stop the others, and the run exits non-zero if any failed, so cron or your
monitoring can alert on it.

The reconcile step follows QuestDB's table lifecycle. Every table this tool or the
Java tool syncs is marked `questdb.registered-by=questdb` and carries its QuestDB
table directory (e.g. `fx_trades~701`) as `questdb.table-dir`, plus the suffix its
name adds to the QuestDB name as `questdb.name-suffix` (`_v2` here, empty for the
Java tool). QuestDB keeps the directory, and every object key, across
`RENAME TABLE`:

- **Renamed in QuestDB:** the Iceberg table is renamed to match, keeping its suffix
  (`t_v2` becomes `new_v2`, a Java `t` becomes `new`). It is a catalog rename only:
  nothing is re-registered, the table's metadata is not rewritten, and its history
  is kept.
- **Dropped in QuestDB:** reported. With `--drop-missing`, the Iceberg table is
  dropped, never purged, so only its metadata goes; QuestDB deletes the objects
  after `cold.storage.gc.table.grace.period`. Dropping is opt-in because a table
  can also disappear from QuestDB's `tables()` when the credentials lose permission
  to see it. If QuestDB lists no tables at all, nothing is treated as dropped.

Only tables marked `questdb.registered-by=questdb` are ever renamed or dropped,
and renames and drops are catalog operations that work the same whichever tool
registered the table, so either tool's reconcile handles both tools' tables in a
shared catalog. Syncing files is different: a tool only syncs the tables it names
(`<table>_v2` here, `<table>` for Java), and this tool refuses to write an Iceberg
format-version 3 table, which PyIceberg cannot write; sync those with the Java
tool. `--reconcile` on its own runs just the reconcile step. A single-table job
still pointing at a table's old name fails with a hint to run `--reconcile`.

The Iceberg **table name is the QuestDB table name**. `--namespace` (default
`questdb`) is prepended, and a **`_v2` suffix is always appended**, so `--table
market_data` gives `questdb.market_data_v2`.

**Parquet you copied yourself.** Instead of `--root`, `--prefix PREFIX` registers
every `.parquet` under `s3://BUCKET/PREFIX` (the table name defaults to the last
prefix segment) and syncs the same way. QuestDB open source embeds Parquet field
IDs in its own Parquet, which Iceberg cannot register in place, so the tool refuses
such files; `copy_without_field_ids.py` copies a table's closed partitions to a
prefix without them.

**Why the `_v2` suffix?** This Python tool always registers the
microsecond / format-version-2 view (it downcasts nanosecond timestamps — see
below). The suffix marks that explicitly and, crucially, keeps every Python table
distinct from a **Java-written v3 table** of the same name (`questdb.fx_trades` v3
vs `questdb.fx_trades_v2`) so the two can live in the **same shared catalog**
without ever colliding — PyIceberg and the Java `JdbcCatalog` interoperate over one
SQLite file. Register with Java for the lossless v3 view, with Python for the
broadly compatible `_v2` view; both point at the same untouched Parquet.

## Incremental registration vs. Athena partition projection

This is the most important operational point.

Athena over a Hive layout can use `projection.enabled = true` to **auto-discover
partitions at query time** from a path template, so new hours appear with zero
maintenance. **Iceberg has no equivalent.** Iceberg is a manifest-based table
format: the metadata holds an explicit list of every data file. That is what
gives it snapshot isolation, time travel, and fast planning with no S3 listing
at query time, but the trade-off is that **new files never appear on their own** —
something has to commit them.

So when QuestDB writes a new partition, or changes one, you must run a sync. You
do **not** need `--rebuild` for that. Each run is **incremental**:

1. Ask QuestDB for each cold partition's current object (`table_cold_partitions()`
   over QWP, in `questdb_cold.py`).
2. Diff against the files already registered in the table.
3. Add the new files and remove the ones QuestDB no longer serves, in **one
   snapshot** (metadata-only, zero-copy).

A run with nothing to change is cheap (one query + a set diff) and prints
`nothing to do; table is up to date`. To keep the table current hands-off,
**schedule the run** (cron / Lambda / Airflow). `--rebuild` is only for a clean
slate or a schema change; it drops the catalog entry and re-registers all files
(the S3 data is never touched).

| | Athena + projection | Iceberg (this script) |
|---|---|---|
| New partition visibility | automatic at query time | after a sync run |
| Per-query S3 listing | yes | no (manifest is authoritative) |
| Snapshot isolation / time travel | no | yes |
| Maintenance to stay current | none | schedule the sync |

## Why the files come from QuestDB, not from an S3 listing

QuestDB Enterprise 5.0 changed how cold storage lays out its objects. Each uploaded
version of a partition (a *base*) gets a key of its own,
`<table~id>/<partition timestamp>-<seqTxn>-<metadata version>/data.parquet`, instead
of a fixed Hive path. A partition moves to a new key when QuestDB re-uploads it or
compacts its late rows, and the old key is garbage collected after
`cold.storage.gc.partition.grace.period` (30 minutes by default). Partitions
uploaded before 5.0 keep their `year=/month=/day=/hour=` keys, so one table can mix
both layouts.

Listing the bucket would then register the same partition twice while the old
object waits for garbage collection, and could pick up uploads that are not durable
yet. `table_cold_partitions()` returns exactly one current object per partition, in
either layout, which is what the sync registers:

| QuestDB state | Meaning | Sync |
|---|---|---|
| `active` (5.0), `sealed` (4.x) | durable, the object QuestDB serves | registered |
| `pending` | upload not durable yet | skipped until a later run |
| `live` (4.x only) | uploaded but not sealed; 4.x re-uploads it to the same key, which a sync cannot detect | skipped until sealed |
| `deleting` | partition dropped or expired | removed |
| any other | unknown to this tool | the run stops, nothing changes |

A partition that moved has its old file removed and its new file added in the
same snapshot, so readers never see it twice or not at all. Files are removed by
name, never with a row filter, so PyIceberg never rewrites data.

Two consequences to plan for:

- **Sync more often than the garbage collection grace period.** Once QuestDB
  deletes an object that Iceberg still references, queries over that partition
  fail until the next sync swaps in the new object. A late sync still converges:
  removing a reference does not need the object to exist.
- **Late rows are invisible until compacted.** Rows that arrive after a partition
  went cold stay on QuestDB's local disk until compaction writes them into a new
  object (by default once they reach 128 MiB and 25% of the object). Until then
  Iceberg misses them and, on a table with deduplication, still returns the rows
  they replaced. Run `ALTER TABLE t COMPACT PARTITION ...` in QuestDB before the
  sync when Iceberg must see them.

As safety nets, the run refuses to empty a table when QuestDB reports no
registrable partitions (a mistyped `--table`, for example) unless you pass
`--allow-empty`, and a failed QuestDB query stops it before anything changes.

## AWS authentication

All AWS credential handling is isolated in one function, `get_aws_credentials()`.
The default uses an AWS SSO profile (refreshing the session if expired). If you
authenticate differently, replace just that function body:

```python
# static access keys
return AwsCredentials("AKIA...", "secret...", None)

# environment vars / shared config / instance or role profile
c = boto3.Session().get_credentials().get_frozen_credentials()
return AwsCredentials(c.access_key, c.secret_key, c.token)
```

Everything downstream (boto3 client, pyarrow filesystem, catalog properties)
derives from the returned `AwsCredentials`; nothing else needs to change. The
`token` is `None` for static (non-STS) keys, and the catalog props omit the
session-token key in that case.

## Catalogs: SQLite by default, any PyIceberg catalog optionally

Both scripts default to a local SQLite (`sql`) catalog, but the catalog is
pluggable via PyIceberg's `load_catalog`. The same flags work on
`questdb_to_iceberg.py` and `iceberg_reader.py`:

- `--catalog-type` — `sql` (default), `rest`, `glue`, `hive`, `dynamodb`,
  `in-memory`.
- `--catalog-name` — the catalog name (also resolves a matching `~/.pyiceberg.yaml`
  entry, so you can keep all settings in config and pass nothing else).
- `--catalog-prop KEY=VALUE` — repeatable; passed straight through and **overrides**
  the convenience flags. This is how non-sql catalogs get their connection and auth.

Your current flow is unchanged: with no extra flags it is exactly the SQLite + S3
setup. To point at a REST catalog instead (e.g. Polaris, Unity, Lakekeeper, Nessie,
S3 Tables):

```bash
python iceberg_reader.py --catalog-type rest \
  --catalog-prop uri=https://my-catalog \
  --catalog-prop credential=CLIENT_ID:CLIENT_SECRET \
  --catalog-prop warehouse=my_warehouse \
  --region eu-west-1 --table-details questdb.fx_trades
```

Catalog auth is per type: REST uses OAuth2 bearer tokens (`token=…` or
`credential=id:secret` + `oauth2-server-uri=…`) or AWS SigV4 (`rest.sigv4-enabled=true`);
Glue/DynamoDB use AWS IAM; SQL uses the database's own auth. That is **separate**
from **storage** auth (reading the data files in S3), which the scripts inject from
`get_aws_credentials`. If your REST catalog does credential vending (hands back
scoped, temporary S3 credentials per table), the reader can skip its own S3 creds
with `--no-aws`. The registration tool always reads S3 directly, so it always needs
storage credentials.

## QuestDB Parquet is Iceberg-compatible out of the box

QuestDB's cold-storage Parquet registers zero-copy with **stock PyIceberg — no
monkeypatching**. Three things that used to need workarounds are now correct at
the source:

- **List elements are canonically named.** Nested `list<list<double>>` columns
  serialize as `bids.list.element.list.element`, the Parquet-canonical layout
  PyIceberg's `add_files` expects, so nested columns map cleanly.
- **No embedded Parquet field IDs.** Files carry no `PARQUET:field_id`, so
  PyIceberg assigns its own (1-based) IDs and `add_files` accepts the files.
- **min/max column statistics are present.** The designated timestamp has
  footer stats, so `add_files` infers the `hour(timestamp)` partition value
  directly — no need to parse the partition out of the Hive path.

## Nanosecond timestamps (the one adaptation)

QuestDB can store `TIMESTAMP_NS`. Iceberg's support for nanoseconds is worth being
precise about, because the limitation lives at two different layers:

- **The Iceberg spec.** Format versions **v1 and v2 are microsecond-only** —
  `timestamp` / `timestamptz` are defined at µs precision, so nanoseconds are
  genuinely unrepresentable there. Format **v3 added nanosecond types**
  (`timestamp_ns` / `timestamptz_ns`), so the spec itself now supports ns.
- **PyIceberg.** It already defines the type classes (`TimestampNanoType`,
  `TimestamptzNanoType`) but **cannot _write_ v3 metadata yet**
  ([apache/iceberg-python#1551](https://github.com/apache/iceberg-python/issues/1551));
  creating a `format-version=3` table raises `NotImplementedError: Writing V3 is
  not yet supported`.

So the thing blocking a native-ns table **today is PyIceberg, not the spec**: the
spec allows ns as of v3, but this PyIceberg release can't write v3. (PyIceberg's
runtime message *"Iceberg does not yet support 'ns' timestamp precision"* is a bit
misleading — read it as "this v2 write path doesn't support ns.") Even once
PyIceberg ships v3 writes, you'd also want your query engines
(Trino / Spark / Athena / DuckDB) to support v3 ns reads before relying on it.

**PyIceberg's v3 gap is write-only — it _reads_ v3 fine.** Verified: a v3 table
created by the Java version (see [`../java/`](../java/)) reads back through
PyIceberg with `timestamp_ns` as nanosecond-precise `timestamp[ns]` and `uuid` as a
real `arrow.uuid` extension. So if you want lossless nanoseconds, register once with
Java and query from Python (or anywhere). The read-only helper `iceberg_reader.py`
below does this against any catalog.

That makes downcasting to microseconds the pragmatic choice for now, on the
broadly supported v2 format. When the source has ns timestamps, the script
**downcasts them to microseconds**:
the Iceberg column becomes `timestamptz` (µs) while the underlying Parquet is left
untouched (still zero-copy), and reads downcast on the fly. The only cost is
sub-microsecond precision. The script detects this from the file schema, enables
`PYICEBERG_DOWNCAST_NS_TIMESTAMP_TO_US_ON_WRITE` (so `create_table` downcasts),
and — because file registration ignores that flag in its schema-compatibility
check — forces the downcast there via the small `ns_downcast_compat()` context
manager, scoped to the registration (original restored on exit). Microsecond tables
take this path as a no-op.

## UUID columns land as `fixed[16]` (for now)

QuestDB stores UUIDs (e.g. `trade_id`, `order_id`) as a 16-byte fixed column and
writes the Parquet **`UUID` logical type** on it — which is exactly how Iceberg
encodes its own `uuid` type (`fixed_len_byte_array(16)` + UUID logical type). So
the bytes on disk are already a valid Iceberg `uuid` column; QuestDB is doing the
right thing.

The catch is the read toolchain, not the data. pyarrow (tested on 20.0.0) reads
the column back as plain `fixed_size_binary[16]` and does not promote the UUID
logical type to its `pa.uuid()` extension, so PyIceberg infers Iceberg `fixed[16]`
and the values display as binary. Forcing the table schema to `uuid` does not help
yet: `create_table` accepts it, but `add_files` then fails with
`ArrowNotImplementedError: extension` because the UUID extension is not wired
through PyIceberg's add_files path in this release.

This is harmless and lossless — the 16 bytes *are* the UUID, the column stays
zero-copy and queryable, and you can format it to the canonical
`8-4-4-4-12` string in the query engine. No workaround is added here on purpose:
because QuestDB already writes the correct UUID logical type, the column will map
to Iceberg `uuid` automatically, with no script changes, once pyarrow surfaces the
logical type as `pa.uuid()` on read (or PyIceberg matures its extension handling).

Note this is a *registration/inference* limitation, not a read one: when a table
already declares the column as `uuid` (e.g. one created by the Java version),
PyIceberg **reads** it back as a proper `arrow.uuid` extension.

## Reading any catalog: `iceberg_reader.py`

A second, registration-free script just reads. Point it at a catalog to list every
table or to sample rows from one — handy for inspecting tables created by either
implementation, including Java-written v3 tables:

```bash
# list namespace.table identifiers in a catalog
python iceberg_reader.py --catalog-db sqlite:///iceberg_catalog.db --region YOUR_REGION --list

# schema + a few rows from one table (prints the format-version too)
python iceberg_reader.py --catalog-db sqlite:///iceberg_catalog.db --region YOUR_REGION \
  --table questdb.fx_trades --sample-rows 5

# catalog-side details only (no data scan): location, schema, every registered partition
python iceberg_reader.py --catalog-db sqlite:///iceberg_catalog.db --region YOUR_REGION \
  --table-details questdb.fx_trades
```

`--table-details` prints the table location and metadata pointer, the schema and
partition spec, and the full partition list straight from the manifests
(`inspect.partitions()`) — each partition with its record count, file count and
size. The partition value is the raw catalog value (for `hour(timestamp)`, the hour
ordinal = hours since epoch). It reads only metadata, not data files.

All three modes register nothing and write nothing; they only need the catalog URI
(and AWS credentials to read metadata + data from S3).
