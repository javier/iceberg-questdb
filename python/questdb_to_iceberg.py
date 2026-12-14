"""Zero-copy register QuestDB cold-storage Parquet as an Iceberg table, and keep it in sync.

PyIceberg registers the existing S3 Parquet in place (no rewrite), partitioned by
hour(timestamp). Bucket, cold storage root, region, warehouse and auth are all
required CLI params (nothing site-specific is hardcoded, and the warehouse is
never assumed to live in the data bucket). The Iceberg table is named after the
QuestDB table, with a `_v2` suffix (this tool always writes the
microsecond/format-version-2 view, so the suffix keeps it distinct from a
Java-written v3 table of the same name in a shared catalog).

Which files to register comes from QuestDB, not from listing the bucket. QuestDB
Enterprise cold storage gives every uploaded version of a partition a key of its
own, moves a partition to a new key when it is re-uploaded or its late rows are
compacted, and garbage collects the old key after
`cold.storage.gc.partition.grace.period` (30 minutes by default). Partitions
uploaded before QuestDB Enterprise 5.0 keep their Hive-style keys, and both
layouts coexist in one table. The tool asks `table_cold_partitions()` over QWP for
each partition's current object (see questdb_cold.py), then makes the Iceberg
table match it in a single commit:

- files QuestDB now serves and Iceberg lacks are added,
- files Iceberg has and QuestDB no longer serves (a partition moved to a new key,
  or was dropped or expired) are removed,
- a partition that moved has its old file removed and its new file added in the
  same snapshot, so readers never see it twice or not at all.

Run it more often than the garbage collection grace period: once QuestDB deletes
an object that Iceberg still references, queries over that partition fail until
the next sync. Rows that arrive after a partition went cold ("late rows") are in no
object until QuestDB compacts them, so Iceberg does not see them until then.

Removing a file only edits Iceberg metadata. Nothing in the QuestDB bucket is ever
written or deleted. Use --dry-run to print the plan without committing, and
--rebuild to drop the Iceberg table and register from scratch.

QuestDB's cold-storage Parquet is Iceberg-compatible out of the box: canonically
named list elements, no embedded Parquet field IDs, and min/max column statistics
(so add_files infers the hour(timestamp) partition straight from the footer).

The one adaptation is nanosecond timestamps. QuestDB can store TIMESTAMP_NS, but
Iceberg has no nanosecond type until spec v3, which this PyIceberg release cannot
*write* yet (apache/iceberg-python#1551). So when the source has ns timestamps we
downcast them to microseconds: the Iceberg column becomes timestamptz(us) while
the underlying Parquet stays untouched (still zero-copy), and reads downcast on
the fly. The only cost is sub-microsecond precision. PyIceberg's add_files does
not thread its downcast-on-write flag into the schema-compatibility check, so we
force it there via the small `ns_downcast_compat()` context manager, scoped to the
registration.
"""
import argparse
import logging
import os
import subprocess
from collections import namedtuple
from contextlib import contextmanager, nullcontext

import boto3
import pyarrow as pa
import pyarrow.fs as pafs
import pyarrow.parquet as pq
import pyiceberg.io.pyarrow as _pyi
from pyiceberg.catalog import load_catalog
from pyiceberg.table import TableProperties, _parquet_files_to_data_files
from pyiceberg.transforms import HourTransform

from questdb_cold import (current_files, fetch_cold_partitions, listed_files, root_uri, summarize,
                          table_name_from_prefix)


# ===========================================================================
# AWS credentials: the only AWS-specific boundary in this script.
# Replace the body of get_aws_credentials() to match how you authenticate.
# Everything downstream just consumes the returned AwsCredentials.
# ===========================================================================
AwsCredentials = namedtuple("AwsCredentials", ["access_key", "secret_key", "token"])


def get_aws_credentials(profile, sso_profile=None):
    """Return AwsCredentials for S3 access.

    This PoC uses an AWS SSO profile: it refreshes the SSO session if expired,
    then hands back frozen credentials. If you authenticate differently, replace
    the body, for example:

        # 1) static access keys
        return AwsCredentials("AKIA...", "secret...", None)

        # 2) environment vars / shared config / instance/role profile
        c = boto3.Session().get_credentials().get_frozen_credentials()
        return AwsCredentials(c.access_key, c.secret_key, c.token)

    token may be None when you are not using temporary (STS) credentials.
    """
    check = subprocess.run(
        ["aws", "sts", "get-caller-identity", "--profile", profile],
        capture_output=True,
    )
    if check.returncode != 0:
        print("SSO session expired or not logged in. Logging in...")
        subprocess.run(["aws", "sso", "login", "--profile", sso_profile or profile], check=True)

    c = boto3.Session(profile_name=profile).get_credentials().get_frozen_credentials()
    return AwsCredentials(c.access_key, c.secret_key, c.token)


def list_parquet(creds, region, bucket, prefix):
    """Every .parquet object under s3://bucket/prefix (the --prefix source)."""
    s3 = boto3.client("s3", region_name=region, aws_access_key_id=creds.access_key,
                      aws_secret_access_key=creds.secret_key, aws_session_token=creds.token)
    files = []
    for page in s3.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=prefix.strip("/") + "/"):
        for obj in page.get("Contents", []):
            if obj["Key"].endswith(".parquet"):
                files.append(f"s3://{bucket}/{obj['Key']}")
    return sorted(files)


def pyarrow_s3(creds, region):
    """pyarrow S3 filesystem built from the returned credentials (for reads)."""
    return pafs.S3FileSystem(
        access_key=creds.access_key,
        secret_key=creds.secret_key,
        session_token=creds.token,
        region=region,
    )


def catalog_s3_props(creds, region):
    """PyIceberg S3 storage properties built from the returned credentials."""
    props = {
        "s3.access-key-id": creds.access_key,
        "s3.secret-access-key": creds.secret_key,
        "s3.region": region,
    }
    if creds.token:  # omit for static (non-STS) keys
        props["s3.session-token"] = creds.token
    return props


def build_catalog(args, creds):
    """Build any PyIceberg catalog, defaulting to the local sql (SQLite) flow.

    The catalog backend is whatever `--catalog-type` says (sql, rest, glue, hive,
    dynamodb); `--catalog-prop KEY=VALUE` (repeatable) passes arbitrary properties
    and overrides the convenience flags, so a REST catalog works with its own auth:

        --catalog-type rest --catalog-prop uri=https://my-catalog \
            --catalog-prop credential=CLIENT_ID:CLIENT_SECRET

    The data always lives in S3, so S3 storage credentials are always injected. With
    no extra props this is exactly the original SQLite + S3 behaviour.
    """
    props = dict(p.split("=", 1) for p in args.catalog_prop)
    props.setdefault("type", args.catalog_type)
    if props.get("type") == "sql":
        props.setdefault("uri", args.catalog_db)
    props.setdefault("warehouse", args.warehouse)
    if "s3.access-key-id" not in props:
        props.update(catalog_s3_props(creds, args.region))
    return load_catalog(args.catalog_name, **props)


def has_field_ids(schema):
    """True if any (nested) column carries an embedded Parquet field ID."""
    def walk(field):
        if field.metadata and b"PARQUET:field_id" in field.metadata:
            return True
        t = field.type
        if pa.types.is_list(t) or pa.types.is_large_list(t) or pa.types.is_fixed_size_list(t):
            return walk(t.value_field)
        if pa.types.is_struct(t):
            return any(walk(f) for f in t)
        return False
    return any(walk(f) for f in schema)


def refuse_field_ids(pa_s3, paths):
    """Stop if a file to register embeds Parquet field IDs (Iceberg would refuse or misbind it)."""
    for path in paths:
        with pa_s3.open_input_file(path.replace("s3://", "")) as f:
            if has_field_ids(pq.read_schema(f)):
                raise SystemExit(
                    f"{path} embeds Parquet field IDs, which Iceberg cannot register in place. QuestDB open "
                    "source writes them into its Parquet (FORMAT PARQUET tables, CONVERT PARTITION TO "
                    "PARQUET, REST exports). Copy the partitions with copy_without_field_ids.py instead.")


def schema_has_ns_timestamp(schema):
    """True if any column is a nanosecond timestamp (Iceberg has no ns type)."""
    return any(pa.types.is_timestamp(f.type) and f.type.unit == "ns" for f in schema)


@contextmanager
def ns_downcast_compat():
    """Make file registration accept ns timestamps by downcasting them to us.

    create_table honours PYICEBERG_DOWNCAST_NS_TIMESTAMP_TO_US_ON_WRITE on its
    own, but the schema-compatibility check run when a Parquet file is turned into
    an Iceberg data file ignores that flag, so we wrap it to force the downcast.
    Scoped to the `with` block, original restored on exit. No-op effect on
    microsecond tables.
    """
    orig = _pyi._check_pyarrow_schema_compatible

    def patched(requested_schema, provided_schema, downcast_ns_timestamp_to_us=False, format_version=2):
        return orig(requested_schema, provided_schema, downcast_ns_timestamp_to_us=True, format_version=format_version)

    _pyi._check_pyarrow_schema_compatible = patched
    try:
        yield
    finally:
        _pyi._check_pyarrow_schema_compatible = orig


# Iceberg table property. With it "false", expire_snapshots refuses to run instead of
# deleting data files that no snapshot references any more. Every file this tool
# removes from the table is still QuestDB's object (in its garbage collection grace
# period, or pinned by a QuestDB backup), so Iceberg must never delete it.
GC_ENABLED = "gc.enabled"


def plan_sync(tbl, wanted):
    """Diff the files QuestDB serves against the files Iceberg references.

    Returns (registered, to_add, to_remove): registered maps each referenced path
    to its Iceberg DataFile, so removals can name the exact file.
    """
    registered = {task.file.file_path: task.file for task in tbl.scan().plan_files()} if tbl else {}
    to_add = sorted(set(wanted) - set(registered))
    to_remove = sorted(set(registered) - set(wanted))
    return registered, to_add, to_remove


def apply_sync(tbl, registered, to_add, to_remove, downcast_ns):
    """Add and remove files in one snapshot.

    This is what Transaction.add_files does (name mapping, then one DataFile per
    Parquet footer), with deletions of exact files in the same snapshot. Deleting
    by file, rather than with a row filter, guarantees PyIceberg never rewrites
    data: a removed file is only dropped from the metadata.
    """
    tx = tbl.transaction()
    if tx.table_metadata.properties.get(GC_ENABLED) != "false":
        tx.set_properties(**{GC_ENABLED: "false"})
    if tx.table_metadata.name_mapping() is None:
        tx.set_properties(**{TableProperties.DEFAULT_NAME_MAPPING:
                             tx.table_metadata.schema().name_mapping.model_dump_json()})
    with (ns_downcast_compat() if downcast_ns else nullcontext()):
        producer = tx.update_snapshot().overwrite() if to_remove else tx.update_snapshot().fast_append()
        with producer as snapshot:
            for path in to_remove:
                snapshot.delete_data_file(registered[path])
            if to_add:
                for data_file in _parquet_files_to_data_files(tx.table_metadata, to_add, tbl.io):
                    snapshot.append_data_file(data_file)
    tx.commit_transaction()


def print_plan(wanted, to_add, to_remove):
    for path in to_add:
        p = wanted[path]
        where = f"partition {p.timestamp:%Y-%m-%dT%H:%M}, " if p.timestamp else ""
        print(f"  + {path}  ({where}{p.state})")
    for path in to_remove:
        print(f"  - {path}")


def parse_args():
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--bucket", required=True, help="S3 bucket holding the Parquet")
    src = p.add_mutually_exclusive_group(required=True)
    src.add_argument("--root",
                     help="QuestDB source (Enterprise cold storage): the root= of cold.storage.object.store, "
                          "e.g. cold; '' for none. Files come from table_cold_partitions() over QWP")
    src.add_argument("--prefix",
                     help="listing source (QuestDB open source, or Parquet you copied yourself): every "
                          ".parquet under s3://BUCKET/PREFIX is the table, e.g. exports/trades")
    p.add_argument("--questdb", default=os.environ.get("QDB_CLIENT_CONF"),
                   help="QuestDB source: QWP connect string of a QuestDB instance that can read the table, "
                        "e.g. 'wss::addr=host:9000;token=...;'. Defaults to $QDB_CLIENT_CONF, "
                        "which keeps credentials off the command line")
    p.add_argument("--table", help="QuestDB table name; required with --root. With --prefix it only names "
                                   "the Iceberg table (default: last prefix segment, cut at '~')")
    p.add_argument("--region", required=True, help="AWS region of the bucket")
    p.add_argument("--profile", default="default", help="AWS profile name (see get_aws_credentials)")
    p.add_argument("--sso-profile", default=None, help="AWS SSO profile for `aws sso login` (defaults to --profile)")
    p.add_argument("--namespace", default="questdb", help="Iceberg namespace; the table is <namespace>.<table>_v2")
    p.add_argument("--warehouse", required=True, help="Iceberg warehouse URI for table metadata, e.g. s3://my-iceberg-bucket/warehouse (keep separate from the data bucket)")
    p.add_argument("--catalog-type", default="sql", help="catalog type: sql (default), rest, glue, hive, dynamodb")
    p.add_argument("--catalog-name", default="iceberg", help="catalog name (also resolves a matching ~/.pyiceberg.yaml entry)")
    p.add_argument("--catalog-prop", action="append", default=[], metavar="KEY=VALUE",
                   help="extra catalog property, repeatable; overrides convenience flags (e.g. uri=…, credential=id:secret)")
    p.add_argument("--catalog-db", default="sqlite:///iceberg_catalog.db", help="sql catalog DB URI (maps to the catalog `uri` for --catalog-type sql)")
    p.add_argument("--ts-col", default="timestamp", help="designated timestamp column to partition by hour()")
    p.add_argument("--dry-run", action="store_true", help="print what would be added and removed, commit nothing")
    p.add_argument("--allow-empty", action="store_true",
                   help="sync even when QuestDB reports no registrable files (otherwise refused, "
                        "so a wrong table name cannot empty the Iceberg table)")
    p.add_argument("--rebuild", action="store_true", help="drop the Iceberg table and register from scratch")
    p.add_argument("--sample-rows", type=int, default=5, help="rows to pull for the read-back check (0 to skip)")
    args = p.parse_args()
    if args.root is not None:
        if not args.table:
            p.error("--table is required with --root")
        if not args.questdb:
            p.error("--questdb is required with --root (or set QDB_CLIENT_CONF)")
    elif not args.table:
        args.table = table_name_from_prefix(args.prefix)
    return args


def main():
    args = parse_args()
    # This Python tool always registers the v2 (microsecond) view, so it suffixes
    # every table with _v2. That keeps it distinct from a Java-written v3 table of
    # the same name in a shared catalog (e.g. questdb.fx_trades_v2 vs the Java
    # questdb.fx_trades), so the two never collide regardless of source type.
    identifier = f"{args.namespace}.{args.table}_v2"

    creds = get_aws_credentials(args.profile, args.sso_profile)
    if args.root is not None:
        partitions = fetch_cold_partitions(args.questdb, args.table)
        print(f"QuestDB table {args.table}: {summarize(partitions)}")
        wanted = current_files(partitions, root_uri(args.bucket, args.root))
    else:
        wanted = listed_files(list_parquet(creds, args.region, args.bucket, args.prefix))
        print(f"s3://{args.bucket}/{args.prefix.strip('/')}/: {len(wanted)} parquet files")
    if not wanted and not args.allow_empty:
        raise SystemExit("No registrable files for this table; refusing to sync (check --table / --prefix, "
                         "or pass --allow-empty to empty the Iceberg table).")

    catalog = build_catalog(args, creds)
    catalog.create_namespace_if_not_exists(args.namespace)

    if args.rebuild and catalog.table_exists(identifier) and not args.dry_run:
        print("--rebuild: dropping existing Iceberg table (S3 data left intact)")
        catalog.drop_table(identifier)  # drop, not purge

    tbl = catalog.load_table(identifier) if catalog.table_exists(identifier) else None
    registered, to_add, to_remove = plan_sync(tbl, wanted)
    print(f"Iceberg {identifier}: {len(registered)} files registered, "
          f"{len(to_add)} to add, {len(to_remove)} to remove")
    print_plan(wanted, to_add, to_remove)

    if args.dry_run:
        print("--dry-run: nothing committed")
        return
    if not to_add and not to_remove:
        if tbl is None:
            print("nothing to register and no Iceberg table yet; nothing created")
            return
        if tbl.properties.get(GC_ENABLED) != "false":
            with tbl.transaction() as tx:
                tx.set_properties(**{GC_ENABLED: "false"})
            print(f"set {GC_ENABLED}=false (protects QuestDB's files from snapshot expiry)")
        print("nothing to do; table is up to date")
    else:
        if args.prefix is not None:
            refuse_field_ids(pyarrow_s3(creds, args.region), to_add)
        # Read one new file's schema up front: needed to create the table, and to
        # detect nanosecond timestamps (which Iceberg cannot represent and must downcast).
        sample = (to_add or sorted(wanted))[0]
        with pyarrow_s3(creds, args.region).open_input_file(sample.replace("s3://", "")) as f:
            file_schema = pq.read_schema(f)
        downcast_ns = schema_has_ns_timestamp(file_schema)
        if downcast_ns:
            os.environ["PYICEBERG_DOWNCAST_NS_TIMESTAMP_TO_US_ON_WRITE"] = "true"
            # PyIceberg logs the downcast as a warning for every ns value it touches
            # (per file on register, per batch on read). We downcast on purpose, so
            # mute that one logger and print a single note instead.
            logging.getLogger("pyiceberg.io.pyarrow").setLevel(logging.ERROR)
            print("note: source has nanosecond timestamps; Iceberg has no ns type here, "
                  "downcasting to microseconds (sub-us precision is dropped, data stays in place)")

        if tbl is None:
            print("\n--- file schema ---")
            print(file_schema)
            tbl = catalog.create_table(identifier, schema=file_schema, properties={GC_ENABLED: "false"})
            with tbl.update_spec() as us:
                us.add_field(args.ts_col, HourTransform())
            print(f"created {identifier}")

        apply_sync(tbl, registered, to_add, to_remove, downcast_ns)
        tbl = catalog.load_table(identifier)
        print(f"committed: added {len(to_add)}, removed {len(to_remove)}")

    # --- validation, cheap until the sample-row pull ---
    print("\n--- iceberg table ---")
    print("schema:")
    print(tbl.schema())
    print("\npartition spec:")
    print(tbl.spec())

    tasks = list(tbl.scan().plan_files())
    total_rows = sum(t.file.record_count for t in tasks)
    print(f"\nregistered files: {len(tasks)}")
    print(f"total rows (from footer stats, no scan): {total_rows:,}")
    print("sample registered file paths:")
    for t in tasks[:3]:
        print(f"  {t.file.file_path}")

    if args.sample_rows > 0:
        print(f"\n--- {args.sample_rows} sample rows ---")
        sample = tbl.scan(limit=args.sample_rows).to_arrow()
        print(sample)
        for row in sample.to_pylist():
            print(row)


if __name__ == "__main__":
    main()
