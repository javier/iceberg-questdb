"""Register QuestDB cold-storage Parquet into a DuckLake catalog, zero-copy, and keep it in sync.

Nothing is copied: ducklake_add_data_files only records references to the
existing Parquet in cold storage; the DuckLake data-path is never written to.
This is the DuckLake counterpart of ../questdb_to_iceberg.py -- the SAME
untouched Parquet, with a DuckLake metadata layer instead of an Iceberg one.
Flags mirror the Iceberg tool; nothing site-specific is hardcoded.

Which files to register comes from QuestDB, not from listing the bucket (see
../questdb_cold.py). QuestDB Enterprise cold storage gives every uploaded version
of a partition a key of its own, moves a partition to a new key when it is
re-uploaded or its late rows are compacted, and garbage collects the old key after
`cold.storage.gc.partition.grace.period` (30 minutes by default). Partitions
uploaded before QuestDB Enterprise 5.0 keep their Hive-style keys. Each run asks
`table_cold_partitions()` over QWP for every partition's current object and makes
the DuckLake table match it, in one DuckLake transaction:

- a file DuckLake references but QuestDB no longer serves is ended with
  `DELETE ... WHERE filename = '<path>'`. A delete that covers a whole file ends that
  file in the catalog (end_snapshot) instead of writing a delete file,
- a file QuestDB serves and DuckLake lacks is added with ducklake_add_data_files.

Data inlining is switched off for the catalog (data_inlining_row_limit = 0): with it
on, DuckLake records a small whole-file delete as inlined row deletes and keeps
the file referenced, so scans fail once QuestDB deletes the object.

Sync more often than QuestDB's garbage collection grace period. DuckDB 2.0 opens a
file to delete from it, so once QuestDB has deleted a replaced object the sync
cannot end it: the run stops without changing anything and points at --rebuild.
(DuckDB 1.5 resolved such a delete from metadata alone.)

A normal sync never drops the table. A dropped table leaves every file it
referenced scheduled for deletion, and ducklake_expire_snapshots followed by
ducklake_cleanup_old_files then deletes them, including files a recreated table
still references: QuestDB's live data. --rebuild does drop and recreate, as the
recovery path above, so never run those two maintenance calls on this catalog.

Schema is derived from the Parquet itself. Column names/types come from DuckDB's
own inference (UUID, DOUBLE[][], VARCHAR, ...). QuestDB writes timestamps
isAdjustedToUTC=1, so they are declared with time zone. DuckDB 2.0 infers
TIMESTAMPTZ_NS for nanosecond columns and keeps the nanoseconds; DuckDB 1.5 had no
nanosecond-with-timezone type and surfaced them as microsecond TIMESTAMPTZ.
Nanosecond columns are flagged in the output with which of the two applies. The
Parquet on S3 is untouched either way, so the ns detail is never lost from storage.

Storage: any backend QuestDB cold storage uses (S3, Azure Blob Storage, Google Cloud
Storage, or a filesystem such as an NFS mount), given as QuestDB's own
cold.storage.object.store string with --store. Credentials come from the
environment, never from that string (see create_secrets()). For S3, populate the
environment first, e.g. with the wrapper described in README.md:

    source duck_with_aws_credentials.sh
    export QDB_CLIENT_CONF='wss::addr=HOST:9000;token=...;'
    python ducklake_register.py --table YOUR_TABLE --store 's3::bucket=B;root=cold;region=R;'
    python ducklake_register.py ... --dry-run   # print the plan, commit nothing
    python ducklake_register.py ... --fresh     # recreate the catalog file
"""
import argparse
import os
import sys
from urllib.parse import urlparse

import duckdb

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
from questdb_cold import (STALE_EXIT_CODE, ColdStore, current_files, fetch_cold_partitions,  # noqa: E402
                          fetch_table_dirs, listed_files, stale_files, stale_warning, summarize, table_dir_of,
                          table_name_from_prefix)

# The DuckLake table comment that ties it to its QuestDB table directory, so --reconcile can
# follow a RENAME TABLE (QuestDB keeps the directory and the object keys) and spot a DROP TABLE.
# Only tables carrying it are ever renamed or dropped.
TAG = "questdb-table-dir="


def parse_args():
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--questdb", default=os.environ.get("QDB_CLIENT_CONF"),
                   help="QWP connect string of a QuestDB instance that can read the tables, "
                        "e.g. 'wss::addr=host:9000;token=...;'. Defaults to $QDB_CLIENT_CONF, "
                        "which keeps credentials off the command line")
    what = p.add_mutually_exclusive_group()
    what.add_argument("--table", help="QuestDB table name (also the DuckLake table name); required with --root "
                                      "unless --all-tables. With --prefix it defaults to the last prefix segment")
    what.add_argument("--all-tables", action="store_true",
                      help="with --root: reconcile, then sync every QuestDB table that has cold partitions. "
                           "One command to run on a schedule")
    p.add_argument("--reconcile", action="store_true",
                   help="follow QuestDB RENAME TABLE (rename the DuckLake table) and report or drop DuckLake "
                        "tables whose QuestDB table was dropped; no file sync. --all-tables includes it")
    p.add_argument("--drop-missing", action="store_true",
                   help="with --reconcile / --all-tables: drop DuckLake tables whose QuestDB table no longer "
                        "exists. Off by default: a table hidden by permissions looks dropped too")
    p.add_argument("--store", default=os.environ.get("QDB_COLD_STORE"),
                   help="QuestDB's cold storage, as its cold.storage.object.store string: "
                        "'s3::bucket=B;root=R;region=REGION;', 'azblob::endpoint=E;container=C;root=R;"
                        "account_name=A;', 'gcs::bucket=B;root=R;' or 'fs::root=/mnt/cold;'. Defaults to "
                        "$QDB_COLD_STORE. Credential settings in it are ignored")
    p.add_argument("--bucket", help="S3 shorthand for --store: the bucket holding the Parquet")
    src = p.add_mutually_exclusive_group()
    src.add_argument("--root",
                     help="S3 shorthand for --store: the root= of cold.storage.object.store, e.g. cold; "
                          "'' for none. Files come from table_cold_partitions() over QWP")
    src.add_argument("--prefix",
                     help="listing source (QuestDB open source, or Parquet you copied yourself): every "
                          ".parquet under PREFIX in the store's bucket or container (an absolute directory "
                          "for fs) is the table")
    p.add_argument("--region", default=None, help="AWS region, for --bucket (else region= in --store, "
                                                  "or AWS_DEFAULT_REGION)")
    p.add_argument("--catalog", default="questdb_lake.ducklake",
                   help="DuckLake catalog file (metadata)")
    p.add_argument("--data-path", default="ducklake_data",
                   help="DuckLake data path (unused for zero-copy registration)")
    p.add_argument("--fresh", action="store_true", help="delete and recreate the catalog file")
    p.add_argument("--rebuild", action="store_true",
                   help="drop the DuckLake table and register QuestDB's current files again. Recovery for a "
                        "sync that ran after QuestDB deleted replaced files. Afterwards never run "
                        "ducklake_expire_snapshots + ducklake_cleanup_old_files on this catalog")
    p.add_argument("--dry-run", action="store_true", help="print what would be added and removed, commit nothing")
    p.add_argument("--allow-empty", action="store_true",
                   help="sync even when QuestDB reports no registrable files (otherwise refused, "
                        "so a wrong table name cannot empty the DuckLake table)")
    p.add_argument("--sample-rows", type=int, default=3)
    args = p.parse_args()
    if args.store and args.bucket is not None:
        p.error("pass either --store or the S3 shorthand --bucket/--root, not both")
    if args.store and args.root is not None:
        p.error("--root is part of --store (its root= setting); use --prefix for another location")
    args.cold_store = None
    if args.store:
        args.cold_store = ColdStore.parse(args.store)
    elif args.bucket is not None:
        if args.root is None and args.prefix is None:
            p.error("with --bucket, pass --root (QuestDB source) or --prefix (listing)")
        args.cold_store = ColdStore("s3", {"bucket": args.bucket, "root": args.root or "",
                                           "region": args.region or ""})
    if args.cold_store is not None and args.prefix is not None:
        args.cold_store = args.cold_store.with_root(args.prefix)
    syncing = args.table is not None or args.all_tables or args.prefix is not None
    if args.reconcile and not syncing:
        if not args.questdb:
            p.error("--reconcile needs --questdb (or QDB_CLIENT_CONF)")
        return args
    if args.cold_store is None:
        p.error("to sync, pass --store (or $QDB_COLD_STORE), or the S3 shorthand --bucket and --root")
    if args.prefix is not None:
        if args.all_tables or args.reconcile:
            p.error("--all-tables and --reconcile need the QuestDB source (--root)")
        if not args.table:
            args.table = table_name_from_prefix(args.prefix)
    else:
        if not args.table and not args.all_tables:
            p.error("with the QuestDB source, pass --table or --all-tables")
        if not args.questdb:
            p.error("the QuestDB source needs --questdb (or QDB_CLIENT_CONF)")
    if args.all_tables and args.rebuild:
        p.error("--rebuild works on one --table at a time")
    return args


def table_comment(con, table):
    r = con.execute("SELECT comment FROM duckdb_tables() WHERE database_name = 'lake' AND table_name = ?;",
                    [table]).fetchone()
    return r[0] if r else None


def tag_table(con, table, table_dir, dry_run):
    """Record the QuestDB directory on the DuckLake table (a comment), so --reconcile can follow it."""
    if not table_dir or dry_run or not table_exists(con, table):
        return
    wanted = TAG + table_dir
    if table_comment(con, table) != wanted:
        con.execute(f"COMMENT ON TABLE lake.\"{table}\" IS '{wanted}';")


def reconcile(con, args):
    """Follow QuestDB renames and drops for the DuckLake tables this tool manages.

    A table is matched to QuestDB by the directory in its comment, which RENAME TABLE keeps.
    Renamed in QuestDB: the DuckLake table is renamed too (metadata only). Gone from QuestDB:
    dropped with --drop-missing, otherwise only reported. Returns the number of problems.
    """
    dirs = fetch_table_dirs(args.questdb)
    managed = [(name, comment[len(TAG):]) for name, comment in con.execute(
        "SELECT table_name, comment FROM duckdb_tables() WHERE database_name = 'lake' ORDER BY 1;").fetchall()
        if comment and comment.startswith(TAG)]
    print(f"reconcile: {len(managed)} managed DuckLake tables, {len(dirs)} QuestDB tables")
    problems = 0
    for name, table_dir in managed:
        if table_dir in dirs:
            new = dirs[table_dir]
            if new == name:
                continue
            if table_exists(con, new):
                print(f"  ! lake.{name}: QuestDB renamed it to {new}, but lake.{new} already exists; not renamed")
                problems += 1
                continue
            print(f"  ~ lake.{name} -> lake.{new}  (QuestDB RENAME TABLE)")
            if not args.dry_run:
                con.execute(f'ALTER TABLE lake."{name}" RENAME TO "{new}";')
        elif not dirs:
            print(f"  ! lake.{name}: QuestDB listed no tables at all; refusing to treat it as dropped")
            problems += 1
        elif args.drop_missing:
            # The dropped table's files become eligible for ducklake_cleanup_old_files: never run it
            # on this catalog (see protect_source_files).
            print(f"  - lake.{name}: QuestDB table ({table_dir}) no longer exists; dropping")
            if not args.dry_run:
                con.execute(f'DROP TABLE lake."{name}";')
        else:
            print(f"  ? lake.{name}: QuestDB table ({table_dir}) no longer exists; "
                  "pass --drop-missing to drop the DuckLake table")
    if args.dry_run:
        print("--dry-run: nothing changed")
    return problems


def refuse_field_ids(con, paths):
    """Stop if a file to register embeds Parquet field IDs (DuckLake refuses them)."""
    for p in paths:
        n = con.execute("SELECT count(*) FROM parquet_schema(?) WHERE field_id IS NOT NULL;", [p]).fetchone()[0]
        if n:
            raise SystemExit(
                f"{p} embeds Parquet field IDs, which DuckLake cannot register in place. QuestDB open source "
                "writes them into its Parquet (FORMAT PARQUET tables, CONVERT PARTITION TO PARQUET, REST "
                "exports). Copy the partitions with ../copy_without_field_ids.py instead.")


def sql_str(value):
    return "'" + str(value).replace("'", "''") + "'"


def endpoint_options(endpoint):
    """DuckDB ENDPOINT / USE_SSL / URL_STYLE options for an S3-compatible endpoint URL or host."""
    url = urlparse(endpoint if "://" in endpoint else f"https://{endpoint}")
    return (f", ENDPOINT {sql_str(url.netloc)}, URL_STYLE 'path', "
            f"USE_SSL {'true' if url.scheme == 'https' else 'false'}")


def create_secrets(con, store):
    """The only backend-specific boundary: a DuckDB secret for the cold storage backend.

    Give these credentials read-only access to QuestDB's cold storage.

    - s3: DuckDB's credential_chain (env vars, e.g. from duck_with_aws_credentials.sh,
      shared config, instance role), with the store's region and endpoint.
    - azblob: AZURE_STORAGE_SAS_TOKEN (a read-only SAS, recommended), else
      AZURE_STORAGE_KEY, else Microsoft Entra ID through DuckDB's credential_chain
      (`az login`, managed identity, environment). QuestDB's endpoint is used when it
      is not the account's public one (a private endpoint, or an emulator such as Azurite).
    - gcs: DuckDB reads Google Cloud Storage through its S3-compatible API, with an HMAC
      key: GCS_HMAC_KEY_ID and GCS_HMAC_SECRET. STORAGE_EMULATOR_HOST points at an
      emulator such as fake-gcs-server, which takes no credentials.
    - fs: none; every machine reading the catalog mounts the store at the same path.
    """
    if store.service == "s3":
        if "AWS_ACCESS_KEY_ID" not in os.environ:
            raise SystemExit(
                "No AWS credentials in the environment. Run the wrapper first, e.g.\n"
                "    source duck_with_aws_credentials.sh\n"
                "(SSO login + aws configure export-credentials). See README.md."
            )
        con.execute("INSTALL aws; LOAD aws;")
        opts = f", REGION {sql_str(store.get('region'))}" if store.get("region") else ""
        if store.get("endpoint"):
            opts += endpoint_options(store.get("endpoint"))
        con.execute(f"CREATE SECRET cold (TYPE s3, PROVIDER credential_chain{opts});")
    elif store.service == "azblob":
        con.execute("INSTALL azure; LOAD azure;")
        account = store.params["account_name"]
        blob = store.azure_custom_endpoint() or f"https://{store.azure_account_host('blob')}"
        sas = os.environ.get("AZURE_STORAGE_SAS_TOKEN", "").lstrip("?")
        key = os.environ.get("AZURE_STORAGE_KEY")
        if sas:
            cs = f"BlobEndpoint={blob};SharedAccessSignature={sas}"
        elif key:
            cs = (f"DefaultEndpointsProtocol={urlparse(blob).scheme};AccountName={account};"
                  f"AccountKey={key};BlobEndpoint={blob}")
        else:
            cs = None
        if cs:
            con.execute(f"CREATE SECRET cold (TYPE azure, CONNECTION_STRING {sql_str(cs)});")
        else:
            con.execute(f"CREATE SECRET cold (TYPE azure, PROVIDER credential_chain, "
                        f"ACCOUNT_NAME {sql_str(account)});")
    elif store.service == "gcs":
        emulator = os.environ.get("STORAGE_EMULATOR_HOST")
        endpoint = store.get("endpoint") or emulator
        key_id = os.environ.get("GCS_HMAC_KEY_ID") or ("emulator" if emulator else None)
        secret = os.environ.get("GCS_HMAC_SECRET") or ("emulator" if emulator else None)
        if not key_id or not secret:
            raise SystemExit("DuckDB reads Google Cloud Storage with an HMAC key: set GCS_HMAC_KEY_ID and "
                             "GCS_HMAC_SECRET (a key of a service account with read-only access)")
        opts = endpoint_options(endpoint) if endpoint else ""
        con.execute(f"CREATE SECRET cold (TYPE gcs, KEY_ID {sql_str(key_id)}, SECRET {sql_str(secret)}{opts});")


def connect(args, store):
    con = duckdb.connect()
    con.execute("INSTALL httpfs; LOAD httpfs; INSTALL ducklake; LOAD ducklake;")
    if store is not None:
        if store.ignored_credentials:
            print(f"note: ignoring {', '.join(store.ignored_credentials)} in --store; this tool reads with "
                  "its own credentials (see create_secrets)")
        create_secrets(con, store)
    os.makedirs(args.data_path, exist_ok=True)
    con.execute(f"ATTACH 'ducklake:{args.catalog}' AS lake (DATA_PATH '{args.data_path}');")
    protect_source_files(con)
    return con


def protect_source_files(con):
    """Catalog options that keep DuckLake from rewriting, or keeping stale references to, QuestDB's Parquet.

    auto_compact=false: registering a file transfers its ownership to DuckLake, and
    compaction (merge_adjacent_files / rewrite_data_files, also fired by CHECKPOINT)
    would rewrite these files and delete the originals -- data QuestDB is still
    serving. It disables every rewrite path for all tables here.

    data_inlining_row_limit=0: the sync removes a replaced file with a DELETE that
    covers it whole. With inlining on, a small delete is stored as inlined row
    deletes and the file stays referenced, so scans fail once QuestDB deletes it.
    With inlining off, the file itself is ended.

    Set on every run so they survive --fresh (new catalog). Neither gates
    ducklake_expire_snapshots + ducklake_cleanup_old_files: those delete the files
    this sync removed (QuestDB-owned objects that QuestDB deletes itself after its
    grace period, or keeps pinned for a backup), so do not run them on this catalog.
    This script never does.

    The auto_compact option is only available in newer DuckLake builds. On an older extension
    it is unsupported; we warn rather than fail, because the real, version-independent guarantee
    is read-only S3 on the cold-storage bucket (GetObject/ListBucket, deny PutObject/DeleteObject)
    plus never running DuckLake maintenance / CHECKPOINT against this catalog.
    """
    try:
        con.execute("CALL lake.set_option('auto_compact', false);")
        print("protection: auto_compact=false (DuckLake will not rewrite/compact these files)")
    except duckdb.NotImplementedException:
        print("WARNING: this DuckLake version does not support auto_compact; compaction is NOT "
              "disabled in-catalog.\n"
              "         Do NOT run DuckLake maintenance or CHECKPOINT against this catalog, and\n"
              "         protect the source Parquet with read-only S3 creds on the cold-storage\n"
              "         bucket (GetObject/ListBucket, deny PutObject/DeleteObject).")
    con.execute("CALL lake.set_option('data_inlining_row_limit', 0);")


def derive_columns(con, one):
    """Return ([(name, duckdb_type), ...], ns_cols) for the Parquet file `one`.

    Types come from DuckDB's own inference (UUID, DOUBLE[][], VARCHAR, ...). The
    timestamp columns come back as microsecond TIMESTAMP WITH TIME ZONE: DuckDB
    has no nanosecond-with-timezone type, and QuestDB writes isAdjustedToUTC=1,
    so this is the only type add_data_files can map the files onto. ns_cols flags
    which of those are really nanosecond in the Parquet, so we can warn that the
    DuckLake view drops sub-microsecond detail (Iceberg v3 keeps it).
    """
    ns_cols = {
        name
        for name, _type, logical in con.execute("SELECT name, type, logical_type FROM parquet_schema(?);", [one]).fetchall()
        if logical and "NANOS=NanoSeconds()" in logical
    }
    cols = [
        (name, dtype)
        for name, dtype, *_ in con.execute(
            "DESCRIBE SELECT * FROM read_parquet(?, hive_partitioning=false);", [one]
        ).fetchall()
    ]
    return cols, ns_cols


def table_exists(con, table):
    return con.execute(
        "SELECT count(*) FROM duckdb_tables() WHERE database_name = 'lake' AND table_name = ?;",
        [table],
    ).fetchone()[0] > 0


def registered_files(con, table):
    return {r[0] for r in con.execute(
        "SELECT data_file FROM ducklake_list_files('lake', ?);", [table]).fetchall()}


def create_table(con, table, one):
    """Declare the table from one Parquet file's schema."""
    cols, ns_cols = derive_columns(con, one)
    ddl_cols = ", ".join(f'"{n}" {t}' for n, t in cols)
    print("schema declared up front:")
    for n, t in cols:
        flag = ""
        if n in ns_cols:
            # DuckDB 2.0 infers TIMESTAMPTZ_NS and keeps the nanoseconds; DuckDB 1.5 had
            # no nanosecond-with-timezone type and inferred microsecond TIMESTAMPTZ.
            flag = ("   << ns in Parquet, kept as ns" if "_NS" in t.upper()
                    else "   << ns in Parquet -> stored as us here (Iceberg v3 keeps ns)")
        print(f"    {n}: {t}{flag}")
    con.execute(f'CREATE TABLE lake."{table}" ({ddl_cols});')


def missing_files(con, paths):
    """The paths that no longer exist in object storage.

    glob() is no existence test here: on an exact S3 key it returns the key whether or
    not the object exists. Reading the footer is, and only a not-found answer counts,
    so a permission or network error is raised instead of being reported as missing.
    """
    gone = []
    for p in paths:
        try:
            con.execute("SELECT num_rows FROM parquet_file_metadata(?);", [p]).fetchone()
        except duckdb.IOException as e:
            msg = str(e)
            if any(s in msg for s in ("404", "NoSuchKey", "No such file", "BlobNotFound", "does not exist",
                                      "No files found that match")):
                gone.append(p)
            else:
                raise
    return gone


def rebuild(con, table, wanted):
    """Drop the table and register the current files again, in one transaction.

    The recovery path for a catalog whose removed files QuestDB already deleted: DuckDB
    2.x cannot end a registered file that no longer exists. The dropped table's files
    are scheduled for deletion once snapshots expire, so never run
    ducklake_expire_snapshots + ducklake_cleanup_old_files on this catalog afterwards:
    it would delete QuestDB's live Parquet that the rebuilt table references.
    """
    files = sorted(wanted)
    con.execute("BEGIN TRANSACTION;")
    try:
        con.execute(f'DROP TABLE IF EXISTS lake."{table}";')
        create_table(con, table, files[0])
        for f in files:
            con.execute("CALL ducklake_add_data_files('lake', ?, ?);", [table, f])
        con.execute("COMMIT;")
    except Exception:
        con.execute("ROLLBACK;")
        raise
    print(f"--rebuild: re-registered {len(files)} files")


def sync(con, table, wanted, dry_run, gone=None):
    """Make the DuckLake table reference exactly the files in `wanted`, in one transaction.

    `gone` are registered files already known to be deleted (sync_one checks them);
    when None they are checked here.
    """
    exists = table_exists(con, table)
    registered = registered_files(con, table) if exists else set()
    to_add = sorted(set(wanted) - registered)
    to_remove = sorted(registered - set(wanted))
    print(f"DuckLake lake.{table}: {len(registered)} files registered, "
          f"{len(to_add)} to add, {len(to_remove)} to remove")
    for f in to_add:
        p = wanted[f]
        where = f"partition {p.timestamp:%Y-%m-%dT%H:%M}, " if p.timestamp else ""
        print(f"  + {f}  ({where}{p.state})")
    for f in to_remove:
        print(f"  - {f}")
    if dry_run:
        print("--dry-run: nothing committed")
        return
    if not to_add and not to_remove:
        print("nothing to do; table is up to date")
        return

    if gone is None:
        gone = missing_files(con, to_remove)
        if gone:
            print(f"{len(gone)} file(s) to remove no longer exist in object storage "
                  "(QuestDB garbage collected them before this sync ran):")
            for f in gone:
                print(f"  ! {f}")
    else:  # already reported by sync_one's stale-catalog warning
        gone = [f for f in gone if f in to_remove]

    con.execute("BEGIN TRANSACTION;")
    try:
        if not exists:
            create_table(con, table, to_add[0])
        for f in to_remove:
            # A delete covering a whole file ends that file. DuckDB 1.5 resolves it from
            # metadata alone; DuckDB 2.0 opens the object, so it fails once QuestDB has
            # deleted it (handled below).
            con.execute(f'DELETE FROM lake."{table}" WHERE filename = ?;', [f])
        for f in to_add:
            con.execute("CALL ducklake_add_data_files('lake', ?, ?);", [table, f])
        con.execute("COMMIT;")
    except duckdb.IOException as e:
        con.execute("ROLLBACK;")
        if not gone:
            raise
        raise SystemExit(
            f"DuckDB {duckdb.__version__} could not end a registered file that no longer exists ({e}), "
            "so this table cannot be synced in place; nothing was changed. Re-run with --rebuild to drop "
            "and re-register it, and sync more often than QuestDB's "
            "cold.storage.gc.partition.grace.period from now on.") from e
    except Exception:
        con.execute("ROLLBACK;")
        raise
    print(f"committed: added {len(to_add)}, removed {len(to_remove)}")


def sync_one(con, args, table, wanted, table_dir, partitions=None):
    """Sync one table. Returns the registered files QuestDB had already deleted (stale_files)."""
    print(f"\n===== {table} =====")
    stale = None
    if partitions:
        registered = registered_files(con, table) if table_exists(con, table) else set()
        stale = stale_files(registered - set(wanted), lambda f: not missing_files(con, [f]))
        if stale:
            print(stale_warning(stale))
    if args.rebuild and not args.dry_run:
        rebuild(con, table, wanted)
    else:
        sync(con, table, wanted, args.dry_run, gone=stale)
    tag_table(con, table, table_dir, args.dry_run)
    return stale or []


def exit_code(failures, stale):
    """1 if anything failed, else 3 if a stale catalog was found (synced, but queries were wrong), else 0."""
    if failures:
        return 1
    return STALE_EXIT_CODE if stale else 0


def main():
    args = parse_args()
    if args.fresh and not args.dry_run:
        for f in (args.catalog, args.catalog + ".wal"):
            if os.path.exists(f):
                os.remove(f)

    store = args.cold_store
    base = store.root_uri(azure_scheme="az") if store is not None else None
    if base and base.startswith("file://"):
        base = base[len("file://"):]  # DuckLake records local files as plain paths; match them
    if args.prefix is None and args.table is not None:
        partitions = fetch_cold_partitions(args.questdb, args.table)
        print(f"QuestDB table {args.table}: {summarize(partitions)}")
        wanted = current_files(partitions, base)
        if not wanted and not args.allow_empty:
            raise SystemExit("QuestDB reports no registrable cold partitions for this table; refusing "
                             "to sync (check --table, or pass --allow-empty to empty the DuckLake table).")
    con = connect(args, store)

    failures = 0
    if args.reconcile or args.all_tables:
        failures += reconcile(con, args)
        if not args.all_tables and args.table is None and args.prefix is None:
            raise SystemExit(1 if failures else 0)

    if args.all_tables:
        # Every QuestDB table with cold partitions. One table failing does not stop the others.
        stale_tables = []
        for table in sorted(set(fetch_table_dirs(args.questdb).values())):
            try:
                parts = fetch_cold_partitions(args.questdb, table)
                if not parts:
                    continue
                print(f"\nQuestDB table {table}: {summarize(parts)}")
                files = current_files(parts, base)
                if not files and not args.allow_empty:
                    print("no registrable files yet; skipped")
                    continue
                if sync_one(con, args, table, files, table_dir_of(parts), parts):
                    stale_tables.append(table)
            except (Exception, SystemExit) as e:  # noqa: BLE001 - report and carry on
                failures += 1
                print(f"FAILED {table}: {e}")
        if stale_tables:
            print(f"\nstale catalog found for: {', '.join(stale_tables)} (see the warnings above)")
        raise SystemExit(exit_code(failures, stale_tables))

    if args.prefix is not None:
        wanted = listed_files([f for (f,) in con.execute(
            f"SELECT file FROM glob({sql_str(base + '**/*.parquet')}) ORDER BY file;").fetchall()])
        print(f"{base}: {len(wanted)} parquet files")
        if not wanted and not args.allow_empty:
            raise SystemExit("No parquet files under the prefix; refusing to sync (check --prefix, or pass "
                             "--allow-empty to empty the DuckLake table).")
        registered = registered_files(con, args.table) if table_exists(con, args.table) else set()
        refuse_field_ids(con, sorted(set(wanted) - registered))
        table_dir, partitions = None, None
    else:
        table_dir = table_dir_of(partitions)
    stale = sync_one(con, args, args.table, wanted, table_dir, partitions)

    if table_exists(con, args.table):
        count = con.execute(f'SELECT count(*) FROM lake."{args.table}";').fetchone()[0]
        print(f"total rows: {count:,}")
        if args.sample_rows > 0:
            print(f"sample {args.sample_rows} rows through DuckLake:")
            df = con.execute(f'SELECT * FROM lake."{args.table}" LIMIT {args.sample_rows};').df()
            print(df.to_string(index=False))
    print("\ntables now in the DuckLake catalog:")
    for r in con.execute("SELECT table_name FROM duckdb_tables() WHERE database_name = 'lake' ORDER BY 1;").fetchall():
        print("  lake." + r[0])
    raise SystemExit(exit_code(failures, stale))


if __name__ == "__main__":
    main()
