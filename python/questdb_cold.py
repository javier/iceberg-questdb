"""Ask QuestDB which Parquet object currently holds each cold storage partition.

QuestDB Enterprise cold storage does not keep a stable path per partition. From
QuestDB Enterprise 5.0 every uploaded version of a partition (a "base") lives under
a key of its own, `<table~id>/<partition ts>-<seqTxn>-<metadata version>/data.parquet`,
and a re-upload or a compaction of late rows moves the partition to a new key while
the old one is garbage collected after a grace period. Partitions uploaded by
earlier releases keep their Hive-style keys (`<table~id>/year=.../data.parquet`).
Listing the bucket would therefore also return objects that are not durable yet or
are about to be deleted.

The source of truth is `table_cold_partitions()`, queried here over QWP (the QuestDB
WebSocket protocol, `ws::`/`wss::` connect strings). It returns one row per
partition with its current object, relative to the cold storage root.
"""
import re
from collections import namedtuple
from datetime import datetime

ColdPartition = namedtuple("ColdPartition", ["timestamp", "state", "seq_txn", "path"])

# A QuestDB Enterprise 5.0+ cold storage base: `<table~id>/<partition ts>-<seqTxn>-<metadata version>/data.parquet`.
ENTERPRISE_BASE_KEY = re.compile(r"[^/]+~\d+/\d+-\d+-\d+/data\.parquet$")

# States whose object is durable and is the one QuestDB serves or will serve.
# `active` is QuestDB Enterprise 5.0+; `sealed` is the 4.x name for a partition
# that can no longer change.
REGISTERED_STATES = frozenset({"active", "sealed"})
# Not registered: `pending` is not durable yet, and `deleting` means the partition
# has no live object any more (dropped or expired), so its registration goes.
# `live` (4.x only) is uploaded but not sealed: 4.x re-uploads such a partition to
# the same key, which a sync cannot detect, so it is registered once sealed.
SKIPPED_STATES = frozenset({"pending", "deleting", "live"})


def sql_string_literal(value):
    """Quote a value as a SQL string literal.

    table_cold_partitions() only accepts a constant: a bind parameter is refused
    ("expected: STRING constant"), so the table name is inlined.
    """
    return "'" + value.replace("'", "''") + "'"


def fetch_cold_partitions(conf, table):
    """Rows of table_cold_partitions(table), queried over QWP."""
    import questdb  # only the QuestDB source needs the client (Python 3.10+)

    sql = ("SELECT timestamp, state, seq_txn, partition_path "
           f"FROM table_cold_partitions({sql_string_literal(table)})")
    try:
        with questdb.connect(conf) as db:
            df = db.query(sql).to_pandas()
    except questdb.QuestDBError as e:
        hint = ("\nIf the table was renamed or dropped in QuestDB, run with --reconcile to follow it."
                if "does not exist" in str(e) else "")
        raise SystemExit(f"QuestDB query failed for table {table!r}: {e}{hint}") from e
    rows = []
    for ts, state, seq_txn, path in df.itertuples(index=False, name=None):
        ts = ts.to_pydatetime() if hasattr(ts, "to_pydatetime") else ts
        if not isinstance(ts, datetime):
            raise ValueError(f"unexpected timestamp value {ts!r} for table {table}")
        rows.append(ColdPartition(ts, str(state), seq_txn, str(path)))
    return rows


def table_dir_of(partitions):
    """QuestDB's directory for the table (e.g. `fx_trades~701`), from its object keys.

    The directory survives RENAME TABLE, so it identifies the table across renames.
    None when the table has no cold partitions yet.
    """
    for p in partitions:
        return p.path.lstrip("/").split("/", 1)[0]
    return None


def fetch_table_dirs(conf):
    """Map every table directory QuestDB knows to the table's current name."""
    import questdb

    try:
        with questdb.connect(conf) as db:
            df = db.query("SELECT table_name, directoryName FROM tables()").to_pandas()
    except questdb.QuestDBError as e:
        raise SystemExit(f"QuestDB query failed listing tables: {e}") from e
    return {str(d): str(n) for n, d in df.itertuples(index=False, name=None)}


def root_uri(bucket, root):
    """URI of the cold storage root, with a trailing slash.

    `root` is the `root=` of `cold.storage.object.store`, possibly empty.
    """
    root = root.strip("/")
    return f"s3://{bucket}/{root}/" if root else f"s3://{bucket}/"


def current_files(partitions, base_uri):
    """Map each registrable object URI to its partition, failing on any unknown state.

    An unknown state (for example `unknown`, or a state added by a later release)
    stops the sync instead of guessing, since guessing wrong would register a file
    QuestDB may delete, or drop one it still serves.
    """
    unknown = sorted({p.state for p in partitions} - REGISTERED_STATES - SKIPPED_STATES)
    if unknown:
        raise SystemExit(f"table_cold_partitions() returned unrecognised state(s) {unknown}; "
                         "refusing to sync. Upgrade this tool for your QuestDB release.")
    files = {}
    for p in partitions:
        if p.state in REGISTERED_STATES:
            files[base_uri + p.path.lstrip("/")] = p
    return files


def listed_files(uris):
    """Map each listed Parquet URI to a placeholder partition, for the --prefix source.

    The --prefix source is for Parquet you lay out yourself, typically QuestDB open
    source partitions converted with `ALTER TABLE ... CONVERT PARTITION TO PARQUET`
    and copied one folder per partition. Every Parquet under the prefix is the table.
    It refuses QuestDB Enterprise 5.0+ cold storage keys: there a partition can have
    several objects at once, and only table_cold_partitions() says which one is current.
    """
    enterprise = [u for u in uris if ENTERPRISE_BASE_KEY.search(u)]
    if enterprise:
        raise SystemExit(
            f"{len(enterprise)} file(s) under the prefix use QuestDB Enterprise cold storage keys, e.g.\n"
            f"  {enterprise[0]}\n"
            "Listing cannot tell the current object of a partition from a replaced one. Use the QuestDB "
            "source instead (--root and --questdb / QDB_CLIENT_CONF).")
    return {u: ColdPartition(None, "listed", None, u) for u in uris}


def table_name_from_prefix(prefix):
    """Last path segment of a prefix, cut at '~<id>' (cold_storage/market_data~699 -> market_data)."""
    return prefix.rstrip("/").rsplit("/", 1)[-1].split("~", 1)[0]


def summarize(partitions):
    """Count of partitions per state, for logging."""
    counts = {}
    for p in partitions:
        counts[p.state] = counts.get(p.state, 0) + 1
    return ", ".join(f"{n} {s}" for s, n in sorted(counts.items())) or "no cold partitions"
