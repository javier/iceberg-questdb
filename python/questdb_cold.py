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
from collections import namedtuple
from datetime import datetime

import questdb

ColdPartition = namedtuple("ColdPartition", ["timestamp", "state", "seq_txn", "path"])

# States whose object is durable and is the one QuestDB serves or will serve.
# `active` is QuestDB Enterprise 5.0+; `live` and `sealed` are the 4.x names.
REGISTERED_STATES = frozenset({"active", "live", "sealed"})
# Not registered: `pending` is not durable yet, and `deleting` means the partition
# has no live object any more (dropped or expired), so its registration goes.
SKIPPED_STATES = frozenset({"pending", "deleting"})


def sql_string_literal(value):
    """Quote a value as a SQL string literal.

    table_cold_partitions() only accepts a constant: a bind parameter is refused
    ("expected: STRING constant"), so the table name is inlined.
    """
    return "'" + value.replace("'", "''") + "'"


def fetch_cold_partitions(conf, table):
    """Rows of table_cold_partitions(table), queried over QWP."""
    sql = ("SELECT timestamp, state, seq_txn, partition_path "
           f"FROM table_cold_partitions({sql_string_literal(table)})")
    try:
        with questdb.connect(conf) as db:
            df = db.query(sql).to_pandas()
    except questdb.QuestDBError as e:
        raise SystemExit(f"QuestDB query failed for table {table!r}: {e}") from e
    rows = []
    for ts, state, seq_txn, path in df.itertuples(index=False, name=None):
        ts = ts.to_pydatetime() if hasattr(ts, "to_pydatetime") else ts
        if not isinstance(ts, datetime):
            raise ValueError(f"unexpected timestamp value {ts!r} for table {table}")
        rows.append(ColdPartition(ts, str(state), seq_txn, str(path)))
    return rows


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


def summarize(partitions):
    """Count of partitions per state, for logging."""
    counts = {}
    for p in partitions:
        counts[p.state] = counts.get(p.state, 0) + 1
    return ", ".join(f"{n} {s}" for s, n in sorted(counts.items())) or "no cold partitions"
