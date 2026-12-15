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
from urllib.parse import urlparse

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


# Settings of a QuestDB object store string that are credentials. The tools never use
# them: they read with credentials of their own (ideally read-only), so copying
# QuestDB's string, secrets and all, never hands its write access to another program.
CREDENTIAL_KEYS = frozenset({"access_key_id", "secret_access_key", "session_token", "account_key",
                             "sas_token", "credential", "credential_path", "token", "client_secret"})

AZURE_DEFAULT_SUFFIX = "core.windows.net"


def parse_object_store(conf):
    """Split a QuestDB object store string, `service::key=value;key=value;`, into (service, params).

    The same format as `cold.storage.object.store` in server.conf; `;;` is a literal `;`.
    """
    service, sep, rest = conf.strip().partition("::")
    if not sep or not service:
        raise SystemExit(f"--store must look like QuestDB's cold.storage.object.store, e.g. "
                         f"'s3::bucket=my-bucket;root=cold;region=eu-west-1;', got {conf!r}")
    params, key, buf, i = {}, None, [], 0
    while i < len(rest):
        c = rest[i]
        if key is None and c == "=":
            key, buf = "".join(buf).strip(), []
        elif c == ";" and rest[i + 1:i + 2] == ";" and key is not None:
            buf.append(";")
            i += 1
        elif c == ";":
            if key is not None:
                params[key] = "".join(buf)
            key, buf = None, []
        else:
            buf.append(c)
        i += 1
    if key is not None:
        params[key] = "".join(buf)
    return service.strip().lower(), params


class ColdStore:
    """Where QuestDB keeps cold storage: one of its object stores, as engines address it.

    Built from QuestDB's own `cold.storage.object.store` string, so the tools support
    exactly the backends QuestDB does: s3, azblob (Azure Blob Storage), gcs (Google
    Cloud Storage) and fs (a filesystem, usually an NFS mount). Every object is
    `root_uri() + partition_path`. Credential settings in the string are ignored.
    """

    SERVICES = ("s3", "azblob", "gcs", "fs")

    def __init__(self, service, params):
        if service not in self.SERVICES:
            raise SystemExit(f"unsupported object store {service!r}; QuestDB cold storage uses one of "
                             f"{', '.join(self.SERVICES)}")
        self.service = service
        self.params = dict(params)
        self.ignored_credentials = sorted(k for k in self.params if k in CREDENTIAL_KEYS)
        required = {"s3": ("bucket",), "gcs": ("bucket",), "azblob": ("container", "account_name"),
                    "fs": ("root",)}[service]
        missing = [k for k in required if not self.params.get(k)]
        if missing:
            raise SystemExit(f"{service} object store string is missing {', '.join(missing)}")
        if service == "fs" and not self.params["root"].startswith("/"):
            raise SystemExit(f"fs object store root must be an absolute path, got {self.params['root']!r}")

    @classmethod
    def parse(cls, conf):
        return cls(*parse_object_store(conf))

    def get(self, key):
        value = self.params.get(key)
        return value if value else None

    def with_root(self, root):
        """The same store with another root (the --prefix source)."""
        return ColdStore(self.service, {**self.params, "root": root})

    def azure_account_host(self, kind="dfs"):
        """`<account>.<kind>.<suffix>`: the host engines use in abfss:// (dfs) and wasbs:// (blob) URIs.

        The suffix comes from QuestDB's endpoint for Azure's own clouds
        (`https://acct.blob.core.windows.net` -> core.windows.net); any other endpoint
        (an emulator, a private link) keeps the public suffix, and engines are pointed
        at the endpoint by configuration.
        """
        account = self.params["account_name"]
        host = urlparse(self.get("endpoint") or "").hostname or ""
        prefix = f"{account}.blob."
        suffix = host[len(prefix):] if host.startswith(prefix) else AZURE_DEFAULT_SUFFIX
        return f"{account}.{kind}.{suffix}"

    def azure_custom_endpoint(self):
        """QuestDB's Azure endpoint when it is not the account's public one, else None."""
        endpoint = self.get("endpoint")
        if not endpoint:
            return None
        host = urlparse(endpoint).hostname or ""
        return None if host == self.azure_account_host("blob") else endpoint.rstrip("/")

    def root_uri(self, azure_scheme="abfss"):
        """URI of the cold storage root, with a trailing slash.

        Azure objects are `abfss://container@account.dfs.<suffix>/...` by default, the
        form Iceberg engines use. azure_scheme="az" gives DuckDB's Blob API form,
        `az://container/...` (the account comes from the DuckDB secret), which also works
        on storage accounts without a hierarchical namespace.
        """
        root = (self.get("root") or "").strip("/")
        if self.service == "fs":
            return f"file:///{root}/"
        if self.service == "s3":
            base = f"s3://{self.params['bucket']}/"
        elif self.service == "gcs":
            base = f"gs://{self.params['bucket']}/"
        elif azure_scheme == "az":
            base = f"az://{self.params['container']}/"
        else:
            base = f"abfss://{self.params['container']}@{self.azure_account_host()}/"
        return base + (f"{root}/" if root else "")

    def __str__(self):
        return self.root_uri()


def root_uri(bucket, root):
    """URI of an S3 cold storage root, with a trailing slash (the --bucket/--root shorthand).

    `root` is the `root=` of `cold.storage.object.store`, possibly empty.
    """
    return ColdStore("s3", {"bucket": bucket, "root": root or ""}).root_uri()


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


def stale_files(removed, exists):
    """Registered files that QuestDB had already deleted before this sync.

    `removed` are the files a sync takes out of the catalog; `exists(uri)` asks the
    object store. A removed file that no longer exists was garbage collected while
    the catalog still pointed at it: the sync ran less often than QuestDB's garbage
    collection grace period. The sync still converges; this only reports that
    queries ran against a stale catalog.

    The object store is asked, not table_cold_partitions(): that function returns one
    row per partition (its newest active base), so a partition's previous base drops
    out of it as soon as the partition moves, long before QuestDB deletes it. A file
    whose check fails (permissions, network) is not reported.
    """
    stale = []
    for f in sorted(removed):
        try:
            if not exists(f):
                stale.append(f)
        except Exception:  # noqa: BLE001 - unknown is not stale
            pass
    return stale


STALE_EXIT_CODE = 3  # 2 is taken: argparse (and the Java tool) exit 2 on usage errors


def stale_warning(stale):
    """The warning printed when a sync finds stale_files()."""
    shown = "".join(f"\n    {f}" for f in stale[:5]) + (f"\n    ... {len(stale) - 5} more" if len(stale) > 5 else "")
    return (f"WARNING: the catalog was stale: {len(stale)} registered file(s) had already been deleted by "
            f"QuestDB's garbage collection before this sync:{shown}\n"
            "  Until now, queries over those partitions read files that no longer exist (or still saw a "
            "dropped partition's rows until QuestDB deleted it). The sync has fixed the catalog. Run it more "
            "often than cold.storage.gc.partition.grace.period (30 minutes by default). "
            f"Exit code {STALE_EXIT_CODE} flags this.")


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
