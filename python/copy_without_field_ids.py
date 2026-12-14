"""Copy QuestDB partitions to S3 as Parquet without embedded field IDs.

For QuestDB open source, which has no cold storage. QuestDB's own Parquet (tables
created with FORMAT PARQUET, partitions converted with CONVERT PARTITION TO
PARQUET, and REST exports) embeds 0-based Parquet field IDs, which Iceberg and
DuckLake refuse to register in place. This helper exports each closed partition
through QuestDB's REST Parquet export, rewrites it without the field IDs, and
uploads it to `s3://BUCKET/PREFIX/<partition name>/data-<content hash>.parquet`.
The registration tools can then pick it up with `--prefix PREFIX`.

This is a copy, not zero-copy. A partition whose content changed (late rows) gets
a new object and its previous one is deleted from the prefix, so the next sync
swaps them. The objects under PREFIX belong to this helper: do not point it at a
QuestDB Enterprise cold storage root.

    python copy_without_field_ids.py --questdb-url http://localhost:9000 \
        --table trades --bucket my-bucket --prefix exports/trades --region eu-west-1
"""
import argparse
import hashlib
import io
import json
import os
import urllib.parse
import urllib.request
import base64

import boto3
import pyarrow as pa
import pyarrow.parquet as pq


def http_get(base_url, path, params, user, password):
    url = f"{base_url.rstrip('/')}{path}?{urllib.parse.urlencode(params)}"
    req = urllib.request.Request(url)
    if user:
        token = base64.b64encode(f"{user}:{password or ''}".encode()).decode()
        req.add_header("Authorization", f"Basic {token}")
    with urllib.request.urlopen(req) as resp:
        return resp.read()


def query(base_url, sql, user, password):
    body = json.loads(http_get(base_url, "/exec", {"query": sql}, user, password))
    if "error" in body:
        raise SystemExit(f"QuestDB query failed: {body['error']}\n  {sql}")
    return body["dataset"]


def sql_literal(value):
    return "'" + value.replace("'", "''") + "'"


def strip_type(t):
    """The same Arrow type with field metadata (where Parquet field IDs live) removed, recursively."""
    if pa.types.is_list(t) or pa.types.is_large_list(t):
        f = t.value_field
        child = pa.field(f.name, strip_type(f.type), f.nullable)
        return pa.large_list(child) if pa.types.is_large_list(t) else pa.list_(child)
    if pa.types.is_fixed_size_list(t):
        f = t.value_field
        return pa.list_(pa.field(f.name, strip_type(f.type), f.nullable), t.list_size)
    if pa.types.is_struct(t):
        return pa.struct([pa.field(f.name, strip_type(f.type), f.nullable) for f in t])
    return t


def without_field_ids(table):
    schema = pa.schema([pa.field(f.name, strip_type(f.type), f.nullable) for f in table.schema],
                       metadata=table.schema.metadata)
    return table.cast(schema)


def parse_args():
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--questdb-url", required=True, help="QuestDB HTTP endpoint, e.g. http://localhost:9000")
    p.add_argument("--user", default=os.environ.get("QDB_HTTP_USER"), help="HTTP basic auth user (or $QDB_HTTP_USER)")
    p.add_argument("--password", default=os.environ.get("QDB_HTTP_PASSWORD"),
                   help="HTTP basic auth password (or $QDB_HTTP_PASSWORD)")
    p.add_argument("--table", required=True, help="QuestDB table name")
    p.add_argument("--bucket", required=True)
    p.add_argument("--prefix", required=True, help="S3 prefix owned by this helper, e.g. exports/trades")
    p.add_argument("--region", required=True)
    p.add_argument("--profile", default=None, help="AWS profile (default: the SDK default chain)")
    p.add_argument("--dry-run", action="store_true", help="print what would be uploaded and deleted")
    return p.parse_args()


def main():
    args = parse_args()
    lit = sql_literal(args.table)
    rows = query(args.questdb_url, f"SELECT designatedTimestamp FROM tables() WHERE table_name = {lit}",
                 args.user, args.password)
    if not rows or not rows[0][0]:
        raise SystemExit(f"table {args.table!r} not found, or it has no designated timestamp")
    ts_col = rows[0][0]
    # The active (last) partition still takes writes; copy only closed ones.
    partitions = [r[0] for r in query(
        args.questdb_url, f"SELECT name FROM table_partitions({lit}) WHERE NOT active ORDER BY name",
        args.user, args.password)]
    print(f"{args.table}: {len(partitions)} closed partitions")

    s3 = boto3.Session(profile_name=args.profile).client("s3", region_name=args.region)
    prefix = args.prefix.strip("/")
    for name in partitions:
        sql = (f'SELECT * FROM "{args.table.replace(chr(34), chr(34) * 2)}" '
               f"WHERE {ts_col} IN {sql_literal(name)}")
        raw = http_get(args.questdb_url, "/exp", {"query": sql, "fmt": "parquet"}, args.user, args.password)
        table = without_field_ids(pq.read_table(io.BytesIO(raw)))
        buf = io.BytesIO()
        pq.write_table(table, buf, compression="zstd")
        data = buf.getvalue()
        key = f"{prefix}/{name}/data-{hashlib.sha256(data).hexdigest()[:16]}.parquet"
        existing = [o["Key"] for o in s3.list_objects_v2(Bucket=args.bucket, Prefix=f"{prefix}/{name}/")
                    .get("Contents", [])]
        stale = [k for k in existing if k != key]
        if key in existing and not stale:
            print(f"  = {name}: unchanged ({table.num_rows} rows)")
            continue
        print(f"  + {name}: s3://{args.bucket}/{key} ({table.num_rows} rows)"
              + (f", replaces {len(stale)} object(s)" if stale else ""))
        if args.dry_run:
            continue
        if key not in existing:
            s3.put_object(Bucket=args.bucket, Key=key, Body=data)
        for k in stale:
            s3.delete_object(Bucket=args.bucket, Key=k)
    if args.dry_run:
        print("--dry-run: nothing uploaded or deleted")


if __name__ == "__main__":
    main()
