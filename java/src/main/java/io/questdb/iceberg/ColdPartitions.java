package io.questdb.iceberg;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;

import io.questdb.client.Query;
import io.questdb.client.QueryException;
import io.questdb.client.QuestDB;
import io.questdb.client.cutlass.qwp.client.QwpColumnBatch;
import io.questdb.client.cutlass.qwp.client.QwpColumnBatchHandler;
import io.questdb.client.cutlass.qwp.protocol.QwpConstants;

/**
 * Asks QuestDB which Parquet object currently holds each cold storage partition.
 *
 * <p>QuestDB Enterprise cold storage does not keep a stable path per partition. From QuestDB
 * Enterprise 5.0 every uploaded version of a partition (a "base") lives under a key of its own,
 * {@code <table~id>/<partition ts>-<seqTxn>-<metadata version>/data.parquet}, and a re-upload or a
 * compaction of late rows moves the partition to a new key while the old one is garbage collected
 * after a grace period. Partitions uploaded by earlier releases keep their Hive-style keys. Listing
 * the bucket would therefore also return objects that are not durable yet or are about to be
 * deleted.
 *
 * <p>The source of truth is {@code table_cold_partitions()}, queried here over QWP (the QuestDB
 * WebSocket protocol, {@code ws::}/{@code wss::} connect strings). It returns one row per partition
 * with its current object, relative to the cold storage root.
 */
final class ColdPartitions {

  private ColdPartitions() {}

  /**
   * One row of table_cold_partitions(): partition start in microseconds, state, object key. For the
   * --prefix source, timestampMicros is {@link Long#MIN_VALUE} (unknown) and state is "listed".
   */
  record ColdPartition(long timestampMicros, String state, long seqTxn, String path) {}

  /**
   * States whose object is durable and is the one QuestDB serves or will serve. {@code active} is
   * QuestDB Enterprise 5.0+; {@code sealed} is the 4.x name for a partition that can no longer change.
   */
  static final Set<String> REGISTERED_STATES = Set.of("active", "sealed");

  /**
   * Not registered: {@code pending} is not durable yet, and {@code deleting} means the partition
   * has no live object any more (dropped or expired), so its registration goes. {@code live} (4.x
   * only) is uploaded but not sealed: 4.x re-uploads such a partition to the same key, which a sync
   * cannot detect, so it is registered once sealed.
   */
  static final Set<String> SKIPPED_STATES = Set.of("pending", "deleting", "live");

  /**
   * table_cold_partitions() only accepts a constant: a bind parameter is refused ("expected: STRING
   * constant"), so the table name is inlined as a quoted literal.
   */
  static String sqlStringLiteral(String value) {
    return "'" + value.replace("'", "''") + "'";
  }

  /** Rows of table_cold_partitions(table), queried over QWP. */
  static List<ColdPartition> fetch(String conf, String table) throws InterruptedException {
    String sql = "SELECT timestamp, state, seq_txn, partition_path FROM table_cold_partitions("
        + sqlStringLiteral(table) + ")";
    List<ColdPartition> rows = new ArrayList<>();
    String[] error = new String[1];
    try (QuestDB db = QuestDB.connect(conf); Query q = db.borrowQuery()) {
      q.sql(sql).handler(new QwpColumnBatchHandler() {
        @Override
        public void onBatch(QwpColumnBatch batch) {
          byte tsType = batch.getColumnWireType(0);
          for (int row = 0; row < batch.getRowCount(); row++) {
            long ts = batch.getLongValue(0, row);
            if (tsType == QwpConstants.TYPE_TIMESTAMP_NANOS) {
              ts = Math.floorDiv(ts, 1000L);
            } else if (tsType != QwpConstants.TYPE_TIMESTAMP) {
              throw new IllegalStateException("unexpected wire type for timestamp: " + tsType);
            }
            rows.add(new ColdPartition(
                ts,
                batch.getString(1, row).toString(),
                batch.isNull(2, row) ? -1L : batch.getLongValue(2, row),
                batch.getString(3, row).toString()));
          }
        }

        @Override
        public void onEnd(long totalRows) {}

        @Override
        public void onError(byte status, String message) {
          error[0] = message;
        }
      }).submit().await();
    } catch (QueryException e) {
      String msg = error[0] != null ? error[0] : e.getMessage();
      String hint = msg != null && msg.contains("does not exist")
          ? " If the table was renamed or dropped in QuestDB, run with --reconcile to follow it." : "";
      throw new IllegalStateException("QuestDB query failed for table '" + table + "': " + msg + "." + hint, e);
    }
    return rows;
  }

  /** Map every table directory QuestDB knows to the table's current name. */
  static Map<String, String> fetchTableDirs(String conf) throws InterruptedException {
    Map<String, String> dirs = new LinkedHashMap<>();
    String[] error = new String[1];
    try (QuestDB db = QuestDB.connect(conf); Query q = db.borrowQuery()) {
      q.sql("SELECT table_name, directoryName FROM tables()").handler(new QwpColumnBatchHandler() {
        @Override
        public void onBatch(QwpColumnBatch batch) {
          for (int row = 0; row < batch.getRowCount(); row++) {
            dirs.put(batch.getString(1, row), batch.getString(0, row));
          }
        }

        @Override
        public void onEnd(long totalRows) {}

        @Override
        public void onError(byte status, String message) {
          error[0] = message;
        }
      }).submit().await();
    } catch (QueryException e) {
      throw new IllegalStateException("QuestDB query failed listing tables: "
          + (error[0] != null ? error[0] : e.getMessage()), e);
    }
    return dirs;
  }

  /**
   * QuestDB's directory for the table (e.g. {@code fx_trades~701}), from its object keys. The directory
   * survives RENAME TABLE, so it identifies the table across renames. Null when there are no partitions.
   */
  static String tableDirOf(List<ColdPartition> partitions) {
    for (ColdPartition p : partitions) {
      String path = p.path().replaceAll("^/+", "");
      int slash = path.indexOf('/');
      return slash < 0 ? path : path.substring(0, slash);
    }
    return null;
  }


  /**
   * Maps each registrable object URI to its partition, failing on any unknown state. An unknown
   * state stops the sync instead of guessing, since guessing wrong would register a file QuestDB
   * may delete, or drop one it still serves.
   */
  static Map<String, ColdPartition> currentFiles(List<ColdPartition> partitions, String baseUri) {
    Set<String> unknown = new TreeSet<>();
    for (ColdPartition p : partitions) {
      if (!REGISTERED_STATES.contains(p.state()) && !SKIPPED_STATES.contains(p.state())) {
        unknown.add(p.state());
      }
    }
    if (!unknown.isEmpty()) {
      throw new IllegalStateException("table_cold_partitions() returned unrecognised state(s) " + unknown
          + "; refusing to sync. Upgrade this tool for your QuestDB release.");
    }
    Map<String, ColdPartition> files = new LinkedHashMap<>();
    for (ColdPartition p : partitions) {
      if (REGISTERED_STATES.contains(p.state())) {
        files.put(baseUri + p.path().replaceAll("^/+", ""), p);
      }
    }
    return files;
  }

  /** Exit code of a sync that found a stale catalog. 2 is taken: argument errors exit 2. */
  static final int STALE_EXIT_CODE = 3;

  /**
   * Registered files that QuestDB had already deleted before this sync. {@code removed} are the files
   * a sync takes out of the catalog; {@code exists} asks the object store. A removed file that no
   * longer exists was garbage collected while the catalog still pointed at it: the sync ran less
   * often than QuestDB's garbage collection grace period.
   *
   * <p>The object store is asked, not table_cold_partitions(): that function returns one row per
   * partition (its newest active base), so a partition's previous base drops out of it as soon as
   * the partition moves, long before QuestDB deletes it. A file whose check fails is not reported.
   */
  static List<String> staleFiles(List<String> removed, java.util.function.Predicate<String> exists) {
    List<String> stale = new ArrayList<>();
    for (String f : new TreeSet<>(removed)) {
      try {
        if (!exists.test(f)) {
          stale.add(f);
        }
      } catch (RuntimeException e) {
        // unknown is not stale
      }
    }
    return stale;
  }

  /** The warning printed when a sync finds staleFiles(). */
  static String staleWarning(List<String> stale) {
    StringBuilder sb = new StringBuilder("WARNING: the catalog was stale: " + stale.size()
        + " registered file(s) had already been deleted by QuestDB's garbage collection before this sync:");
    for (int i = 0; i < Math.min(5, stale.size()); i++) {
      sb.append("\n    ").append(stale.get(i));
    }
    if (stale.size() > 5) {
      sb.append("\n    ... ").append(stale.size() - 5).append(" more");
    }
    return sb.append("\n  Until now, queries over those partitions read files that no longer exist (or still saw ")
        .append("a dropped partition's rows until QuestDB deleted it). The sync has fixed the catalog. Run it ")
        .append("more often than cold.storage.gc.partition.grace.period (30 minutes by default). Exit code ")
        .append(STALE_EXIT_CODE).append(" flags this.").toString();
  }

  /** A QuestDB Enterprise 5.0+ cold storage base key: {@code <table~id>/<partition ts>-<seqTxn>-<metadata version>/data.parquet}. */
  static final java.util.regex.Pattern ENTERPRISE_BASE_KEY =
      java.util.regex.Pattern.compile("[^/]+~\\d+/\\d+-\\d+-\\d+/data\\.parquet$");

  /**
   * The --prefix source: every listed Parquet file is the table, with no partition timestamp (the
   * hour comes from the file's own footer). Refuses QuestDB Enterprise 5.0+ cold storage keys: there
   * a partition can have several objects at once, and only table_cold_partitions() says which one is
   * current.
   */
  static Map<String, ColdPartition> listedFiles(List<String> uris) {
    for (String u : uris) {
      if (ENTERPRISE_BASE_KEY.matcher(u).find()) {
        throw new IllegalStateException("files under the prefix use QuestDB Enterprise cold storage keys, e.g. "
            + u + ". Listing cannot tell the current object of a partition from a replaced one. Use the QuestDB "
            + "source instead (--root and --questdb / QDB_CLIENT_CONF).");
      }
    }
    Map<String, ColdPartition> files = new LinkedHashMap<>();
    for (String u : uris) {
      files.put(u, new ColdPartition(Long.MIN_VALUE, "listed", -1L, u));
    }
    return files;
  }

  /** Last path segment of a prefix, cut at '~id' (cold_storage/market_data~699 -> market_data). */
  static String tableNameFromPrefix(String prefix) {
    String last = prefix.replaceAll("/+$", "");
    last = last.substring(last.lastIndexOf('/') + 1);
    int tilde = last.indexOf('~');
    return tilde >= 0 ? last.substring(0, tilde) : last;
  }

  /** Count of partitions per state, for logging. */
  static String summarize(List<ColdPartition> partitions) {
    Map<String, Integer> counts = new java.util.TreeMap<>();
    for (ColdPartition p : partitions) {
      counts.merge(p.state(), 1, Integer::sum);
    }
    if (counts.isEmpty()) {
      return "no cold partitions";
    }
    List<String> parts = new ArrayList<>();
    counts.forEach((s, n) -> parts.add(n + " " + s));
    return String.join(", ", parts);
  }
}
