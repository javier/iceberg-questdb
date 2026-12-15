package io.questdb.iceberg;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;

import org.apache.iceberg.AppendFiles;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.Metrics;
import org.apache.iceberg.MetricsConfig;
import org.apache.iceberg.OverwriteFiles;
import org.apache.iceberg.PartitionData;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.UpdateProperties;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.SupportsNamespaces;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.IcebergGenerics;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.jdbc.JdbcCatalog;
import org.apache.iceberg.mapping.MappingUtil;
import org.apache.iceberg.mapping.NameMappingParser;
import org.apache.iceberg.parquet.ParquetSchemaUtil;
import org.apache.iceberg.parquet.ParquetUtil;
import org.apache.iceberg.types.Conversions;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Types;
import org.apache.parquet.hadoop.ParquetFileReader;
import org.apache.parquet.schema.LogicalTypeAnnotation;
import org.apache.parquet.schema.LogicalTypeAnnotation.TimestampLogicalTypeAnnotation;
import org.apache.parquet.schema.LogicalTypeAnnotation.UUIDLogicalTypeAnnotation;
import org.apache.parquet.schema.MessageType;

import io.questdb.iceberg.ColdPartitions.ColdPartition;

/**
 * Zero-copy register QuestDB cold-storage Parquet as an Iceberg table, and keep it in sync (Java
 * edition).
 *
 * <p>Mirrors the Python {@code questdb_to_iceberg.py}: it registers existing S3 Parquet in place (no
 * rewrite) via Iceberg's core API, partitioned by hour(timestamp). The QuestDB table, bucket, cold
 * storage root, region and warehouse are required; nothing site-specific is hardcoded.
 *
 * <p>Which files to register comes from QuestDB, not from listing the bucket (see {@link
 * ColdPartitions}). QuestDB Enterprise cold storage gives every uploaded version of a partition a
 * key of its own, moves a partition to a new key when it is re-uploaded or its late rows are
 * compacted, and garbage collects the old key after {@code cold.storage.gc.partition.grace.period}
 * (30 minutes by default). Partitions uploaded before QuestDB Enterprise 5.0 keep their Hive-style
 * keys, and both layouts coexist in one table. Each run makes the Iceberg table match QuestDB in a
 * single snapshot: new files are added, files QuestDB no longer serves are removed, and a partition
 * that moved has its old file removed and its new file added in the same {@link OverwriteFiles}
 * commit. Removing a file only edits Iceberg metadata; nothing in the QuestDB bucket is ever written
 * or deleted. {@code --dry-run} prints the plan, {@code --rebuild} drops the Iceberg table first.
 *
 * <p>Run it more often than the garbage collection grace period: once QuestDB deletes an object
 * that Iceberg still references, queries over that partition fail until the next sync. Rows that
 * arrive after a partition went cold are in no object until QuestDB compacts them.
 *
 * <p>Unlike PyIceberg, the Java reference implementation can keep nanosecond timestamps and UUIDs as
 * native Iceberg types:
 * <ul>
 *   <li>{@code --timestamp-mode v3} (default v2): create a format-version-3 table and keep
 *       {@code timestamp_ns}; {@code v2} downcasts ns to microsecond {@code timestamptz} for broad
 *       engine compatibility.</li>
 *   <li>UUID columns (QuestDB writes fixed_len_byte_array(16) + UUID logical type) map straight to
 *       Iceberg {@code uuid} on both modes - no fixed[16] fallback.</li>
 * </ul>
 *
 * <p>Register the same data twice under different namespaces/modes (e.g. {@code questdb_v2} and
 * {@code questdb_v3}) to serve mixed-capability readers from one untouched copy of the data.
 */
public final class QuestDbToIceberg {

  private QuestDbToIceberg() {}

  enum TsMode { V2, V3 }

  private static final long MICROS_PER_HOUR = 3_600_000_000L;

  // ---- storage credentials: the only backend-specific boundary ----
  // S3: the AWS SDK default provider chain (env vars, shared config, SSO, instance/role); with
  // --profile we set the AWS profile system property so the chain (incl. SSO) uses it; run `aws sso
  // login --profile <p>` first. Swap this if you authenticate differently (e.g. build an explicit
  // AwsCredentialsProvider and pass it to S3FileIO via the `client.credentials-provider` property).
  static void applyProfile(String profile) {
    if (profile != null && !profile.isEmpty()) {
      System.setProperty("aws.profile", profile);
    }
  }

  /**
   * FileIO properties for QuestDB's cold storage, plus an S3 warehouse. Give these credentials
   * read-only access to the cold storage.
   *
   * <ul>
   *   <li>S3: the AWS default chain (see {@link #applyProfile}); the store's region and endpoint.
   *   <li>GCS: Application Default Credentials. The store's endpoint is honoured;
   *       STORAGE_EMULATOR_HOST (the Google client libraries' emulator variable) points at an
   *       emulator such as fake-gcs-server, without credentials.
   *   <li>Azure: AZURE_STORAGE_SAS_TOKEN (a read-only SAS, recommended), else AZURE_STORAGE_KEY,
   *       else Microsoft Entra ID through DefaultAzureCredential. QuestDB's endpoint is used when it
   *       is not the account's public one (a private endpoint, or an emulator such as Azurite).
   *   <li>fs: none; every machine running the tool or a reader mounts the store at the same path.
   * </ul>
   */
  static Map<String, String> storageProperties(Args a, ColdStore store) {
    Map<String, String> p = new HashMap<>();
    boolean s3Store = store != null && store.service.equals("s3");
    if (s3Store || a.warehouse.startsWith("s3://") || a.warehouse.startsWith("s3a://")) {
      String region = s3Store && store.get("region") != null ? store.get("region") : a.region;
      if (region == null) {
        Args.fail("S3 needs a region: region= in --store, or --region");
      }
      p.put("client.region", region);
      p.put("s3.region", region);
      if (s3Store && store.get("endpoint") != null) {
        p.put("s3.endpoint", store.get("endpoint"));
        p.put("s3.path-style-access", "true");
      }
    }
    if (store != null && store.service.equals("gcs")) {
      String emulator = System.getenv("STORAGE_EMULATOR_HOST");
      String endpoint = store.get("endpoint") != null ? store.get("endpoint") : emulator;
      if (endpoint != null) {
        p.put("gcs.service.host", endpoint.contains("://") ? endpoint : "http://" + endpoint);
      }
      if (emulator != null) {
        p.put("gcs.no-auth", "true");
      }
    }
    if (store != null && store.service.equals("azblob")) {
      String sas = System.getenv("AZURE_STORAGE_SAS_TOKEN");
      String key = System.getenv("AZURE_STORAGE_KEY");
      String endpoint = store.azureCustomEndpoint();
      for (String host : List.of(store.azureAccountHost("dfs"), store.azureAccountHost("blob"))) {
        if (endpoint != null) {
          p.put("adls.connection-string." + host, endpoint);
        }
        if (sas != null && !sas.isEmpty()) {
          p.put("adls.sas-token." + host, sas.replaceFirst("^\\?", ""));
        }
      }
      if ((sas == null || sas.isEmpty()) && key != null && !key.isEmpty()) {
        p.put("adls.auth.shared-key.account.name", store.params.get("account_name"));
        p.put("adls.auth.shared-key.account.key", key);
      }
    }
    return p;
  }

  // Table properties that tie an Iceberg table to its QuestDB table, so --reconcile can follow a
  // RENAME TABLE (QuestDB keeps the directory and the object keys) and spot a DROP TABLE. Both
  // registration tools (this one and the Python one) write them, and both reconcile every table
  // carrying them: renames and drops are catalog operations that do not depend on which tool syncs
  // the table. Only tables marked TAG_BY = REGISTERED_BY, with a TAG_DIR, are ever renamed or dropped.
  // TAG_SUFFIX is what the table's name adds to the QuestDB name (nothing here, `_v2` for the Python
  // tool), so a rename keeps each table's naming without rewriting its metadata.
  static final String TAG_DIR = "questdb.table-dir";
  static final String TAG_SUFFIX = "questdb.name-suffix";
  static final String TAG_BY = "questdb.registered-by";
  static final String REGISTERED_BY = "questdb";
  static final String NAME_SUFFIX = "";

  public static void main(String[] argv) throws Exception {
    Args a = Args.parse(argv);
    applyProfile(a.profile);
    ColdStore store = a.store;
    if (store != null && !store.ignoredCredentials().isEmpty()) {
      System.out.println("note: ignoring " + String.join(", ", store.ignoredCredentials())
          + " in --store; this tool reads with its own credentials (see storageProperties)");
    }
    Map<String, String> storage = storageProperties(a, store);

    // FileIO for footer reads, metrics and listing: per URI scheme, the same one the catalog uses
    StoreFileIO io = new StoreFileIO();
    io.initialize(storage);

    // catalog: local JDBC (SQLite) backend, metadata in the warehouse
    Map<String, String> catProps = new HashMap<>(storage);
    catProps.put(CatalogProperties.URI, jdbcUri(a.catalogDb));
    catProps.put(CatalogProperties.WAREHOUSE_LOCATION, a.warehouse);
    catProps.put(CatalogProperties.FILE_IO_IMPL, StoreFileIO.class.getName());
    JdbcCatalog catalog = new JdbcCatalog();
    catalog.initialize("iceberg", catProps);
    if (catalog instanceof SupportsNamespaces sn) {
      Namespace ns = Namespace.of(a.namespace);
      if (!sn.namespaceExists(ns)) {
        sn.createNamespace(ns);
      }
    }

    int failures = 0;
    if (a.reconcile || a.allTables) {
      failures += reconcile(a, catalog);
      if (!a.allTables && a.table == null && a.prefix == null) {
        System.exit(failures == 0 ? 0 : 1);
      }
    }

    if (a.allTables) {
      // Every QuestDB table with cold partitions. One table failing does not stop the others.
      List<String> staleTables = new ArrayList<>();
      for (String t : new TreeSet<>(ColdPartitions.fetchTableDirs(a.questdb).values())) {
        try {
          List<ColdPartition> partitions = ColdPartitions.fetch(a.questdb, t);
          if (partitions.isEmpty()) {
            continue;
          }
          System.out.println("\n===== QuestDB table " + t + ": " + ColdPartitions.summarize(partitions) + " =====");
          Map<String, ColdPartition> wanted = ColdPartitions.currentFiles(partitions, store.rootUri());
          if (wanted.isEmpty() && !a.allowEmpty) {
            System.out.println("no registrable files yet; skipped");
            continue;
          }
          SyncResult r = syncTable(a, catalog, io, t, wanted, ColdPartitions.tableDirOf(partitions), partitions);
          if (!r.stale().isEmpty()) {
            staleTables.add(t);
          }
        } catch (Exception e) {
          failures++;
          System.out.println("FAILED " + t + ": " + e.getMessage());
        }
      }
      if (!staleTables.isEmpty()) {
        System.out.println("\nstale catalog found for: " + String.join(", ", staleTables) + " (see the warnings above)");
      }
      System.exit(exitCode(failures, !staleTables.isEmpty()));
    }

    // a single table: QuestDB's current objects, or a listing of --prefix
    Map<String, ColdPartition> wanted;
    String tableDir = null;
    List<ColdPartition> partitions = null;
    if (a.prefix == null) {
      partitions = ColdPartitions.fetch(a.questdb, a.table);
      System.out.println("QuestDB table " + a.table + ": " + ColdPartitions.summarize(partitions));
      wanted = ColdPartitions.currentFiles(partitions, store.rootUri());
      tableDir = ColdPartitions.tableDirOf(partitions);
    } else {
      wanted = ColdPartitions.listedFiles(listParquet(io, store.rootUri()));
      System.out.println(store.rootUri() + ": " + wanted.size() + " parquet files");
    }
    if (wanted.isEmpty() && !a.allowEmpty) {
      System.err.println("No registrable files for this table; refusing to sync "
          + "(check --table / --prefix, or pass --allow-empty to empty the Iceberg table).");
      System.exit(1);
    }
    SyncResult result = syncTable(a, catalog, io, a.table, wanted, tableDir, partitions);
    if (result.table() != null && !a.dryRun) {
      printSummary(result.table(), a.sampleRows);
    }
    System.exit(exitCode(failures, !result.stale().isEmpty()));
  }

  /** 1 if anything failed, else STALE_EXIT_CODE if a stale catalog was found (synced, but queries were wrong), else 0. */
  static int exitCode(int failures, boolean stale) {
    if (failures > 0) {
      return 1;
    }
    return stale ? ColdPartitions.STALE_EXIT_CODE : 0;
  }

  /** A synced table (null if none exists) and the registered files QuestDB had already deleted. */
  record SyncResult(Table table, List<String> stale) {}

  /** Properties every sync keeps on the table: gc.enabled=false, plus the QuestDB tags. */
  static Map<String, String> managedProperties(String tableName, String tableDir) {
    // With gc.enabled=false, snapshot expiry refuses to run instead of deleting data files no
    // snapshot references any more. Every file this tool removes is still QuestDB's object (in its
    // garbage collection grace period, or pinned by a QuestDB backup), so Iceberg must never delete it.
    Map<String, String> props = new LinkedHashMap<>();
    props.put(TableProperties.GC_ENABLED, "false");
    if (tableDir != null) {
      props.put(TAG_DIR, tableDir);
      props.put(TAG_SUFFIX, NAME_SUFFIX);
      props.put(TAG_BY, REGISTERED_BY);
    }
    return props;
  }

  /**
   * Make one Iceberg table reference exactly {@code wanted}. {@code partitions} is null for the
   * --prefix source; otherwise it is used to spot registered files QuestDB had already deleted.
   */
  static SyncResult syncTable(Args a, JdbcCatalog catalog, FileIO io, String tableName,
      Map<String, ColdPartition> wanted, String tableDir, List<ColdPartition> partitions) throws IOException {
    TableIdentifier id = TableIdentifier.of(Namespace.of(a.namespace), tableName);
    if (a.rebuild && !a.dryRun && catalog.tableExists(id)) {
      System.out.println("--rebuild: dropping existing Iceberg table (data files left intact)");
      catalog.dropTable(id, false); // drop, not purge
    }

    // plan: diff QuestDB's current objects against the registered files
    Table table = catalog.tableExists(id) ? catalog.loadTable(id) : null;
    Map<String, DataFile> registered = registeredFiles(table);
    List<String> toAdd = new ArrayList<>(new TreeSet<>(wanted.keySet()));
    toAdd.removeAll(registered.keySet());
    List<String> toRemove = new ArrayList<>(new TreeSet<>(registered.keySet()));
    toRemove.removeAll(wanted.keySet());
    System.out.println("Iceberg " + id + ": " + registered.size() + " files registered, "
        + toAdd.size() + " to add, " + toRemove.size() + " to remove");
    for (String p : toAdd) {
      ColdPartition cp = wanted.get(p);
      String where = cp.timestampMicros() == Long.MIN_VALUE ? ""
          : "partition " + Instant.ofEpochSecond(0, cp.timestampMicros() * 1000L) + ", ";
      System.out.println("  + " + p + "  (" + where + cp.state() + ")");
    }
    for (String p : toRemove) {
      System.out.println("  - " + p);
    }
    List<String> stale = partitions == null ? List.of()
        : ColdPartitions.staleFiles(toRemove, p -> io.newInputFile(p).exists());
    if (!stale.isEmpty()) {
      System.out.println(ColdPartitions.staleWarning(stale));
    }
    if (a.dryRun) {
      System.out.println("--dry-run: nothing committed");
      return new SyncResult(table, stale);
    }

    Map<String, String> props = managedProperties(tableName, tableDir);
    if (table != null) {
      UpdateProperties update = table.updateProperties();
      List<String> changed = new ArrayList<>();
      props.forEach((k, v) -> {
        if (!v.equals(table.properties().get(k))) {
          update.set(k, v);
          changed.add(k);
        }
      });
      if (!changed.isEmpty()) {
        update.commit();
        System.out.println("set " + String.join(", ", changed));
      }
    }

    if (toAdd.isEmpty() && toRemove.isEmpty()) {
      System.out.println(table == null ? "nothing to register and no Iceberg table yet; nothing created"
          : "nothing to do; table is up to date");
      return new SyncResult(table, stale);
    }
    // QuestDB open source embeds 0-based Parquet field IDs; Iceberg reads such files by ID, which
    // would not match the table's IDs. Refuse rather than register columns that bind wrongly.
    for (String path : toAdd) {
      if (hasFieldIds(readParquetSchema(io, path))) {
        throw new IllegalStateException(path + " embeds Parquet field IDs, which Iceberg cannot register in "
            + "place. QuestDB open source writes them into its Parquet (FORMAT PARQUET tables, CONVERT "
            + "PARTITION TO PARQUET, REST exports). Copy the partitions with python/copy_without_field_ids.py "
            + "instead.");
      }
    }
    // build the Iceberg schema from one file (uuid logical -> uuid, ns -> timestamp_ns or us)
    String sample = toAdd.isEmpty() ? new TreeSet<>(wanted.keySet()).first() : toAdd.get(0);
    MessageType parquetSchema = readParquetSchema(io, sample);
    boolean sourceHasNs = hasNanoTimestamp(parquetSchema);
    refuseTypeMismatches(io, toAdd, table != null ? table.schema() : buildSchema(parquetSchema, a.mode),
        a.mode);

    Table target = table;
    if (target == null) {
      Schema schema = buildSchema(parquetSchema, a.mode);
      String formatVersion = (a.mode == TsMode.V2) ? "2" : "3";
      System.out.println("\n--- inferred iceberg schema (mode " + a.mode + ", format-version " + formatVersion + ") ---");
      System.out.println(schema);
      PartitionSpec spec = PartitionSpec.builderFor(schema).hour(a.tsCol).build();
      Map<String, String> tableProps = new HashMap<>(props);
      tableProps.put(TableProperties.FORMAT_VERSION, formatVersion);
      target = catalog.createTable(id, schema, spec, tableProps);
      // QuestDB files carry no Iceberg field IDs, so reads must fall back to a
      // name mapping. Build it from the COMMITTED schema (table.schema()), not the
      // pre-commit `schema`: createTable reassigns fresh field IDs, and the
      // renumbering hits nested list/map element IDs in particular. A mapping
      // built from the pre-commit schema would point those nested columns at
      // stale IDs, so they bind to nothing and read back as all-null (top-level
      // scalar IDs happen to survive, which is why only nested columns break).
      target.updateProperties()
          .set(TableProperties.DEFAULT_NAME_MAPPING,
              NameMappingParser.toJson(MappingUtil.create(target.schema())))
          .commit();
      System.out.println("created " + id);
    }

    Set<Integer> suppressBounds = nanoBoundsToSuppress(parquetSchema, target.schema(), sourceHasNs, target);
    List<DataFile> newFiles = new ArrayList<>();
    for (String path : toAdd) {
      newFiles.add(dataFile(target, io, path, wanted.get(path), a.tsCol, suppressBounds));
    }
    commit(target, newFiles, toRemove, registered);
    System.out.println("committed: added " + toAdd.size() + ", removed " + toRemove.size());
    target.refresh();
    return new SyncResult(target, stale);
  }

  /**
   * Stop before registering a file whose column types differ from the table's. Iceberg binds a file's
   * columns by name here and would accept, say, a Parquet LIST under a binary column, leaving a
   * partition no engine can read. QuestDB can write one table's partitions in different encodings:
   * array columns as its raw binary layout or as Parquet LIST, depending on the server version, its
   * cairo.partition.encoder.parquet.raw.array.encoding.enabled setting and the code path that
   * wrote each partition. Columns present on one side only are left to Iceberg.
   */
  static void refuseTypeMismatches(FileIO io, List<String> paths, Schema reference, TsMode mode)
      throws IOException {
    List<String> problems = new ArrayList<>();
    for (String path : paths) {
      Schema fileSchema = buildSchema(readParquetSchema(io, path), mode);
      for (Types.NestedField f : fileSchema.columns()) {
        Types.NestedField t = reference.findField(f.name());
        if (t != null && !typeSignature(t.type()).equals(typeSignature(f.type()))) {
          problems.add(path + ": column " + f.name() + " is " + typeSignature(f.type()) + ", the table has "
              + typeSignature(t.type()));
        }
      }
    }
    if (!problems.isEmpty()) {
      throw new IllegalStateException("files whose column types differ from the table; nothing was "
          + "committed:\n  " + String.join("\n  ", problems) + "\nQuestDB wrote these partitions in "
          + "different encodings (arrays as raw binary or as Parquet LIST); see the README on arrays.");
    }
  }

  /** A type's structure without field IDs, e.g. list<list<double>>. */
  static String typeSignature(org.apache.iceberg.types.Type type) {
    if (type.isPrimitiveType()) {
      return type.toString();
    }
    if (type.isListType()) {
      return "list<" + typeSignature(type.asListType().elementType()) + ">";
    }
    if (type.isMapType()) {
      return "map<" + typeSignature(type.asMapType().keyType()) + ", "
          + typeSignature(type.asMapType().valueType()) + ">";
    }
    List<String> fields = new ArrayList<>();
    for (Types.NestedField f : type.asStructType().fields()) {
      fields.add(f.name() + ": " + typeSignature(f.type()));
    }
    return "struct<" + String.join(", ", fields) + ">";
  }

  /**
   * Follow QuestDB renames and drops for every QuestDB-registered Iceberg table in the namespace. A
   * table is matched to QuestDB by its directory (TAG_DIR), which RENAME TABLE keeps, whichever tool
   * registered it. Renamed in QuestDB: the Iceberg table is renamed too (metadata only), keeping its own
   * naming ({@code t} -> {@code new} here, {@code t_v2} -> {@code new_v2} for a Python table). Gone from
   * QuestDB: dropped without purge with --drop-missing, otherwise only reported. Returns the number of
   * problems (conflicts, refusals).
   */
  static int reconcile(Args a, JdbcCatalog catalog) throws InterruptedException {
    Map<String, String> dirs = ColdPartitions.fetchTableDirs(a.questdb);
    Namespace ns = Namespace.of(a.namespace);
    int problems = 0;
    List<Table> managed = new ArrayList<>();
    List<TableIdentifier> managedIds = new ArrayList<>();
    for (TableIdentifier id : catalog.listTables(ns)) {
      Table t = catalog.loadTable(id);
      if (REGISTERED_BY.equals(t.properties().get(TAG_BY)) && t.properties().get(TAG_DIR) != null) {
        managed.add(t);
        managedIds.add(id);
      }
    }
    System.out.println("reconcile: " + managed.size() + " QuestDB-registered Iceberg tables in " + a.namespace
        + ", " + dirs.size() + " QuestDB tables");
    for (int i = 0; i < managed.size(); i++) {
      TableIdentifier id = managedIds.get(i);
      Map<String, String> p = managed.get(i).properties();
      String dir = p.get(TAG_DIR);
      String suffix = p.get(TAG_SUFFIX);
      if (dirs.containsKey(dir)) {
        if (suffix == null) {
          System.out.println("  ! " + id + ": has no " + TAG_SUFFIX + " property; sync it once so renames "
              + "can be followed");
          problems++;
          continue;
        }
        // expected name: QuestDB's current name plus the table's own suffix (a Python table is <name>_v2)
        String current = dirs.get(dir);
        TableIdentifier target = TableIdentifier.of(ns, current + suffix);
        if (target.equals(id)) {
          continue;
        }
        if (catalog.tableExists(target)) {
          System.out.println("  ! " + id + ": QuestDB table is now " + current + ", but " + target
              + " already exists; not renamed");
          problems++;
          continue;
        }
        System.out.println("  ~ " + id + " -> " + target + "  (QuestDB table " + dir + " is now " + current + ")");
        if (!a.dryRun) {
          catalog.renameTable(id, target); // catalog only: the table's metadata is not rewritten
        }
      } else if (dirs.isEmpty()) {
        System.out.println("  ! " + id + ": QuestDB listed no tables at all; refusing to treat it as dropped");
        problems++;
      } else if (a.dropMissing) {
        System.out.println("  - " + id + ": QuestDB table " + dir + " no longer exists; dropping (no purge)");
        if (!a.dryRun) {
          catalog.dropTable(id, false); // metadata only: the objects are QuestDB's
        }
      } else {
        System.out.println("  ? " + id + ": QuestDB table " + dir + " no longer exists; "
            + "pass --drop-missing to drop the Iceberg table");
      }
    }
    if (a.dryRun) {
      System.out.println("--dry-run: nothing changed");
    }
    return problems;
  }

  static void printSummary(Table table, int sampleRows) throws IOException {
    System.out.println("\n--- iceberg table ---");
    System.out.println("schema:\n" + table.schema());
    System.out.println("partition spec:\n" + table.spec());

    long totalRows = 0;
    int fileCount = 0;
    List<String> samplePaths = new ArrayList<>();
    try (CloseableIterable<FileScanTask> tasks = table.newScan().planFiles()) {
      for (FileScanTask t : tasks) {
        totalRows += t.file().recordCount();
        fileCount++;
        if (samplePaths.size() < 3) {
          samplePaths.add(t.file().location());
        }
      }
    }
    System.out.println("\nregistered files: " + fileCount);
    System.out.println("total rows (from footer stats, no scan): " + totalRows);
    System.out.println("sample registered file paths:");
    for (String p : samplePaths) {
      System.out.println("  " + p);
    }

    if (sampleRows > 0) {
      System.out.println("\n--- " + sampleRows + " sample rows ---");
      int n = 0;
      try (CloseableIterable<Record> rows = IcebergGenerics.read(table).build()) {
        for (Record r : rows) {
          System.out.println(r);
          if (++n >= sampleRows) {
            break;
          }
        }
      }
    }
  }

  // ----------------------------------------------------------------------------------------

  static String jdbcUri(String catalogDb) {
    return catalogDb.startsWith("jdbc:") ? catalogDb : "jdbc:sqlite:" + catalogDb;
  }

  /** Every data file the table currently references, by path. */
  static Map<String, DataFile> registeredFiles(Table table) throws IOException {
    Map<String, DataFile> out = new LinkedHashMap<>();
    if (table == null) {
      return out;
    }
    try (CloseableIterable<FileScanTask> tasks = table.newScan().planFiles()) {
      for (FileScanTask t : tasks) {
        out.put(t.file().location(), t.file());
      }
    }
    return out;
  }

  /**
   * Add and remove files in one snapshot. A pure addition is a fast append; anything that removes
   * a file is an {@link OverwriteFiles} that names the exact {@link DataFile}s, so a partition that
   * moved to a new object is swapped atomically and no data is ever rewritten.
   */
  static void commit(Table table, List<DataFile> add, List<String> remove, Map<String, DataFile> registered) {
    if (remove.isEmpty()) {
      AppendFiles append = table.newAppend();
      add.forEach(append::appendFile);
      append.commit();
      return;
    }
    OverwriteFiles overwrite = table.newOverwrite();
    for (String path : remove) {
      overwrite.deleteFile(registered.get(path));
    }
    add.forEach(overwrite::addFile);
    overwrite.commit();
  }

  /**
   * Build the Iceberg data file for one QuestDB object. The hour(timestamp) partition value comes
   * from QuestDB's partition start, not from the object key (new keys carry no date segments), and
   * is checked against the file's own timestamp bounds: a file spanning more than one hour (a table
   * partitioned by DAY or coarser) cannot be registered under an hour() spec and stops the run.
   */
  static DataFile dataFile(Table table, FileIO io, String path, ColdPartition partition, String tsCol,
      Set<Integer> suppressBounds) {
    PartitionSpec spec = table.spec();
    InputFile in = io.newInputFile(path);
    Metrics metrics = ParquetUtil.fileMetrics(in, MetricsConfig.forTable(table), MappingUtil.create(table.schema()));
    long hour = partition.timestampMicros() == Long.MIN_VALUE
        ? hourFromBounds(table.schema(), metrics, tsCol, path, suppressBounds)
        : Math.floorDiv(partition.timestampMicros(), MICROS_PER_HOUR);
    checkWithinHour(table.schema(), metrics, tsCol, hour, path, suppressBounds);
    if (!suppressBounds.isEmpty()) {
      metrics = withoutBounds(metrics, suppressBounds);
    }
    PartitionData partitionData = new PartitionData(spec.partitionType());
    partitionData.set(0, (int) hour);
    return DataFiles.builder(spec)
        .withPath(path)
        .withFormat(FileFormat.PARQUET)
        .withFileSizeInBytes(in.getLength())
        .withMetrics(metrics)
        .withPartition(partitionData)
        .build();
  }

  /**
   * The hour of a listed file, from the lower bound of its timestamp column (the --prefix source has
   * no QuestDB partition start). In v2 mode a nanosecond column is labelled microsecond, so its bound
   * is read as nanoseconds.
   */
  static long hourFromBounds(Schema schema, Metrics metrics, String tsCol, String path, Set<Integer> nanoAsMicros) {
    Types.NestedField f = schema.findField(tsCol);
    ByteBuffer lo = (f == null || metrics.lowerBounds() == null) ? null : metrics.lowerBounds().get(f.fieldId());
    if (lo == null) {
      throw new IllegalStateException(path + " has no min/max statistics for " + tsCol
          + ", so its hour partition cannot be derived");
    }
    boolean nanos = f.type().typeId() == Type.TypeID.TIMESTAMP_NANO || nanoAsMicros.contains(f.fieldId());
    return Math.floorDiv((Long) Conversions.fromByteBuffer(f.type(), lo), nanos ? MICROS_PER_HOUR * 1000L : MICROS_PER_HOUR);
  }

  /** True if any (nested) column carries an embedded Parquet field ID. */
  static boolean hasFieldIds(org.apache.parquet.schema.Type t) {
    if (t.getId() != null) {
      return true;
    }
    if (!t.isPrimitive()) {
      for (org.apache.parquet.schema.Type child : t.asGroupType().getFields()) {
        if (hasFieldIds(child)) {
          return true;
        }
      }
    }
    return false;
  }

  /** Every .parquet object under baseUri (the --prefix source), through the FileIO of its scheme. */
  static List<String> listParquet(StoreFileIO io, String baseUri) {
    List<String> out = new ArrayList<>();
    for (org.apache.iceberg.io.FileInfo f : io.listPrefix(baseUri)) {
      if (f.location().endsWith(".parquet")) {
        out.add(f.location());
      }
    }
    java.util.Collections.sort(out);
    return out;
  }

  /**
   * Fail if the file's timestamp bounds leave the partition's hour. Skipped when bounds are absent,
   * or unreliable: in v2 mode a nanosecond column is labelled microsecond, so its bounds (dropped
   * from the manifest anyway) would decode ~1000x too large.
   */
  static void checkWithinHour(Schema schema, Metrics metrics, String tsCol, long hour, String path,
      Set<Integer> unreliableBounds) {
    Types.NestedField f = schema.findField(tsCol);
    if (f == null || unreliableBounds.contains(f.fieldId())
        || metrics.lowerBounds() == null || metrics.upperBounds() == null) {
      return;
    }
    ByteBuffer lo = metrics.lowerBounds().get(f.fieldId());
    ByteBuffer hi = metrics.upperBounds().get(f.fieldId());
    if (lo == null || hi == null) {
      return;
    }
    long divisor = f.type().typeId() == Type.TypeID.TIMESTAMP_NANO ? MICROS_PER_HOUR * 1000L : MICROS_PER_HOUR;
    long loHour = Math.floorDiv((Long) Conversions.fromByteBuffer(f.type(), lo), divisor);
    long hiHour = Math.floorDiv((Long) Conversions.fromByteBuffer(f.type(), hi), divisor);
    if (loHour != hour || hiHour != hour) {
      throw new IllegalStateException(path + " spans hours " + loHour + ".." + hiHour + " but its QuestDB "
          + "partition starts in hour " + hour + "; only PARTITION BY HOUR tables fit the hour(" + tsCol
          + ") spec");
    }
  }

  /**
   * In v2 mode the ns timestamp column is labelled microsecond while the Parquet bytes stay
   * nanosecond, so footer min/max would be written ~1000x too large. Returns those field ids so
   * their bounds are dropped.
   */
  static Set<Integer> nanoBoundsToSuppress(MessageType parquetSchema, Schema schema, boolean sourceHasNs, Table table) {
    Set<Integer> suppress = new HashSet<>();
    boolean v2 = table.schema().columns().stream().noneMatch(c -> c.type().typeId() == Type.TypeID.TIMESTAMP_NANO);
    if (!sourceHasNs) {
      return suppress;
    }
    if (v2) {
      System.out.println("WARNING: source has nanosecond timestamps but v2 has no ns type. The column is "
          + "labelled microsecond over nanosecond bytes: row reads are engine-dependent and min/max bounds "
          + "are unreliable, so this tool drops the ns timestamp bounds. Prefer --timestamp-mode v3 for ns "
          + "sources; use v2 only for already-microsecond tables or v3-incapable readers.");
      for (org.apache.parquet.schema.Type pf : parquetSchema.getFields()) {
        LogicalTypeAnnotation lta = pf.getLogicalTypeAnnotation();
        if (lta instanceof TimestampLogicalTypeAnnotation ts
            && ts.getUnit() == LogicalTypeAnnotation.TimeUnit.NANOS) {
          Types.NestedField fld = schema.findField(pf.getName());
          if (fld != null) {
            suppress.add(fld.fieldId());
          }
        }
      }
    } else {
      System.out.println("note: source has nanosecond timestamps; v3 mode keeps them native as timestamp_ns "
          + "(lossless; readers must support Iceberg v3 nanosecond timestamps).");
    }
    return suppress;
  }

  static MessageType readParquetSchema(FileIO io, String path) throws IOException {
    InputFile in = io.newInputFile(path);
    try (ParquetFileReader reader = ParquetFileReader.open(parquetInputFile(in))) {
      return reader.getFooter().getFileMetaData().getSchema();
    }
  }

  /**
   * Build the Iceberg schema from the Parquet schema, honouring QuestDB's logical types that
   * {@code ParquetSchemaUtil.convert} flattens: UUID logical type -> Iceberg uuid, and nanosecond
   * timestamps -> timestamp_ns (v3) or microsecond timestamp (v2 downcast). Other columns keep the
   * standard conversion (incl. nested lists).
   */
  static Schema buildSchema(MessageType parquetSchema, TsMode mode) {
    Schema base = ParquetSchemaUtil.convert(parquetSchema);
    List<Types.NestedField> fields = new ArrayList<>();
    for (Types.NestedField f : base.columns()) {
      LogicalTypeAnnotation lta = parquetSchema.getType(f.name()).getLogicalTypeAnnotation();
      fields.add(Types.NestedField.of(f.fieldId(), f.isOptional(), f.name(), refine(f.type(), lta, mode), f.doc()));
    }
    return new Schema(fields);
  }

  private static Type refine(Type fallback, LogicalTypeAnnotation lta, TsMode mode) {
    if (lta instanceof UUIDLogicalTypeAnnotation) {
      return Types.UUIDType.get();
    }
    if (lta instanceof TimestampLogicalTypeAnnotation ts
        && ts.getUnit() == LogicalTypeAnnotation.TimeUnit.NANOS) {
      boolean utc = ts.isAdjustedToUTC();
      if (mode == TsMode.V3) {
        return utc ? Types.TimestampNanoType.withZone() : Types.TimestampNanoType.withoutZone();
      }
      return utc ? Types.TimestampType.withZone() : Types.TimestampType.withoutZone();
    }
    return fallback;
  }

  /** Adapt an Iceberg InputFile to a parquet-hadoop InputFile (Iceberg's ParquetIO is internal). */
  static org.apache.parquet.io.InputFile parquetInputFile(InputFile in) {
    return new org.apache.parquet.io.InputFile() {
      @Override
      public long getLength() {
        return in.getLength();
      }

      @Override
      public org.apache.parquet.io.SeekableInputStream newStream() {
        org.apache.iceberg.io.SeekableInputStream s = in.newStream();
        return new org.apache.parquet.io.DelegatingSeekableInputStream(s) {
          @Override
          public long getPos() throws IOException {
            return s.getPos();
          }

          @Override
          public void seek(long newPos) throws IOException {
            s.seek(newPos);
          }
        };
      }
    };
  }

  static boolean hasNanoTimestamp(MessageType parquetSchema) {
    for (org.apache.parquet.schema.Type f : parquetSchema.getFields()) {
      LogicalTypeAnnotation lta = f.getLogicalTypeAnnotation();
      if (lta instanceof TimestampLogicalTypeAnnotation ts
          && ts.getUnit() == LogicalTypeAnnotation.TimeUnit.NANOS) {
        return true;
      }
    }
    return false;
  }

  /** Copy of the metrics without lower/upper bounds for the given field ids (counts kept). */
  static Metrics withoutBounds(Metrics m, Set<Integer> ids) {
    Map<Integer, ByteBuffer> lower = m.lowerBounds() == null ? null : new HashMap<>(m.lowerBounds());
    Map<Integer, ByteBuffer> upper = m.upperBounds() == null ? null : new HashMap<>(m.upperBounds());
    if (lower != null) {
      ids.forEach(lower::remove);
    }
    if (upper != null) {
      ids.forEach(upper::remove);
    }
    return new Metrics(m.recordCount(), m.columnSizes(), m.valueCounts(),
        m.nullValueCounts(), m.nanValueCounts(), lower, upper);
  }

  // ----------------------------------------------------------------------------------------

  static final class Args {
    String questdb = System.getenv("QDB_CLIENT_CONF");
    String storeConf = System.getenv("QDB_COLD_STORE");
    ColdStore store;
    String table;
    String bucket;
    String root;
    String prefix;
    String region;
    String warehouse;
    String namespace = "questdb";
    String catalogDb = "iceberg_catalog.db";
    String tsCol = "timestamp";
    String profile = null;
    TsMode mode = TsMode.V2;
    int sampleRows = 5;
    boolean rebuild = false;
    boolean dryRun = false;
    boolean allowEmpty = false;
    boolean allTables = false;
    boolean reconcile = false;
    boolean dropMissing = false;

    static Args parse(String[] argv) {
      Args a = new Args();
      for (int i = 0; i < argv.length; i++) {
        String k = argv[i];
        switch (k) {
          case "--questdb" -> a.questdb = argv[++i];
          case "--store" -> a.storeConf = argv[++i];
          case "--table" -> a.table = argv[++i];
          case "--bucket" -> a.bucket = argv[++i];
          case "--root" -> a.root = argv[++i];
          case "--prefix" -> a.prefix = argv[++i];
          case "--region" -> a.region = argv[++i];
          case "--warehouse" -> a.warehouse = argv[++i];
          case "--namespace" -> a.namespace = argv[++i];
          case "--catalog-db" -> a.catalogDb = argv[++i];
          case "--ts-col" -> a.tsCol = argv[++i];
          case "--profile" -> a.profile = argv[++i];
          case "--timestamp-mode" -> a.mode = TsMode.valueOf(argv[++i].toUpperCase());
          case "--sample-rows" -> a.sampleRows = Integer.parseInt(argv[++i]);
          case "--rebuild" -> a.rebuild = true;
          case "--dry-run" -> a.dryRun = true;
          case "--allow-empty" -> a.allowEmpty = true;
          case "--all-tables" -> a.allTables = true;
          case "--reconcile" -> a.reconcile = true;
          case "--drop-missing" -> a.dropMissing = true;
          default -> {
            System.err.println("unknown argument: " + k);
            System.exit(2);
          }
        }
      }
      require(a.warehouse, "--warehouse");
      boolean hasStore = a.storeConf != null && !a.storeConf.isBlank();
      if (hasStore && a.bucket != null) {
        fail("pass either --store or the S3 shorthand --bucket/--root, not both");
      }
      if (hasStore && a.root != null) {
        fail("--root is part of --store (its root= setting); use --prefix for another location");
      }
      if (a.root != null && a.prefix != null) {
        fail("pass --root (QuestDB source) or --prefix (listing), not both");
      }
      try {
        if (hasStore) {
          a.store = ColdStore.parse(a.storeConf);
        } else if (a.bucket != null) {
          if (a.root == null && a.prefix == null) {
            fail("with --bucket, pass --root (QuestDB source) or --prefix (listing)");
          }
          Map<String, String> p = new LinkedHashMap<>();
          p.put("bucket", a.bucket);
          p.put("root", a.root == null ? "" : a.root);
          p.put("region", a.region == null ? "" : a.region);
          a.store = new ColdStore("s3", p);
        }
        if (a.store != null && a.prefix != null) {
          a.store = a.store.withRoot(a.prefix);
        }
      } catch (IllegalArgumentException e) {
        fail(e.getMessage());
      }
      boolean syncing = a.table != null || a.allTables || a.prefix != null;
      if (a.reconcile && !syncing) {
        require(a.questdb, "--questdb (or the QDB_CLIENT_CONF environment variable)");
        return a;
      }
      if (a.store == null) {
        fail("to sync, pass --store (or set QDB_COLD_STORE), or the S3 shorthand --bucket and --root");
      }
      if (a.allTables && a.table != null) {
        fail("pass --table or --all-tables, not both");
      }
      if (a.prefix != null) {
        if (a.allTables || a.reconcile) {
          fail("--all-tables and --reconcile need the QuestDB source (--root)");
        }
        if (a.table == null) {
          a.table = ColdPartitions.tableNameFromPrefix(a.prefix);
        }
      } else {
        require(a.questdb, "--questdb (or the QDB_CLIENT_CONF environment variable)");
        if (a.table == null && !a.allTables) {
          fail("with the QuestDB source, pass --table or --all-tables");
        }
      }
      if (a.allTables && a.rebuild) {
        fail("--rebuild works on one --table at a time");
      }
      return a;
    }

    static void fail(String message) {
      System.err.println(message);
      System.exit(2);
    }

    private static void require(String v, String name) {
      if (v == null) {
        System.err.println("missing required argument: " + name);
        System.exit(2);
      }
    }
  }
}
