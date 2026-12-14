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

  // ---- the only AWS-specific boundary: credentials come from the default SDK chain ----
  // Auth is resolved by the AWS SDK default provider chain (env vars, shared config, SSO,
  // instance/role). With --profile we set the AWS profile system property so the chain (incl.
  // SSO) uses it; run `aws sso login --profile <p>` first. Swap this if you authenticate
  // differently (e.g. build an explicit AwsCredentialsProvider and pass it to S3FileIO via the
  // `client.credentials-provider` property).
  static void applyProfile(String profile) {
    if (profile != null && !profile.isEmpty()) {
      System.setProperty("aws.profile", profile);
    }
  }

  public static void main(String[] argv) throws Exception {
    Args a = Args.parse(argv);
    applyProfile(a.profile);

    TableIdentifier id = TableIdentifier.of(Namespace.of(a.namespace), a.table);

    // 1) the files that make up the table: QuestDB's current objects, or a listing of --prefix
    Map<String, ColdPartition> wanted;
    if (a.root != null) {
      List<ColdPartition> partitions = ColdPartitions.fetch(a.questdb, a.table);
      System.out.println("QuestDB table " + a.table + ": " + ColdPartitions.summarize(partitions));
      wanted = ColdPartitions.currentFiles(partitions, ColdPartitions.rootUri(a.bucket, a.root));
    } else {
      wanted = ColdPartitions.listedFiles(listParquet(a.bucket, a.prefix, a.region));
      System.out.println("s3://" + a.bucket + "/" + a.prefix.replaceAll("^/+|/+$", "") + "/: "
          + wanted.size() + " parquet files");
    }
    if (wanted.isEmpty() && !a.allowEmpty) {
      System.err.println("No registrable files for this table; refusing to sync "
          + "(check --table / --prefix, or pass --allow-empty to empty the Iceberg table).");
      System.exit(1);
    }

    // FileIO for footer reads / metrics (S3FileIO honours the same AWS chain)
    Map<String, String> ioProps = new HashMap<>();
    ioProps.put("s3.region", a.region);
    org.apache.iceberg.aws.s3.S3FileIO io = new org.apache.iceberg.aws.s3.S3FileIO();
    io.initialize(ioProps);

    // 2) catalog: local JDBC (SQLite) backend, metadata in the warehouse
    Map<String, String> catProps = new HashMap<>();
    catProps.put(CatalogProperties.URI, jdbcUri(a.catalogDb));
    catProps.put(CatalogProperties.WAREHOUSE_LOCATION, a.warehouse);
    catProps.put(CatalogProperties.FILE_IO_IMPL, "org.apache.iceberg.aws.s3.S3FileIO");
    catProps.put("s3.region", a.region);
    JdbcCatalog catalog = new JdbcCatalog();
    catalog.initialize("iceberg", catProps);

    if (catalog instanceof SupportsNamespaces sn) {
      Namespace ns = Namespace.of(a.namespace);
      if (!sn.namespaceExists(ns)) {
        sn.createNamespace(ns);
      }
    }

    if (a.rebuild && !a.dryRun && catalog.tableExists(id)) {
      System.out.println("--rebuild: dropping existing Iceberg table (S3 data left intact)");
      catalog.dropTable(id, false); // drop, not purge
    }

    // 3) plan: diff QuestDB's current objects against the registered files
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
    if (a.dryRun) {
      System.out.println("--dry-run: nothing committed");
      return;
    }
    // With gc.enabled=false, snapshot expiry refuses to run instead of deleting data files no
    // snapshot references any more. Every file this tool removes is still QuestDB's object (in its
    // garbage collection grace period, or pinned by a QuestDB backup), so Iceberg must never delete it.
    if (table != null && !"false".equals(table.properties().get(TableProperties.GC_ENABLED))) {
      table.updateProperties().set(TableProperties.GC_ENABLED, "false").commit();
      System.out.println("set " + TableProperties.GC_ENABLED + "=false (protects QuestDB's files from snapshot expiry)");
    }

    if (toAdd.isEmpty() && toRemove.isEmpty()) {
      System.out.println("nothing to do; table is up to date");
    } else {
      // QuestDB open source embeds 0-based Parquet field IDs; Iceberg reads such files by ID, which
      // would not match the table's IDs. Refuse rather than register columns that bind wrongly.
      for (String path : toAdd) {
        if (hasFieldIds(readParquetSchema(io, path))) {
          System.err.println(path + " embeds Parquet field IDs, which Iceberg cannot register in place. QuestDB "
              + "open source writes them into its Parquet (FORMAT PARQUET tables, CONVERT PARTITION TO PARQUET, "
              + "REST exports). Copy the partitions with python/copy_without_field_ids.py instead.");
          System.exit(1);
        }
      }
      // 4) build the Iceberg schema from one file (uuid logical -> uuid, ns -> timestamp_ns or us)
      String sample = toAdd.isEmpty() ? new TreeSet<>(wanted.keySet()).first() : toAdd.get(0);
      MessageType parquetSchema = readParquetSchema(io, sample);
      boolean sourceHasNs = hasNanoTimestamp(parquetSchema);

      if (table == null) {
        Schema schema = buildSchema(parquetSchema, a.mode);
        String formatVersion = (a.mode == TsMode.V2) ? "2" : "3";
        System.out.println("\n--- inferred iceberg schema (mode " + a.mode + ", format-version " + formatVersion + ") ---");
        System.out.println(schema);
        PartitionSpec spec = PartitionSpec.builderFor(schema).hour(a.tsCol).build();
        Map<String, String> tableProps = new HashMap<>();
        tableProps.put(TableProperties.FORMAT_VERSION, formatVersion);
        tableProps.put(TableProperties.GC_ENABLED, "false");
        table = catalog.createTable(id, schema, spec, tableProps);
        // QuestDB files carry no Iceberg field IDs, so reads must fall back to a
        // name mapping. Build it from the COMMITTED schema (table.schema()), not the
        // pre-commit `schema`: createTable reassigns fresh field IDs, and the
        // renumbering hits nested list/map element IDs in particular. A mapping
        // built from the pre-commit schema would point those nested columns at
        // stale IDs, so they bind to nothing and read back as all-null (top-level
        // scalar IDs happen to survive, which is why only nested columns break).
        table.updateProperties()
            .set(TableProperties.DEFAULT_NAME_MAPPING,
                NameMappingParser.toJson(MappingUtil.create(table.schema())))
            .commit();
        System.out.println("created " + id);
      }

      Set<Integer> suppressBounds = nanoBoundsToSuppress(parquetSchema, table.schema(), sourceHasNs, table);
      List<DataFile> newFiles = new ArrayList<>();
      for (String path : toAdd) {
        newFiles.add(dataFile(table, io, path, wanted.get(path), a.tsCol, suppressBounds));
      }
      commit(table, newFiles, toRemove, registered);
      System.out.println("committed: added " + toAdd.size() + ", removed " + toRemove.size());
    }

    // 5) validation
    table.refresh();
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

    if (a.sampleRows > 0) {
      System.out.println("\n--- " + a.sampleRows + " sample rows ---");
      int n = 0;
      try (CloseableIterable<Record> rows = IcebergGenerics.read(table).build()) {
        for (Record r : rows) {
          System.out.println(r);
          if (++n >= a.sampleRows) {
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

  /** Every .parquet object under s3://bucket/prefix (the --prefix source). */
  static List<String> listParquet(String bucket, String prefix, String region) {
    List<String> out = new ArrayList<>();
    String p = prefix.replaceAll("^/+|/+$", "") + "/";
    try (software.amazon.awssdk.services.s3.S3Client s3 = software.amazon.awssdk.services.s3.S3Client.builder()
        .region(software.amazon.awssdk.regions.Region.of(region)).build()) {
      String token = null;
      do {
        var resp = s3.listObjectsV2(software.amazon.awssdk.services.s3.model.ListObjectsV2Request.builder()
            .bucket(bucket).prefix(p).continuationToken(token).build());
        for (var o : resp.contents()) {
          if (o.key().endsWith(".parquet")) {
            out.add("s3://" + bucket + "/" + o.key());
          }
        }
        token = Boolean.TRUE.equals(resp.isTruncated()) ? resp.nextContinuationToken() : null;
      } while (token != null);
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

    static Args parse(String[] argv) {
      Args a = new Args();
      for (int i = 0; i < argv.length; i++) {
        String k = argv[i];
        switch (k) {
          case "--questdb" -> a.questdb = argv[++i];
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
          default -> {
            System.err.println("unknown argument: " + k);
            System.exit(2);
          }
        }
      }
      require(a.bucket, "--bucket");
      require(a.region, "--region");
      if ((a.root == null) == (a.prefix == null)) {
        System.err.println("pass exactly one source: --root (QuestDB Enterprise cold storage, via "
            + "table_cold_partitions()) or --prefix (Parquet you copied yourself)");
        System.exit(2);
      }
      if (a.root != null) {
        require(a.questdb, "--questdb (or the QDB_CLIENT_CONF environment variable)");
        require(a.table, "--table");
      } else if (a.table == null) {
        a.table = ColdPartitions.tableNameFromPrefix(a.prefix);
      }
      require(a.warehouse, "--warehouse");
      return a;
    }

    private static void require(String v, String name) {
      if (v == null) {
        System.err.println("missing required argument: " + name);
        System.exit(2);
      }
    }
  }
}
