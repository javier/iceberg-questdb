package io.questdb.iceberg;

import java.io.File;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.URI;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.Stream;
import org.apache.iceberg.Files;
import org.apache.iceberg.io.FileInfo;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.io.OutputFile;
import org.apache.iceberg.io.PositionOutputStream;
import org.apache.iceberg.io.ResolvingFileIO;
import org.apache.iceberg.io.SeekableInputStream;

/**
 * The FileIO for every location the tool touches: QuestDB's cold storage and the warehouse.
 *
 * <p>{@link ResolvingFileIO} picks the implementation from the URI scheme: S3FileIO for s3://,
 * GCSFileIO for gs://, ADLSFileIO for abfss:// and wasbs://. Local paths ({@code file://}, as on an
 * NFS-mounted fs store, or a bare absolute path) would go to HadoopFileIO, whose Hadoop security
 * code fails on JDK 24+ ("getSubject is not supported"), so they are served here with Iceberg's own
 * local files instead, keeping each location string exactly as given.
 */
public class StoreFileIO extends ResolvingFileIO {

  public StoreFileIO() {
    setConf(new org.apache.hadoop.conf.Configuration());
  }

  static boolean isLocal(String location) {
    return location.startsWith("file:") || location.startsWith("/");
  }

  static File localFile(String location) {
    return location.startsWith("file:") ? new File(URI.create(location)) : new File(location);
  }

  @Override
  public InputFile newInputFile(String location) {
    return isLocal(location)
        ? new LocalInput(location, Files.localInput(localFile(location)))
        : super.newInputFile(location);
  }

  @Override
  public InputFile newInputFile(String location, long length) {
    return isLocal(location) ? newInputFile(location) : super.newInputFile(location, length);
  }

  @Override
  public OutputFile newOutputFile(String location) {
    if (!isLocal(location)) {
      return super.newOutputFile(location);
    }
    File file = localFile(location);
    File parent = file.getParentFile();
    if (parent != null && !parent.isDirectory() && !parent.mkdirs()) {
      throw new UncheckedIOException(new IOException("cannot create directory " + parent));
    }
    return new LocalOutput(location, Files.localOutput(file));
  }

  @Override
  public void deleteFile(String location) {
    if (!isLocal(location)) {
      super.deleteFile(location);
      return;
    }
    try {
      java.nio.file.Files.deleteIfExists(localFile(location).toPath());
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  @Override
  public Iterable<FileInfo> listPrefix(String prefix) {
    if (!isLocal(prefix)) {
      return super.listPrefix(prefix);
    }
    Path root = localFile(prefix).toPath();
    List<FileInfo> out = new ArrayList<>();
    if (!java.nio.file.Files.exists(root)) {
      return out;
    }
    try (Stream<Path> paths = java.nio.file.Files.walk(root)) {
      for (Path p : (Iterable<Path>) paths::iterator) {
        if (java.nio.file.Files.isRegularFile(p)) {
          File f = p.toFile();
          out.add(new FileInfo("file://" + f.getAbsolutePath(), f.length(), f.lastModified()));
        }
      }
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
    return out;
  }

  /** A local input file that reports the location it was opened with. */
  record LocalInput(String location, InputFile file) implements InputFile {
    @Override
    public long getLength() {
      return file.getLength();
    }

    @Override
    public SeekableInputStream newStream() {
      return file.newStream();
    }

    @Override
    public boolean exists() {
      return file.exists();
    }
  }

  /** A local output file that reports the location it was opened with. */
  record LocalOutput(String location, OutputFile file) implements OutputFile {
    @Override
    public PositionOutputStream create() {
      return file.create();
    }

    @Override
    public PositionOutputStream createOrOverwrite() {
      return file.createOrOverwrite();
    }

    @Override
    public InputFile toInputFile() {
      return new LocalInput(location, file.toInputFile());
    }
  }
}
