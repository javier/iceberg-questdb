package io.questdb.iceberg;

import java.net.URI;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;

/**
 * Where QuestDB keeps cold storage: one of its object stores, as engines address it.
 *
 * <p>Built from QuestDB's own {@code cold.storage.object.store} string ({@code
 * service::key=value;key=value;}), so the tool supports exactly the backends QuestDB does: s3,
 * azblob (Azure Blob Storage), gcs (Google Cloud Storage) and fs (a filesystem, usually an NFS
 * mount). Every object is {@link #rootUri()} plus a {@code partition_path}. Credential settings in
 * the string are ignored: the tool reads with credentials of its own, ideally read-only, so copying
 * QuestDB's string never hands its write access to another program. Mirrors the Python {@code
 * questdb_cold.ColdStore}.
 */
final class ColdStore {

  static final List<String> SERVICES = List.of("s3", "azblob", "gcs", "fs");
  static final Set<String> CREDENTIAL_KEYS = Set.of("access_key_id", "secret_access_key",
      "session_token", "account_key", "sas_token", "credential", "credential_path", "token",
      "client_secret");
  static final String AZURE_DEFAULT_SUFFIX = "core.windows.net";

  final String service;
  final Map<String, String> params;

  ColdStore(String service, Map<String, String> params) {
    if (!SERVICES.contains(service)) {
      throw new IllegalArgumentException("unsupported object store '" + service
          + "'; QuestDB cold storage uses one of " + String.join(", ", SERVICES));
    }
    this.service = service;
    this.params = new LinkedHashMap<>(params);
    List<String> required = switch (service) {
      case "azblob" -> List.of("container", "account_name");
      case "fs" -> List.of("root");
      default -> List.of("bucket");
    };
    List<String> missing = new ArrayList<>();
    for (String k : required) {
      if (get(k) == null) {
        missing.add(k);
      }
    }
    if (!missing.isEmpty()) {
      throw new IllegalArgumentException(service + " object store string is missing "
          + String.join(", ", missing));
    }
    if (service.equals("fs") && !params.get("root").startsWith("/")) {
      throw new IllegalArgumentException("fs object store root must be an absolute path, got '"
          + params.get("root") + "'");
    }
  }

  /** Parse a QuestDB object store string; {@code ;;} is a literal {@code ;}. */
  static ColdStore parse(String conf) {
    String s = conf.strip();
    int sep = s.indexOf("::");
    if (sep <= 0) {
      throw new IllegalArgumentException("--store must look like QuestDB's cold.storage.object.store, "
          + "e.g. 's3::bucket=my-bucket;root=cold;region=eu-west-1;', got '" + conf + "'");
    }
    String rest = s.substring(sep + 2);
    Map<String, String> params = new LinkedHashMap<>();
    String key = null;
    StringBuilder buf = new StringBuilder();
    for (int i = 0; i < rest.length(); i++) {
      char c = rest.charAt(i);
      if (key == null && c == '=') {
        key = buf.toString().strip();
        buf.setLength(0);
      } else if (c == ';' && key != null && i + 1 < rest.length() && rest.charAt(i + 1) == ';') {
        buf.append(';');
        i++;
      } else if (c == ';') {
        if (key != null) {
          params.put(key, buf.toString());
        }
        key = null;
        buf.setLength(0);
      } else {
        buf.append(c);
      }
    }
    if (key != null) {
      params.put(key, buf.toString());
    }
    return new ColdStore(s.substring(0, sep).strip().toLowerCase(), params);
  }

  /** A value, or null when absent or empty. */
  String get(String key) {
    String v = params.get(key);
    return v == null || v.isEmpty() ? null : v;
  }

  /** The same store with another root (the --prefix source). */
  ColdStore withRoot(String root) {
    Map<String, String> p = new LinkedHashMap<>(params);
    p.put("root", root);
    return new ColdStore(service, p);
  }

  /** Credential settings present in the string, which the tool ignores. */
  Set<String> ignoredCredentials() {
    Set<String> out = new TreeSet<>(params.keySet());
    out.retainAll(CREDENTIAL_KEYS);
    return out;
  }

  /**
   * {@code <account>.<kind>.<suffix>}: the host engines use in abfss:// (dfs) and wasbs:// (blob)
   * URIs. The suffix comes from QuestDB's endpoint for Azure's own clouds; any other endpoint (an
   * emulator, a private link) keeps the public suffix, and engines are pointed at it by config.
   */
  String azureAccountHost(String kind) {
    String account = params.get("account_name");
    String endpoint = get("endpoint");
    String host = endpoint == null ? "" : String.valueOf(URI.create(endpoint).getHost());
    String prefix = account + ".blob.";
    String suffix = host.startsWith(prefix) ? host.substring(prefix.length()) : AZURE_DEFAULT_SUFFIX;
    return account + "." + kind + "." + suffix;
  }

  /** QuestDB's Azure endpoint when it is not the account's public one, else null. */
  String azureCustomEndpoint() {
    String endpoint = get("endpoint");
    if (endpoint == null) {
      return null;
    }
    String host = String.valueOf(URI.create(endpoint).getHost());
    return host.equals(azureAccountHost("blob")) ? null : endpoint.replaceAll("/+$", "");
  }

  /** URI of the cold storage root, with a trailing slash. */
  String rootUri() {
    String root = get("root") == null ? "" : get("root").replaceAll("^/+|/+$", "");
    if (service.equals("fs")) {
      return "file:///" + root + "/";
    }
    String base = switch (service) {
      case "s3" -> "s3://" + params.get("bucket") + "/";
      case "gcs" -> "gs://" + params.get("bucket") + "/";
      default -> "abfss://" + params.get("container") + "@" + azureAccountHost("dfs") + "/";
    };
    return root.isEmpty() ? base : base + root + "/";
  }

  @Override
  public String toString() {
    return rootUri();
  }
}
