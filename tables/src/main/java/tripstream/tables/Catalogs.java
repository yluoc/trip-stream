package tripstream.tables;

import java.util.HashMap;
import java.util.Map;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.CatalogUtil;
import org.apache.iceberg.catalog.Catalog;

/** The shared Iceberg catalog: JDBC (Postgres) metadata, S3FileIO data on MinIO. */
public final class Catalogs {
  public static final String NAME = "tripstream";
  public static final String WAREHOUSE_BUCKET = "warehouse";
  public static final String IMPL = "org.apache.iceberg.jdbc.JdbcCatalog";

  private Catalogs() {}

  public static Map<String, String> properties(
      String jdbcUri,
      String jdbcUser,
      String jdbcPassword,
      String s3Endpoint,
      String accessKey,
      String secretKey) {
    return Map.ofEntries(
        Map.entry(CatalogProperties.URI, jdbcUri),
        Map.entry("jdbc.user", jdbcUser),
        Map.entry("jdbc.password", jdbcPassword),
        // V1 adds view support; Spark and Trino read the same catalog tables.
        Map.entry("jdbc.schema-version", "V1"),
        Map.entry(CatalogProperties.WAREHOUSE_LOCATION, "s3://" + WAREHOUSE_BUCKET + "/"),
        Map.entry(CatalogProperties.FILE_IO_IMPL, "org.apache.iceberg.aws.s3.S3FileIO"),
        Map.entry("s3.endpoint", s3Endpoint),
        Map.entry("s3.path-style-access", "true"),
        Map.entry("s3.access-key-id", accessKey),
        Map.entry("s3.secret-access-key", secretKey),
        Map.entry("client.region", "us-east-1"));
  }

  /**
   * Catalog properties from command-line options (jdbc-uri, jdbc-user, jdbc-password, s3-endpoint,
   * s3-access-key, s3-secret-key). Defaults are the compose service addresses, as seen from inside
   * the compose network.
   */
  public static Map<String, String> fromOptions(Map<String, String> o) {
    return properties(
        o.getOrDefault("jdbc-uri", "jdbc:postgresql://postgres:5432/iceberg_catalog"),
        o.getOrDefault("jdbc-user", "tripstream"),
        o.getOrDefault("jdbc-password", "tripstream"),
        o.getOrDefault("s3-endpoint", "http://minio:9000"),
        o.getOrDefault("s3-access-key", "minioadmin"),
        o.getOrDefault("s3-secret-key", "minioadmin"));
  }

  /** Parses {@code --key value} pairs. */
  public static Map<String, String> options(String[] args) {
    Map<String, String> o = new HashMap<>();
    for (int i = 0; i < args.length; i++) {
      if (!args[i].startsWith("--") || i + 1 == args.length) {
        throw new IllegalArgumentException("expected --key value pairs, got " + args[i]);
      }
      o.put(args[i].substring(2), args[++i]);
    }
    return o;
  }

  public static Catalog load(Map<String, String> props) {
    return CatalogUtil.loadCatalog(IMPL, NAME, props, null);
  }
}
