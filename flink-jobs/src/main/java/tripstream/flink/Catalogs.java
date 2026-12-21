package tripstream.flink;

import java.util.Map;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.flink.CatalogLoader;
import org.apache.iceberg.flink.TableLoader;

/** The shared Iceberg catalog: JDBC (Postgres) metadata, S3FileIO data on MinIO. */
public final class Catalogs {
  static final String NAME = "tripstream";
  static final String WAREHOUSE_BUCKET = "warehouse";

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

  static CatalogLoader loader(Map<String, String> props) {
    return CatalogLoader.custom(
        NAME,
        props,
        new org.apache.hadoop.conf.Configuration(false),
        "org.apache.iceberg.jdbc.JdbcCatalog");
  }

  static Catalog load(Map<String, String> props) {
    return loader(props).loadCatalog();
  }

  static TableLoader tableLoader(Map<String, String> props, TableIdentifier id) {
    return TableLoader.fromCatalog(loader(props), id);
  }
}
