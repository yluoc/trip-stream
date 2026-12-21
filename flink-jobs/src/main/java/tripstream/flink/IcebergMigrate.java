package tripstream.flink;

import java.net.URI;
import java.util.Map;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.BucketAlreadyOwnedByYouException;

/**
 * Creates the object-store buckets and the Iceberg namespace and tables. Safe to re-run. Run by
 * {@code make iceberg-migrate}; the streaming job never creates tables.
 */
public final class IcebergMigrate {
  /** Holds Flink checkpoints and savepoints. */
  static final String FLINK_BUCKET = "flink";

  private IcebergMigrate() {}

  public static void main(String[] args) {
    JobSettings s = JobSettings.fromArgs(args);
    run(s.catalog());
  }

  public static void run(Map<String, String> catalog) {
    createBuckets(catalog);
    Tables.ensure(Catalogs.load(catalog));
  }

  static void createBuckets(Map<String, String> p) {
    try (S3Client s3 =
        S3Client.builder()
            .endpointOverride(URI.create(p.get("s3.endpoint")))
            .forcePathStyle(true)
            .region(Region.of(p.get("client.region")))
            .credentialsProvider(
                StaticCredentialsProvider.create(
                    AwsBasicCredentials.create(
                        p.get("s3.access-key-id"), p.get("s3.secret-access-key"))))
            .build()) {
      for (String bucket : new String[] {Catalogs.WAREHOUSE_BUCKET, FLINK_BUCKET}) {
        try {
          s3.createBucket(b -> b.bucket(bucket));
        } catch (BucketAlreadyOwnedByYouException alreadyThere) {
          // Re-runs are expected.
        }
      }
    }
  }
}
