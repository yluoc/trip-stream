package tripstream.flink;

import java.util.Map;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.flink.CatalogLoader;
import org.apache.iceberg.flink.TableLoader;
import tripstream.tables.Catalogs;

/** Flink loaders for the shared catalog ({@link Catalogs}). */
final class FlinkCatalogs {
  private FlinkCatalogs() {}

  static CatalogLoader loader(Map<String, String> props) {
    return CatalogLoader.custom(
        Catalogs.NAME, props, new org.apache.hadoop.conf.Configuration(false), Catalogs.IMPL);
  }

  static TableLoader tableLoader(Map<String, String> props, TableIdentifier id) {
    return TableLoader.fromCatalog(loader(props), id);
  }
}
