package tripstream.tables;

import static org.apache.iceberg.types.Types.NestedField.optional;
import static org.apache.iceberg.types.Types.NestedField.required;

import java.util.Map;
import java.util.Set;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.SortOrder;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.UpdateProperties;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.SupportsNamespaces;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Types;

/** Table definitions. Created only by {@link IcebergMigrate}, never by the job. */
public final class Tables {
  public static final Namespace NAMESPACE = Namespace.of("trips");
  public static final TableIdentifier EVENTS_RAW = TableIdentifier.of(NAMESPACE, "events_raw");
  public static final TableIdentifier EVENTS_LATE = TableIdentifier.of(NAMESPACE, "events_late");
  public static final TableIdentifier ZONE_METRICS_5M =
      TableIdentifier.of(NAMESPACE, "zone_metrics_5m");
  public static final TableIdentifier ZONE_METRICS_HOURLY =
      TableIdentifier.of(NAMESPACE, "zone_metrics_hourly");
  public static final TableIdentifier ZONE_METRICS_DAILY =
      TableIdentifier.of(NAMESPACE, "zone_metrics_daily");

  /** Columns shared by events_raw and events_late: the envelope plus every payload field. */
  public static final Schema EVENT_SCHEMA =
      new Schema(
          required(1, "event_id", Types.StringType.get()),
          required(2, "trip_id", Types.StringType.get()),
          required(3, "event_type", Types.StringType.get()),
          required(4, "event_time", Types.TimestampType.withZone()),
          required(5, "zone_id", Types.IntegerType.get()),
          optional(6, "request_time", Types.TimestampType.withZone()),
          optional(7, "pickup_zone_id", Types.IntegerType.get()),
          optional(8, "distance_m", Types.IntegerType.get()),
          optional(9, "duration_s", Types.IntegerType.get()),
          optional(10, "base_fare_cents", Types.LongType.get()),
          optional(11, "tolls_cents", Types.LongType.get()),
          optional(12, "congestion_surcharge_cents", Types.LongType.get()),
          optional(13, "cbd_congestion_fee_cents", Types.LongType.get()),
          optional(14, "airport_fee_cents", Types.LongType.get()),
          optional(15, "tips_cents", Types.LongType.get()),
          optional(16, "driver_pay_cents", Types.LongType.get()),
          // Schema version 2 of trip_event.avsc; added by make iceberg-migrate, null before it.
          optional(17, "shared_request", Types.BooleanType.get()));

  public static final Schema ZONE_METRICS_SCHEMA =
      new Schema(
          java.util.List.of(
              required(1, "zone_id", Types.IntegerType.get()),
              required(2, "window_start", Types.TimestampType.withZone()),
              required(3, "window_end", Types.TimestampType.withZone()),
              required(4, "requests", Types.LongType.get()),
              required(5, "pickups", Types.LongType.get()),
              optional(6, "wait_p50_s", Types.IntegerType.get()),
              optional(7, "wait_p90_s", Types.IntegerType.get()),
              required(8, "completions", Types.LongType.get()),
              optional(9, "demand_supply_proxy_ratio", Types.DoubleType.get()),
              required(10, "fare_sum_cents", Types.LongType.get()),
              optional(11, "mean_fare_cents", Types.LongType.get()),
              optional(12, "tips_sum_cents", Types.LongType.get())),
          Set.of(1, 2));

  /**
   * Rollups of the rebuilt 5-minute rows (spark-jobs). Additive metrics only: a coarser wait
   * percentile cannot be derived from finer ones, and nothing reads one yet.
   */
  public static final Schema ZONE_METRICS_HOURLY_SCHEMA =
      rollup("hour_start", Types.TimestampType.withZone());

  public static final Schema ZONE_METRICS_DAILY_SCHEMA = rollup("day", Types.DateType.get());

  private static Schema rollup(String period, Type periodType) {
    return new Schema(
        java.util.List.of(
            required(1, "zone_id", Types.IntegerType.get()),
            required(2, period, periodType),
            required(3, "requests", Types.LongType.get()),
            required(4, "pickups", Types.LongType.get()),
            required(5, "completions", Types.LongType.get()),
            optional(6, "demand_supply_proxy_ratio", Types.DoubleType.get()),
            required(7, "fare_sum_cents", Types.LongType.get()),
            optional(8, "mean_fare_cents", Types.LongType.get()),
            optional(9, "tips_sum_cents", Types.LongType.get())),
        Set.of(1, 2));
  }

  private Tables() {}

  /**
   * Creates the namespace and any missing table. On existing tables it converges table properties
   * and adds optional columns the code has and the table lacks. It never drops, renames or retypes
   * a column, and partition changes need their own migration.
   */
  public static void ensure(Catalog catalog) {
    if (catalog instanceof SupportsNamespaces ns && !ns.namespaceExists(NAMESPACE)) {
      ns.createNamespace(NAMESPACE);
    }
    Map<String, String> common =
        Map.of(
            TableProperties.FORMAT_VERSION, "2",
            TableProperties.PARQUET_COMPRESSION, "zstd",
            // The streaming writer holds one open row group per file in heap; 128 MB (the
            // default) per writer ran task managers out of heap while catching up a backlog.
            // Compaction rewrites with the read-optimized size.
            TableProperties.PARQUET_ROW_GROUP_SIZE_BYTES, String.valueOf(32 << 20));

    // Day one: partition by day of event time (queries are almost always time-bounded),
    // and sort by zone then time so compaction clusters the per-zone scans.
    PartitionSpec byEventDay = PartitionSpec.builderFor(EVENT_SCHEMA).day("event_time").build();
    SortOrder zoneThenTime =
        SortOrder.builderFor(EVENT_SCHEMA).asc("zone_id").asc("event_time").build();
    // Unclustered writes: with one day partition open at a time, hash distribution would
    // funnel the whole stream through a single writer subtask.
    Map<String, String> events = with(common, TableProperties.WRITE_DISTRIBUTION_MODE, "none");
    for (TableIdentifier id : new TableIdentifier[] {EVENTS_RAW, EVENTS_LATE}) {
      if (!catalog.tableExists(id)) {
        catalog
            .buildTable(id, EVENT_SCHEMA)
            .withPartitionSpec(byEventDay)
            .withSortOrder(zoneThenTime)
            .withProperties(events)
            .create();
      }
      converge(catalog.loadTable(id), events, EVENT_SCHEMA);
    }

    Map<String, String> metrics = with(common, TableProperties.UPSERT_ENABLED, "true");
    if (!catalog.tableExists(ZONE_METRICS_5M)) {
      catalog
          .buildTable(ZONE_METRICS_5M, ZONE_METRICS_SCHEMA)
          .withPartitionSpec(
              PartitionSpec.builderFor(ZONE_METRICS_SCHEMA).day("window_start").build())
          .withSortOrder(
              SortOrder.builderFor(ZONE_METRICS_SCHEMA).asc("window_start").asc("zone_id").build())
          .withProperties(metrics)
          .create();
    }
    converge(catalog.loadTable(ZONE_METRICS_5M), metrics, ZONE_METRICS_SCHEMA);

    // Rewritten a day at a time by spark-jobs, never streamed: plain copy-on-write tables.
    if (!catalog.tableExists(ZONE_METRICS_HOURLY)) {
      catalog
          .buildTable(ZONE_METRICS_HOURLY, ZONE_METRICS_HOURLY_SCHEMA)
          .withPartitionSpec(
              PartitionSpec.builderFor(ZONE_METRICS_HOURLY_SCHEMA).day("hour_start").build())
          .withProperties(common)
          .create();
    }
    converge(catalog.loadTable(ZONE_METRICS_HOURLY), common, ZONE_METRICS_HOURLY_SCHEMA);
    // About 265 rows a day: unpartitioned, so a year is a handful of files rather than 365.
    if (!catalog.tableExists(ZONE_METRICS_DAILY)) {
      catalog
          .buildTable(ZONE_METRICS_DAILY, ZONE_METRICS_DAILY_SCHEMA)
          .withProperties(common)
          .create();
    }
    converge(catalog.loadTable(ZONE_METRICS_DAILY), common, ZONE_METRICS_DAILY_SCHEMA);
  }

  private static Map<String, String> with(Map<String, String> base, String key, String value) {
    Map<String, String> m = new java.util.HashMap<>(base);
    m.put(key, value);
    return m;
  }

  private static void converge(Table table, Map<String, String> wanted, Schema schema) {
    org.apache.iceberg.UpdateSchema columns = table.updateSchema();
    boolean added = false;
    for (Types.NestedField f : schema.columns()) {
      if (table.schema().findField(f.name()) == null) {
        if (f.isRequired()) {
          throw new IllegalStateException(
              table.name() + " lacks required column " + f.name() + "; that needs a backfill");
        }
        columns.addColumn(f.name(), f.type(), f.doc());
        added = true;
      }
    }
    if (added) {
      columns.commit();
    }

    UpdateProperties update = table.updateProperties();
    boolean changed = false;
    for (Map.Entry<String, String> e : wanted.entrySet()) {
      if (!e.getValue().equals(table.properties().get(e.getKey()))) {
        update.set(e.getKey(), e.getValue());
        changed = true;
      }
    }
    if (changed) {
      update.commit();
    }
  }
}
