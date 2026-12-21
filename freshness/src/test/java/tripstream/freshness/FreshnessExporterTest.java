package tripstream.freshness;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.ByteBuffer;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.Map;
import java.util.Optional;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.Metrics;
import org.apache.iceberg.Table;
import org.apache.iceberg.inmemory.InMemoryCatalog;
import org.apache.iceberg.types.Conversions;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import tripstream.tables.Tables;

class FreshnessExporterTest {
  private Table table;

  @BeforeEach
  void createTable() {
    InMemoryCatalog catalog = new InMemoryCatalog();
    catalog.initialize("test", Map.of());
    Tables.ensure(catalog);
    table = catalog.loadTable(Tables.ZONE_METRICS_5M);
  }

  @Test
  void emptyTableHasNoNewestWindow() throws Exception {
    assertThat(FreshnessExporter.iceberg(table, Optional.empty())).isEmpty();
  }

  @Test
  void newestWindowEndIsTheLargestUpperBound() throws Exception {
    append("2025-01-15T10:00:00Z", "2025-01-15T10:30:00Z");
    append("2025-01-15T10:30:00Z", "2025-01-15T11:05:00Z");
    append("2025-01-15T09:00:00Z", "2025-01-15T09:35:00Z");

    assertThat(FreshnessExporter.iceberg(table, Optional.empty()))
        .contains(Instant.parse("2025-01-15T11:05:00Z"));
  }

  /** The hint prunes files whose windows all started over a day before it. */
  @Test
  void hintPrunesFilesOlderThanADay() throws Exception {
    // An old file whose window_end bound is wrongly late: visible only without pruning.
    append("2025-01-10T09:00:00Z", "2025-01-20T00:00:00Z");
    append("2025-01-15T10:30:00Z", "2025-01-15T11:05:00Z");

    assertThat(FreshnessExporter.iceberg(table, Optional.of(Instant.parse("2025-01-15T11:00:00Z"))))
        .contains(Instant.parse("2025-01-15T11:05:00Z"));
    assertThat(FreshnessExporter.iceberg(table, Optional.empty()))
        .contains(Instant.parse("2025-01-20T00:00:00Z"));
  }

  /** A data file whose windows span [from, to], described only by its column bounds. */
  private void append(String from, String to) {
    int start = table.schema().findField("window_start").fieldId();
    int end = table.schema().findField("window_end").fieldId();
    Instant f = Instant.parse(from);
    Instant t = Instant.parse(to);
    Metrics m =
        new Metrics(
            1L,
            null,
            null,
            null,
            null,
            Map.of(start, micros(f), end, micros(f.plus(5, ChronoUnit.MINUTES))),
            Map.of(start, micros(t.minus(5, ChronoUnit.MINUTES)), end, micros(t)));
    DataFile file =
        DataFiles.builder(table.spec())
            .withPath("/data/" + from + ".parquet")
            .withFileSizeInBytes(1)
            .withPartitionPath("window_start_day=" + from.substring(0, 10))
            .withMetrics(m)
            .build();
    table.newAppend().appendFile(file).commit();
  }

  private static ByteBuffer micros(Instant i) {
    return Conversions.toByteBuffer(
        Types.TimestampType.withZone(), ChronoUnit.MICROS.between(Instant.EPOCH, i));
  }
}
