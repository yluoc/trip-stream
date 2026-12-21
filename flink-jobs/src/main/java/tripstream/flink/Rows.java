package tripstream.flink;

import java.time.Instant;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.data.TimestampData;
import org.apache.flink.table.runtime.typeutils.InternalTypeInfo;
import org.apache.iceberg.Schema;
import org.apache.iceberg.flink.FlinkSchemaUtil;
import tripstream.events.TripCompleted;
import tripstream.events.TripEvent;
import tripstream.events.TripStarted;
import tripstream.tables.Tables;

/** Conversions to Iceberg rows, in the column order of {@link Tables}. */
public final class Rows {
  private Rows() {}

  static TypeInformation<RowData> typeOf(Schema schema) {
    return InternalTypeInfo.of(FlinkSchemaUtil.convert(schema));
  }

  public static String eventType(TripEvent e) {
    return e.getPayload().getClass().getSimpleName();
  }

  public static RowData event(TripEvent e) {
    GenericRowData r = new GenericRowData(Tables.EVENT_SCHEMA.columns().size());
    r.setField(0, StringData.fromString(e.getEventId()));
    r.setField(1, StringData.fromString(e.getTripId()));
    r.setField(2, StringData.fromString(eventType(e)));
    r.setField(3, ts(e.getEventTime()));
    r.setField(4, e.getZoneId());
    Object p = e.getPayload();
    if (p instanceof TripStarted s) {
      r.setField(5, ts(s.getRequestTime()));
    } else if (p instanceof TripCompleted c) {
      r.setField(6, c.getPickupZoneId());
      r.setField(7, c.getDistanceM());
      r.setField(8, c.getDurationS());
      r.setField(9, c.getBaseFareCents());
      r.setField(10, c.getTollsCents());
      r.setField(11, c.getCongestionSurchargeCents());
      r.setField(12, c.getCbdCongestionFeeCents());
      r.setField(13, c.getAirportFeeCents());
      r.setField(14, c.getTipsCents());
      r.setField(15, c.getDriverPayCents());
      r.setField(16, c.getSharedRequest());
    }
    return r;
  }

  public static RowData metrics(ZoneMetrics.Row m) {
    Object[] v = metricValues(m);
    for (int i = 0; i < v.length; i++) {
      if (v[i] instanceof Instant t) {
        v[i] = ts(t);
      }
    }
    return GenericRowData.of(v);
  }

  /**
   * A metrics row as plain Java values (Instant for timestamps) in the column order of {@link
   * Tables#ZONE_METRICS_SCHEMA}. Every store writes these columns under these names.
   */
  public static Object[] metricValues(ZoneMetrics.Row m) {
    return new Object[] {
      m.zoneId(),
      m.windowStart(),
      m.windowEnd(),
      m.requests(),
      m.pickups(),
      m.waitP50S(),
      m.waitP90S(),
      m.completions(),
      m.demandSupplyProxyRatio(),
      m.fareSumCents(),
      m.meanFareCents(),
      m.tipsSumCents()
    };
  }

  public static java.util.List<String> metricColumns() {
    return Tables.ZONE_METRICS_SCHEMA.columns().stream()
        .map(org.apache.iceberg.types.Types.NestedField::name)
        .toList();
  }

  private static TimestampData ts(Instant i) {
    return TimestampData.fromInstant(i);
  }
}
