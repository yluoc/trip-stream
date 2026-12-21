package tripstream.flink;

import tripstream.events.TripEvent;

/**
 * An event as read from Kafka, with the partition it came from and whether {@link LateByPartition}
 * found it too late.
 */
public record Ingested(int partition, TripEvent event, boolean tooLate) {
  Ingested markedTooLate() {
    return new Ingested(partition, event, true);
  }
}
