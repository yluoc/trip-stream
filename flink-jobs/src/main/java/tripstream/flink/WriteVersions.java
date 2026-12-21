package tripstream.flink;

/**
 * Strictly increasing write versions in microseconds since the epoch, one sequence per subtask.
 *
 * <p>A window's rows always reach the serving writers through the same subtask (the stream stays
 * partitioned by zone), and a version is taken when the row arrives, not when a retry is sent. So
 * of two rows for one window the later firing has the higher version, however retries interleave. A
 * replay after a restart takes new versions from the wall clock, which has moved past the old
 * run's, so the replayed rows win over anything written before the failure. Across machines this
 * relies on clocks agreeing to within the restart time.
 */
final class WriteVersions {
  private long last;

  long next() {
    last = Math.max(Math.multiplyExact(System.currentTimeMillis(), 1000L), last + 1);
    return last;
  }
}
