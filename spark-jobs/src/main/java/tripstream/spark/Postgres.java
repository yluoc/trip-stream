package tripstream.spark;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Types;
import java.time.LocalDate;
import java.util.Map;
import java.util.OptionalLong;

/** The batch side's bookkeeping in Postgres (postgres/migrations). */
final class Postgres {
  private Postgres() {}

  private static Connection connect(Settings s) throws SQLException {
    return DriverManager.getConnection(s.postgresUrl(), s.postgresUser(), s.postgresPassword());
  }

  /**
   * Records which zone_metrics_5m snapshot held the stream's rows for the day before its first
   * rebuild. Later rebuilds keep the first value: their own parent snapshot is a rebuild.
   */
  static void recordBaseline(Settings s, LocalDate day, Long snapshotId) throws SQLException {
    try (Connection c = connect(s);
        PreparedStatement st =
            c.prepareStatement(
                "INSERT INTO rebuild_baselines (day, snapshot_id) VALUES (?, ?)"
                    + " ON CONFLICT (day) DO NOTHING")) {
      st.setObject(1, day);
      if (snapshotId == null) {
        st.setNull(2, Types.BIGINT);
      } else {
        st.setLong(2, snapshotId);
      }
      st.executeUpdate();
    }
  }

  /** Empty if the day was never rebuilt; a null snapshot id if the table had no snapshot yet. */
  static java.util.Optional<OptionalLong> baseline(Settings s, LocalDate day) throws SQLException {
    try (Connection c = connect(s);
        PreparedStatement st =
            c.prepareStatement("SELECT snapshot_id FROM rebuild_baselines WHERE day = ?")) {
      st.setObject(1, day);
      try (ResultSet rs = st.executeQuery()) {
        if (!rs.next()) {
          return java.util.Optional.empty();
        }
        long id = rs.getLong(1);
        return java.util.Optional.of(rs.wasNull() ? OptionalLong.empty() : OptionalLong.of(id));
      }
    }
  }

  /** Replaces the check's counts for the day, in one transaction. */
  static void writeResults(Settings s, String check, LocalDate day, Map<String, Long> counts)
      throws SQLException {
    try (Connection c = connect(s)) {
      c.setAutoCommit(false);
      try (PreparedStatement del =
              c.prepareStatement("DELETE FROM dq_results WHERE check_name = ? AND day = ?");
          PreparedStatement ins =
              c.prepareStatement(
                  "INSERT INTO dq_results (check_name, day, category, count) VALUES (?, ?, ?, ?)")) {
        del.setString(1, check);
        del.setObject(2, day);
        del.executeUpdate();
        for (Map.Entry<String, Long> e : counts.entrySet()) {
          ins.setString(1, check);
          ins.setObject(2, day);
          ins.setString(3, e.getKey());
          ins.setLong(4, e.getValue());
          ins.addBatch();
        }
        ins.executeBatch();
      }
      c.commit();
    }
  }
}
