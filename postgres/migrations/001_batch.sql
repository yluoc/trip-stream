-- Database tripstream. Every statement must be safe to re-run: make pg-migrate applies all files in order.

-- The zone_metrics_5m snapshot that held the stream's rows for a day before its first rebuild;
-- parity_check compares against it. snapshot_id is null if the table had no snapshot yet.
CREATE TABLE IF NOT EXISTS rebuild_baselines (
  day date PRIMARY KEY,
  snapshot_id bigint,
  recorded_at timestamptz NOT NULL DEFAULT now()
);

-- Data-quality results: one row per check, day and category, replaced when the check reruns.
CREATE TABLE IF NOT EXISTS dq_results (
  check_name text NOT NULL,
  day date NOT NULL,
  category text NOT NULL,
  count bigint NOT NULL,
  checked_at timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (check_name, day, category)
);
