"""tripstream_daily end to end on the compose stack (make test-airflow).

Bootstraps the TLC fixture (2025-01-15), runs the DAG for that day, adds one late
event to events_late, runs it again, and checks that exactly the late event's
window changed. The fixture's rows are removed and the day rebuilt at the end.
"""

import hashlib
import os
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pyarrow as pa
import pytest
from airflow.dag_processing.dagbag import DagBag
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
from pyiceberg.expressions import And, GreaterThanOrEqual, LessThan, StartsWith
from tripstream_spark import SUBMIT, catalog

pytestmark = pytest.mark.skipif(
    not os.environ.get("TRIPSTREAM_STACK"), reason="needs the compose stack"
)

FIXTURE = Path("/fixtures/fixture.parquet")
DAY = datetime(2025, 1, 15, tzinfo=UTC)
LATE_TRIP = "e2e-late-000000001"
LATE = {
    "event_id": f"{LATE_TRIP}/req",
    "trip_id": LATE_TRIP,
    "event_type": "TripRequested",
    "event_time": datetime(2025, 1, 15, 13, 2, 30, tzinfo=UTC),
    "zone_id": 107,
    "request_time": datetime(2025, 1, 15, 13, 2, 30, tzinfo=UTC),
}
LATE_WINDOW = (107, datetime(2025, 1, 15, 13, 0, tzinfo=UTC))


def run_daily():
    dag = DagBag(dag_folder="/opt/airflow/dags").dags["tripstream_daily"]
    # A manual run at D+1 00:00 gets the last complete interval, [D, D+1), as the
    # scheduler's run for D would. The fixture's day never closes (nothing in
    # events_raw is past 2025-01-16 01:00), hence the skip.
    run = dag.test(
        logical_date=DAY + timedelta(days=1), run_conf={"skip_closure_check": True}
    )
    assert run.state == "success"
    assert run.data_interval_start == DAY


def windows(cat):
    rows = (
        cat.load_table("trips.zone_metrics_5m")
        .scan(
            row_filter=And(
                GreaterThanOrEqual("window_start", "2025-01-15T00:00:00+00:00"),
                LessThan("window_start", "2025-01-16T00:00:00+00:00"),
            )
        )
        .to_arrow()
        .to_pylist()
    )
    return {(r["zone_id"], r["window_start"]): r for r in rows}


def test_late_event_changes_only_its_window():
    cat = catalog()
    prefix = hashlib.sha256(FIXTURE.read_bytes()).hexdigest()[:12] + "-"
    SparkSubmitOperator(
        task_id="bootstrap_fixture",
        application_args=["bootstrap", "--files", str(FIXTURE)],
        **SUBMIT,
    ).execute(context={})
    try:
        run_daily()
        before = windows(cat)
        assert LATE_WINDOW in before

        late = cat.load_table("trips.events_late")
        late.append(pa.Table.from_pylist([LATE], schema=late.schema().as_arrow()))
        run_daily()
        after = windows(cat)

        changed = {
            k for k in before.keys() | after.keys() if before.get(k) != after.get(k)
        }
        assert changed == {LATE_WINDOW}
        assert after[LATE_WINDOW]["requests"] == before[LATE_WINDOW]["requests"] + 1
    finally:
        cat.load_table("trips.events_raw").delete(StartsWith("trip_id", prefix))
        cat.load_table("trips.events_late").delete(StartsWith("trip_id", LATE_TRIP))
        run_daily()
    assert windows(cat) == {}
