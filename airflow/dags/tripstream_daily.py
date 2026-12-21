"""Daily batch correction of the streamed zone metrics.

A run's data interval is [D 00:00, D+1 00:00) UTC and it processes UTC day D
(`data_interval_start`). It is created at D+1 00:00 UTC and first waits for D to
close: the stream's watermark past D+1 01:00, the point after which Flink no
longer changes D's windows.
"""

from datetime import timedelta

import pendulum
from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.sensors.python import PythonSensor
from airflow.sdk import DAG, CronDataIntervalTimetable, Param
from tripstream_spark import catalog, spark_task

# Watermark = newest event time - 60 s of bounded out-of-orderness (ZoneMetricsJob).
CLOSED_AFTER = timedelta(days=1, hours=1, seconds=60)

DAY = "{{ data_interval_start | ds }}"


def day_closed(data_interval_start, params) -> bool:
    if params["skip_closure_check"]:
        return True
    from pyiceberg.expressions import GreaterThanOrEqual

    edge = (data_interval_start + CLOSED_AFTER).isoformat()
    events = catalog().load_table("trips.events_raw")
    scan = events.scan(
        row_filter=GreaterThanOrEqual("event_time", edge),
        selected_fields=("event_time",),
        limit=1,
    )
    return scan.to_arrow().num_rows > 0


with DAG(
    dag_id="tripstream_daily",
    schedule=CronDataIntervalTimetable("0 0 * * *", timezone="UTC"),
    start_date=pendulum.datetime(2025, 1, 1, tz="UTC"),
    catchup=True,
    max_active_runs=1,
    params={
        # For a bootstrapped day with no later events, whose closure never comes.
        "skip_closure_check": Param(False, type="boolean"),
    },
    default_args={"retries": 1, "retry_delay": timedelta(minutes=5)},
    doc_md=__doc__,
) as dag:
    wait_closed = PythonSensor(
        task_id="wait_closed",
        python_callable=day_closed,
        mode="reschedule",
        poke_interval=timedelta(minutes=10),
        timeout=timedelta(days=2),
    )
    # dq_blocking fails the run before anything is rebuilt; dq_warnings only records and
    # alerts, so nothing waits on it.
    parity = (
        wait_closed
        >> spark_task("dq-blocking", "--day", DAY, retries=0)
        >> spark_task("rebuild-day", "--day", DAY)
        >> spark_task("parity-check", "--day", DAY)
    )
    parity >> spark_task("dq-warnings", "--day", DAY)
    rollups = parity >> spark_task("rollups", "--day", DAY)
    # The dbt project (analytics/) reads D's rollup and events; maintenance waits for
    # it so compaction doesn't rewrite files under its scans.
    dbt_build = BashOperator(
        task_id="dbt_build",
        bash_command=(
            f"/opt/airflow/dbt-venv/bin/dbt build --vars '{{run_date: \"{DAY}\"}}'"
        ),
        append_env=True,
    )
    maintenance = spark_task("maintenance", "--day", DAY)
    rollups >> spark_task("publish-cassandra", "--day", DAY) >> maintenance
    rollups >> dbt_build >> maintenance
